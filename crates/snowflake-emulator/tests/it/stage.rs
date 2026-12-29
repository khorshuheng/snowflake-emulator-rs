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
        self.catalog.stage_dir("EMULATOR_DB", "PUBLIC", name)
    }

    fn table_dir(&self, name: &str) -> PathBuf {
        self.catalog.table_path("EMULATOR_DB", "PUBLIC", name)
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
    // PUT returns no result *columns*: the client performs the transfer and reads
    // the metadata below, so the emulator must not invent a Snowflake-style
    // `source`/`target` result set here.
    assert!(put.columns.is_empty(), "PUT has no result columns");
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
    assert!(stage_location.ends_with(".sfemu_stages/people_stage"));
    assert!(stage_location.is_dir());

    // The driver copies the bytes into `stageInfo.location` itself.
    std::fs::copy(&source, stage_location.join("people.csv")).unwrap();

    let list = harness.exec("LIST @people_stage").await;
    assert_eq!(
        column_names(&list),
        vec!["name", "size", "md5", "last_modified"]
    );

    // A stage path may name a single file.
    let single = harness.exec("LIST @people_stage/people.csv").await;
    assert_eq!(
        file_list(&single),
        vec!["PEOPLE_STAGE/people.csv".to_string()]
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
            "file",
            "status",
            "rows_parsed",
            "rows_loaded",
            "error_limit",
            "errors_seen",
            "first_error",
            "first_error_line",
            "first_error_column_name",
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
        vec!["name", "size", "md5", "last_modified", "result"]
    );
    let removed = rows(&removed);
    assert_eq!(removed.len(), 1);
    assert_eq!(removed[0][4], "removed");
    assert!(!stage_location.join("people.csv").exists());

    // The table survives the file removal.
    let counted = harness.exec("SELECT COUNT(*) AS c FROM people").await;
    assert_eq!(rows(&counted), vec![vec!["4".to_string()]]);
}

/// A stage path is a name prefix, not a directory: `@stage/data_1` selects
/// `data_10.csv` as well as `data_1.csv`. "`<path>` is an optional case-sensitive
/// path for files in the cloud storage location (i.e. files have names that begin
/// with a common string)" — `sql-reference/sql/list`, with the same wording on the
/// `COPY INTO` page, which spells out that the path "performs a prefix match".
#[tokio::test]
async fn a_stage_path_is_a_name_prefix() {
    let mut harness = Harness::new().await;
    let source_dir = harness.dir.path().join("prefix_incoming");
    std::fs::create_dir_all(&source_dir).unwrap();
    write_csv(&source_dir.join("data_1.csv"), "id,name\n1,alpha\n");
    write_csv(&source_dir.join("data_10.csv"), "id,name\n10,beta\n");

    harness
        .exec("CREATE TABLE prefix_load (id NUMBER(38,0), name VARCHAR(20))")
        .await;
    harness
        .exec("CREATE STAGE prefix_stage FILE_FORMAT=(TYPE=CSV SKIP_HEADER=1)")
        .await;
    let put = harness
        .exec(&format!(
            "PUT file://{}/*.csv @prefix_stage AUTO_COMPRESS=FALSE",
            source_dir.display()
        ))
        .await;
    // The driver performs the upload: copy every source the payload lists.
    let stage_location = location(&put);
    for source in extra(&put)["src_locations"].as_array().unwrap() {
        let source = PathBuf::from(source.as_str().unwrap());
        std::fs::copy(&source, stage_location.join(source.file_name().unwrap())).unwrap();
    }

    // The prefix selects both files, and each is named relative to the stage root
    // rather than under the prefix.
    let list = harness.exec("LIST @prefix_stage/data_1").await;
    assert_eq!(
        file_list(&list),
        vec!["PREFIX_STAGE/data_1.csv", "PREFIX_STAGE/data_10.csv"]
    );

    let copied = harness
        .exec("COPY INTO prefix_load FROM @prefix_stage/data_1")
        .await;
    assert_eq!(rows(&copied).len(), 2, "both files are staged for the load");
    let selected = harness
        .exec("SELECT name FROM prefix_load ORDER BY id")
        .await;
    assert_eq!(rows(&selected), vec![vec!["alpha"], vec!["beta"]]);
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
async fn copy_into_reports_missing_and_applies_on_error_policies() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE numbers (n NUMBER(38,0))").await;
    harness.exec("CREATE STAGE numbers_stage").await;
    let stage_dir = harness.stage_dir("numbers_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    write_csv(&stage_dir.join("good.csv"), "1\n2\n");
    write_csv(&stage_dir.join("bad.csv"), "not-a-number\n7\n");

    let error = harness
        .try_exec("COPY INTO numbers FROM @numbers_stage FILES=('missing.csv')")
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("does not exist"),
        "unexpected error: {error}"
    );

    // CONTINUE (the Snowflake default) keeps the good rows of a bad file.
    let copy = harness
        .exec("COPY INTO numbers FROM @numbers_stage ON_ERROR='CONTINUE'")
        .await;
    let copied = rows(&copy);
    let failed = copied
        .iter()
        .find(|row| row[0] == "NUMBERS_STAGE/bad.csv")
        .expect("bad file row");
    assert_eq!(failed[1], "PARTIALLY_LOADED");
    assert_eq!(failed[2], "2");
    assert_eq!(failed[3], "1");
    assert_eq!(failed[5], "1");
    assert!(
        failed[6].contains("cannot convert staged value"),
        "{failed:?}"
    );
    let loaded = copied
        .iter()
        .find(|row| row[0] == "NUMBERS_STAGE/good.csv")
        .expect("good file row");
    assert_eq!(loaded[1], "LOADED");
    // The default matches CONTINUE.
    assert_eq!(loaded[4], "-1");
    let counted = harness.exec("SELECT n FROM numbers ORDER BY n").await;
    assert_eq!(
        rows(&counted),
        vec![
            vec!["1".to_string()],
            vec!["2".to_string()],
            vec!["7".to_string()]
        ]
    );

    // SKIP_FILE drops the whole file instead of loading its good rows.
    harness.exec("TRUNCATE TABLE numbers").await;
    let copy = harness
        .exec("COPY INTO numbers FROM @numbers_stage ON_ERROR='SKIP_FILE'")
        .await;
    let copied = rows(&copy);
    let skipped = copied
        .iter()
        .find(|row| row[0] == "NUMBERS_STAGE/bad.csv")
        .expect("bad file row");
    assert_eq!(skipped[1], "LOAD_FAILED");
    assert_eq!(skipped[3], "0");
    let counted = harness.exec("SELECT COUNT(*) AS c FROM numbers").await;
    assert_eq!(rows(&counted), vec![vec!["2".to_string()]]);

    // ABORT_STATEMENT fails the statement.
    let error = harness
        .try_exec("COPY INTO numbers FROM @numbers_stage ON_ERROR='ABORT_STATEMENT'")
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
    // A live account's seventeen columns, in its order: `type` is `INTERNAL` here
    // (`Internal Named` is `INFORMATION_SCHEMA.STAGES.STAGE_TYPE`'s vocabulary),
    // an internal stage has no credentials or encryption key, and the region,
    // cloud, storage integration and endpoint are NULL.
    assert_eq!(
        column_names(&shown),
        vec![
            "created_on",
            "name",
            "database_name",
            "schema_name",
            "url",
            "has_credentials",
            "has_encryption_key",
            "owner",
            "comment",
            "region",
            "type",
            "cloud",
            "notification_channel",
            "storage_integration",
            "endpoint",
            "owner_role_type",
            "directory_enabled",
        ]
    );
    let shown = rows(&shown);
    assert_eq!(shown.len(), 1);
    assert_eq!(shown[0][1], "PERSISTED_STAGE");
    assert_eq!(shown[0][3], "PUBLIC");
    assert_eq!(shown[0][8], "kept");
    assert_eq!(shown[0][10], "INTERNAL");
    assert_eq!(shown[0][5], "N", "has_credentials");
    assert_eq!(shown[0][6], "N", "has_encryption_key");
    assert_eq!(shown[0][16], "N", "directory_enabled");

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
async fn a_stage_at_the_old_table_directory_is_moved_on_open() {
    // A stage directory in the schema's own tree (`<schema>/<name>`) is moved
    // into `<schema>/.sfemu_stages/<name>` when the catalog loads, so a catalog
    // written by a build that kept stages beside the tables keeps its stages: the
    // directory, with the files it holds, moves whole.
    let mut harness = Harness::new().await;
    harness.exec("CREATE STAGE legacy_stage").await;
    let current = harness.stage_dir("legacy_stage");
    let legacy = harness
        .dir
        .path()
        .join("data/emulator_db/public/legacy_stage");
    std::fs::rename(&current, &legacy).unwrap();
    write_csv(&legacy.join("rows.csv"), "7\n");

    let mut harness = harness.restart().await;
    let show = harness.exec("SHOW STAGES").await;
    assert_eq!(rows(&show).len(), 1);
    let list = harness.exec("LIST @legacy_stage").await;
    assert_eq!(file_list(&list), vec!["LEGACY_STAGE/rows.csv".to_string()]);
    let select = harness.exec("SELECT $1 FROM @legacy_stage").await;
    assert_eq!(rows(&select), vec![vec!["7".to_string()]]);
    assert!(harness.stage_dir("legacy_stage").is_dir());
    assert!(!legacy.exists());
}

#[tokio::test]
async fn stage_and_table_names_are_separate_namespaces() {
    let mut harness = Harness::new().await;
    // Snowflake gives a stage its own namespace: a table, a named stage and the
    // table's own stage may all carry one name, and `@dup` and `@%dup` reach
    // different ones.
    harness
        .exec("CREATE TABLE dup (a INT, b VARCHAR(20))")
        .await;
    harness.exec("CREATE STAGE dup").await;
    let named = harness.stage_dir("dup");
    std::fs::create_dir_all(&named).unwrap();
    write_csv(&named.join("named.csv"), "10,named\n");
    let table_stage = harness
        .catalog
        .table_stage_dir("EMULATOR_DB", "PUBLIC", "dup");
    std::fs::create_dir_all(&table_stage).unwrap();
    write_csv(&table_stage.join("table.csv"), "20,table_stage\n");

    let from_named = harness.exec("SELECT $1, $2 FROM @dup").await;
    assert_eq!(
        rows(&from_named),
        vec![vec!["10".to_string(), "named".to_string()]]
    );
    let from_table_stage = harness.exec("SELECT $1, $2 FROM @%dup").await;
    assert_eq!(
        rows(&from_table_stage),
        vec![vec!["20".to_string(), "table_stage".to_string()]]
    );

    harness.exec("COPY INTO dup FROM @%dup").await;
    harness.exec("COPY INTO dup FROM @dup").await;
    let loaded = harness.exec("SELECT a, b FROM dup ORDER BY a").await;
    assert_eq!(
        rows(&loaded),
        vec![
            vec!["10".to_string(), "named".to_string()],
            vec!["20".to_string(), "table_stage".to_string()],
        ]
    );

    // The other order too, and the two trees are separate on disk: `DROP TABLE`
    // must leave the stage and `DROP STAGE` the table.
    harness.exec("CREATE STAGE only_stage").await;
    harness
        .exec("CREATE TABLE only_stage (a VARCHAR(10))")
        .await;
    let stage_tree = harness.stage_dir("only_stage");
    let table_tree = harness.table_dir("only_stage");
    assert!(stage_tree.is_dir(), "{}", stage_tree.display());
    assert!(table_tree.is_dir(), "{}", table_tree.display());
    assert!(!stage_tree.starts_with(&table_tree));
    harness.exec("DROP TABLE only_stage").await;
    assert!(stage_tree.is_dir(), "DROP TABLE removed the stage's files");
    harness
        .exec("CREATE OR REPLACE STAGE only_stage FILE_FORMAT=(TYPE=PARQUET)")
        .await;
    harness.exec("CREATE STAGE IF NOT EXISTS only_stage").await;

    let error = harness
        .try_exec("CREATE STAGE only_stage")
        .await
        .unwrap_err();
    // A stage duplicates only another stage, and live answers `002002 (42710)`
    // with the object sentence rather than an object-kind one.
    assert_eq!(error.code(), "002002", "{error}");
    assert_eq!(error.sql_state(), "42710", "{error}");
    assert_eq!(error.to_string(), "Object 'ONLY_STAGE' already exists.");
    harness.exec("DROP STAGE dup").await;
    let table_survives = harness.exec("SELECT COUNT(*) FROM dup").await;
    assert_eq!(rows(&table_survives), vec![vec!["2".to_string()]]);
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
    // An empty stage loads nothing rather than failing.
    let copy = harness
        .try_exec("COPY INTO empty_target FROM @files_stage")
        .await
        .unwrap();
    assert_eq!(rows(&copy).len(), 0);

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
async fn select_from_stage_reads_csv_files() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE STAGE query_stage FILE_FORMAT=(TYPE=CSV SKIP_HEADER=1)")
        .await;
    let stage_dir = harness.stage_dir("query_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    write_csv(
        &stage_dir.join("people.csv"),
        "id,name,amount\n1,alpha,12.50\n2,beta,3.25\n",
    );

    let select = harness.exec("SELECT * FROM @query_stage").await;
    assert_eq!(column_names(&select), vec!["ID", "NAME", "AMOUNT"]);
    assert_eq!(
        rows(&select),
        vec![
            vec!["1".to_string(), "alpha".to_string(), "12.50".to_string()],
            vec!["2".to_string(), "beta".to_string(), "3.25".to_string()],
        ]
    );

    // `$n` addresses file columns by position, even with a header.
    let positional = harness
        .exec("SELECT $1 AS id, $2 AS name FROM @query_stage/people.csv ORDER BY $1")
        .await;
    assert_eq!(
        rows(&positional),
        vec![
            vec!["1".to_string(), "alpha".to_string()],
            vec!["2".to_string(), "beta".to_string()],
        ]
    );

    // A single file can be read with its own format, and metadata columns are
    // only added when they are asked for.
    write_csv(&stage_dir.join("raw.csv"), "h1|h2|h3\nx|y|z\n");
    let piped = harness
        .exec("SELECT $2 FROM @query_stage/raw.csv (FILE_FORMAT => (TYPE=CSV, FIELD_DELIMITER='|', SKIP_HEADER=1))")
        .await;
    assert_eq!(rows(&piped), vec![vec!["y".to_string()]]);

    let metadata = harness
        .exec("SELECT metadata$filename AS f, metadata$file_row_number AS n FROM @query_stage/people.csv")
        .await;
    assert_eq!(
        rows(&metadata),
        vec![
            vec!["people.csv".to_string(), "1".to_string()],
            vec!["people.csv".to_string(), "2".to_string()],
        ]
    );

    // Space separated inline options are accepted like in Snowflake.
    let spaced = harness
        .exec("SELECT * FROM @query_stage/people.csv (FILE_FORMAT => (TYPE=CSV SKIP_HEADER=1)) LIMIT 1")
        .await;
    assert_eq!(rows(&spaced).len(), 1);
}

#[tokio::test]
async fn select_from_stage_reads_json_and_parquet_files() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE STAGE json_stage FILE_FORMAT=(TYPE=JSON)")
        .await;
    let stage_dir = harness.stage_dir("json_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    std::fs::write(
        stage_dir.join("records.json"),
        "{\"name\":\"alpha\",\"n\":1}\n{\"name\":\"beta\",\"n\":2}\n",
    )
    .unwrap();

    let json = harness
        .exec("SELECT $1:name AS name, $1:n::INT AS n FROM @json_stage ORDER BY n")
        .await;
    assert_eq!(
        rows(&json),
        vec![
            vec!["\"alpha\"".to_string(), "1".to_string()],
            vec!["\"beta\"".to_string(), "2".to_string()],
        ]
    );

    // Parquet keeps its own schema, so the columns are addressable by name.
    harness
        .exec("CREATE STAGE parquet_stage FILE_FORMAT=(TYPE=PARQUET)")
        .await;
    let parquet_dir = harness.stage_dir("parquet_stage");
    std::fs::create_dir_all(&parquet_dir).unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("value", DataType::Int64, true),
        Field::new("name", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![7])) as ArrayRef,
            Arc::new(StringArray::from(vec!["seven"])) as ArrayRef,
        ],
    )
    .unwrap();
    write_parquet(&parquet_dir.join("metrics.parquet"), &schema, &batch);

    let parquet = harness.exec("SELECT name, value FROM @parquet_stage").await;
    assert_eq!(
        rows(&parquet),
        vec![vec!["seven".to_string(), "7".to_string()]]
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

#[tokio::test]
async fn copy_into_from_query_applies_transformations() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE orders (id NUMBER(38,0), who VARCHAR(20), total NUMBER(38,0))")
        .await;
    harness
        .exec("CREATE STAGE orders_stage FILE_FORMAT=(TYPE=CSV SKIP_HEADER=1)")
        .await;
    let stage_dir = harness.stage_dir("orders_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    write_csv(
        &stage_dir.join("orders.csv"),
        "id,who,total\n1,alpha,10\n2,beta,20\n3,gamma,30\n",
    );

    // File columns are addressable as `$n` and can be transformed.
    let copy = harness
        .exec(
            "COPY INTO orders FROM (SELECT $1::INT, UPPER($2), $3::INT * 2 \
             FROM @orders_stage WHERE $3::INT > 10)",
        )
        .await;
    assert_eq!(column_names(&copy)[0], "file");
    let copied = rows(&copy);
    assert_eq!(copied[0][1], "LOADED");
    assert_eq!(copied[0][3], "2");

    let select = harness
        .exec("SELECT id, who, total FROM orders ORDER BY id")
        .await;
    assert_eq!(
        rows(&select),
        vec![
            vec!["2".to_string(), "BETA".to_string(), "40".to_string()],
            vec!["3".to_string(), "GAMMA".to_string(), "60".to_string()],
        ]
    );

    // A target column list reorders the projection.
    harness.exec("TRUNCATE TABLE orders").await;
    harness
        .exec("COPY INTO orders (who, id) FROM (SELECT $2, $1 FROM @orders_stage) FILES=('orders.csv')")
        .await;
    let reordered = harness
        .exec("SELECT id, who, total FROM orders ORDER BY id")
        .await;
    assert_eq!(
        rows(&reordered)[0],
        vec!["1".to_string(), "alpha".to_string(), String::new()]
    );
}

#[tokio::test]
async fn copy_into_from_query_casts_variant_fields() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE events (id NUMBER(38,0), name VARCHAR(20))")
        .await;
    harness
        .exec("CREATE STAGE events_stage FILE_FORMAT=(TYPE=JSON)")
        .await;
    let stage_dir = harness.stage_dir("events_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    std::fs::write(
        stage_dir.join("events.json"),
        "{\"id\": null, \"name\": \"alpha\"}\n{\"id\": 2, \"name\": \"beta\"}\n",
    )
    .unwrap();

    // A JSON null arrives as the variant text `null`: casting it to NUMBER
    // has to yield SQL NULL, not fail as a string, and a JSON string has to
    // lose its quotes. This is the same coercion an `INSERT ... SELECT` uses.
    let copy = harness
        .exec(
            "COPY INTO events (id, name) FROM \
             (SELECT $1:id AS id, $1:name AS name FROM @events_stage)",
        )
        .await;
    assert_eq!(rows(&copy)[0][1], "LOADED");
    assert_eq!(rows(&copy)[0][3], "2");
    let select = harness
        .exec("SELECT id, name FROM events ORDER BY name")
        .await;
    assert_eq!(
        rows(&select),
        vec![
            vec![String::new(), "alpha".to_string()],
            vec!["2".to_string(), "beta".to_string()],
        ]
    );
}

#[tokio::test]
async fn copy_into_from_query_file_format_overrides_stage_default() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE piped (id NUMBER(38,0), name VARCHAR(20))")
        .await;
    // The stage default is comma-separated; the COPY clause switches to pipes.
    harness
        .exec("CREATE STAGE pipe_stage FILE_FORMAT=(TYPE=CSV SKIP_HEADER=1)")
        .await;
    let stage_dir = harness.stage_dir("pipe_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    write_csv(&stage_dir.join("data.csv"), "id|name\n1|alpha\n2|beta\n");

    let copy = harness
        .exec(
            "COPY INTO piped FROM (SELECT $1::INT, $2 FROM @pipe_stage) \
             FILE_FORMAT=(TYPE=CSV FIELD_DELIMITER='|' SKIP_HEADER=1)",
        )
        .await;
    assert_eq!(rows(&copy)[0][1], "LOADED");
    assert_eq!(rows(&copy)[0][3], "2");

    let select = harness.exec("SELECT id, name FROM piped ORDER BY id").await;
    assert_eq!(
        rows(&select),
        vec![
            vec!["1".to_string(), "alpha".to_string()],
            vec!["2".to_string(), "beta".to_string()],
        ]
    );
}

#[tokio::test]
async fn copy_into_from_query_file_format_named_format() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE named_fmt_target (id NUMBER(38,0), name VARCHAR(20))")
        .await;
    harness
        .exec("CREATE FILE FORMAT pipe_format TYPE=CSV FIELD_DELIMITER='|' SKIP_HEADER=1")
        .await;
    harness.exec("CREATE STAGE named_fmt_stage").await;
    let stage_dir = harness.stage_dir("named_fmt_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    write_csv(&stage_dir.join("data.csv"), "id|name\n1|alpha\n2|beta\n");

    let copy = harness
        .exec(
            "COPY INTO named_fmt_target FROM (SELECT $1::INT, $2 FROM @named_fmt_stage) \
             FILE_FORMAT=(FORMAT_NAME='pipe_format')",
        )
        .await;
    assert_eq!(rows(&copy)[0][1], "LOADED");

    let select = harness
        .exec("SELECT id, name FROM named_fmt_target ORDER BY id")
        .await;
    assert_eq!(
        rows(&select),
        vec![
            vec!["1".to_string(), "alpha".to_string()],
            vec!["2".to_string(), "beta".to_string()],
        ]
    );
}

#[tokio::test]
async fn copy_into_from_query_stage_reference_format_wins_over_copy_clause() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE precedence (id NUMBER(38,0), name VARCHAR(20))")
        .await;
    harness.exec("CREATE STAGE prec_stage").await;
    let stage_dir = harness.stage_dir("prec_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    write_csv(&stage_dir.join("data.csv"), "id|name\n1|alpha\n");

    // The stage reference's own FILE_FORMAT clause is more specific than the
    // COPY-level one and wins.
    let copy = harness
        .exec(
            "COPY INTO precedence FROM (\
             SELECT $1::INT, $2 FROM @prec_stage (FILE_FORMAT => (TYPE=CSV, FIELD_DELIMITER='|', SKIP_HEADER=1))\
             ) FILE_FORMAT=(TYPE=CSV FIELD_DELIMITER=',')",
        )
        .await;
    assert_eq!(rows(&copy)[0][1], "LOADED");

    let select = harness.exec("SELECT id, name FROM precedence").await;
    assert_eq!(
        rows(&select),
        vec![vec!["1".to_string(), "alpha".to_string()]]
    );
}

#[tokio::test]
async fn copy_into_from_query_file_format_json() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE json_ff (id NUMBER(38,0), name VARCHAR(20))")
        .await;
    // Stage default is CSV; the COPY clause switches to JSON.
    harness.exec("CREATE STAGE json_ff_stage").await;
    let stage_dir = harness.stage_dir("json_ff_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    std::fs::write(
        stage_dir.join("data.json"),
        "{\"id\": 1, \"name\": \"alpha\"}\n{\"id\": 2, \"name\": \"beta\"}\n",
    )
    .unwrap();

    let copy = harness
        .exec(
            "COPY INTO json_ff FROM (SELECT $1:id::INT, $1:name FROM @json_ff_stage) \
             FILE_FORMAT=(TYPE=JSON)",
        )
        .await;
    assert_eq!(rows(&copy)[0][1], "LOADED");
    assert_eq!(rows(&copy)[0][3], "2");

    let select = harness.exec("SELECT id, name FROM json_ff ORDER BY id").await;
    assert_eq!(
        rows(&select),
        vec![
            vec!["1".to_string(), "alpha".to_string()],
            vec!["2".to_string(), "beta".to_string()],
        ]
    );
}

#[tokio::test]
async fn copy_into_from_query_empty_file_format_is_noop() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE noop_ff (id NUMBER(38,0), name VARCHAR(20))")
        .await;
    harness
        .exec("CREATE STAGE noop_stage FILE_FORMAT=(TYPE=CSV SKIP_HEADER=1)")
        .await;
    let stage_dir = harness.stage_dir("noop_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    write_csv(&stage_dir.join("data.csv"), "id,name\n1,alpha\n");

    // No FILE_FORMAT clause at all: the stage default applies, as before.
    let copy = harness
        .exec("COPY INTO noop_ff FROM (SELECT $1::INT, $2 FROM @noop_stage)")
        .await;
    assert_eq!(rows(&copy)[0][1], "LOADED");

    let select = harness.exec("SELECT id, name FROM noop_ff").await;
    assert_eq!(
        rows(&select),
        vec![vec!["1".to_string(), "alpha".to_string()]]
    );
}

#[tokio::test]
async fn copy_into_location_file_format_does_not_override_input_parsing() {
    let mut harness = Harness::new().await;
    // The input stage reads pipe-delimited files via its own format.
    harness
        .exec("CREATE STAGE in_stage FILE_FORMAT=(TYPE=CSV FIELD_DELIMITER='|' SKIP_HEADER=1)")
        .await;
    let stage_dir = harness.stage_dir("in_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    write_csv(&stage_dir.join("data.csv"), "id|name\n1|alpha\n2|beta\n");
    harness.exec("CREATE STAGE out_stage").await;

    // On an unload, FILE_FORMAT controls the output files, not how the
    // input stage is parsed. If the COPY-level format leaked into input
    // parsing, the comma delimiter would not split on pipes and the query
    // would produce wrong columns or fail.
    let unload = harness
        .exec(
            "COPY INTO @out_stage/data FROM (SELECT $1::INT, $2 FROM @in_stage) \
             FILE_FORMAT=(TYPE=CSV)",
        )
        .await;
    assert_eq!(
        column_names(&unload),
        vec!["file", "size", "row_count", "row_parsed"]
    );
    let unloaded = rows(&unload);
    assert_eq!(unloaded[0][2], "2", "row_count: {unloaded:?}");
}

#[tokio::test]
async fn copy_into_from_query_nonexistent_format_name_errors() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE t (id NUMBER(38,0))")
        .await;
    harness.exec("CREATE STAGE s").await;
    let dir = harness.stage_dir("s");
    std::fs::create_dir_all(&dir).unwrap();
    write_csv(&dir.join("d.csv"), "1\n");

    // A named format that does not exist must surface a clear error, not a
    // silent wrong-format load. The lookup happens inside
    // stage_scan::attach -> register_reference -> read_format.
    let error = harness
        .try_exec(
            "COPY INTO t FROM (SELECT $1::INT FROM @s) \
             FILE_FORMAT=(FORMAT_NAME='does_not_exist')",
        )
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("does not exist"),
        "expected 'does not exist' error, got: {error}"
    );
}

#[tokio::test]
async fn copy_into_location_unloads_csv_and_parquet() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE exports (id NUMBER(38,0), name VARCHAR(20))")
        .await;
    harness
        .exec("INSERT INTO exports VALUES (1, 'alpha'), (2, 'beta')")
        .await;
    harness.exec("CREATE STAGE out_stage").await;

    let unload = harness
        .exec("COPY INTO @out_stage/csv FROM exports FILE_FORMAT=(TYPE=CSV) HEADER=TRUE")
        .await;
    assert_eq!(
        column_names(&unload),
        vec!["file", "size", "row_count", "row_parsed"]
    );
    let unloaded = rows(&unload);
    assert_eq!(unloaded.len(), 1);
    assert!(
        unloaded[0][0].starts_with("OUT_STAGE/csv/data_0_0_0.csv"),
        "{unloaded:?}"
    );
    assert_eq!(unloaded[0][2], "2");
    let file = harness
        .stage_dir("out_stage")
        .join("csv")
        .join("data_0_0_0.csv.gz");
    assert!(file.is_file(), "{file:?}");
    let contents = {
        use std::io::Read as _;
        let mut decoder = flate2::read::MultiGzDecoder::new(std::fs::File::open(&file).unwrap());
        let mut text = String::new();
        decoder.read_to_string(&mut text).unwrap();
        text
    };
    assert_eq!(
        contents.lines().next(),
        Some("ID,NAME"),
        "unloaded header: {contents:?}"
    );
    // CSV unloads are gzipped by default; read it back through the stage.
    harness.exec("CREATE STAGE back_stage").await;
    let loaded = harness
        .exec("COPY INTO exports FROM @out_stage/csv FILE_FORMAT=(TYPE=CSV SKIP_HEADER=1)")
        .await;
    assert_eq!(rows(&loaded)[0][3], "2");
    assert_eq!(rows(&loaded)[0][1], "LOADED");
    let counted = harness.exec("SELECT COUNT(*) AS c FROM exports").await;
    assert_eq!(rows(&counted), vec![vec!["4".to_string()]]);

    // Parquet unload writes a queryable file, and `SELECT ... FROM @stage`
    // reads it back directly.
    let unload = harness
        .exec("COPY INTO @out_stage/pq FROM (SELECT id, name FROM exports) FILE_FORMAT=(TYPE=PARQUET)")
        .await;
    let unloaded = rows(&unload);
    assert!(
        unloaded[0][0].starts_with("OUT_STAGE/pq/data_0_0_0.parquet"),
        "{unloaded:?}"
    );
    assert_eq!(unloaded[0][2], "4");
    let read_back = harness
        .exec("SELECT COUNT(*) AS c FROM @out_stage/pq (FILE_FORMAT => (TYPE=PARQUET))")
        .await;
    assert_eq!(rows(&read_back), vec![vec!["4".to_string()]]);

    // Existing files are not replaced unless OVERWRITE is requested.
    let error = harness
        .try_exec("COPY INTO @out_stage/csv FROM exports FILE_FORMAT=(TYPE=CSV)")
        .await
        .unwrap_err();
    assert!(error.to_string().contains("already exists"), "{error}");
    harness
        .exec("COPY INTO @out_stage/csv FROM exports FILE_FORMAT=(TYPE=CSV) OVERWRITE=TRUE")
        .await;
}

#[tokio::test]
async fn file_format_options_shape_csv_loading() {
    let mut harness = Harness::new().await;
    harness
        .exec(
            "CREATE TABLE shaped (id NUMBER(38,0), name VARCHAR(20), day DATE, \
             at TIMESTAMP_NTZ(9), bin BINARY(4))",
        )
        .await;
    harness.exec("CREATE STAGE shaped_stage").await;
    let stage_dir = harness.stage_dir("shaped_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    // NULL_IF strings, padding, quoted delimiters, blank lines and explicit
    // date/timestamp/default binary formats.
    write_csv(
        &stage_dir.join("shaped.csv"),
        "1,\" padded \",31/12/2024,2024-12-31 23:59:58,DEADBEEF\n\
         \n\
         2,NA,01/02/2024,2024-02-01 00:00:00,00FF00FF\n",
    );

    let copy = harness
        .exec(
            "COPY INTO shaped FROM @shaped_stage FILE_FORMAT=(TYPE=CSV \
             TRIM_SPACE=TRUE NULL_IF=('NA') SKIP_BLANK_LINES=TRUE \
             DATE_FORMAT='DD/MM/YYYY' TIMESTAMP_FORMAT='YYYY-MM-DD HH24:MI:SS')",
        )
        .await;
    assert_eq!(rows(&copy)[0][1], "LOADED");
    assert_eq!(rows(&copy)[0][3], "2");

    let select = harness
        .exec("SELECT id, name, CAST(day AS VARCHAR) AS day, CAST(at AS VARCHAR) AS at FROM shaped ORDER BY id")
        .await;
    let selected = rows(&select);
    assert_eq!(selected.len(), 2);
    assert_eq!(selected[0][1], "padded");
    assert_eq!(selected[0][2], "2024-12-31");
    assert_eq!(selected[1][1], String::new(), "NULL_IF should load NULL");
}

#[tokio::test]
async fn gzipped_and_custom_delimited_files_round_trip() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE piped (a VARCHAR(10), b VARCHAR(10))")
        .await;
    harness
        .exec("CREATE STAGE piped_stage FILE_FORMAT=(TYPE=CSV FIELD_DELIMITER='|')")
        .await;
    let stage_dir = harness.stage_dir("piped_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    std::fs::create_dir_all(&stage_dir).unwrap();
    let compressed = {
        use std::io::Write as _;
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        encoder.write_all(b"one|1\ntwo|2\n").unwrap();
        encoder.finish().unwrap()
    };
    std::fs::write(stage_dir.join("rows.csv.gz"), compressed).unwrap();

    let copy = harness
        .exec("COPY INTO piped FROM @piped_stage FILE_FORMAT=(TYPE=CSV COMPRESSION=GZIP)")
        .await;
    assert_eq!(rows(&copy)[0][1], "LOADED");
    let counted = harness.exec("SELECT COUNT(*) AS c FROM piped").await;
    assert_eq!(rows(&counted), vec![vec!["2".to_string()]]);
    let select = harness.exec("SELECT a, b FROM piped ORDER BY a").await;
    assert_eq!(
        rows(&select),
        vec![
            vec!["one".to_string(), "1".to_string()],
            vec!["two".to_string(), "2".to_string()],
        ]
    );
}

#[tokio::test]
async fn copy_into_variant_columns_from_json_stage() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE documents (doc VARIANT, source VARCHAR(40))")
        .await;
    harness
        .exec("CREATE STAGE documents_stage FILE_FORMAT=(TYPE=JSON)")
        .await;
    let stage_dir = harness.stage_dir("documents_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    std::fs::write(
        stage_dir.join("docs.json"),
        "{\"id\":1,\"tags\":[\"a\",\"b\"]}\n{\"id\":2,\"nested\":{\"ok\":true}}\n",
    )
    .unwrap();

    let copy = harness
        .exec("COPY INTO documents (doc) FROM @documents_stage")
        .await;
    assert_eq!(rows(&copy)[0][1], "LOADED");
    assert_eq!(rows(&copy)[0][3], "2");

    let selected = harness
        .exec("SELECT doc:id::INT AS id, TYPEOF(doc) AS kind FROM documents ORDER BY id")
        .await;
    assert_eq!(
        rows(&selected),
        vec![
            vec!["1".to_string(), "OBJECT".to_string()],
            vec!["2".to_string(), "OBJECT".to_string()],
        ]
    );

    // A transformation is enough to fill both columns.
    harness.exec("TRUNCATE TABLE documents").await;
    let copy = harness
        .exec(
            "COPY INTO documents FROM (SELECT $1, 'json' FROM @documents_stage) \
             ON_ERROR='CONTINUE'",
        )
        .await;
    assert_eq!(rows(&copy)[0][1], "LOADED");
    let counted = harness.exec("SELECT COUNT(*) AS c FROM documents").await;
    assert_eq!(rows(&counted), vec![vec!["2".to_string()]]);
}

#[tokio::test]
async fn insert_and_ctas_can_read_stages() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE joined (id NUMBER(38,0), name VARCHAR(20))")
        .await;
    harness.exec("CREATE STAGE source_stage").await;
    harness
        .exec("CREATE TABLE lookup (name VARCHAR(20), tier NUMBER(38,0))")
        .await;
    harness
        .exec("INSERT INTO lookup VALUES ('alpha', 1), ('beta', 2)")
        .await;
    let stage_dir = harness.stage_dir("source_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    write_csv(&stage_dir.join("ids.csv"), "1,alpha\n2,beta\n3,gamma\n");

    // A stage relation joins against real tables.
    harness
        .exec(
            "INSERT INTO joined SELECT $1::INT, lookup.name FROM @source_stage \
             JOIN lookup ON $2 = lookup.name",
        )
        .await;
    let select = harness
        .exec("SELECT id, name FROM joined ORDER BY id")
        .await;
    assert_eq!(
        rows(&select),
        vec![
            vec!["1".to_string(), "alpha".to_string()],
            vec!["2".to_string(), "beta".to_string()],
        ]
    );

    harness
        .exec("CREATE TABLE staged_copy AS SELECT $2 AS name, $1 AS id FROM @source_stage")
        .await;
    let ctas = harness
        .exec("SELECT id, name FROM staged_copy ORDER BY id")
        .await;
    assert_eq!(
        rows(&ctas),
        vec![
            vec!["1".to_string(), "alpha".to_string()],
            vec!["2".to_string(), "beta".to_string()],
            vec!["3".to_string(), "gamma".to_string()],
        ]
    );
}

#[tokio::test]
async fn describe_stage_reports_file_format_options() {
    let mut harness = Harness::new().await;
    harness
        .exec(
            "CREATE STAGE described FILE_FORMAT=(TYPE=CSV SKIP_HEADER=2 \
             FIELD_DELIMITER='|' FIELD_OPTIONALLY_ENCLOSED_BY='None' TRIM_SPACE=TRUE \
             NULL_IF=('NULL', 'NA') DATE_FORMAT='DD/MM/YYYY' RECORD_DELIMITER='\\r\\n')",
        )
        .await;

    let described = harness.exec("DESC STAGE described").await;
    let properties = rows(&described);
    let value_of = |name: &str| {
        properties
            .iter()
            .find(|row| row[1] == name)
            .map(|row| row[3].clone())
            .unwrap_or_default()
    };
    assert_eq!(value_of("TYPE"), "CSV");
    assert_eq!(value_of("SKIP_HEADER"), "2");
    assert_eq!(value_of("FIELD_DELIMITER"), "|");
    assert_eq!(value_of("FIELD_OPTIONALLY_ENCLOSED_BY"), "None");
    assert_eq!(value_of("TRIM_SPACE"), "TRUE");
    assert_eq!(value_of("NULL_IF"), "NULL,NA");
    assert_eq!(value_of("DATE_FORMAT"), "DD/MM/YYYY");
    assert_eq!(value_of("RECORD_DELIMITER"), "\r\n");

    // An unset property is a *blank* cell here, not SQL NULL: the docs' example
    // shows an empty `property_value`/`property_default` for `FILE_EXTENSION`
    // (`sql-reference/sql/desc-table`, stage output). `DESCRIBE TABLE` is the
    // opposite and prints NULL for a field the column does not have.
    let batch = &described.batches[0];
    assert_eq!(
        batch.column_by_name("property_value").unwrap().null_count(),
        0
    );
}

#[tokio::test]
async fn stage_relations_do_not_leak_between_statements() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE STAGE leak_stage").await;
    let stage_dir = harness.stage_dir("leak_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    write_csv(&stage_dir.join("one.csv"), "1\n");

    let first = harness.exec("SELECT $1 AS n FROM @leak_stage").await;
    assert_eq!(rows(&first), vec![vec!["1".to_string()]]);

    // A failing statement still removes the temporary stage table.
    let error = harness
        .try_exec("SELECT missing_column FROM @leak_stage")
        .await
        .unwrap_err();
    assert!(error.to_string().contains("missing_column"), "{error}");

    // The synthetic table is gone ...
    let leaked = harness.try_exec("SELECT * FROM __sfemu_stage_0").await;
    assert!(leaked.is_err(), "stage table should not survive");
    // ... and the stage still resolves for the next statement.
    let again = harness.exec("SELECT $1 AS n FROM @leak_stage").await;
    assert_eq!(rows(&again), vec![vec!["1".to_string()]]);

    // A stage inside a multi-statement request is registered per statement.
    let multi = harness
        .exec("CREATE TABLE t1 (a INT); SELECT $1 AS n FROM @leak_stage")
        .await;
    assert_eq!(rows(&multi), vec![vec!["1".to_string()]]);
}

#[tokio::test]
async fn stage_files_share_the_first_files_columns() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE STAGE multi_stage FILE_FORMAT=(TYPE=CSV SKIP_HEADER=1)")
        .await;
    let stage_dir = harness.stage_dir("multi_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    write_csv(&stage_dir.join("a.csv"), "id,name\n1,alpha\n");
    write_csv(&stage_dir.join("b.csv"), "id,name\n2,beta\n");

    let select = harness
        .exec("SELECT id, name FROM @multi_stage ORDER BY id")
        .await;
    assert_eq!(column_names(&select), vec!["ID", "NAME"]);
    assert_eq!(
        rows(&select),
        vec![
            vec!["1".to_string(), "alpha".to_string()],
            vec!["2".to_string(), "beta".to_string()],
        ]
    );
}

// --- regressions for the stage review findings ------------------------------

#[tokio::test]
async fn dollar_columns_resolve_against_the_first_stage() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE STAGE wide_stage FILE_FORMAT=(TYPE=CSV SKIP_HEADER=1)")
        .await;
    harness
        .exec("CREATE STAGE thin_stage FILE_FORMAT=(TYPE=CSV SKIP_HEADER=1)")
        .await;
    std::fs::create_dir_all(harness.stage_dir("wide_stage")).unwrap();
    std::fs::create_dir_all(harness.stage_dir("thin_stage")).unwrap();
    write_csv(
        &harness.stage_dir("wide_stage").join("w.csv"),
        "first,second\n1,2\n",
    );
    write_csv(&harness.stage_dir("thin_stage").join("t.csv"), "only\n9\n");

    // `$1` must always mean the first stage's first column, not whichever stage
    // the hash map yields first.
    for _ in 0..8 {
        let selected = harness
            .exec("SELECT $1 AS v FROM @wide_stage JOIN @thin_stage ON true")
            .await;
        assert_eq!(rows(&selected), vec![vec!["1".to_string()]]);
    }

    // An out-of-range reference is reported against the stage, not as a leftover
    // bind placeholder.
    let error = harness
        .try_exec("SELECT $3 FROM @wide_stage JOIN @thin_stage ON true")
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("column $3 does not exist in the stage"),
        "unexpected error: {error}"
    );
}

#[tokio::test]
async fn extra_staged_columns_are_rejected() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE narrow_table (a NUMBER(38,0), b VARCHAR(10))")
        .await;
    harness.exec("CREATE STAGE wide_stage_2").await;
    let stage_dir = harness.stage_dir("wide_stage_2");
    std::fs::create_dir_all(&stage_dir).unwrap();
    write_csv(&stage_dir.join("wide.csv"), "1,first,EXTRA,ALSO\n");

    // The file is rejected as a whole under the default CONTINUE ...
    let copy = harness
        .try_exec("COPY INTO narrow_table FROM @wide_stage_2")
        .await
        .unwrap();
    let copied = rows(&copy);
    assert_eq!(copied[0][1], "LOAD_FAILED");
    assert_eq!(copied[0][3], "0");
    assert!(
        copied[0][6].contains("Number of columns in file (4)")
            && copied[0][6].contains("target (2)"),
        "unexpected report: {copied:?}"
    );
    let counted = harness.exec("SELECT COUNT(*) AS c FROM narrow_table").await;
    assert_eq!(rows(&counted), vec![vec!["0".to_string()]]);

    // ... and aborts the statement when asked to.
    let error = harness
        .try_exec("COPY INTO narrow_table FROM @wide_stage_2 ON_ERROR='ABORT_STATEMENT'")
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("Number of columns in file (4)"),
        "unexpected error: {error}"
    );

    // The format option still allows a deliberate truncation.
    harness
        .exec(
            "COPY INTO narrow_table FROM @wide_stage_2 \
             FILE_FORMAT=(TYPE=CSV ERROR_ON_COLUMN_COUNT_MISMATCH=FALSE)",
        )
        .await;
    let selected = harness.exec("SELECT a, b FROM narrow_table").await;
    assert_eq!(
        rows(&selected),
        vec![vec!["1".to_string(), "first".to_string()]]
    );

    // A query load must match the target column list exactly.
    harness.exec("TRUNCATE TABLE narrow_table").await;
    let error = harness
        .try_exec("COPY INTO narrow_table (a) FROM (SELECT $1, $2 FROM @wide_stage_2)")
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("lists 1 column(s) but the query produced 2"),
        "unexpected error: {error}"
    );
}

#[tokio::test]
async fn unsupported_copy_options_are_rejected() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE validated (a NUMBER(38,0))")
        .await;
    harness.exec("CREATE STAGE validated_stage").await;
    let stage_dir = harness.stage_dir("validated_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    write_csv(&stage_dir.join("v.csv"), "1\n");

    let error = harness
        .try_exec("COPY INTO validated FROM @validated_stage VALIDATION_MODE='RETURN_ERRORS'")
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("VALIDATION_MODE"),
        "unexpected error: {error}"
    );
    let counted = harness.exec("SELECT COUNT(*) AS c FROM validated").await;
    assert_eq!(rows(&counted), vec![vec!["0".to_string()]]);

    let error = harness
        .try_exec("COPY INTO validated FROM @validated_stage PURGE=TRUE")
        .await
        .unwrap_err();
    assert!(error.to_string().contains("PURGE"), "unexpected: {error}");

    let error = harness
        .try_exec("COPY INTO @validated_stage/out FROM validated INCLUDE_QUERY_ID=TRUE")
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("INCLUDE_QUERY_ID"),
        "unexpected: {error}"
    );

    // `SIZE_LIMIT` is supported and stops loading once the limit is read.
    write_csv(&stage_dir.join("second.csv"), "2\n");
    harness
        .exec("COPY INTO validated FROM @validated_stage SIZE_LIMIT=1")
        .await;
    let counted = harness.exec("SELECT COUNT(*) AS c FROM validated").await;
    assert_eq!(rows(&counted), vec![vec!["1".to_string()]]);
}

#[tokio::test]
async fn string_literals_survive_the_format_prepass() {
    let mut harness = Harness::new().await;
    let selected = harness
        .exec("SELECT 'FILE_FORMAT = (A=1 B=2)' AS note")
        .await;
    assert_eq!(
        rows(&selected),
        vec![vec!["FILE_FORMAT = (A=1 B=2)".to_string()]]
    );
}

#[tokio::test]
async fn unrelated_files_are_not_loaded() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE suffix_table (a VARCHAR(20))")
        .await;
    harness.exec("CREATE STAGE suffix_stage").await;
    let stage_dir = harness.stage_dir("suffix_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    write_csv(&stage_dir.join("data.csv"), "ok\n");
    write_csv(&stage_dir.join("mycsv"), "not-a-csv-file\n");

    let copy = harness
        .exec("COPY INTO suffix_table FROM @suffix_stage")
        .await;
    let copied = rows(&copy);
    assert_eq!(copied.len(), 1, "{copied:?}");
    assert_eq!(copied[0][0], "SUFFIX_STAGE/data.csv");
    let selected = harness.exec("SELECT a FROM suffix_table").await;
    assert_eq!(rows(&selected), vec![vec!["ok".to_string()]]);
}

#[tokio::test]
async fn quoted_empty_fields_stay_empty_strings() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE quoted_table (a VARCHAR(10))")
        .await;
    harness.exec("CREATE STAGE quoted_stage").await;
    let stage_dir = harness.stage_dir("quoted_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    write_csv(&stage_dir.join("q.csv"), "\"\"\n");

    harness
        .exec("COPY INTO quoted_table FROM @quoted_stage")
        .await;
    let selected = harness
        .exec("SELECT a, a IS NULL AS is_null FROM quoted_table")
        .await;
    assert_eq!(
        rows(&selected),
        vec![vec![String::new(), "false".to_string()]]
    );
}

#[tokio::test]
async fn blank_lines_are_skipped_but_empty_records_are_kept() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE blank_table (a VARCHAR(10), b VARCHAR(10))")
        .await;
    harness.exec("CREATE STAGE blank_stage").await;
    let stage_dir = harness.stage_dir("blank_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    write_csv(&stage_dir.join("b.csv"), "x,y\n\n,\nz,w\n");

    harness
        .exec(
            "COPY INTO blank_table FROM @blank_stage \
             FILE_FORMAT=(TYPE=CSV SKIP_BLANK_LINES=TRUE)",
        )
        .await;
    let mut selected = rows(&harness.exec("SELECT a, b FROM blank_table").await);
    selected.sort();
    assert_eq!(
        selected,
        vec![
            vec![String::new(), String::new()],
            vec!["x".to_string(), "y".to_string()],
            vec!["z".to_string(), "w".to_string()],
        ]
    );
}

#[tokio::test]
async fn timestamp_formats_keep_their_offsets() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE tz_formats (at TIMESTAMP_TZ(6))")
        .await;
    harness
        .exec("CREATE TABLE ntz_formats (at TIMESTAMP_NTZ(6))")
        .await;
    harness.exec("CREATE STAGE tz_stage").await;
    harness.exec("CREATE STAGE ntz_stage").await;
    std::fs::create_dir_all(harness.stage_dir("tz_stage")).unwrap();
    std::fs::create_dir_all(harness.stage_dir("ntz_stage")).unwrap();
    write_csv(
        &harness.stage_dir("tz_stage").join("tz.csv"),
        "2024-01-01 10:00:00 -0800\n2024-01-01 10:00:00 +0200\n",
    );
    write_csv(
        &harness.stage_dir("ntz_stage").join("ntz.csv"),
        "2024-01-01 10:00:00 -0800\n",
    );

    harness.exec("ALTER SESSION SET TIMEZONE = 'UTC'").await;
    let copy = harness
        .exec(
            "COPY INTO tz_formats FROM @tz_stage \
             FILE_FORMAT=(TYPE=CSV TIMESTAMP_FORMAT='YYYY-MM-DD HH24:MI:SS TZHTZM')",
        )
        .await;
    assert_eq!(rows(&copy)[0][3], "2");

    let selected = harness
        .exec("SELECT TO_CHAR(at) AS rendered, TIMEZONE_HOUR(at) AS h FROM tz_formats ORDER BY h")
        .await;
    assert_eq!(
        rows(&selected),
        vec![
            vec![
                "2024-01-01 10:00:00.000 -0800".to_string(),
                "-8".to_string()
            ],
            vec!["2024-01-01 10:00:00.000 +0200".to_string(), "2".to_string()],
        ]
    );
    // The stored instants honour each value's own offset: 10:00-0800 is 18:00Z
    // and 10:00+0200 is 08:00Z.
    let instants = harness
        .exec(
            "SELECT DATE_PART('epoch', at) AS s FROM tz_formats              ORDER BY DATE_PART('epoch', at)",
        )
        .await;
    assert_eq!(
        rows(&instants),
        vec![
            vec!["1704096000".to_string()],
            vec!["1704132000".to_string()]
        ]
    );

    // TIMESTAMP_NTZ keeps the wall clock as written.
    harness
        .exec(
            "COPY INTO ntz_formats FROM @ntz_stage \
             FILE_FORMAT=(TYPE=CSV TIMESTAMP_FORMAT='YYYY-MM-DD HH24:MI:SS TZHTZM')",
        )
        .await;
    let selected = harness
        .exec("SELECT CAST(at AS VARCHAR) AS rendered FROM ntz_formats")
        .await;
    let rendered = rows(&selected);
    assert!(
        rendered[0][0].starts_with("2024-01-01T10:00:00"),
        "unexpected rendering: {rendered:?}"
    );
}

#[tokio::test]
async fn empty_stages_read_as_empty_relations() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE empty_target (a VARCHAR(10))")
        .await;
    harness.exec("CREATE STAGE empty_stage").await;
    std::fs::create_dir_all(harness.stage_dir("empty_stage")).unwrap();

    let counted = harness.exec("SELECT COUNT(*) AS c FROM @empty_stage").await;
    assert_eq!(rows(&counted), vec![vec!["0".to_string()]]);

    let copy = harness
        .exec("COPY INTO empty_target FROM @empty_stage")
        .await;
    assert_eq!(rows(&copy).len(), 0);

    // A path that does not exist is still an error.
    let error = harness.try_exec("SELECT * FROM @empty_stage/nope").await;
    assert!(error.is_err(), "missing stage path should fail");
}

#[tokio::test]
async fn stage_queries_ignore_colliding_table_names() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE \"__sfemu_stage_0\" (a INT)")
        .await;
    harness
        .exec("INSERT INTO \"__sfemu_stage_0\" VALUES (42)")
        .await;
    harness.exec("CREATE STAGE collision_stage").await;
    let stage_dir = harness.stage_dir("collision_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    write_csv(&stage_dir.join("c.csv"), "7\n");

    let staged = harness.exec("SELECT $1 AS n FROM @collision_stage").await;
    assert_eq!(rows(&staged), vec![vec!["7".to_string()]]);
    let table = harness.exec("SELECT a FROM \"__sfemu_stage_0\"").await;
    assert_eq!(rows(&table), vec![vec!["42".to_string()]]);
}

#[tokio::test]
async fn unicode_delimiters_are_supported() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE unicode_table (a VARCHAR(10), b VARCHAR(10))")
        .await;
    harness.exec("CREATE STAGE unicode_stage").await;
    let stage_dir = harness.stage_dir("unicode_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    write_csv(&stage_dir.join("u.csv"), "one\u{20ac}two\n");

    harness
        .exec("COPY INTO unicode_table FROM @unicode_stage FILE_FORMAT=(TYPE=CSV FIELD_DELIMITER='\u{20ac}')")
        .await;
    let selected = harness.exec("SELECT a, b FROM unicode_table").await;
    assert_eq!(
        rows(&selected),
        vec![vec!["one".to_string(), "two".to_string()]]
    );
}

#[tokio::test]
async fn unload_from_a_stage_source_is_rejected_clearly() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE STAGE src_stage").await;
    harness.exec("CREATE STAGE dst_stage").await;
    let error = harness
        .try_exec("COPY INTO @dst_stage FROM @src_stage")
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("requires a table or a query"),
        "unexpected error: {error}"
    );
}

#[tokio::test]
async fn parquet_stage_files_must_share_a_schema() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE STAGE pq_mixed FILE_FORMAT=(TYPE=PARQUET)")
        .await;
    let dir = harness.stage_dir("pq_mixed");
    std::fs::create_dir_all(&dir).unwrap();

    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1])) as ArrayRef],
    )
    .unwrap();
    write_parquet(&dir.join("one.parquet"), &schema, &batch);

    let other = Arc::new(Schema::new(vec![Field::new("b", DataType::Utf8, true)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&other),
        vec![Arc::new(StringArray::from(vec!["x"])) as ArrayRef],
    )
    .unwrap();
    write_parquet(&dir.join("two.parquet"), &other, &batch);

    let error = harness
        .try_exec("SELECT * FROM @pq_mixed")
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("different schema")
            && error.contains("one.parquet")
            && error.contains("two.parquet"),
        "unexpected error: {error}"
    );
}

#[tokio::test]
async fn escape_unenclosed_field_is_honoured() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE escapes (a VARCHAR(20), b VARCHAR(20))")
        .await;
    harness.exec("CREATE STAGE escape_stage").await;
    let dir = harness.stage_dir("escape_stage");
    std::fs::create_dir_all(&dir).unwrap();
    write_csv(&dir.join("e.csv"), "a\\,b,c\n");

    harness.exec("COPY INTO escapes FROM @escape_stage").await;
    let selected = harness.exec("SELECT a, b FROM escapes").await;
    assert_eq!(
        rows(&selected),
        vec![vec!["a,b".to_string(), "c".to_string()]]
    );

    // Disabling the escape makes the backslash literal, so the record now has
    // three columns and is rejected as a whole.
    harness.exec("TRUNCATE TABLE escapes").await;
    let copy = harness
        .exec("COPY INTO escapes FROM @escape_stage FILE_FORMAT=(TYPE=CSV ESCAPE_UNENCLOSED_FIELD='None')")
        .await;
    let copied = rows(&copy);
    assert_eq!(copied[0][1], "LOAD_FAILED");
    assert!(
        copied[0][6].contains("Number of columns in file (3)"),
        "{copied:?}"
    );
}

/// A session variable read by the `COPY INTO … FROM (SELECT …)` transform.
///
/// That statement is taken apart from the text before the engine's statement
/// loop, so it needs its own substitution; without it the variable reached
/// DataFusion as an unbound placeholder. `$1` stays a *stage column* here.
#[tokio::test]
async fn copy_into_from_query_reads_session_variables() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE var_copy_target (i INTEGER)")
        .await;
    harness
        .exec("CREATE STAGE var_copy_stage FILE_FORMAT=(TYPE=CSV SKIP_HEADER=1)")
        .await;
    let stage_dir = harness.stage_dir("var_copy_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    write_csv(&stage_dir.join("data.csv"), "i\n1\n2\n3\n");
    harness.exec("SET keep_from = 2").await;

    let copy = harness
        .exec(
            "COPY INTO var_copy_target FROM \
             (SELECT $1::INT FROM @var_copy_stage WHERE $1::INT >= $keep_from)",
        )
        .await;
    assert_eq!(column_names(&copy)[0], "file");
    assert_eq!(rows(&copy)[0][1], "LOADED");
    let loaded = harness
        .exec("SELECT i FROM var_copy_target ORDER BY i")
        .await;
    assert_eq!(
        rows(&loaded),
        vec![vec!["2".to_string()], vec!["3".to_string()]]
    );
}

/// `ALTER STAGE … SET FILE_FORMAT / COMMENT` rewrites the sidecar in place: the
/// next read uses the new format, `DESCRIBE` reports it, and the clauses the
/// emulator cannot honour are rejected by name.
#[tokio::test]
async fn alter_stage_rewrites_the_sidecar() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE STAGE alter_s FILE_FORMAT = (TYPE = CSV) COMMENT = 'before'")
        .await;

    let value_of = |result: &QueryResult, key: &str| {
        rows(result)
            .into_iter()
            .find(|row| row[1] == key)
            .map(|row| row[3].clone())
            .unwrap_or_default()
    };
    assert_eq!(
        value_of(&harness.exec("DESCRIBE STAGE alter_s").await, "TYPE"),
        "CSV"
    );

    // The sidecar is rewritten in place: the new format replaces the old one, and
    // it survives a restart because the sidecar is what the catalog reloads.
    harness
        .exec("ALTER STAGE alter_s SET FILE_FORMAT = (TYPE = JSON)")
        .await;
    let described = harness.exec("DESCRIBE STAGE alter_s").await;
    assert_eq!(value_of(&described, "TYPE"), "JSON");
    assert_eq!(
        value_of(&described, "SKIP_HEADER"),
        "0",
        "the old options are gone"
    );

    let mut restarted = harness.restart().await;
    let after_restart = restarted.exec("DESCRIBE STAGE alter_s").await;
    assert_eq!(value_of(&after_restart, "TYPE"), "JSON");
    harness = restarted;

    // COMMENT is replaced; `IF EXISTS` on a missing stage is a no-op.
    harness
        .exec("ALTER STAGE alter_s SET COMMENT = 'after'")
        .await;
    harness
        .exec("ALTER STAGE IF EXISTS nosuch_stage SET COMMENT = 'x'")
        .await;
    let error = harness
        .try_exec("ALTER STAGE nosuch_stage SET COMMENT = 'x'")
        .await
        .expect_err("missing stage")
        .to_string();
    assert!(error.contains("does not exist"), "{error}");

    // Clauses this emulator cannot honour are named, not ignored.
    for (sql, clause) in [
        ("ALTER STAGE alter_s SET TAG t = 'v'", "TAG"),
        ("ALTER STAGE alter_s SET URL = 's3://bucket/x'", "URL"),
        ("ALTER STAGE alter_s RENAME TO alter_s2", "RENAME"),
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .err()
            .unwrap_or_else(|| panic!("{sql} should be rejected"))
            .to_string();
        assert!(error.contains(clause), "{sql}: {error}");
    }
}

/// Named file formats: the object, its two listings, its errors, and the restart
/// that proves the definition is a sidecar rather than memory.
#[tokio::test]
async fn file_format_objects_are_created_shown_and_dropped() {
    let mut harness = Harness::new().await;
    harness
        .exec(
            "CREATE FILE FORMAT csv_pipes TYPE = CSV SKIP_HEADER = 1 \
             FIELD_DELIMITER = '|' COMMENT = 'pipes'",
        )
        .await;
    harness
        .exec("CREATE FILE FORMAT json_fmt TYPE = JSON STRIP_OUTER_ARRAY = TRUE")
        .await;

    let shown = harness.exec("SHOW FILE FORMATS").await;
    assert_eq!(
        column_names(&shown),
        vec![
            "created_on",
            "name",
            "database_name",
            "schema_name",
            "type",
            "owner",
            "comment",
            "owner_role_type",
        ]
    );
    let shown_rows = rows(&shown);
    assert_eq!(shown_rows.len(), 2);
    // `created_on` is a TIMESTAMP_LTZ: the session offset is part of the value.
    assert!(
        shown_rows[0][0].ends_with(" -0800") || shown_rows[0][0].ends_with(" -0700"),
        "created_on should end with the session offset: {}",
        shown_rows[0][0]
    );
    assert_eq!(shown_rows[0][1], "CSV_PIPES");
    assert_eq!(shown_rows[0][2], "EMULATOR_DB");
    assert_eq!(shown_rows[0][3], "PUBLIC");
    assert_eq!(shown_rows[0][4], "CSV");
    assert_eq!(shown_rows[0][6], "pipes");
    assert_eq!(shown_rows[1][1], "JSON_FMT");
    assert_eq!(shown_rows[1][4], "JSON");

    // LIKE filters case-insensitively; a pattern with no match is still a header.
    let filtered = harness.exec("SHOW FILE FORMATS LIKE 'csv%'").await;
    assert_eq!(rows(&filtered).len(), 1);
    let empty = harness.exec("SHOW FILE FORMATS LIKE 'nope%'").await;
    assert!(rows(&empty).is_empty());
    assert_eq!(column_names(&empty).len(), 8);

    // INFORMATION_SCHEMA.FILE_FORMATS reports the options the format is read
    // with, defaults included, not the ones the clause spelled out.
    let described = rows(
        &harness
            .exec(
                "SELECT file_format_name, file_format_type, skip_header, field_delimiter, \
                 null_if, trim_space, comment FROM information_schema.file_formats \
                 ORDER BY file_format_name",
            )
            .await,
    );
    assert_eq!(
        described,
        vec![
            vec![
                "CSV_PIPES".to_string(),
                "CSV".to_string(),
                "1".to_string(),
                "|".to_string(),
                "\\N".to_string(),
                "false".to_string(),
                "pipes".to_string(),
            ],
            vec![
                "JSON_FMT".to_string(),
                "JSON".to_string(),
                "0".to_string(),
                ",".to_string(),
                "\\N".to_string(),
                "false".to_string(),
                String::new(),
            ],
        ]
    );

    // A second CREATE without OR REPLACE is an error naming the object.
    let duplicate = harness
        .try_exec("CREATE FILE FORMAT csv_pipes TYPE = CSV")
        .await
        .expect_err("duplicate format");
    assert!(
        duplicate.to_string().contains("CSV_PIPES' already exists"),
        "{duplicate}"
    );
    // IF NOT EXISTS keeps the stored definition instead of replacing it.
    harness
        .exec("CREATE FILE FORMAT IF NOT EXISTS csv_pipes TYPE = JSON")
        .await;
    let kept = rows(
        &harness
            .exec("SELECT file_format_type FROM information_schema.file_formats WHERE file_format_name = 'CSV_PIPES'")
            .await,
    );
    assert_eq!(kept, vec![vec!["CSV".to_string()]]);

    // OR REPLACE swaps the whole definition, including a dropped COMMENT.
    harness
        .exec("CREATE OR REPLACE FILE FORMAT csv_pipes TYPE = CSV FIELD_DELIMITER = ';'")
        .await;
    let replaced = rows(
        &harness
            .exec(
                "SELECT field_delimiter, comment FROM information_schema.file_formats \
                 WHERE file_format_name = 'CSV_PIPES'",
            )
            .await,
    );
    assert_eq!(replaced, vec![vec![";".to_string(), String::new()]]);

    // A format survives a restart, because the definition is a sidecar.
    let mut harness = harness.restart().await;
    let after_restart = harness.exec("SHOW FILE FORMATS LIKE 'json%'").await;
    assert_eq!(rows(&after_restart).len(), 1);

    harness.exec("DROP FILE FORMAT json_fmt").await;
    let missing = harness
        .try_exec("DROP FILE FORMAT json_fmt")
        .await
        .expect_err("second drop");
    assert!(missing.to_string().contains("does not exist"), "{missing}");
    harness.exec("DROP FILE FORMAT IF EXISTS json_fmt").await;
    assert!(rows(&harness.exec("SHOW FILE FORMATS LIKE 'json%'").await).is_empty());

    // The sidecar directory holding the formats is not a table.
    assert!(
        rows(&harness.exec("SHOW TABLES").await).is_empty(),
        "the file-format sidecar directory must not be listed as a table"
    );
}

/// `SHOW FILE FORMATS` scopes: the documented `IN` forms, a qualified schema, and
/// the clauses the statement does not document.
#[tokio::test]
async fn show_file_formats_honours_scope_and_rejects_undocumented_clauses() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE SCHEMA other_s").await;
    harness
        .exec("CREATE FILE FORMAT public_fmt TYPE = CSV")
        .await;
    harness
        .exec("CREATE FILE FORMAT other_s.other_fmt TYPE = JSON")
        .await;

    // Without IN the scope is the session database, as the docs describe for a
    // database in use.
    let database_scope = rows(&harness.exec("SHOW FILE FORMATS").await);
    assert_eq!(
        database_scope
            .iter()
            .map(|row| (row[3].clone(), row[1].clone()))
            .collect::<Vec<_>>(),
        vec![
            ("OTHER_S".to_string(), "OTHER_FMT".to_string()),
            ("PUBLIC".to_string(), "PUBLIC_FMT".to_string()),
        ]
    );
    let public = rows(&harness.exec("SHOW FILE FORMATS IN SCHEMA public").await);
    assert_eq!(public.len(), 1);
    assert_eq!(public[0][1], "PUBLIC_FMT");
    // `IN SCHEMA db.schema` and a bare `IN <schema>` both resolve.
    let qualified = rows(
        &harness
            .exec("SHOW FILE FORMATS IN SCHEMA emulator_db.other_s")
            .await,
    );
    assert_eq!(qualified.len(), 1);
    assert_eq!(qualified[0][1], "OTHER_FMT");
    let bare = rows(&harness.exec("SHOW FILE FORMATS IN other_s").await);
    assert_eq!(bare.len(), 1);
    // ACCOUNT spans databases: the emulator has one, so the rows are the same.
    let account = rows(&harness.exec("SHOW FILE FORMATS IN ACCOUNT").await);
    assert_eq!(account.len(), 2);
    // A scope that does not exist is an error, not an empty list.
    let unknown = harness
        .try_exec("SHOW FILE FORMATS IN SCHEMA no_such_schema")
        .await
        .expect_err("unknown schema");
    assert!(unknown.to_string().contains("does not exist"), "{unknown}");
    // A clause the statement does not document is named, never ignored.
    let starts_with = harness
        .try_exec("SHOW FILE FORMATS STARTS WITH 'a'")
        .await
        .expect_err("undocumented clause");
    assert!(
        starts_with.to_string().contains("STARTS WITH"),
        "{starts_with}"
    );
    let terse = harness
        .try_exec("SHOW TERSE FILE FORMATS")
        .await
        .expect_err("TERSE");
    assert!(terse.to_string().contains("TERSE"), "{terse}");
}

/// A `COPY INTO` reads a stage with a named format, in both spellings, and
/// reports a format whose `TYPE` cannot read the files.
#[tokio::test]
async fn named_file_format_resolves_in_copy_into() {
    let mut harness = Harness::new().await;
    // JSON rows land in a VARIANT column: CSV-style positional columns would cast
    // the whole record as text.
    harness.exec("CREATE TABLE employees (v VARIANT)").await;
    harness.exec("CREATE STAGE json_stage").await;
    let stage_dir = harness.stage_dir("json_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    std::fs::write(
        stage_dir.join("records.json"),
        "{\"name\":\"alpha\",\"n\":1}\n{\"name\":\"beta\",\"n\":2}\n",
    )
    .unwrap();

    // `FORMAT_NAME = …` inside the inline clause.
    harness
        .exec(
            "CREATE FILE FORMAT json_named TYPE = JSON FIELD_DELIMITER = ',' \
             TRIM_SPACE = TRUE",
        )
        .await;
    let copy = harness
        .exec("COPY INTO employees FROM @json_stage FILE_FORMAT = (FORMAT_NAME = 'json_named')")
        .await;
    assert_eq!(rows(&copy).len(), 1);
    assert_eq!(rows(&copy)[0][1], "LOADED");
    let loaded = rows(
        &harness
            .exec("SELECT v:name::VARCHAR, v:n::INT FROM employees ORDER BY 2")
            .await,
    );
    assert_eq!(
        loaded,
        vec![
            vec!["alpha".to_string(), "1".to_string()],
            vec!["beta".to_string(), "2".to_string()],
        ]
    );

    // The `FILE_FORMAT => 'name'` spelling Snowflake also accepts.
    harness.exec("TRUNCATE TABLE employees").await;
    let arrow = harness
        .exec("COPY INTO employees FROM @json_stage FILE_FORMAT => 'json_named'")
        .await;
    assert_eq!(rows(&arrow)[0][1], "LOADED");

    // An inline option overrides the named format's value.
    harness
        .exec("CREATE OR REPLACE FILE FORMAT json_spaced TYPE = JSON FILE_EXTENSION = 'json'")
        .await;
    let overridden = harness
        .exec(
            "COPY INTO employees FROM @json_stage \
             FILE_FORMAT = (FORMAT_NAME = 'json_spaced' FILE_EXTENSION = 'ndjson')",
        )
        .await;
    // The override changes the extension the files are matched by, so no file
    // matches and the load is the documented empty one.
    assert!(rows(&overridden).is_empty());

    // An unknown name is an error naming the object, not a silent default.
    let unknown = harness
        .try_exec("COPY INTO employees FROM @json_stage FILE_FORMAT => 'no_such_fmt'")
        .await
        .expect_err("unknown format");
    assert!(
        unknown.to_string().contains("NO_SUCH_FMT")
            && unknown.to_string().contains("does not exist"),
        "{unknown}"
    );

    // A PARQUET format pointed at CSV files is an error, not a zero-row load.
    harness
        .exec("CREATE TABLE pairs (a VARCHAR(20), b VARCHAR(20))")
        .await;
    harness.exec("CREATE STAGE pairs_stage").await;
    let pairs_dir = harness.stage_dir("pairs_stage");
    std::fs::create_dir_all(&pairs_dir).unwrap();
    write_csv(&pairs_dir.join("one.csv"), "x,y\n");
    harness
        .exec("CREATE FILE FORMAT parquet_named TYPE = PARQUET")
        .await;
    let wrong_type = harness
        .try_exec("COPY INTO pairs FROM @pairs_stage FILE_FORMAT = (FORMAT_NAME = 'parquet_named')")
        .await
        .expect_err("wrong type");
    assert!(
        wrong_type.to_string().contains("PAIRS_STAGE")
            && wrong_type.to_string().contains("no PARQUET files"),
        "{wrong_type}"
    );
    // Naming the file explicitly is the same mismatch, one file at a time.
    let named_file = harness
        .try_exec(
            "COPY INTO pairs FROM @pairs_stage FILES=('one.csv') \
             FILE_FORMAT = (FORMAT_NAME = 'parquet_named')",
        )
        .await
        .expect_err("wrong type for a named file");
    assert!(
        named_file.to_string().contains("is not a PARQUET file"),
        "{named_file}"
    );
    // With the type pinned inline the named format is only a base, so the same
    // files load.
    let inline = harness
        .exec(
            "COPY INTO pairs FROM @pairs_stage \
             FILE_FORMAT = (FORMAT_NAME = 'parquet_named' TYPE = CSV)",
        )
        .await;
    assert_eq!(rows(&inline)[0][1], "LOADED");
}

/// A stage reference reads a stage with a named format, and a `CREATE STAGE`
/// stated with `FORMAT_NAME` stores the resolved options.
#[tokio::test]
async fn named_file_format_resolves_in_stage_relations() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE FILE FORMAT json_named TYPE = JSON")
        .await;
    harness.exec("CREATE STAGE records_stage").await;
    let stage_dir = harness.stage_dir("records_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    std::fs::write(
        stage_dir.join("records.json"),
        "{\"name\":\"alpha\"}\n{\"name\":\"beta\"}\n",
    )
    .unwrap();

    let named = harness
        .exec("SELECT $1:name::VARCHAR AS name FROM @records_stage (FILE_FORMAT => 'json_named') ORDER BY name")
        .await;
    assert_eq!(
        rows(&named),
        vec![vec!["alpha".to_string()], vec!["beta".to_string()]]
    );
    // `FORMAT_NAME` is the documented alias of the argument.
    let alias = harness
        .exec("SELECT COUNT(*) AS c FROM @records_stage (FORMAT_NAME => 'json_named')")
        .await;
    assert_eq!(rows(&alias), vec![vec!["2".to_string()]]);

    // A stage created with `FORMAT_NAME` carries the format's options.
    harness
        .exec("CREATE FILE FORMAT csv_named TYPE = CSV SKIP_HEADER = 1 FIELD_DELIMITER = ';'")
        .await;
    harness
        .exec("CREATE STAGE copied_stage FILE_FORMAT = (FORMAT_NAME = 'csv_named')")
        .await;
    let described = rows(&harness.exec("DESCRIBE STAGE copied_stage").await);
    let needle = "STAGE_FILE_FORMAT";
    let rendered = described
        .iter()
        .map(|row| row.join(" "))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(rendered.contains(needle), "{rendered}");
    assert!(rendered.contains(';'), "{rendered}");
}

/// With nothing stating a `TYPE`, the staged files' extensions decide, and a
/// location that mixes formats is an error instead of a silent pick.
#[tokio::test]
async fn file_type_is_inferred_from_extensions_when_nothing_states_one() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE inferred (name VARCHAR(20))")
        .await;
    harness.exec("CREATE STAGE inferred_stage").await;
    let stage_dir = harness.stage_dir("inferred_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    std::fs::write(stage_dir.join("records.json"), "{\"name\":\"alpha\"}\n").unwrap();

    // Neither the stage nor the clause states a type: the `.json` extension does.
    let copy = harness
        .exec("COPY INTO inferred FROM @inferred_stage")
        .await;
    assert_eq!(rows(&copy)[0][1], "LOADED");
    let loaded = rows(&harness.exec("SELECT $1:name::VARCHAR FROM inferred").await);
    assert_eq!(loaded, vec![vec!["alpha".to_string()]]);

    // A stage that stated CSV keeps pinning CSV, so the JSON file is not read.
    harness
        .exec("CREATE STAGE pinned_stage FILE_FORMAT = (TYPE = CSV)")
        .await;
    let pinned_dir = harness.stage_dir("pinned_stage");
    std::fs::create_dir_all(&pinned_dir).unwrap();
    std::fs::write(pinned_dir.join("records.json"), "{\"name\":\"alpha\"}\n").unwrap();
    assert!(rows(&harness.exec("COPY INTO inferred FROM @pinned_stage").await).is_empty());

    // Two formats in one location cannot be one relation.
    harness.exec("CREATE STAGE mixed_stage").await;
    let mixed_dir = harness.stage_dir("mixed_stage");
    std::fs::create_dir_all(&mixed_dir).unwrap();
    write_csv(&mixed_dir.join("a.csv"), "x\n");
    std::fs::write(mixed_dir.join("b.json"), "{\"name\":\"beta\"}\n").unwrap();
    let mixed = harness
        .try_exec("COPY INTO inferred FROM @mixed_stage")
        .await
        .expect_err("mixed formats");
    assert!(
        mixed.to_string().contains("mixes file formats")
            && mixed.to_string().contains("CSV")
            && mixed.to_string().contains("JSON"),
        "{mixed}"
    );
    // An explicit TYPE resolves the ambiguity.
    let pinned = harness
        .exec("COPY INTO inferred FROM @mixed_stage FILE_FORMAT = (TYPE = CSV)")
        .await;
    assert_eq!(rows(&pinned).len(), 1);
}

/// The file-format statements this module reads from text: what a request may
/// look like, and what each unsupported form answers.
#[tokio::test]
async fn file_format_statements_are_read_from_text() {
    let mut harness = Harness::new().await;
    // A trailing semicolon is a statement terminator, not an option.
    harness
        .exec("CREATE FILE FORMAT semi_fmt TYPE = CSV SKIP_HEADER = 1;")
        .await;
    assert_eq!(
        rows(&harness.exec("SHOW FILE FORMATS LIKE 'semi%'").await).len(),
        1
    );

    // A batch that mixes it with anything else is rejected by name: the text
    // scanner parses the whole request, as the function family does.
    let batch = harness
        .try_exec("CREATE FILE FORMAT batch_fmt TYPE = CSV; SELECT 1")
        .await
        .expect_err("batch");
    assert!(
        batch.to_string().contains("must be the only statement"),
        "{batch}"
    );

    // Statements the module does not implement are named, not leaked from the
    // parser; `APPLICATION` is a documented SHOW scope the emulator has no model
    // for, so it must not be read as a schema name.
    for (sql, needle) in [
        ("DESCRIBE FILE FORMAT semi_fmt", "DESCRIBE FILE FORMAT"),
        ("DESC FILE FORMAT semi_fmt", "DESCRIBE FILE FORMAT"),
        (
            "ALTER FILE FORMAT semi_fmt SET COMMENT = 'x'",
            "ALTER FILE FORMAT",
        ),
        ("SHOW FILE FORMATS IN APPLICATION app1", "IN APPLICATION"),
        ("CREATE FILE FORMAT avro_fmt TYPE = AVRO", "TYPE=AVRO"),
        // A value no reporting surface can hold is rejected where it is read.
        (
            "CREATE FILE FORMAT huge_fmt TYPE = CSV SKIP_HEADER = 18446744073709551615",
            "invalid SKIP_HEADER value",
        ),
    ] {
        let error = harness.try_exec(sql).await.expect_err(sql).to_string();
        assert!(error.contains(needle), "{sql}: {error}");
    }

    // A second argument on a stage reference is applied, not dropped: the type
    // and the header skip both come from the same clause here.
    harness.exec("CREATE STAGE two_option_stage").await;
    let stage_dir = harness.stage_dir("two_option_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    write_csv(&stage_dir.join("d.csv"), "h1,h2\nv1,v2\n");
    let selected = harness
        .exec(
            "SELECT $2::VARCHAR AS b FROM @two_option_stage \
             (FILE_FORMAT => (TYPE=CSV), SKIP_HEADER => 1)",
        )
        .await;
    assert_eq!(rows(&selected), vec![vec!["v2".to_string()]]);
    // An argument that is not a file format option names itself.
    let pattern = harness
        .try_exec("SELECT $1 FROM @two_option_stage (PATTERN => 'x')")
        .await
        .expect_err("PATTERN is not a stage option");
    assert!(pattern.to_string().contains("PATTERN"), "{pattern}");
}

/// A stage is reported under the spelling it was created with, in every surface
/// that names it.
///
/// Measured on a live account: `CREATE STAGE …."StgMixed"` answers `Stage area
/// StgMixed successfully created.`, a second one answers `Object
/// 'SNOWFLAKE_LEARNING_DB.SFEMU_CASE_PROBE."StgMixed"' already exists.`, `CREATE
/// STAGE IF NOT EXISTS` answers `StgMixed already exists, statement succeeded.`,
/// `DROP STAGE …."StgMixed"` answers `StgMixed successfully dropped.`, and
/// `SHOW STAGES` plus `INFORMATION_SCHEMA.STAGES` list `StgMixed` — every surface
/// that names a stage reports the spelling it was created with.
#[tokio::test]
async fn a_quoted_stage_reports_its_created_spelling() {
    let mut harness = Harness::new().await;
    assert_eq!(
        rows(&harness.exec("CREATE STAGE \"StgMixed\"").await),
        vec![vec![
            "Stage area StgMixed successfully created.".to_string()
        ]]
    );
    let duplicate = harness
        .try_exec("CREATE STAGE \"StgMixed\"")
        .await
        .expect_err("a second stage of the same name");
    assert_eq!(
        duplicate.to_string(),
        "Object '\"StgMixed\"' already exists.",
        "the name is echoed as the statement wrote it, quotes included"
    );
    assert_eq!(
        harness
            .try_exec("CREATE STAGE emulator_db.public.\"StgMixed\"")
            .await
            .expect_err("the same stage, written qualified")
            .to_string(),
        "Object 'EMULATOR_DB.PUBLIC.\"StgMixed\"' already exists."
    );
    assert_eq!(
        rows(
            &harness
                .exec("CREATE STAGE IF NOT EXISTS \"StgMixed\"")
                .await
        ),
        vec![vec![
            "StgMixed already exists, statement succeeded.".to_string()
        ]]
    );

    let shown = harness.exec("SHOW STAGES").await;
    let names = rows(&shown)
        .into_iter()
        .map(|row| row[1].clone())
        .collect::<Vec<_>>();
    assert_eq!(names, vec!["StgMixed".to_string()], "SHOW STAGES");
    assert_eq!(
        rows(
            &harness
                .exec("SELECT stage_name FROM information_schema.stages")
                .await
        ),
        vec![vec!["StgMixed".to_string()]],
        "INFORMATION_SCHEMA.STAGES"
    );

    assert_eq!(
        rows(&harness.exec("DROP STAGE \"StgMixed\"").await),
        vec![vec!["StgMixed successfully dropped.".to_string()]]
    );
}

/// Two `CREATE STAGE` answers measured on a live account: the option pair is
/// rejected before anything else, and an invalid option is reported ahead of a
/// duplicate name.
#[tokio::test]
async fn stage_create_validates_its_options_first() {
    let mut harness = Harness::new().await;
    let error = harness
        .try_exec("CREATE OR REPLACE STAGE IF NOT EXISTS both FILE_FORMAT=(TYPE=CSV)")
        .await
        .expect_err("the two options cannot be combined");
    assert_eq!(
        error.to_string(),
        "options IF NOT EXISTS and OR REPLACE are incompatible."
    );
    assert_eq!((error.code(), error.sql_state()), ("001004", "0A000"));

    harness.exec("CREATE STAGE held").await;
    let error = harness
        .try_exec("CREATE STAGE held FILE_FORMAT = (BOGUS = 1)")
        .await
        .expect_err("the option is not one Snowflake knows");
    assert!(
        !error.to_string().contains("already exists"),
        "the invalid option is answered before the duplicate: {error}"
    );
}

/// `SHOW STAGES` labels the stage the way a live account does — `INTERNAL` for a
/// named internal stage, `EXTERNAL` for one with a `URL` — and renders
/// `created_on` in the session timezone with its offset, like every other `SHOW`
/// timestamp.
#[tokio::test]
async fn show_stages_labels_the_stage_the_way_a_live_account_does() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE STAGE internal_stage").await;
    harness
        .exec("CREATE STAGE external_stage URL='file:///tmp/staged'")
        .await;
    let result = harness.exec("SHOW STAGES").await;
    let cells = rows(&result);
    let internal = cells
        .iter()
        .find(|row| row[1] == "INTERNAL_STAGE")
        .expect("INTERNAL_STAGE");
    assert_eq!(internal[10], "INTERNAL");
    assert_eq!(internal[4], "", "an internal stage has no URL");
    let external = cells
        .iter()
        .find(|row| row[1] == "EXTERNAL_STAGE")
        .expect("EXTERNAL_STAGE");
    assert_eq!(external[10], "EXTERNAL");
    assert_eq!(external[4], "file:///tmp/staged");
    // Measured on a live account: `region`, `cloud`, `notification_channel`,
    // `storage_integration` and `endpoint` are NULL.
    assert_eq!(result.batches.len(), 1);
    for row in 0..result.batches[0].num_rows() {
        for index in [9, 11, 12, 13, 14] {
            assert!(
                result.batches[0].column(index).is_null(row),
                "column {index} must be NULL"
            );
        }
    }
    let created_on = &cells[0][0];
    assert!(
        created_on.len() > 5 && (created_on.ends_with(" -0800") || created_on.ends_with(" -0700")),
        "created_on should end with the session offset: {created_on}"
    );
}

#[tokio::test]
async fn copy_into_location_unloads_typed_variant_without_the_tag() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE STAGE out_stage").await;
    harness
        .exec(
            "COPY INTO @out_stage/json \
             FROM (SELECT TO_VARIANT(TO_DATE('2024-10-10')) AS v) \
             FILE_FORMAT=(TYPE=JSON) HEADER=FALSE SINGLE=TRUE",
        )
        .await;
    harness
        .exec(
            "COPY INTO @out_stage/csv \
             FROM (SELECT TO_VARIANT(TO_DATE('2024-10-10')) AS v) \
             FILE_FORMAT=(TYPE=CSV) HEADER=FALSE SINGLE=TRUE",
        )
        .await;
    harness
        .exec(
            "COPY INTO @out_stage/pq \
             FROM (SELECT TO_VARIANT(TO_DATE('2024-10-10')) AS v) \
             FILE_FORMAT=(TYPE=PARQUET) SINGLE=TRUE",
        )
        .await;

    let json_file = harness
        .stage_dir("out_stage")
        .join("json")
        .join("data_0_0_0.json.gz");
    let json_contents = {
        use std::io::Read as _;
        let mut decoder =
            flate2::read::MultiGzDecoder::new(std::fs::File::open(&json_file).unwrap());
        let mut text = String::new();
        decoder.read_to_string(&mut text).unwrap();
        text
    };
    assert_eq!(json_contents.trim(), "\"2024-10-10\"");

    let csv_file = harness
        .stage_dir("out_stage")
        .join("csv")
        .join("data_0_0_0.csv.gz");
    let csv_contents = {
        use std::io::Read as _;
        let mut decoder =
            flate2::read::MultiGzDecoder::new(std::fs::File::open(&csv_file).unwrap());
        let mut text = String::new();
        decoder.read_to_string(&mut text).unwrap();
        text
    };
    assert!(csv_contents.contains("2024-10-10"), "{csv_contents:?}");
    assert!(!csv_contents.contains("sf-variant:"), "{csv_contents:?}");

    let loaded = harness
        .exec("SELECT * FROM @out_stage/pq (FILE_FORMAT => (TYPE=PARQUET))")
        .await;
    let values = rows(&loaded);
    assert_eq!(values.len(), 1);
    assert_eq!(values[0][0], "\"2024-10-10\"");
}

/// Live generates identity values for a column an explicit COPY INTO column
/// list omits, both for a query source and for a file projected straight onto
/// the listed columns; an empty stage consumes none.
#[tokio::test]
async fn copy_into_fills_an_omitted_identity_column() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE assigned (id NUMBER AUTOINCREMENT ORDER, name VARCHAR)")
        .await;
    harness
        .exec("CREATE STAGE people_stage FILE_FORMAT=(TYPE=JSON)")
        .await;
    let stage_dir = harness.stage_dir("people_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    std::fs::write(
        stage_dir.join("people.json"),
        "{\"name\":\"a\"}\n{\"name\":\"b\"}\n",
    )
    .unwrap();
    harness
        .exec("CREATE STAGE csv_stage FILE_FORMAT=(TYPE=CSV)")
        .await;
    let csv_dir = harness.stage_dir("csv_stage");
    std::fs::create_dir_all(&csv_dir).unwrap();
    std::fs::write(csv_dir.join("people.csv"), "d\ne\n").unwrap();
    harness
        .exec("CREATE STAGE empty_people_stage FILE_FORMAT=(TYPE=JSON)")
        .await;

    harness
        .exec(
            "COPY INTO assigned (name) \
             FROM (SELECT $1:name AS name FROM @people_stage/people.json)",
        )
        .await;
    harness
        .exec("COPY INTO assigned (name) FROM @csv_stage FILES=('people.csv')")
        .await;
    let report = harness
        .exec("COPY INTO assigned (name) FROM @empty_people_stage")
        .await;
    assert_eq!(rows(&report).len(), 0);

    // The plain INSERT continues the same sequence; the empty stage consumed
    // nothing.
    harness
        .exec("INSERT INTO assigned (name) VALUES ('c')")
        .await;
    let loaded = harness
        .exec("SELECT id, name FROM assigned ORDER BY name")
        .await;
    assert_eq!(
        rows(&loaded),
        vec![
            vec!["1".to_string(), "a".to_string()],
            vec!["2".to_string(), "b".to_string()],
            vec!["5".to_string(), "c".to_string()],
            vec!["3".to_string(), "d".to_string()],
            vec!["4".to_string(), "e".to_string()],
        ]
    );
}

/// Live evaluates an omitted `DEFAULT seq.NEXTVAL` column once per loaded row,
/// from both a query source and a file projected onto the listed columns.
#[tokio::test]
async fn copy_into_fills_an_omitted_sequence_default() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE SEQUENCE assigned_seq ORDER").await;
    harness
        .exec("CREATE TABLE seq_assigned (id NUMBER DEFAULT assigned_seq.NEXTVAL, name VARCHAR)")
        .await;
    harness
        .exec("CREATE STAGE seq_stage FILE_FORMAT=(TYPE=JSON)")
        .await;
    let stage_dir = harness.stage_dir("seq_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    std::fs::write(
        stage_dir.join("seq.json"),
        "{\"name\":\"a\"}\n{\"name\":\"b\"}\n",
    )
    .unwrap();
    harness
        .exec("CREATE STAGE seq_csv_stage FILE_FORMAT=(TYPE=CSV)")
        .await;
    let csv_dir = harness.stage_dir("seq_csv_stage");
    std::fs::create_dir_all(&csv_dir).unwrap();
    std::fs::write(csv_dir.join("seq.csv"), "c\nd\n").unwrap();

    harness
        .exec(
            "COPY INTO seq_assigned (name) \
             FROM (SELECT $1:name AS name FROM @seq_stage/seq.json)",
        )
        .await;
    harness
        .exec("COPY INTO seq_assigned (name) FROM @seq_csv_stage FILES=('seq.csv')")
        .await;
    let loaded = harness
        .exec("SELECT id, name FROM seq_assigned ORDER BY name")
        .await;
    assert_eq!(
        rows(&loaded),
        vec![
            vec!["1".to_string(), "a".to_string()],
            vec!["2".to_string(), "b".to_string()],
            vec!["3".to_string(), "c".to_string()],
            vec!["4".to_string(), "d".to_string()],
        ]
    );
    let next = harness
        .exec("SELECT assigned_seq.NEXTVAL FROM (SELECT 1)")
        .await;
    assert_eq!(rows(&next), vec![vec!["5".to_string()]]);
}

/// `ON_ERROR='CONTINUE'` rejects a row without consuming an identity or sequence
/// value, for both a staged file and a transform query; the rejected row's id
/// is never handed out and the next statement advances normally.
#[tokio::test]
async fn copy_into_continue_rejects_rows_without_consuming_the_id() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE file_ids (id NUMBER AUTOINCREMENT ORDER, n NUMBER)")
        .await;
    harness
        .exec("CREATE STAGE ids_stage FILE_FORMAT=(TYPE=CSV)")
        .await;
    let stage_dir = harness.stage_dir("ids_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    write_csv(&stage_dir.join("ids.csv"), "1\nbad\n3\n");

    let report = harness
        .exec("COPY INTO file_ids (n) FROM @ids_stage ON_ERROR='CONTINUE'")
        .await;
    let file_row = rows(&report)[0].clone();
    assert_eq!(file_row[1], "PARTIALLY_LOADED");
    assert_eq!(file_row[2], "3");
    assert_eq!(file_row[3], "2");
    assert_eq!(
        rows(&harness.exec("SELECT id, n FROM file_ids ORDER BY n").await),
        [["1", "1"], ["2", "3"]]
    );
    harness.exec("INSERT INTO file_ids (n) VALUES (4)").await;
    assert_eq!(
        rows(&harness.exec("SELECT id FROM file_ids WHERE n = 4").await),
        [["3"]]
    );

    for (label, sql) in [
        (
            "plain",
            "COPY INTO query_ids (n) FROM (SELECT $1 FROM @ids_stage) ON_ERROR='CONTINUE'",
        ),
        (
            "cast",
            "COPY INTO query_ids (n) \n             FROM (SELECT $1::NUMBER FROM @ids_stage) ON_ERROR='CONTINUE'",
        ),
    ] {
        harness.exec("DROP TABLE IF EXISTS query_ids").await;
        harness
            .exec("CREATE TABLE query_ids (id NUMBER AUTOINCREMENT ORDER, n NUMBER)")
            .await;
        let report = harness.exec(sql).await;
        let row = rows(&report)[0].clone();
        assert_eq!(row[1], "PARTIALLY_LOADED", "{label}: {row:?}");
        assert_eq!(row[2], "3", "{label}: {row:?}");
        assert_eq!(row[3], "2", "{label}: {row:?}");
        assert!(
            row[6].contains("cannot convert staged value") || row[6].contains("Numeric value"),
            "{label}: {row:?}"
        );
        assert_eq!(
            rows(&harness.exec("SELECT id, n FROM query_ids ORDER BY n").await),
            [["1", "1"], ["2", "3"]],
            "{label}"
        );
    }

    harness.exec("CREATE SEQUENCE ids_seq ORDER").await;
    harness
        .exec("CREATE TABLE seq_ids (id NUMBER DEFAULT ids_seq.NEXTVAL, n NUMBER)")
        .await;
    harness
        .exec("COPY INTO seq_ids (n) FROM @ids_stage ON_ERROR='CONTINUE'")
        .await;
    assert_eq!(
        rows(&harness.exec("SELECT id, n FROM seq_ids ORDER BY n").await),
        [["1", "1"], ["2", "3"]]
    );
    assert_eq!(
        rows(&harness.exec("SELECT ids_seq.NEXTVAL FROM (SELECT 1)").await),
        [["3"]]
    );

    harness.exec("TRUNCATE TABLE query_ids").await;
    let report = harness
        .exec(
            "COPY INTO query_ids (n) FROM (SELECT $1 FROM @ids_stage) \
             ON_ERROR='SKIP_FILE'",
        )
        .await;
    assert_eq!(rows(&report)[0][1], "LOAD_FAILED");
    assert!(rows(&harness.exec("SELECT id, n FROM query_ids ORDER BY n").await).is_empty());
    let error = harness
        .try_exec(
            "COPY INTO query_ids (n) FROM (SELECT $1 FROM @ids_stage) \
             ON_ERROR='ABORT_STATEMENT'",
        )
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("cannot convert staged value")
            || error.to_string().contains("Numeric value"),
        "{error}"
    );
}

/// `ON_ERROR` row retry only applies to a row-local single-stage transform:
/// statement errors, row-combining queries and multi-stage transforms stay
/// statement-level failures instead of being silently loaded.
#[tokio::test]
async fn copy_into_query_continue_keeps_statement_errors() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE qerr (n NUMBER)").await;
    harness
        .exec("CREATE STAGE qerr_stage FILE_FORMAT=(TYPE=CSV)")
        .await;
    let stage_dir = harness.stage_dir("qerr_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    write_csv(&stage_dir.join("rows.csv"), "1\nbad\n3\n4\n");
    harness
        .exec("CREATE STAGE empty_qerr FILE_FORMAT=(TYPE=CSV)")
        .await;

    // A statement-level planning error cannot be rejected row by row.
    let error = harness
        .try_exec("COPY INTO qerr FROM (SELECT missing FROM @empty_qerr) ON_ERROR='CONTINUE'")
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("missing") || error.to_string().contains("MISSING"),
        "{error}"
    );

    // Retrying a LIMIT query one source row at a time would change its result.
    let error = harness
        .try_exec(
            "COPY INTO qerr FROM (SELECT $1::NUMBER FROM @qerr_stage \
             ORDER BY $1 LIMIT 2) ON_ERROR='CONTINUE'",
        )
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("Numeric value")
            || error.to_string().contains("cannot convert staged value"),
        "{error}"
    );

    // A joined transform is not row-local either.
    harness.exec("CREATE TABLE qerr_lookup (n NUMBER)").await;
    harness
        .exec("INSERT INTO qerr_lookup VALUES (1), (3)")
        .await;
    let error = harness
        .try_exec(
            "COPY INTO qerr FROM (SELECT $1::NUMBER FROM @qerr_stage \
             JOIN qerr_lookup ON $1::NUMBER = qerr_lookup.n) ON_ERROR='CONTINUE'",
        )
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("Numeric value")
            || error.to_string().contains("cannot convert staged value"),
        "{error}"
    );
    assert!(rows(&harness.exec("SELECT n FROM qerr").await).is_empty());
}

/// Columns excluded from a COPY INTO column list take their declared `DEFAULT`;
/// a defaulted `TIMESTAMP_TZ` keeps the offset of the default literal, while a
/// provided `TIMESTAMP_TZ` column keeps the offset the staged value had.
#[tokio::test]
async fn copy_into_fills_declared_defaults_for_omitted_columns() {
    let mut harness = Harness::new().await;
    harness.exec("ALTER SESSION SET TIMEZONE = 'UTC'").await;
    harness
        .exec(
            "CREATE TABLE filled (id NUMBER(38,0) DEFAULT 7, name VARCHAR, \
             label VARCHAR DEFAULT 'kept', at TIMESTAMP_TZ(6), \
             fallback TIMESTAMP_TZ(6) DEFAULT '2024-01-01 00:00:00 +0100')",
        )
        .await;
    harness
        .exec("CREATE STAGE filled_stage FILE_FORMAT=(TYPE=CSV SKIP_HEADER=1)")
        .await;
    let stage_dir = harness.stage_dir("filled_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    write_csv(
        &stage_dir.join("filled.csv"),
        "name,at\nalpha,2024-02-03 04:05:06\nbeta,2024-02-04 05:06:07\n",
    );

    let copy = harness
        .exec("COPY INTO filled (name, at) FROM @filled_stage")
        .await;
    assert_eq!(rows(&copy)[0][1], "LOADED");
    assert_eq!(rows(&copy)[0][3], "2");

    let loaded = harness
        .exec(
            "SELECT id, label, at, fallback, TIMEZONE_HOUR(fallback) AS hours \
             FROM filled ORDER BY name",
        )
        .await;
    assert_eq!(
        rows(&loaded),
        vec![
            vec![
                "7".to_string(),
                "kept".to_string(),
                "2024-02-03T04:05:06Z".to_string(),
                "2023-12-31T23:00:00Z".to_string(),
                "1".to_string(),
            ],
            vec![
                "7".to_string(),
                "kept".to_string(),
                "2024-02-04T05:06:07Z".to_string(),
                "2023-12-31T23:00:00Z".to_string(),
                "1".to_string(),
            ],
        ]
    );

    // The query source fills the same defaults; the omitted column with no
    // default is still NULL.
    harness.exec("TRUNCATE TABLE filled").await;
    let copy = harness
        .exec(
            "COPY INTO filled (name) \
             FROM (SELECT $1 AS name FROM @filled_stage/filled.csv)",
        )
        .await;
    assert_eq!(rows(&copy)[0][1], "LOADED");
    let loaded = harness
        .exec(
            "SELECT id, label, at, fallback, TIMEZONE_HOUR(fallback) AS hours \
             FROM filled ORDER BY name",
        )
        .await;
    assert_eq!(
        rows(&loaded),
        vec![
            vec![
                "7".to_string(),
                "kept".to_string(),
                String::new(),
                "2023-12-31T23:00:00Z".to_string(),
                "1".to_string(),
            ],
            vec![
                "7".to_string(),
                "kept".to_string(),
                String::new(),
                "2023-12-31T23:00:00Z".to_string(),
                "1".to_string(),
            ],
        ]
    );

    // Without a column list the query's width has to match the table: only an
    // explicit column list excludes target columns.
    let error = harness
        .try_exec("COPY INTO filled FROM (SELECT $1 AS name FROM @filled_stage/filled.csv)")
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("the query produced 1 column(s) but the table has 5"),
        "{error}"
    );
}

#[tokio::test]
async fn copy_into_temp_table_from_stage_and_query() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TEMPORARY TABLE temp_target (id NUMBER(38,0), name VARCHAR(20))")
        .await;
    harness.exec("CREATE STAGE temp_copy_stage").await;
    let stage_dir = harness.stage_dir("temp_copy_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    write_csv(&stage_dir.join("data.csv"), "1,alpha\n2,beta\n");

    // COPY INTO <temp table> FROM @stage — resolves the target through
    // session.table_provider, which checks the temp store before the catalog.
    let copy = harness
        .exec("COPY INTO temp_target FROM @temp_copy_stage")
        .await;
    assert_eq!(rows(&copy)[0][1], "LOADED");
    assert_eq!(rows(&copy)[0][3], "2");

    let select = harness
        .exec("SELECT id, name FROM temp_target ORDER BY id")
        .await;
    assert_eq!(
        rows(&select),
        vec![
            vec!["1".to_string(), "alpha".to_string()],
            vec!["2".to_string(), "beta".to_string()],
        ]
    );

    // COPY INTO <temp table> FROM (SELECT ...) — same resolution path.
    harness.exec("TRUNCATE TABLE temp_target").await;
    let copy2 = harness
        .exec("COPY INTO temp_target FROM (SELECT $1::INT, $2 FROM @temp_copy_stage)")
        .await;
    assert_eq!(rows(&copy2)[0][1], "LOADED");

    let select2 = harness
        .exec("SELECT id, name FROM temp_target ORDER BY id")
        .await;
    assert_eq!(
        rows(&select2),
        vec![
            vec!["1".to_string(), "alpha".to_string()],
            vec!["2".to_string(), "beta".to_string()],
        ]
    );
}
