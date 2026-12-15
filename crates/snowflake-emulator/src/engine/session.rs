use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use datafusion::execution::context::SessionContext;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::logical_expr::{ColumnarValue, Volatility, create_udf};
use datafusion::prelude::SessionConfig;
use uuid::Uuid;

use crate::catalog::validate_path_identifier;
use crate::catalog::{
    CatalogStore, SessionCatalogList, SnowflakeTable, TEMP_ROOT, TXN_ROOT, TempStore,
    TransactionRecord, TransactionState, TxnStore, next_transaction_id,
};
use crate::config::SnowflakeConfig;
use crate::engine::dt_format::DateTimeSettings;
use crate::engine::variables::Variables;

/// `LOCK_TIMEOUT`'s documented default: 12 hours, in seconds.
pub const DEFAULT_LOCK_TIMEOUT: u64 = 43_200;

/// The `TRUE`/`FALSE` (also `1`/`0`) form Snowflake accepts for a boolean
/// session parameter, as `ALTER SESSION`'s own parser reports it (`100037`).
/// [`parse_boolean`] is the `parameter_update` form, which names the parameter
/// in the message.
fn parse_flag(value: &str) -> Result<bool, crate::error::EmulatorError> {
    let value = value.trim();
    if value.eq_ignore_ascii_case("true") || value == "1" {
        Ok(true)
    } else if value.eq_ignore_ascii_case("false") || value == "0" {
        Ok(false)
    } else {
        Err(crate::error::EmulatorError::InvalidBoolean(
            value.to_string(),
        ))
    }
}

/// Whether a format parameter must carry a date element, a time element, or both.
fn format_family(name: &str) -> (bool, bool) {
    match name {
        "DATE_OUTPUT_FORMAT" | "DATE_INPUT_FORMAT" => (true, false),
        "TIME_OUTPUT_FORMAT" | "TIME_INPUT_FORMAT" => (false, true),
        // A timestamp format describes a date *and* a time.
        _ => (true, true),
    }
}
use crate::model::types::TimestampTypeMapping;

/// Validate a date/time format parameter value.
///
/// Shared by the setter and by `parameter_update`, so `ALTER SESSION SET …,
/// DATE_OUTPUT_FORMAT = …` rejects a bad format before any earlier option is
/// applied.
fn check_date_time_format(
    name: &str,
    value: &str,
    input: bool,
) -> Result<(), crate::error::EmulatorError> {
    let trimmed = value.trim();
    if input && trimmed.eq_ignore_ascii_case("auto") {
        return Ok(());
    }
    let format = crate::engine::dt_format::Format::parse(trimmed).map_err(|error| {
        crate::error::EmulatorError::Sql(format!("Invalid {name} '{value}': {error}"))
    })?;
    // A format has to describe the value it formats: a `TIME` format without a
    // time element renders an empty column for the whole session, which is worse
    // than refusing the parameter.
    let (needs_date, needs_time) = format_family(name);
    if (needs_date && !format.has_date()) || (needs_time && !format.has_time()) {
        let what = match (needs_date, needs_time) {
            (true, true) => "a date and a time element",
            (true, false) => "a date element",
            _ => "a time element",
        };
        return Err(crate::error::EmulatorError::Sql(format!(
            "Invalid {name} '{value}': needs {what}"
        )));
    }
    Ok(())
}

/// A validated session-parameter assignment.
///
/// Validation (`parameter_update`) is separate from application
/// (`Session::apply_update`) so a multi-option `ALTER SESSION` can reject the
/// whole list before the first option takes effect.
#[derive(Debug)]
enum ParameterUpdate<'a> {
    Timezone(&'a str),
    TimestampTypeMapping(TimestampTypeMapping),
    WeekStart(u8),
    WeekOfYearPolicy(u8),
    TwoDigitCenturyStart(i32),
    ErrorOnNondeterministicMerge(bool),
    ErrorOnNondeterministicUpdate(bool),
    DateTimeFormat {
        name: String,
        value: &'a str,
        input: bool,
    },
    Autocommit(bool),
    TransactionAbortOnError(bool),
    LockTimeout(u64),
}

/// Validate one `name = value` pair; `None` when `name` is not a parameter this
/// emulator implements.
///
/// The values are parsed here, not in the setters, so validation can run without
/// touching the session.
fn parameter_update<'a>(
    name: &str,
    value: &'a str,
) -> Result<Option<ParameterUpdate<'a>>, crate::error::EmulatorError> {
    let name = name.to_uppercase();
    let update = match name.as_str() {
        "TIMEZONE" => ParameterUpdate::Timezone(value),
        "AUTOCOMMIT" => ParameterUpdate::Autocommit(parse_boolean("AUTOCOMMIT", value)?),
        "TRANSACTION_ABORT_ON_ERROR" => ParameterUpdate::TransactionAbortOnError(parse_boolean(
            "TRANSACTION_ABORT_ON_ERROR",
            value,
        )?),
        "LOCK_TIMEOUT" => {
            let seconds = value.trim().parse::<u64>().map_err(|_| {
                crate::error::EmulatorError::Sql(format!(
                    "Invalid LOCK_TIMEOUT '{}'; expected a number of seconds",
                    value.trim()
                ))
            })?;
            ParameterUpdate::LockTimeout(seconds)
        }
        "TIMESTAMP_TYPE_MAPPING" => {
            let mapping = TimestampTypeMapping::parse(value).ok_or_else(|| {
                crate::error::EmulatorError::Sql(format!(
                    "Invalid TIMESTAMP_TYPE_MAPPING '{value}'; expected TIMESTAMP_NTZ, TIMESTAMP_LTZ, or TIMESTAMP_TZ"
                ))
            })?;
            ParameterUpdate::TimestampTypeMapping(mapping)
        }
        "ERROR_ON_NONDETERMINISTIC_UPDATE" => ParameterUpdate::ErrorOnNondeterministicUpdate(
            parse_boolean("ERROR_ON_NONDETERMINISTIC_UPDATE", value)?,
        ),
        "ERROR_ON_NONDETERMINISTIC_MERGE" => ParameterUpdate::ErrorOnNondeterministicMerge(
            parse_boolean("ERROR_ON_NONDETERMINISTIC_MERGE", value)?,
        ),
        "WEEK_START" => {
            let start = parse_integer("WEEK_START", value, 0, 7, "an integer from 0 to 7")?;
            ParameterUpdate::WeekStart(start as u8)
        }
        "WEEK_OF_YEAR_POLICY" => {
            let policy = parse_integer("WEEK_OF_YEAR_POLICY", value, 0, 1, "0 or 1")?;
            ParameterUpdate::WeekOfYearPolicy(policy as u8)
        }
        "TWO_DIGIT_CENTURY_START" => {
            let start = parse_integer(
                "TWO_DIGIT_CENTURY_START",
                value,
                1900,
                2100,
                "an integer from 1900 to 2100",
            )?;
            ParameterUpdate::TwoDigitCenturyStart(start as i32)
        }
        name if date_time_format_parameter(name).is_some() => {
            let input = matches!(
                date_time_format_parameter(name),
                Some(DateTimeFormatKind::Input)
            );
            check_date_time_format(name, value, input)?;
            ParameterUpdate::DateTimeFormat {
                name: name.to_string(),
                value,
                input,
            }
        }
        _ => return Ok(None),
    };
    Ok(Some(update))
}

fn parse_boolean(name: &str, value: &str) -> Result<bool, crate::error::EmulatorError> {
    let written = value.trim();
    match written.to_ascii_uppercase().as_str() {
        "TRUE" | "1" => Ok(true),
        "FALSE" | "0" => Ok(false),
        // The message quotes the value as the caller wrote it, which is what a
        // client's error surfaces.
        _ => Err(crate::error::EmulatorError::Sql(format!(
            "Invalid {name} '{written}'; expected TRUE or FALSE"
        ))),
    }
}

fn parse_integer(
    name: &str,
    value: &str,
    minimum: i64,
    maximum: i64,
    expected: &str,
) -> Result<i64, crate::error::EmulatorError> {
    let parsed = value.trim().parse::<i64>().map_err(|_| {
        crate::error::EmulatorError::Sql(format!("Invalid {name} '{value}'; expected {expected}"))
    })?;
    if !(minimum..=maximum).contains(&parsed) {
        return Err(crate::error::EmulatorError::Sql(format!(
            "Invalid {name} '{value}'; expected {expected}"
        )));
    }
    Ok(parsed)
}

/// The ids the transaction context functions report.
///
/// The session context is built once and a transaction starts afterwards, so the
/// functions read this shared state instead of being registered per transaction.
/// `0` means "no id", which is what the functions report as `NULL`.
#[derive(Debug, Default)]
pub struct TransactionIds {
    current: AtomicI64,
    last: AtomicI64,
}

impl TransactionIds {
    pub fn current(&self) -> Option<i64> {
        match self.current.load(Ordering::Acquire) {
            0 => None,
            id => Some(id),
        }
    }

    pub fn last(&self) -> Option<i64> {
        match self.last.load(Ordering::Acquire) {
            0 => None,
            id => Some(id),
        }
    }

    fn set(&self, current: Option<i64>) {
        self.current.store(current.unwrap_or(0), Ordering::Release);
    }

    fn remember(&self, id: i64) {
        self.last.store(id, Ordering::Release);
    }
}

pub struct Session {
    /// Current session token. Rotated by `POST /session/token-request`.
    pub token: String,
    /// Stable master token, which renews `token`.
    pub master_token: String,
    /// Stable numeric session id reported by the login response.
    pub session_id: u64,
    pub user: String,
    pub database: String,
    pub schema: String,
    pub warehouse: String,
    pub role: String,
    pub last_query_id: Option<String>,
    pub last_used: std::time::Instant,
    pub timezone: String,
    pub timestamp_type_mapping: TimestampTypeMapping,
    /// `WEEK_START` (0–7): 0 is Snowflake's legacy Monday-first behaviour.
    pub week_start: u8,
    /// `WEEK_OF_YEAR_POLICY` (0–1): 0 is ISO-like week numbering.
    pub week_of_year_policy: u8,
    /// `ERROR_ON_NONDETERMINISTIC_MERGE`: whether a `MERGE` that would update or
    /// delete one target row from several source rows is an error.
    pub error_on_nondeterministic_merge: bool,
    /// `DATE_OUTPUT_FORMAT`, `*_INPUT_FORMAT`, `TWO_DIGIT_CENTURY_START`, …
    pub date_time: DateTimeSettings,
    /// `ERROR_ON_NONDETERMINISTIC_UPDATE`: an `UPDATE … FROM` that matches more
    /// than one source row raises an error instead of updating one of them.
    pub error_on_nondeterministic_update: bool,
    /// `AUTOCOMMIT` (default `TRUE`). With it off, the first DML statement opens
    /// a transaction that stays open until a `COMMIT`/`ROLLBACK`, the end of the
    /// session, or a DDL statement (see `docs/transactions.md`).
    pub autocommit: bool,
    /// `TRANSACTION_ABORT_ON_ERROR` (default `FALSE`): an error inside a
    /// transaction aborts the whole transaction instead of just its statement.
    pub transaction_abort_on_error: bool,
    /// `LOCK_TIMEOUT` in seconds (default 43200): how long a statement waits for
    /// a table another transaction holds. `0` means do not wait at all.
    pub lock_timeout: u64,
    /// The open transaction, if any. The record is shared with the registry, so
    /// another session's `SYSTEM$ABORT_TRANSACTION` can reach it.
    transaction: Option<Arc<TransactionRecord>>,
    /// The last transaction this session committed or rolled back.
    last_transaction: Option<Arc<TransactionRecord>>,
    /// Writes staged by the open transaction. Always present, empty between
    /// transactions, and read by the catalog overlay on every table lookup.
    txn: Arc<TxnStore>,
    /// Ids reported by `CURRENT_TRANSACTION()`/`LAST_TRANSACTION()`.
    txn_ids: Arc<TransactionIds>,
    pub default_timezone: String,
    pub default_timestamp_type_mapping: TimestampTypeMapping,
    pub context: SessionContext,
    /// SQL variables (`SET <name> = <expr>`), keyed by upper-cased name.
    /// They live exactly as long as the session, as documented for
    /// `sql-reference/session-variables`.
    pub variables: Variables,
    /// Recent query results of this session, newest last. `RESULT_SCAN` and
    /// `AT/BEFORE(STATEMENT => …)` read them.
    recent: std::collections::VecDeque<crate::model::result::QueryResult>,
    catalog: Arc<CatalogStore>,
    temp: Arc<TempStore>,
}

impl Session {
    pub fn new(
        token: String,
        catalog: Arc<CatalogStore>,
        defaults: &SnowflakeConfig,
    ) -> Result<Self, crate::error::EmulatorError> {
        let database = defaults.default_database.to_uppercase();
        let schema = defaults.default_schema.to_uppercase();
        validate_path_identifier("database", &database)?;
        validate_path_identifier("schema", &schema)?;
        let warehouse = defaults.default_warehouse.clone();
        let role = defaults.default_role.clone();
        let timezone = defaults.default_timezone.clone();
        let timestamp_type_mapping =
            TimestampTypeMapping::parse(&defaults.timestamp_type_mapping).unwrap_or_default();
        // The temporary-table directory is keyed by a server-minted identity, not
        // by a client-supplied token, so a token can never escape `.sf_temp`.
        let identity = Uuid::new_v4();
        let master_token = Uuid::new_v4().to_string();
        let session_id = (identity.as_u128() % 9_007_199_254_740_991) as u64;
        let temp = Arc::new(TempStore::new(
            catalog.root().join(TEMP_ROOT).join(identity.to_string()),
        ));
        catalog.register_temp_store(&temp);
        // Staged transaction writes live beside the temporary tables, keyed by
        // the same server-minted identity.
        let txn = Arc::new(TxnStore::new(
            catalog.root().join(TXN_ROOT).join(identity.to_string()),
        ));
        let txn_ids = Arc::new(TransactionIds::default());
        let context = build_context(
            &catalog,
            &temp,
            &txn,
            &txn_ids,
            &database,
            &schema,
            "EMULATOR_USER",
            &warehouse,
            &role,
            &timezone,
        )?;
        Ok(Self {
            token,
            master_token,
            session_id,
            user: "EMULATOR_USER".to_string(),
            week_start: 0,
            week_of_year_policy: 0,
            error_on_nondeterministic_merge: true,
            date_time: DateTimeSettings::default(),
            error_on_nondeterministic_update: false,
            autocommit: true,
            transaction_abort_on_error: false,
            lock_timeout: DEFAULT_LOCK_TIMEOUT,
            transaction: None,
            last_transaction: None,
            txn,
            txn_ids,
            database,
            schema,
            warehouse,
            role,
            last_query_id: None,
            last_used: std::time::Instant::now(),
            timezone: timezone.clone(),
            timestamp_type_mapping,
            default_timezone: timezone,
            default_timestamp_type_mapping: timestamp_type_mapping,
            context,
            variables: Variables::new(),
            recent: std::collections::VecDeque::new(),
            catalog,
            temp,
        })
    }

    /// Remember a result so `RESULT_SCAN` and statement Time Travel can find it.
    pub fn remember(&mut self, result: &crate::model::result::QueryResult) {
        const KEEP: usize = 10;
        if self
            .recent
            .iter()
            .any(|existing| existing.handle == result.handle)
        {
            return;
        }
        self.recent.push_back(result.clone());
        while self.recent.len() > KEEP {
            self.recent.pop_front();
        }
    }

    /// A recent result of this session by statement id.
    pub fn recent_result(&self, handle: &str) -> Option<&crate::model::result::QueryResult> {
        self.recent.iter().find(|result| result.handle == handle)
    }

    /// The most recent result, for `RESULT_SCAN(LAST_QUERY_ID())`.
    pub fn last_result(&self) -> Option<&crate::model::result::QueryResult> {
        self.recent.back()
    }

    /// The catalog this session resolves objects against.
    pub fn catalog(&self) -> &Arc<CatalogStore> {
        &self.catalog
    }

    /// Session-scoped temporary tables.
    pub fn temp(&self) -> &Arc<TempStore> {
        &self.temp
    }

    /// Resolve a table the way the session sees it: a table staged by the open
    /// transaction shadows everything, then a temporary table shadows a
    /// permanent one with the same name.
    pub async fn table_provider(
        &self,
        database: &str,
        schema: &str,
        table: &str,
    ) -> Result<Arc<dyn datafusion::datasource::TableProvider>, crate::error::EmulatorError> {
        if let Some(provider) = self.txn.provider(database, schema, table) {
            return Ok(provider);
        }
        match self.temp.table_provider(database, schema, table).await {
            Some(provider) => Ok(provider),
            None => self.catalog.table_provider(database, schema, table).await,
        }
    }

    /// Drop the session's temporary namespace: temporary tables and functions.
    pub fn drop_temp_objects(&self) {
        self.temp.drop_all();
    }

    /// The open transaction, if any.
    pub fn transaction(&self) -> Option<&Arc<TransactionRecord>> {
        self.transaction.as_ref()
    }

    /// The last transaction this session ended.
    pub fn last_transaction(&self) -> Option<&Arc<TransactionRecord>> {
        self.last_transaction.as_ref()
    }

    /// The catalog, whose registry holds every transaction of this emulator.
    pub fn catalog_store(&self) -> &Arc<CatalogStore> {
        &self.catalog
    }

    /// The key a table is claimed under.
    ///
    /// A temporary table is private to its session, so its claim must not meet a
    /// permanent table of the same name in another session (nor another
    /// session's temporary table of that name): for one, the claim's first
    /// component is the session's temporary namespace, which no database name can
    /// equal.
    pub async fn claim_key(
        &self,
        database: &str,
        schema: &str,
        table: &str,
    ) -> crate::catalog::TableKey {
        if self
            .temp
            .table_provider(database, schema, table)
            .await
            .is_some()
        {
            return (
                self.temp.claim_namespace(),
                crate::catalog::normalize(schema),
                crate::catalog::normalize(table),
            );
        }
        crate::catalog::table_key(database, schema, table)
    }

    pub fn in_transaction(&self) -> bool {
        self.transaction.is_some()
    }

    /// Start a transaction.
    ///
    /// A `BEGIN` while one is open is ignored, as Snowflake documents: the open
    /// transaction continues and its id and name are unchanged. Returns whether
    /// a transaction was started.
    pub fn begin_transaction(&mut self, name: Option<String>) -> bool {
        if self.transaction.is_some() {
            return false;
        }
        let id = next_transaction_id();
        let record = Arc::new(TransactionRecord::new(
            id,
            &self.user,
            self.session_id,
            name.unwrap_or_else(|| Uuid::new_v4().to_string()),
            chrono::Utc::now(),
        ));
        self.catalog.txn_registry().register(Arc::clone(&record));
        self.transaction = Some(record);
        self.txn_ids.set(Some(id));
        true
    }

    /// Publish the open transaction's staged writes.
    ///
    /// A failure leaves the transaction open: the staged copies are still there
    /// (a failed publish is undone), so the statement that failed to commit can
    /// be retried or rolled back.
    pub async fn commit_transaction(&mut self) -> Result<(), crate::error::EmulatorError> {
        let Some(transaction) = self.transaction.as_ref() else {
            return Ok(());
        };
        // An abort from another session can land between the statement starting
        // and this point; it still wins, so nothing is published.
        if transaction.aborted() {
            let error = crate::error::EmulatorError::CommitAborted {
                name: transaction.name.clone(),
                id: transaction.id,
            };
            self.close_aborted_transaction();
            return Err(error);
        }
        let staged = self.txn.staged_keys();
        // Publishing rewrites the table (or appends to its log), so the claim is
        // taken for every staged table before any of them is published. A table
        // a statement rewrote rows in already has it (the claim is reentrant);
        // one the transaction only appended to takes it here, which is the first
        // moment it is needed.
        let registry = self.catalog.txn_registry();
        let mut holds = Vec::with_capacity(staged.len());
        for key in self.txn.staged_claims() {
            holds.push(
                registry
                    .hold(
                        transaction.id,
                        key,
                        std::time::Duration::from_secs(self.lock_timeout),
                    )
                    .await?,
            );
        }
        self.txn.commit().await?;
        drop(holds);
        // The commit replaced each staged table's directory with the copy the
        // transaction wrote, so a provider that read the table before keeps a
        // snapshot whose data files were just parked and removed.
        for (database, schema, table) in staged {
            self.catalog
                .forget_snapshot(&database, &schema, &table)
                .await;
        }
        self.end_transaction(TransactionState::Committed);
        Ok(())
    }

    /// Discard the open transaction's staged writes.
    pub fn rollback_transaction(&mut self) {
        let Some(transaction) = self.transaction.as_ref() else {
            return;
        };
        let state = if transaction.aborted() {
            TransactionState::Aborted
        } else {
            TransactionState::RolledBack
        };
        self.txn.rollback();
        self.end_transaction(state);
    }

    /// Discard the staged writes of a transaction another session aborted.
    ///
    /// The abort is recorded in the shared record, so the owning session only
    /// notices at its next statement; this is where the copies go.
    pub fn discard_aborted_transaction(&self) {
        if self.aborted_transaction().is_some() {
            self.txn.rollback();
        }
    }

    /// Abort the open transaction (`TRANSACTION_ABORT_ON_ERROR`).
    ///
    /// Its staged writes are discarded — an aborted transaction can never commit
    /// — but the transaction itself stays open, because every statement has to
    /// keep failing with `000624` and only the `COMMIT`/`ROLLBACK` that follows
    /// closes it.
    pub fn abort_transaction(&mut self) {
        let Some(transaction) = self.transaction.as_ref() else {
            return;
        };
        if transaction.abort() {
            self.txn.rollback();
        }
    }

    /// Close a transaction that `COMMIT` refused because it was aborted.
    ///
    /// A live account answers `000670` and ends the transaction, so the next
    /// statement runs normally.
    pub fn close_aborted_transaction(&mut self) {
        // Discard the staged copies first: an aborted transaction can never
        // publish, and the claims they hold would otherwise keep the tables
        // unwritable for the rest of the session — including for this session's
        // own later statements, which take the claim under a new owner.
        self.txn.rollback();
        self.end_transaction(TransactionState::Aborted);
    }

    /// The open transaction, when it has been aborted and every statement must
    /// be rejected until it is closed.
    pub fn aborted_transaction(&self) -> Option<&Arc<TransactionRecord>> {
        self.transaction
            .as_ref()
            .filter(|transaction| transaction.aborted())
    }

    fn end_transaction(&mut self, state: TransactionState) {
        let Some(transaction) = self.transaction.take() else {
            return;
        };
        // The record keeps the abort time as `ended_on` even though the
        // `ROLLBACK` that closes it runs later.
        transaction.end(state);
        self.txn_ids.set(None);
        self.txn_ids.remember(transaction.id);
        self.last_transaction = Some(transaction);
    }

    /// A session that ends rolls its open transaction back, and the registry
    /// says so: without this an ephemeral session or an evicted one would leave a
    /// transaction reported as running for ever.
    fn end_open_transaction(&self) {
        let Some(transaction) = self.transaction.as_ref() else {
            return;
        };
        let state = if transaction.aborted() {
            TransactionState::Aborted
        } else {
            TransactionState::RolledBack
        };
        transaction.end(state);
    }

    /// Stage a table for the open transaction, before a statement writes it.
    ///
    /// Copying here, rather than at the write, is what makes the statement plan
    /// against the copy: the session's catalog and every provider lookup resolve
    /// to it from now on. A target that is not a plain table (a view, a stage
    /// relation) is left alone; the statement reports its own error.
    ///
    /// `rewrites_rows` says which kind of write is coming. A statement that only
    /// appends rows cannot conflict with another session, so it leaves the table
    /// unclaimed and its commit merges; a statement that rewrites rows claims the
    /// table for the rest of the transaction, whether the copy is new or was
    /// taken by an earlier append.
    pub async fn stage_table(
        &self,
        database: &str,
        schema: &str,
        table: &str,
        rewrites_rows: bool,
    ) -> Result<(), crate::error::EmulatorError> {
        let Some(transaction) = self.transaction.as_ref() else {
            return Ok(());
        };
        let staged = self.txn.provider(database, schema, table).is_some();
        // An append-only write to a table already staged has nothing to do: the
        // copy is taken once, and such a write claims nothing.
        if staged && !rewrites_rows {
            return Ok(());
        }
        let provider = self.table_provider(database, schema, table).await?;
        let Some(source) =
            (provider.as_ref() as &dyn std::any::Any).downcast_ref::<SnowflakeTable>()
        else {
            return Ok(());
        };
        let owner = transaction.id;
        let claim_key = self.claim_key(database, schema, table).await;
        let claim = || {
            self.catalog.txn_registry().hold(
                owner,
                claim_key.clone(),
                std::time::Duration::from_secs(self.lock_timeout),
            )
        };
        if staged {
            // A statement that rewrites rows cannot be merged into a newer
            // version of the table, so from here the transaction claims the
            // table: another writer waits instead of advancing it under a copy
            // this transaction is about to rewrite.
            let hold = claim().await?;
            self.txn.claim(database, schema, table, hold);
            return Ok(());
        }
        // The claim is taken before the copy: another transaction that wants the
        // table waits at its own first write instead of staging from the same
        // version and losing its commit.
        let hold = if rewrites_rows {
            Some(claim().await?)
        } else {
            None
        };
        self.txn
            .stage(database, schema, table, source, claim_key, hold)
            .await
    }

    /// Mark the session as active, used by idle-expiry.
    pub fn touch(&mut self) {
        self.last_used = std::time::Instant::now();
    }

    /// Install a renewed session token; the temp namespace stays put.
    pub fn rotate_token(&mut self, token: String) {
        self.token = token;
    }

    pub fn rebuild_context(&mut self) -> Result<(), crate::error::EmulatorError> {
        self.context = build_context(
            &self.catalog,
            &self.temp,
            &self.txn,
            &self.txn_ids,
            &self.database,
            &self.schema,
            &self.user,
            &self.warehouse,
            &self.role,
            &self.timezone,
        )?;
        Ok(())
    }

    pub fn use_database(&mut self, database: &str) -> Result<(), crate::error::EmulatorError> {
        validate_path_identifier("database", database)?;
        self.database = database.to_uppercase();
        self.rebuild_context()
    }

    pub fn use_schema(&mut self, schema: &str) -> Result<(), crate::error::EmulatorError> {
        validate_path_identifier("schema", schema)?;
        self.schema = schema.to_uppercase();
        self.rebuild_context()
    }

    pub fn set_timezone(&mut self, timezone: &str) -> Result<(), crate::error::EmulatorError> {
        self.timezone = timezone.to_string();
        self.rebuild_context()
    }

    pub fn set_timestamp_type_mapping(
        &mut self,
        mapping: TimestampTypeMapping,
    ) -> Result<(), crate::error::EmulatorError> {
        self.timestamp_type_mapping = mapping;
        Ok(())
    }

    /// `WEEK_START`: `0`–`7`, where `0` keeps Snowflake's legacy Monday-first
    /// semantics and `1`–`7` name the first day (Monday–Sunday).
    /// `ALTER SESSION SET ERROR_ON_NONDETERMINISTIC_UPDATE = <boolean>`.
    pub fn set_error_on_nondeterministic_update(
        &mut self,
        value: &str,
    ) -> Result<(), crate::error::EmulatorError> {
        let value = value.trim();
        let flag = if value.eq_ignore_ascii_case("true") || value == "1" {
            true
        } else if value.eq_ignore_ascii_case("false") || value == "0" {
            false
        } else {
            return Err(crate::error::EmulatorError::Sql(format!(
                "Invalid ERROR_ON_NONDETERMINISTIC_UPDATE '{value}'; expected TRUE or FALSE"
            )));
        };
        self.error_on_nondeterministic_update = flag;
        Ok(())
    }

    /// `ALTER SESSION SET LOCK_TIMEOUT = <seconds>`.
    pub fn set_lock_timeout(&mut self, value: &str) -> Result<(), crate::error::EmulatorError> {
        self.lock_timeout = value.trim().parse::<u64>().map_err(|_| {
            crate::error::EmulatorError::Sql(format!(
                "Invalid LOCK_TIMEOUT '{}'; expected a number of seconds",
                value.trim()
            ))
        })?;
        Ok(())
    }

    /// `ALTER SESSION SET TRANSACTION_ABORT_ON_ERROR = <boolean>`.
    pub fn set_transaction_abort_on_error(
        &mut self,
        value: &str,
    ) -> Result<(), crate::error::EmulatorError> {
        self.transaction_abort_on_error = parse_flag(value)?;
        Ok(())
    }

    /// `ALTER SESSION SET AUTOCOMMIT = <boolean>`.
    pub fn set_autocommit(&mut self, value: &str) -> Result<(), crate::error::EmulatorError> {
        self.autocommit = parse_flag(value)?;
        Ok(())
    }

    pub fn set_week_start(&mut self, value: &str) -> Result<(), crate::error::EmulatorError> {
        let start = value.trim().parse::<u8>().map_err(|_| {
            crate::error::EmulatorError::Sql(format!(
                "Invalid WEEK_START '{value}'; expected an integer from 0 to 7"
            ))
        })?;
        if start > 7 {
            return Err(crate::error::EmulatorError::Sql(format!(
                "Invalid WEEK_START '{value}'; expected an integer from 0 to 7"
            )));
        }
        self.week_start = start;
        Ok(())
    }

    /// A date/time format parameter. Output formats must parse; input formats
    /// additionally accept `AUTO`.
    pub fn set_date_time_format(
        &mut self,
        name: &str,
        value: &str,
        input: bool,
    ) -> Result<(), crate::error::EmulatorError> {
        check_date_time_format(name, value, input)?;
        let value = value.trim().to_string();
        match name {
            "DATE_OUTPUT_FORMAT" => self.date_time.date_output = value,
            "TIME_OUTPUT_FORMAT" => self.date_time.time_output = value,
            "TIMESTAMP_OUTPUT_FORMAT" => self.date_time.timestamp_output = value,
            "TIMESTAMP_LTZ_OUTPUT_FORMAT" => self.date_time.timestamp_ltz_output = Some(value),
            "TIMESTAMP_NTZ_OUTPUT_FORMAT" => self.date_time.timestamp_ntz_output = Some(value),
            "TIMESTAMP_TZ_OUTPUT_FORMAT" => self.date_time.timestamp_tz_output = Some(value),
            "DATE_INPUT_FORMAT" => self.date_time.date_input = value,
            "TIME_INPUT_FORMAT" => self.date_time.time_input = value,
            "TIMESTAMP_INPUT_FORMAT" => self.date_time.timestamp_input = value,
            other => {
                return Err(crate::error::EmulatorError::Unsupported(format!(
                    "unknown date/time format parameter {other}"
                )));
            }
        }
        Ok(())
    }

    /// `TWO_DIGIT_CENTURY_START`, 1900–2100.
    pub fn set_two_digit_century_start(
        &mut self,
        value: &str,
    ) -> Result<(), crate::error::EmulatorError> {
        let start = value.trim().parse::<i32>().map_err(|_| {
            crate::error::EmulatorError::Sql(format!(
                "Invalid TWO_DIGIT_CENTURY_START '{value}'; expected an integer from 1900 to 2100"
            ))
        })?;
        if !(1900..=2100).contains(&start) {
            return Err(crate::error::EmulatorError::Sql(format!(
                "Invalid TWO_DIGIT_CENTURY_START '{value}'; expected an integer from 1900 to 2100"
            )));
        }
        self.date_time.two_digit_century_start = start;
        Ok(())
    }

    /// `ERROR_ON_NONDETERMINISTIC_MERGE`: `TRUE` (the default) rejects a `MERGE`
    /// whose source rows would update or delete the same target row more than
    /// once; `FALSE` performs one of them, as Snowflake does.
    pub fn set_error_on_nondeterministic_merge(
        &mut self,
        value: &str,
    ) -> Result<(), crate::error::EmulatorError> {
        let value = match value.trim().to_ascii_uppercase().as_str() {
            "TRUE" => true,
            "FALSE" => false,
            other => {
                return Err(crate::error::EmulatorError::Sql(format!(
                    "Invalid ERROR_ON_NONDETERMINISTIC_MERGE '{other}'; expected TRUE or FALSE"
                )));
            }
        };
        self.error_on_nondeterministic_merge = value;
        Ok(())
    }

    /// `WEEK_OF_YEAR_POLICY`: `0` (ISO-like) or `1` (January 1 always starts
    /// week 1).
    pub fn set_week_of_year_policy(
        &mut self,
        value: &str,
    ) -> Result<(), crate::error::EmulatorError> {
        let policy = value.trim().parse::<u8>().map_err(|_| {
            crate::error::EmulatorError::Sql(format!(
                "Invalid WEEK_OF_YEAR_POLICY '{value}'; expected 0 or 1"
            ))
        })?;
        if policy > 1 {
            return Err(crate::error::EmulatorError::Sql(format!(
                "Invalid WEEK_OF_YEAR_POLICY '{value}'; expected 0 or 1"
            )));
        }
        self.week_of_year_policy = policy;
        Ok(())
    }

    /// Apply one session parameter; `Ok(false)` when the name is not a parameter
    /// this emulator implements.
    ///
    /// Lives on the session rather than on the engine because the login request
    /// carries the same parameters: a client that connects with
    /// `session_parameters={"TIMEZONE": "UTC"}` expects the session it gets back
    /// to be set up that way.
    /// `<https://docs.snowflake.com/en/sql-reference/parameters>`
    pub fn apply_parameter(
        &mut self,
        name: &str,
        value: &str,
    ) -> Result<bool, crate::error::EmulatorError> {
        match parameter_update(name, value)? {
            Some(update) => {
                self.apply_update(update)?;
                Ok(true)
            }
            None => Ok(false),
        }
    }

    /// Validate a parameter assignment without applying it.
    ///
    /// `ALTER SESSION SET a = 1, b = 2` has to reject an unknown name or an
    /// invalid value *before* the first option takes effect, so the caller
    /// validates the whole list and then applies it (or never applies it).
    pub fn validate_parameter(
        &self,
        name: &str,
        value: &str,
    ) -> Result<bool, crate::error::EmulatorError> {
        Ok(parameter_update(name, value)?.is_some())
    }

    /// Whether [`Self::reset_parameter`] can restore this name.
    pub fn knows_parameter(name: &str) -> bool {
        matches!(
            name,
            "TIMEZONE"
                | "AUTOCOMMIT"
                | "TRANSACTION_ABORT_ON_ERROR"
                | "LOCK_TIMEOUT"
                | "TIMESTAMP_TYPE_MAPPING"
                | "ERROR_ON_NONDETERMINISTIC_UPDATE"
                | "WEEK_START"
                | "WEEK_OF_YEAR_POLICY"
                | "ERROR_ON_NONDETERMINISTIC_MERGE"
                | "TWO_DIGIT_CENTURY_START"
        ) || date_time_format_parameter(name).is_some()
    }

    fn apply_update(
        &mut self,
        update: ParameterUpdate<'_>,
    ) -> Result<(), crate::error::EmulatorError> {
        match update {
            ParameterUpdate::Timezone(value) => self.set_timezone(value)?,
            ParameterUpdate::TimestampTypeMapping(mapping) => {
                self.set_timestamp_type_mapping(mapping)?
            }
            ParameterUpdate::WeekStart(value) => self.week_start = value,
            ParameterUpdate::WeekOfYearPolicy(value) => self.week_of_year_policy = value,
            ParameterUpdate::TwoDigitCenturyStart(value) => {
                self.date_time.two_digit_century_start = value
            }
            ParameterUpdate::ErrorOnNondeterministicMerge(value) => {
                self.error_on_nondeterministic_merge = value
            }
            ParameterUpdate::Autocommit(value) => self.autocommit = value,
            ParameterUpdate::TransactionAbortOnError(value) => {
                self.transaction_abort_on_error = value
            }
            ParameterUpdate::LockTimeout(seconds) => self.lock_timeout = seconds,
            ParameterUpdate::ErrorOnNondeterministicUpdate(value) => {
                self.error_on_nondeterministic_update = value
            }
            ParameterUpdate::DateTimeFormat { name, value, input } => {
                self.set_date_time_format(&name, value, input)?
            }
        }
        Ok(())
    }

    /// Restore one session parameter to its default; `Ok(false)` when the name
    /// is not a parameter this emulator implements.
    pub fn reset_parameter(&mut self, name: &str) -> Result<bool, crate::error::EmulatorError> {
        let name = name.to_uppercase();
        if !Self::knows_parameter(&name) {
            return Ok(false);
        }
        match name.as_str() {
            "TIMEZONE" => {
                let value = self.default_timezone.clone();
                self.set_timezone(&value)?;
            }
            "AUTOCOMMIT" => self.set_autocommit("TRUE")?,
            "TRANSACTION_ABORT_ON_ERROR" => self.set_transaction_abort_on_error("FALSE")?,
            "LOCK_TIMEOUT" => self.set_lock_timeout(&DEFAULT_LOCK_TIMEOUT.to_string())?,
            "TIMESTAMP_TYPE_MAPPING" => {
                self.set_timestamp_type_mapping(self.default_timestamp_type_mapping)?;
            }
            "ERROR_ON_NONDETERMINISTIC_UPDATE" => {
                self.set_error_on_nondeterministic_update("FALSE")?;
            }
            "WEEK_START" => self.set_week_start("0")?,
            "WEEK_OF_YEAR_POLICY" => self.set_week_of_year_policy("0")?,
            "ERROR_ON_NONDETERMINISTIC_MERGE" => {
                self.set_error_on_nondeterministic_merge("TRUE")?;
            }
            name if date_time_format_parameter(name).is_some() => {
                let defaults = crate::engine::dt_format::DateTimeSettings::default();
                // An input format resets to `AUTO`, which is only a legal value
                // for an input parameter: validating it as a picture answers
                // `'UTO' is not a date/time format element`.
                let input = matches!(
                    date_time_format_parameter(name),
                    Some(DateTimeFormatKind::Input)
                );
                let value = match name {
                    "TIMESTAMP_LTZ_OUTPUT_FORMAT" => defaults.timestamp_ltz_output,
                    "TIMESTAMP_TZ_OUTPUT_FORMAT" => defaults.timestamp_tz_output,
                    other => Some(match other {
                        "DATE_OUTPUT_FORMAT" => defaults.date_output,
                        "TIME_OUTPUT_FORMAT" => defaults.time_output,
                        "TIMESTAMP_OUTPUT_FORMAT" => defaults.timestamp_output,
                        "TIMESTAMP_NTZ_OUTPUT_FORMAT" => {
                            defaults.timestamp_ntz_output.unwrap_or_default()
                        }
                        "DATE_INPUT_FORMAT" => defaults.date_input,
                        "TIME_INPUT_FORMAT" => defaults.time_input,
                        _ => defaults.timestamp_input,
                    }),
                };
                match value {
                    Some(value) => self.set_date_time_format(name, &value, input)?,
                    // `None` is the documented "not set" state.
                    None => {
                        if name == "TIMESTAMP_LTZ_OUTPUT_FORMAT" {
                            self.date_time.timestamp_ltz_output = None;
                        } else {
                            self.date_time.timestamp_tz_output = None;
                        }
                    }
                }
            }
            "TWO_DIGIT_CENTURY_START" => self.date_time.two_digit_century_start = 1970,
            // `knows_parameter` already rejected every other name.
            _ => {}
        }
        Ok(true)
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        // Safety net: a temporary table never outlives its session, even if the
        // session is dropped without an explicit close (ephemeral requests,
        // errors, process shutdown). Staged transaction writes go with the
        // `TxnStore`.
        self.temp.drop_all();
        // The registry has to learn that the transaction ended, or `SHOW
        // TRANSACTIONS` would report it as running for ever.
        self.end_open_transaction();
    }
}

fn build_context(
    catalog: &Arc<CatalogStore>,
    temp: &Arc<TempStore>,
    txn: &Arc<TxnStore>,
    txn_ids: &Arc<TransactionIds>,
    database: &str,
    schema: &str,
    user: &str,
    warehouse: &str,
    role: &str,
    timezone: &str,
) -> Result<SessionContext, crate::error::EmulatorError> {
    let config = SessionConfig::new()
        .with_create_default_catalog_and_schema(false)
        .with_default_catalog_and_schema(database.to_lowercase(), schema.to_lowercase())
        .set_str("datafusion.sql_parser.dialect", "snowflake")
        .set_bool("datafusion.sql_parser.map_string_types_to_utf8view", false)
        .set_bool("datafusion.sql_parser.support_varchar_with_length", true)
        .set_bool("datafusion.sql_parser.parse_float_as_decimal", true)
        .set_str("datafusion.execution.time_zone", timezone)
        .set_usize("datafusion.execution.target_partitions", 1);
    // Temporary tables of this session shadow the shared catalogs.
    let catalog_list: Arc<dyn datafusion::catalog::CatalogProviderList> =
        Arc::new(SessionCatalogList::new(
            catalog.catalog_list(),
            Arc::clone(temp),
            Arc::clone(txn),
            Arc::downgrade(catalog),
        ));
    let state = SessionStateBuilder::new_with_default_features()
        .with_config(config)
        .with_catalog_list(catalog_list)
        .build();
    let context = SessionContext::new_with_state(state);
    register_constant(&context, "current_version", "8.23.1");
    register_constant(&context, "current_database", database);
    register_constant(&context, "current_schema", schema);
    register_constant(&context, "current_user", user);
    register_constant(&context, "current_role", role);
    register_constant(&context, "current_warehouse", warehouse);
    // A live account reports both as `TEXT`, and `NULL` when there is no
    // transaction to name.
    register_transaction_id(&context, "current_transaction", Arc::clone(txn_ids), false);
    register_transaction_id(&context, "last_transaction", Arc::clone(txn_ids), true);
    // `SYSTEM$ABORT_TRANSACTION` reaches the shared registry, and is restricted
    // to the user whose transaction it is.
    context.register_udf(crate::engine::txn_udf::abort_transaction_udf(
        Arc::clone(catalog.txn_registry()),
        user,
    ));
    // `<sequence>.NEXTVAL` is rewritten to this call; it reserves one value per
    // row of the batch and persists the counter in the shared catalog.
    context.register_udf(crate::engine::sequence::nextval_udf(Arc::clone(catalog)));
    for udf in crate::engine::agg_sketch::udfs() {
        context.register_udf(udf);
    }
    for udaf in crate::engine::agg_sketch::udafs() {
        context.register_udaf(udaf);
    }
    for udf in crate::engine::bitmap::udfs() {
        context.register_udf(udf);
    }
    for udaf in crate::engine::bitmap::udafs() {
        context.register_udaf(udaf);
    }
    for udf in crate::engine::agg_udf::udfs() {
        context.register_udf(udf);
    }
    for udaf in crate::engine::agg_udf::udafs() {
        context.register_udaf(udaf);
    }
    for udf in crate::engine::tz_udf::udfs() {
        context.register_udf(udf);
    }
    for udf in crate::engine::json_udf::udfs() {
        context.register_udf(udf);
    }
    for udf in crate::engine::array_udf::udfs() {
        context.register_udf(udf);
    }
    // DataFusion's nested-function package ships a *scalar* `array_sum`, and the
    // planner resolves a scalar before an aggregate of the same name. Snowflake's
    // ARRAY_SUM is an aggregate, so the built-in has to go for the aggregate
    // below to be reached.
    context.deregister_udf("array_sum");
    for udaf in crate::engine::array_udf::udafs() {
        context.register_udaf(udaf);
    }
    for udaf in crate::engine::json_udf::udafs() {
        context.register_udaf(udaf);
    }
    for udf in crate::engine::dt_udf::udfs() {
        context.register_udf(udf);
    }
    for udf in crate::engine::num_udf::udfs() {
        context.register_udf(udf);
    }
    context.register_udf(crate::engine::type_rewrite::SystemTypeofUdf::udf());
    for udf in crate::engine::num_udf::scalar_udfs() {
        context.register_udf(udf);
    }
    for udf in crate::engine::num_udf::rounding_udfs() {
        context.register_udf(udf);
    }
    for udf in crate::engine::num_udf::conversion_udfs() {
        context.register_udf(udf);
    }
    for udf in crate::engine::num_udf::extra_udfs() {
        context.register_udf(udf);
    }
    context.register_udwf(crate::engine::num_udf::ratio_to_report_udwf());
    for udf in crate::engine::str_udf::udfs() {
        context.register_udf(udf);
    }
    for udf in crate::engine::try_cast_rules::udfs() {
        context.register_udf(udf);
    }
    for udf in crate::engine::str_codec::udfs() {
        context.register_udf(udf);
    }
    for udf in crate::engine::str_misc::udfs() {
        context.register_udf(udf);
    }
    for udf in crate::engine::str_convert::udfs() {
        context.register_udf(udf);
    }
    for udf in crate::engine::bool_udf::udfs() {
        context.register_udf(udf);
    }
    for udf in crate::engine::conditional_udf::udfs() {
        context.register_udf(udf);
    }
    // The plain SQL names are rewritten onto those UDFs; DataFusion's built-ins
    // sort NULL smallest, so a call shape the rewrite leaves alone must fail
    // rather than fall back to the old null-skipping behaviour.
    context.deregister_udf("greatest");
    context.deregister_udf("least");
    for udaf in crate::engine::str_codec::udafs() {
        context.register_udaf(udaf);
    }
    for udf in crate::engine::sample_udf::udfs() {
        context.register_udf(udf);
    }
    Ok(context)
}

fn register_constant(context: &SessionContext, name: &str, value: &str) {
    let value = value.to_string();
    let function = create_udf(
        name,
        Vec::new(),
        DataType::Utf8,
        Volatility::Stable,
        Arc::new(move |_| {
            Ok(ColumnarValue::Scalar(ScalarValue::Utf8(Some(
                value.clone(),
            ))))
        }),
    );
    context.register_udf(function);
}

/// `CURRENT_TRANSACTION()` (`last = false`) or `LAST_TRANSACTION()`.
///
/// Snowflake types both as `TEXT` and answers `NULL` when there is no
/// transaction to name. The id is read from shared state when the function runs,
/// because the session context is built before any transaction starts.
fn register_transaction_id(
    context: &SessionContext,
    name: &str,
    ids: Arc<TransactionIds>,
    last: bool,
) {
    let function = create_udf(
        name,
        Vec::new(),
        DataType::Utf8,
        Volatility::Stable,
        Arc::new(move |_| {
            let id = if last { ids.last() } else { ids.current() };
            Ok(ColumnarValue::Scalar(ScalarValue::Utf8(
                id.map(|id| id.to_string()),
            )))
        }),
    );
    context.register_udf(function);
}

/// Which kind of date/time format parameter a name is, if any.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DateTimeFormatKind {
    Input,
    Output,
}

pub(crate) fn date_time_format_parameter(name: &str) -> Option<DateTimeFormatKind> {
    Some(match name {
        "DATE_OUTPUT_FORMAT"
        | "TIME_OUTPUT_FORMAT"
        | "TIMESTAMP_OUTPUT_FORMAT"
        | "TIMESTAMP_LTZ_OUTPUT_FORMAT"
        | "TIMESTAMP_NTZ_OUTPUT_FORMAT"
        | "TIMESTAMP_TZ_OUTPUT_FORMAT" => DateTimeFormatKind::Output,
        "DATE_INPUT_FORMAT" | "TIME_INPUT_FORMAT" | "TIMESTAMP_INPUT_FORMAT" => {
            DateTimeFormatKind::Input
        }
        _ => return None,
    })
}
