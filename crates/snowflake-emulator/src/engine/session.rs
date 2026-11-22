use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use datafusion::execution::context::SessionContext;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::logical_expr::{ColumnarValue, Volatility, create_udf};
use datafusion::prelude::SessionConfig;
use uuid::Uuid;

use crate::catalog::validate_path_identifier;
use crate::catalog::{CatalogStore, SessionCatalogList, TEMP_ROOT, TempStore};
use crate::config::SnowflakeConfig;
use crate::engine::dt_format::DateTimeSettings;
use crate::engine::variables::Variables;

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
        name if crate::engine::date_time_format_parameter(name).is_some() => {
            let input = matches!(
                crate::engine::date_time_format_parameter(name),
                Some(crate::engine::DateTimeFormatKind::Input)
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
    match value.trim().to_ascii_uppercase().as_str() {
        "TRUE" | "1" => Ok(true),
        "FALSE" | "0" => Ok(false),
        other => Err(crate::error::EmulatorError::Sql(format!(
            "Invalid {name} '{other}'; expected TRUE or FALSE"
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

pub struct Session {
    /// Current session token. Rotated by `POST /session/token-request`.
    pub token: String,
    /// Stable master token used to renew `token`.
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
        let context = build_context(
            &catalog,
            &temp,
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

    /// Resolve a table the way the session sees it: a temporary table shadows a
    /// permanent one with the same name.
    pub async fn table_provider(
        &self,
        database: &str,
        schema: &str,
        table: &str,
    ) -> Result<Arc<dyn datafusion::datasource::TableProvider>, crate::error::EmulatorError> {
        match self.temp.table_provider(database, schema, table).await {
            Some(provider) => Ok(provider),
            None => self.catalog.table_provider(database, schema, table).await,
        }
    }

    /// Drop the session's temporary namespace: temporary tables and functions.
    pub fn drop_temp_objects(&self) {
        self.temp.drop_all();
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
                | "TIMESTAMP_TYPE_MAPPING"
                | "ERROR_ON_NONDETERMINISTIC_UPDATE"
                | "WEEK_START"
                | "WEEK_OF_YEAR_POLICY"
                | "ERROR_ON_NONDETERMINISTIC_MERGE"
                | "TWO_DIGIT_CENTURY_START"
        ) || crate::engine::date_time_format_parameter(name).is_some()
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
            name if crate::engine::date_time_format_parameter(name).is_some() => {
                let defaults = crate::engine::dt_format::DateTimeSettings::default();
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
                    Some(value) => self.set_date_time_format(name, &value, false)?,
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
        // errors, process shutdown).
        self.temp.drop_all();
    }
}

fn build_context(
    catalog: &Arc<CatalogStore>,
    temp: &Arc<TempStore>,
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
    for udf in crate::engine::str_udf::udfs() {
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
