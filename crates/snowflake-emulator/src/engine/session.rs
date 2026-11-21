use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use datafusion::execution::context::SessionContext;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::logical_expr::{ColumnarValue, Volatility, create_udf};
use datafusion::prelude::SessionConfig;

use crate::catalog::{CatalogStore, SessionCatalogList, TEMP_ROOT, TempStore};
use crate::config::SnowflakeConfig;
use crate::model::types::TimestampTypeMapping;

pub struct Session {
    pub token: String,
    pub user: String,
    pub database: String,
    pub schema: String,
    pub warehouse: String,
    pub role: String,
    pub last_query_id: Option<String>,
    pub last_used: std::time::Instant,
    pub timezone: String,
    pub timestamp_type_mapping: TimestampTypeMapping,
    pub default_timezone: String,
    pub default_timestamp_type_mapping: TimestampTypeMapping,
    pub context: SessionContext,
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
        let warehouse = defaults.default_warehouse.clone();
        let role = defaults.default_role.clone();
        let timezone = defaults.default_timezone.clone();
        let timestamp_type_mapping =
            TimestampTypeMapping::parse(&defaults.timestamp_type_mapping).unwrap_or_default();
        let temp = Arc::new(TempStore::new(catalog.root().join(TEMP_ROOT).join(&token)));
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
            user: "EMULATOR_USER".to_string(),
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

    /// Drop every temporary table of this session.
    pub fn drop_temp_tables(&self) {
        self.temp.drop_all();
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
        self.database = database.to_uppercase();
        self.rebuild_context()
    }

    pub fn use_schema(&mut self, schema: &str) -> Result<(), crate::error::EmulatorError> {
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
}

#[allow(clippy::too_many_arguments)]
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
    for udf in crate::engine::tz_udf::udfs() {
        context.register_udf(udf);
    }
    for udf in crate::engine::json_udf::udfs() {
        context.register_udf(udf);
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
