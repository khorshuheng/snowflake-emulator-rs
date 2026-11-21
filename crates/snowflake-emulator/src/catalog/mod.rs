use std::any::Any;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock, Weak};

use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::catalog::memory::{
    MemoryCatalogProvider, MemoryCatalogProviderList, MemorySchemaProvider,
};
use datafusion::catalog::{CatalogProvider, CatalogProviderList, SchemaProvider};
use datafusion::datasource::TableProvider;
use deltalake::DeltaTable;
use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;
use url::Url;

use crate::error::EmulatorError;
use crate::model::types::{DeclaredColumn, SnowflakeType};

mod information_schema;
mod table;

pub use information_schema::{InfoSchemaView, InformationSchemaTable};
pub use table::SnowflakeTable;

#[derive(Debug, Clone)]
pub struct DeltaStats {
    pub row_count: Option<i64>,
    pub bytes: Option<i64>,
    pub created_micros: Option<i64>,
    pub last_altered_micros: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct CatalogSnapshot {
    pub databases: Vec<DatabaseSnapshot>,
}

#[derive(Debug, Clone)]
pub struct DatabaseSnapshot {
    pub name: String,
    pub schemas: Vec<SchemaSnapshot>,
}

#[derive(Debug, Clone)]
pub struct SchemaSnapshot {
    pub name: String,
    pub tables: Vec<TableSnapshot>,
}

#[derive(Debug, Clone)]
pub struct TableSnapshot {
    pub name: String,
    pub columns: Vec<DeclaredColumn>,
    pub path: PathBuf,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SchemaSidecar {
    columns: Vec<SidecarColumn>,
}

/// Delta table property holding the declared Snowflake column types. This is
/// the authoritative schema record: without it a semi-structured column would
/// come back as `VARCHAR` because the Arrow storage type is `Utf8`.
pub const COLUMN_TYPES_PROPERTY: &str = "sfemu.column_types";

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SidecarColumn {
    name: String,
    #[serde(rename = "type")]
    sql_type: String,
}

#[derive(Clone)]
pub struct CatalogStore {
    root: Arc<PathBuf>,
    catalogs: Arc<dyn CatalogProviderList>,
    databases: Arc<RwLock<HashMap<String, Arc<MemoryCatalogProvider>>>>,
    self_ref: OnceLock<Weak<CatalogStore>>,
}

impl CatalogStore {
    pub async fn open(root: PathBuf) -> Result<Self, EmulatorError> {
        std::fs::create_dir_all(&root)?;
        let catalogs = Arc::new(MemoryCatalogProviderList::new());
        let store = Self {
            root: Arc::new(root),
            catalogs,
            databases: Arc::new(RwLock::new(HashMap::new())),
            self_ref: OnceLock::new(),
        };
        store.load_existing().await?;
        Ok(store)
    }

    pub fn catalog_list(&self) -> Arc<dyn CatalogProviderList> {
        Arc::clone(&self.catalogs)
    }

    pub fn root(&self) -> &Path {
        self.root.as_path()
    }

    async fn load_existing(&self) -> Result<(), EmulatorError> {
        let root = Arc::clone(&self.root);
        let mut pending = Vec::new();
        if root.is_dir() {
            for database_entry in std::fs::read_dir(root.as_path())? {
                let database_entry = database_entry?;
                if !database_entry.file_type()?.is_dir() {
                    continue;
                }
                let database = database_entry.file_name().to_string_lossy().to_string();
                for schema_entry in std::fs::read_dir(database_entry.path())? {
                    let schema_entry = schema_entry?;
                    if !schema_entry.file_type()?.is_dir() {
                        continue;
                    }
                    let schema = schema_entry.file_name().to_string_lossy().to_string();
                    for table_entry in std::fs::read_dir(schema_entry.path())? {
                        let table_entry = table_entry?;
                        if !table_entry.file_type()?.is_dir() {
                            continue;
                        }
                        let table = table_entry.file_name().to_string_lossy().to_string();
                        if table_entry.path().join("_delta_log").is_dir() {
                            pending.push((
                                database.clone(),
                                schema.clone(),
                                table,
                                table_entry.path(),
                            ));
                        }
                    }
                }
            }
        }

        for (database, schema, table_name, path) in pending {
            // Open the table once: the declared types live in its metadata and
            // the storage schema comes from the same handle.
            let delta = load_table(&path).await.ok();
            let storage_schema = match &delta {
                Some(table) => table
                    .table_provider()
                    .build()
                    .await
                    .ok()
                    .map(|provider| provider.schema()),
                None => None,
            };
            let columns = delta
                .as_ref()
                .and_then(column_types_from_table)
                .or_else(|| self.read_sidecar(&path))
                .or_else(|| {
                    storage_schema.as_ref().map(|arrow_schema| {
                        arrow_schema
                            .fields()
                            .iter()
                            .map(|field| DeclaredColumn {
                                name: field.name().clone(),
                                snowflake_type: crate::model::types::snowflake_type_for_arrow(
                                    field.data_type(),
                                ),
                            })
                            .collect::<Vec<_>>()
                    })
                });
            let Some(columns) = columns else {
                continue;
            };
            self.ensure_database(&database).await?;
            self.ensure_schema(&database, &schema).await?;
            let provider = match storage_schema {
                Some(storage_schema) => {
                    SnowflakeTable::with_storage_schema(path, columns, storage_schema)?
                }
                None => SnowflakeTable::new(path, columns).await?,
            };
            self.register_table_provider(&database, &schema, &table_name, Arc::new(provider))
                .await?;
        }
        Ok(())
    }

    fn read_sidecar(&self, path: &Path) -> Option<Vec<DeclaredColumn>> {
        let contents = std::fs::read_to_string(path.join(".sfemu_schema.json")).ok()?;
        let sidecar: SchemaSidecar = serde_json::from_str(&contents).ok()?;
        let mut columns = Vec::with_capacity(sidecar.columns.len());
        for column in sidecar.columns {
            let snowflake_type = parse_sql_type(&column.sql_type)?;
            columns.push(DeclaredColumn {
                name: column.name,
                snowflake_type,
            });
        }
        Some(columns)
    }

    /// Rewrite the stored Snowflake column types, used after `ALTER TABLE`.
    pub async fn persist_column_types(&self, path: &Path, columns: &[DeclaredColumn]) {
        let Ok(table) = load_table(path).await else {
            return;
        };
        let properties = HashMap::from([(
            COLUMN_TYPES_PROPERTY.to_string(),
            encode_column_types(columns),
        )]);
        if let Err(error) = table
            .set_tbl_properties()
            .with_properties(properties)
            .with_raise_if_not_exists(false)
            .await
        {
            tracing::warn!("failed to persist column types at {path:?}: {error}");
        }
    }

    pub async fn ensure_database(
        &self,
        database: &str,
    ) -> Result<Arc<MemoryCatalogProvider>, EmulatorError> {
        let key = normalize(database);
        if let Some(existing) = self.databases.read().await.get(&key) {
            return Ok(Arc::clone(existing));
        }
        let mut databases = self.databases.write().await;
        if let Some(existing) = databases.get(&key) {
            return Ok(Arc::clone(existing));
        }
        let catalog = Arc::new(MemoryCatalogProvider::new());
        let _ = self.catalogs.register_catalog(key.clone(), catalog.clone());
        std::fs::create_dir_all(self.root.join(&key))?;
        databases.insert(key.clone(), Arc::clone(&catalog));
        drop(databases);
        let _ = self.register_information_schema(&key).await;
        Ok(catalog)
    }

    pub async fn install_information_schema(self: &Arc<Self>) -> Result<(), EmulatorError> {
        let _ = self.self_ref.set(Arc::downgrade(self));
        for database in self.database_names().await {
            self.register_information_schema(&database).await?;
        }
        Ok(())
    }

    async fn register_information_schema(&self, database: &str) -> Result<(), EmulatorError> {
        let Some(store) = self.self_ref.get().and_then(Weak::upgrade) else {
            return Ok(());
        };
        let key = normalize(database);
        let Some(catalog) = self.databases.read().await.get(&key).cloned() else {
            return Ok(());
        };
        if catalog.schema("information_schema").is_some() {
            return Ok(());
        }
        let schema_provider: Arc<dyn SchemaProvider> = Arc::new(MemorySchemaProvider::new());
        for view in InfoSchemaView::ALL {
            let provider =
                InformationSchemaTable::new(view, database.to_uppercase(), Arc::downgrade(&store));
            schema_provider.register_table(
                view.name().to_lowercase(),
                Arc::new(provider) as Arc<dyn TableProvider>,
            )?;
        }
        let _ = catalog.register_schema("information_schema", schema_provider)?;
        Ok(())
    }

    pub async fn metadata_snapshot(&self) -> CatalogSnapshot {
        let catalogs = self
            .databases
            .read()
            .await
            .iter()
            .map(|(name, catalog)| (name.clone(), Arc::clone(catalog)))
            .collect::<Vec<_>>();
        let mut databases = Vec::with_capacity(catalogs.len());
        for (database_name, catalog) in catalogs {
            let mut schema_names = catalog.schema_names();
            schema_names.sort();
            let mut schemas = Vec::with_capacity(schema_names.len());
            for schema_name in schema_names {
                let mut tables = Vec::new();
                if schema_name != "information_schema"
                    && let Some(provider) = catalog.schema(&schema_name)
                {
                    let mut table_names = provider.table_names();
                    table_names.sort();
                    for table_name in table_names {
                        if let Ok(Some(table_provider)) = provider.table(&table_name).await
                            && let Some(table) = (table_provider.as_ref() as &dyn Any)
                                .downcast_ref::<SnowflakeTable>()
                        {
                            tables.push(TableSnapshot {
                                name: table_name,
                                columns: table.columns().to_vec(),
                                path: table.path().to_path_buf(),
                            });
                        }
                    }
                }
                schemas.push(SchemaSnapshot {
                    name: schema_name,
                    tables,
                });
            }
            databases.push(DatabaseSnapshot {
                name: database_name,
                schemas,
            });
        }
        CatalogSnapshot { databases }
    }

    pub async fn ensure_schema(
        &self,
        database: &str,
        schema: &str,
    ) -> Result<Arc<dyn SchemaProvider>, EmulatorError> {
        let catalog = self.ensure_database(database).await?;
        let schema_key = normalize(schema);
        if let Some(existing) = catalog.schema(&schema_key) {
            return Ok(existing);
        }
        let provider: Arc<dyn SchemaProvider> = Arc::new(MemorySchemaProvider::new());
        let _ = catalog.register_schema(&schema_key, Arc::clone(&provider))?;
        std::fs::create_dir_all(self.database_path(database).join(&schema_key))?;
        Ok(provider)
    }

    pub async fn schema_provider(
        &self,
        database: &str,
        schema: &str,
    ) -> Result<Arc<dyn SchemaProvider>, EmulatorError> {
        self.ensure_schema(database, schema).await
    }

    pub async fn database_names(&self) -> Vec<String> {
        let mut names: Vec<String> = self.databases.read().await.keys().cloned().collect();
        names.sort();
        names
    }

    pub async fn schema_names(&self, database: &str) -> Vec<String> {
        let key = normalize(database);
        let databases = self.databases.read().await;
        if let Some(catalog) = databases.get(&key) {
            let mut names = catalog.schema_names();
            names.sort();
            names
        } else {
            Vec::new()
        }
    }

    pub async fn table_names(&self, database: &str, schema: &str) -> Vec<String> {
        let Ok(provider) = self.schema_provider(database, schema).await else {
            return Vec::new();
        };
        let mut names = provider.table_names();
        names.sort();
        names
    }

    pub async fn table_provider(
        &self,
        database: &str,
        schema: &str,
        table: &str,
    ) -> Result<Arc<dyn TableProvider>, EmulatorError> {
        let schema_provider = self.schema_provider(database, schema).await?;
        schema_provider
            .table(&normalize(table))
            .await?
            .ok_or_else(|| EmulatorError::ObjectNotFound(format!("{database}.{schema}.{table}")))
    }

    pub async fn lookup_table_provider(
        &self,
        database: &str,
        schema: &str,
        table: &str,
    ) -> Option<Arc<dyn TableProvider>> {
        let key = normalize(database);
        let catalog = self.databases.read().await.get(&key).cloned()?;
        let schema_provider = catalog.schema(&normalize(schema))?;
        schema_provider
            .table(&normalize(table))
            .await
            .ok()
            .flatten()
    }

    pub async fn register_table_provider(
        &self,
        database: &str,
        schema: &str,
        table: &str,
        provider: Arc<dyn TableProvider>,
    ) -> Result<(), EmulatorError> {
        let schema_provider = self.ensure_schema(database, schema).await?;
        let key = normalize(table);
        if schema_provider.table_exist(&key) {
            schema_provider.deregister_table(&key)?;
        }
        schema_provider.register_table(key, provider)?;
        Ok(())
    }

    pub async fn create_table(
        &self,
        database: &str,
        schema: &str,
        table: &str,
        columns: Vec<DeclaredColumn>,
        or_replace: bool,
    ) -> Result<(), EmulatorError> {
        if normalize(schema) == "information_schema" {
            return Err(EmulatorError::Unsupported(
                "INFORMATION_SCHEMA is read-only".to_string(),
            ));
        }
        let schema_provider = self.ensure_schema(database, schema).await?;
        let key = normalize(table);
        if schema_provider.table_exist(&key) {
            if !or_replace {
                return Err(EmulatorError::TableExists(format!(
                    "{database}.{schema}.{table}"
                )));
            }
            schema_provider.deregister_table(&key)?;
        }
        let path = self.table_path(database, schema, table);
        if path.exists() {
            std::fs::remove_dir_all(&path)?;
        }
        std::fs::create_dir_all(&path)?;
        let arrow_schema = Arc::new(Schema::new(
            columns
                .iter()
                .flat_map(DeclaredColumn::storage_fields)
                .collect::<Vec<Field>>(),
        ));
        let table_uri = file_url(&path)?;
        let delta = DeltaTable::try_from_url(table_uri).await?;
        let mut builder = delta
            .create()
            .with_table_name(table.to_lowercase())
            .with_raise_if_key_not_exists(false)
            .with_configuration([(COLUMN_TYPES_PROPERTY, Some(encode_column_types(&columns)))]);
        for field in arrow_schema.fields() {
            builder = builder.with_column(
                field.name().clone(),
                delta_data_type(field.data_type())?,
                field.is_nullable(),
                None,
            );
        }
        let _ = builder.await?;
        let provider = SnowflakeTable::new(path, columns).await?;
        schema_provider.register_table(key, Arc::new(provider) as Arc<dyn TableProvider>)?;
        Ok(())
    }

    pub async fn create_table_from_batches(
        &self,
        database: &str,
        schema: &str,
        table: &str,
        columns: Vec<DeclaredColumn>,
        batches: Vec<datafusion::arrow::array::RecordBatch>,
        or_replace: bool,
    ) -> Result<(), EmulatorError> {
        self.create_table(database, schema, table, columns.clone(), or_replace)
            .await?;
        let path = self.table_path(database, schema, table);
        let storage_schema = Arc::new(Schema::new(
            columns
                .iter()
                .flat_map(DeclaredColumn::storage_fields)
                .collect::<Vec<Field>>(),
        ));
        let batches = cast_batches_to_schema(&batches, &storage_schema)?;
        let delta = load_table(&path).await?;
        let _ = delta
            .write(batches)
            .with_save_mode(deltalake::protocol::SaveMode::Overwrite)
            .await?;
        Ok(())
    }

    pub async fn drop_table(
        &self,
        database: &str,
        schema: &str,
        table: &str,
    ) -> Result<bool, EmulatorError> {
        if normalize(schema) == "information_schema" {
            return Err(EmulatorError::Unsupported(
                "INFORMATION_SCHEMA is read-only".to_string(),
            ));
        }
        let schema_provider = self.schema_provider(database, schema).await?;
        let key = normalize(table);
        let removed = schema_provider.deregister_table(&key)?.is_some();
        let path = self.table_path(database, schema, table);
        if path.exists() {
            std::fs::remove_dir_all(path)?;
        }
        Ok(removed)
    }

    pub async fn drop_schema(&self, database: &str, schema: &str) -> Result<bool, EmulatorError> {
        if normalize(schema) == "information_schema" {
            return Err(EmulatorError::Unsupported(
                "INFORMATION_SCHEMA is read-only".to_string(),
            ));
        }
        let key = normalize(database);
        let databases = self.databases.read().await;
        let Some(catalog) = databases.get(&key) else {
            return Ok(false);
        };
        let removed = catalog
            .deregister_schema(&normalize(schema), true)?
            .is_some();
        if removed {
            let path = self.database_path(database).join(normalize(schema));
            if path.exists() {
                std::fs::remove_dir_all(path)?;
            }
        }
        Ok(removed)
    }

    pub async fn drop_database(&self, database: &str) -> Result<bool, EmulatorError> {
        let key = normalize(database);
        let removed = self.databases.write().await.remove(&key).is_some();
        if removed {
            let path = self.root.join(&key);
            if path.exists() {
                std::fs::remove_dir_all(path)?;
            }
            let empty = Arc::new(MemoryCatalogProvider::new());
            let _ = self.catalogs.register_catalog(key, empty);
        }
        Ok(removed)
    }

    pub fn table_path(&self, database: &str, schema: &str, table: &str) -> PathBuf {
        self.database_path(database)
            .join(normalize(schema))
            .join(normalize(table))
    }

    fn database_path(&self, database: &str) -> PathBuf {
        self.root.join(normalize(database))
    }
}

pub fn normalize(identifier: &str) -> String {
    identifier.trim().to_lowercase()
}

fn file_url(path: &Path) -> Result<Url, EmulatorError> {
    Url::from_file_path(path)
        .map_err(|_| EmulatorError::Sql(format!("cannot convert {path:?} to a file URL")))
}

async fn load_table(path: &Path) -> Result<DeltaTable, EmulatorError> {
    let url = file_url(path)?;
    let table = DeltaTable::try_from_url(url).await?;
    Ok(table)
}

pub async fn load_table_for_alter(path: &Path) -> Result<DeltaTable, EmulatorError> {
    load_table(path).await
}

pub async fn delta_stats(path: &Path) -> Option<DeltaStats> {
    let table = load_table(path).await.ok()?;
    let state = table.snapshot().ok()?;
    let last_altered_micros = state
        .version_timestamp(state.version())
        .map(|value| value * 1_000);
    let created_micros = state.version_timestamp(0).map(|value| value * 1_000);
    let batch = state.add_actions_table(false).ok();
    let (row_count, bytes) = match batch {
        Some(batch) => {
            let bytes = batch
                .column_by_name("size_bytes")
                .and_then(|column| {
                    column
                        .as_any()
                        .downcast_ref::<datafusion::arrow::array::Int64Array>()
                })
                .map(|values| values.values().iter().sum::<i64>());
            let row_count = batch
                .schema()
                .fields()
                .iter()
                .find(|field| {
                    field.name() == "num_records" || field.name().starts_with("num_records.")
                })
                .and_then(|field| batch.column_by_name(field.name()))
                .and_then(|column| {
                    column
                        .as_any()
                        .downcast_ref::<datafusion::arrow::array::Int64Array>()
                })
                .map(|values| values.values().iter().sum::<i64>());
            (row_count, bytes)
        }
        None if state.version() == 0 => (Some(0), Some(0)),
        None => (None, None),
    };
    Some(DeltaStats {
        row_count,
        bytes,
        created_micros,
        last_altered_micros,
    })
}

pub fn delta_data_type(data_type: &DataType) -> Result<deltalake::kernel::DataType, EmulatorError> {
    use deltalake::kernel::DataType as DeltaDataType;
    match data_type {
        DataType::Int8 => Ok(DeltaDataType::BYTE),
        DataType::Int16 => Ok(DeltaDataType::SHORT),
        DataType::Int32 => Ok(DeltaDataType::INTEGER),
        DataType::Int64 => Ok(DeltaDataType::LONG),
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 => Ok(DeltaDataType::LONG),
        DataType::UInt64 => {
            DeltaDataType::decimal(20, 0).map_err(|error| EmulatorError::Sql(error.to_string()))
        }
        DataType::Float32 | DataType::Float64 => Ok(DeltaDataType::DOUBLE),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Ok(DeltaDataType::STRING),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
            Ok(DeltaDataType::BINARY)
        }
        DataType::Boolean => Ok(DeltaDataType::BOOLEAN),
        DataType::Date32 | DataType::Date64 => Ok(DeltaDataType::DATE),
        DataType::Decimal128(precision, scale) => {
            DeltaDataType::decimal(*precision, (*scale).max(0) as u8)
                .map_err(|error| EmulatorError::Sql(error.to_string()))
        }
        DataType::Timestamp(unit, timezone) => {
            use datafusion::arrow::datatypes::TimeUnit;
            match (unit, timezone.is_some()) {
                (TimeUnit::Nanosecond, true) => Ok(DeltaDataType::TIMESTAMP_NANOS),
                (TimeUnit::Nanosecond, false) => Ok(DeltaDataType::TIMESTAMP_NANOS_NTZ),
                (_, true) => Ok(DeltaDataType::TIMESTAMP),
                (_, false) => Ok(DeltaDataType::TIMESTAMP_NTZ),
            }
        }
        other => Err(EmulatorError::Unsupported(format!(
            "Arrow type {other} cannot be stored in Delta Lake"
        ))),
    }
}

fn cast_batches_to_schema(
    batches: &[datafusion::arrow::array::RecordBatch],
    schema: &Schema,
) -> Result<Vec<datafusion::arrow::array::RecordBatch>, EmulatorError> {
    let mut output = Vec::with_capacity(batches.len());
    for batch in batches {
        let mut arrays = Vec::with_capacity(schema.fields().len());
        for field in schema.fields() {
            let column = batch.column_by_name(field.name()).ok_or_else(|| {
                EmulatorError::Sql(format!(
                    "column '{}' is missing from the CTAS result",
                    field.name()
                ))
            })?;
            arrays.push(if column.data_type() == field.data_type() {
                Arc::clone(column)
            } else {
                datafusion::arrow::compute::cast(column, field.data_type())?
            });
        }
        output.push(datafusion::arrow::array::RecordBatch::try_new(
            Arc::new(schema.clone()),
            arrays,
        )?);
    }
    Ok(output)
}

pub fn delta_struct_field(field: &Field) -> Result<deltalake::kernel::StructField, EmulatorError> {
    Ok(deltalake::kernel::StructField::new(
        field.name().clone(),
        delta_data_type(field.data_type())?,
        field.is_nullable(),
    ))
}

fn encode_column_types(columns: &[DeclaredColumn]) -> String {
    let sidecar = SchemaSidecar {
        columns: columns
            .iter()
            .map(|column| SidecarColumn {
                name: column.name.clone(),
                sql_type: column.snowflake_type.sql_type(),
            })
            .collect(),
    };
    serde_json::to_string(&sidecar).unwrap_or_else(|_| "{\"columns\":[]}".to_string())
}

fn decode_column_types(text: &str) -> Option<Vec<DeclaredColumn>> {
    let sidecar: SchemaSidecar = serde_json::from_str(text).ok()?;
    let mut columns = Vec::with_capacity(sidecar.columns.len());
    for column in sidecar.columns {
        let snowflake_type = parse_sql_type(&column.sql_type)?;
        columns.push(DeclaredColumn {
            name: column.name,
            snowflake_type,
        });
    }
    Some(columns)
}

/// Read the declared Snowflake types from an already-loaded table's Delta
/// properties.
///
/// The kernel keeps `Metadata::configuration` private, but the metadata action
/// is `Serialize`d as camelCase JSON, so a round-trip exposes it.
fn column_types_from_table(table: &DeltaTable) -> Option<Vec<DeclaredColumn>> {
    let snapshot = table.snapshot().ok()?;
    let value = serde_json::to_value(snapshot.metadata()).ok()?;
    let encoded = value
        .get("configuration")?
        .get(COLUMN_TYPES_PROPERTY)?
        .as_str()?;
    decode_column_types(encoded)
}

fn parse_sql_type(sql_type: &str) -> Option<SnowflakeType> {
    let dialect = datafusion::sql::sqlparser::dialect::SnowflakeDialect {};
    let sql = format!("CREATE TABLE t (c {sql_type})");
    let statements = datafusion::sql::sqlparser::parser::Parser::parse_sql(&dialect, &sql).ok()?;
    let datafusion::sql::sqlparser::ast::Statement::CreateTable(create) = statements.first()?
    else {
        return None;
    };
    let column = create.columns.first()?;
    SnowflakeType::from_sql(&column.data_type).ok()
}
