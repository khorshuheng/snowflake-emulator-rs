//! Session-scoped `TEMPORARY` tables.
//!
//! Snowflake temporary tables live for the life of the session and are not
//! visible to other sessions. The emulator keeps them in a separate Delta root
//! (`<storage>/.sf_temp/<session id>/...`) keyed by a server-minted session
//! identity, so they never mix with permanent data and a client token can never
//! influence the path. They are exposed to the session's DataFusion context
//! through a catalog overlay that shadows the shared catalogs.

use std::any::Any;
use std::collections::HashMap;
use std::fmt::Debug;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock, Weak};

use async_trait::async_trait;
use datafusion::catalog::memory::MemoryCatalogProvider;
use datafusion::catalog::{CatalogProvider, CatalogProviderList, SchemaProvider};
use datafusion::common::{DataFusionError, Result as DfResult};
use datafusion::datasource::TableProvider;

use crate::catalog::{FunctionDefinition, ProcedureDefinition};
use crate::error::EmulatorError;
use crate::model::types::DeclaredColumn;

use super::{
    CatalogStore, SnowflakeTable, TableProperties, TxnStore, copy_dir, create_delta_table,
    information_schema_provider, normalize, write_batches, write_schema_sidecar,
};

/// Root directory (relative to the storage path) holding session temp tables.
pub const TEMP_ROOT: &str = ".sf_temp";

#[derive(Debug)]
pub struct TempStore {
    root: PathBuf,
    databases: RwLock<HashMap<String, Arc<MemoryCatalogProvider>>>,
    /// `TEMP FUNCTION` definitions: `"<db>.<schema>"` -> signature ->
    /// definition. Session-scoped like a temporary table: never written to the
    /// storage root, gone when the session ends, and dropped with the namespace
    /// it was created in.
    functions: RwLock<HashMap<String, HashMap<String, FunctionDefinition>>>,
    /// `TEMP PROCEDURE` definitions: `"<db>.<schema>"` -> signature ->
    /// definition, session-scoped like temporary functions.
    procedures: RwLock<HashMap<String, HashMap<String, ProcedureDefinition>>>,
    /// Number of requests currently using this namespace. Namespace drops skip
    /// active sessions instead of deleting files under a running scan.
    active: Arc<AtomicUsize>,
}

impl TempStore {
    pub fn new(root: PathBuf) -> Self {
        Self {
            root,
            databases: RwLock::new(HashMap::new()),
            functions: RwLock::new(HashMap::new()),
            procedures: RwLock::new(HashMap::new()),
            active: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Shared with the session's lease counter, so a namespace drop can tell
    /// whether a statement is in flight.
    pub fn active(&self) -> Arc<AtomicUsize> {
        Arc::clone(&self.active)
    }

    pub fn is_active(&self) -> bool {
        self.active.load(Ordering::Acquire) != 0
    }

    pub fn database(&self, name: &str) -> Option<Arc<MemoryCatalogProvider>> {
        self.databases.read().ok()?.get(&normalize(name)).cloned()
    }

    pub fn path(&self, database: &str, schema: &str, table: &str) -> PathBuf {
        self.root
            .join(normalize(database))
            .join(normalize(schema))
            .join(normalize(table))
    }

    pub async fn create_table(
        &self,
        database: &str,
        schema: &str,
        table: &str,
        columns: Vec<DeclaredColumn>,
        properties: TableProperties,
        or_replace: bool,
    ) -> Result<(), EmulatorError> {
        super::CatalogStore::validate_table_path(database, schema, table)?;
        if columns.is_empty() {
            return Err(EmulatorError::Unsupported(format!(
                "no columns were defined for temporary table {table}"
            )));
        }
        let schema_provider = self.ensure_schema(database, schema)?;
        let key = normalize(table);
        if let Some(existing) = schema_provider.table(&key).await? {
            if !super::is_emulator_table(&existing) {
                return Err(EmulatorError::ObjectExistsAs {
                    name: properties.display(table),
                    kind: "VIEW",
                });
            }
            if !or_replace {
                return Err(EmulatorError::ObjectExists(properties.display(table)));
            }
            schema_provider.deregister_table(&key)?;
        }
        let path = self.path(database, schema, table);
        if path.exists() {
            std::fs::remove_dir_all(&path)?;
        }
        create_delta_table(&path, &columns, table).await?;
        write_schema_sidecar(&path, &columns, &properties)?;
        let provider = SnowflakeTable::new(path, columns, properties).await?;
        schema_provider.register_table(key, Arc::new(provider) as Arc<dyn TableProvider>)?;
        Ok(())
    }

    pub async fn create_table_from_batches(
        &self,
        database: &str,
        schema: &str,
        table: &str,
        columns: Vec<DeclaredColumn>,
        properties: TableProperties,
        batches: Vec<datafusion::arrow::array::RecordBatch>,
        or_replace: bool,
    ) -> Result<(), EmulatorError> {
        self.create_table(
            database,
            schema,
            table,
            columns.clone(),
            properties,
            or_replace,
        )
        .await?;
        let path = self.path(database, schema, table);
        if let Err(error) = write_batches(&path, &columns, &batches).await {
            let _ = self.drop_table(database, schema, table).await;
            return Err(error);
        }
        Ok(())
    }

    pub async fn clone_table(
        &self,
        database: &str,
        schema: &str,
        table: &str,
        source: &Path,
        columns: Vec<DeclaredColumn>,
        properties: TableProperties,
        or_replace: bool,
    ) -> Result<(), EmulatorError> {
        super::CatalogStore::validate_table_path(database, schema, table)?;
        let schema_provider = self.ensure_schema(database, schema)?;
        let key = normalize(table);
        if let Some(existing) = schema_provider.table(&key).await? {
            if !super::is_emulator_table(&existing) {
                return Err(EmulatorError::ObjectExistsAs {
                    name: properties.display(table),
                    kind: "VIEW",
                });
            }
            if !or_replace {
                return Err(EmulatorError::ObjectExists(properties.display(table)));
            }
            schema_provider.deregister_table(&key)?;
        }
        let path = self.path(database, schema, table);
        if path.exists() {
            std::fs::remove_dir_all(&path)?;
        }
        copy_dir(source, &path)?;
        write_schema_sidecar(&path, &columns, &properties)?;
        let provider = SnowflakeTable::new(path, columns, properties).await?;
        schema_provider.register_table(key, Arc::new(provider) as Arc<dyn TableProvider>)?;
        Ok(())
    }

    /// Rebuild a temporary table's registration after a metadata-only change.
    pub async fn update_table_metadata(
        &self,
        database: &str,
        schema: &str,
        table: &str,
        columns: Vec<DeclaredColumn>,
        properties: TableProperties,
    ) -> Result<(), EmulatorError> {
        let path = self.path(database, schema, table);
        write_schema_sidecar(&path, &columns, &properties)?;
        let provider = SnowflakeTable::new(path, columns, properties).await?;
        self.register_table(database, schema, table, Arc::new(provider))
    }

    /// Move a temporary table to another name (or schema) inside this session.
    pub async fn move_table(
        &self,
        from_database: &str,
        from_schema: &str,
        from_table: &str,
        to_database: &str,
        to_schema: &str,
        to_table: &str,
        properties: TableProperties,
    ) -> Result<(), EmulatorError> {
        super::CatalogStore::validate_table_path(to_database, to_schema, to_table)?;
        let source = self
            .table_provider(from_database, from_schema, from_table)
            .await
            .ok_or_else(|| {
                EmulatorError::ObjectNotFound(format!("{from_database}.{from_schema}.{from_table}"))
            })?;
        let columns = (source.as_ref() as &dyn Any)
            .downcast_ref::<SnowflakeTable>()
            .map(|table| table.columns().to_vec())
            .ok_or_else(|| {
                EmulatorError::Unsupported("only Delta-backed tables can be renamed".to_string())
            })?;
        let target_provider = self.ensure_schema(to_database, to_schema)?;
        if target_provider.table(&normalize(to_table)).await?.is_some() {
            return Err(EmulatorError::ObjectExists(properties.display(to_table)));
        }
        let from_path = self.path(from_database, from_schema, from_table);
        let to_path = self.path(to_database, to_schema, to_table);
        if let Some(catalog) = self.database(from_database)
            && let Some(schema_provider) = catalog.schema(&normalize(from_schema))
        {
            schema_provider.deregister_table(&normalize(from_table))?;
        }
        if let Some(parent) = to_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::rename(from_path, &to_path)?;
        write_schema_sidecar(&to_path, &columns, &properties)?;
        let provider = SnowflakeTable::new(to_path, columns, properties).await?;
        self.register_table(to_database, to_schema, to_table, Arc::new(provider))
    }

    /// Replace the provider registered for an existing temporary table.
    pub fn register_table(
        &self,
        database: &str,
        schema: &str,
        table: &str,
        provider: Arc<dyn TableProvider>,
    ) -> Result<(), EmulatorError> {
        super::CatalogStore::validate_table_path(database, schema, table)?;
        let schema_provider = self.ensure_schema(database, schema)?;
        let key = normalize(table);
        if schema_provider.table_exist(&key) {
            schema_provider.deregister_table(&key)?;
        }
        schema_provider.register_table(key, provider)?;
        Ok(())
    }

    pub async fn drop_table(
        &self,
        database: &str,
        schema: &str,
        table: &str,
    ) -> Result<bool, EmulatorError> {
        super::CatalogStore::validate_table_path(database, schema, table)?;
        let Some(catalog) = self.database(database) else {
            return Ok(false);
        };
        let Some(schema_provider) = catalog.schema(normalize(schema).as_str()) else {
            return Ok(false);
        };
        let removed = schema_provider
            .deregister_table(normalize(table).as_str())?
            .is_some();
        let path = self.path(database, schema, table);
        if path.exists() {
            std::fs::remove_dir_all(path)?;
        }
        Ok(removed)
    }

    pub fn table_names(&self, database: &str, schema: &str) -> Vec<String> {
        let Some(catalog) = self.database(database) else {
            return Vec::new();
        };
        let Some(schema_provider) = catalog.schema(&normalize(schema)) else {
            return Vec::new();
        };
        let mut names = schema_provider.table_names();
        names.sort();
        names
    }

    pub async fn table_provider(
        &self,
        database: &str,
        schema: &str,
        table: &str,
    ) -> Option<Arc<dyn TableProvider>> {
        let catalog = self.database(database)?;
        let schema_provider = catalog.schema(normalize(schema).as_str())?;
        schema_provider
            .table(normalize(table).as_str())
            .await
            .ok()
            .flatten()
    }

    /// Store (or replace) a session-scoped function. `false` when the signature
    /// already exists and `replace` is unset.
    pub fn define_function(
        &self,
        database: &str,
        schema: &str,
        definition: FunctionDefinition,
        replace: bool,
    ) -> Result<bool, EmulatorError> {
        // A temporary object makes this session's namespace exist for the
        // database, which is what makes the session-aware metadata views overlay
        // it (`SessionCatalogList::catalog`).
        self.ensure_schema(database, schema)?;
        let key = function_schema_key(database, schema);
        let signature = definition.signature_key();
        let mut functions = self.functions.write().map_err(|_| {
            EmulatorError::Sql("the temporary function namespace is poisoned".to_string())
        })?;
        let schema_functions = functions.entry(key).or_default();
        if !replace && schema_functions.contains_key(&signature) {
            return Ok(false);
        }
        schema_functions.insert(signature, definition);
        Ok(true)
    }

    pub fn function_definition(
        &self,
        database: &str,
        schema: &str,
        signature: &str,
    ) -> Option<FunctionDefinition> {
        let functions = self.functions.read().ok()?;
        functions
            .get(&function_schema_key(database, schema))
            .and_then(|schema_functions| schema_functions.get(signature))
            .cloned()
    }

    /// Every session-scoped function of a schema.
    pub fn function_definitions(&self, database: &str, schema: &str) -> Vec<FunctionDefinition> {
        let Ok(functions) = self.functions.read() else {
            return Vec::new();
        };
        let mut definitions = functions
            .get(&function_schema_key(database, schema))
            .map(|schema_functions| schema_functions.values().cloned().collect::<Vec<_>>())
            .unwrap_or_default();
        definitions.sort_by_key(FunctionDefinition::call_signature);
        definitions
    }

    /// Remove one session-scoped function. `true` when it existed.
    pub fn drop_function(&self, database: &str, schema: &str, signature: &str) -> bool {
        let Ok(mut functions) = self.functions.write() else {
            return false;
        };
        functions
            .get_mut(&function_schema_key(database, schema))
            .and_then(|schema_functions| schema_functions.remove(signature))
            .is_some()
    }

    /// Apply `change` to one session-scoped overload. `false` when it is absent.
    pub fn update_function(
        &self,
        database: &str,
        schema: &str,
        signature: &str,
        change: impl FnOnce(&mut FunctionDefinition),
    ) -> bool {
        let Ok(mut functions) = self.functions.write() else {
            return false;
        };
        let Some(definition) = functions
            .get_mut(&function_schema_key(database, schema))
            .and_then(|schema_functions| schema_functions.get_mut(signature))
        else {
            return false;
        };
        change(definition);
        definition.touch();
        true
    }

    /// Move one session-scoped overload to a new name.
    pub fn rename_function(
        &self,
        database: &str,
        schema: &str,
        signature: &str,
        new_name: &str,
    ) -> Result<bool, EmulatorError> {
        let mut functions = self.functions.write().map_err(|_| {
            EmulatorError::Sql("the temporary function namespace is poisoned".to_string())
        })?;
        let Some(schema_functions) = functions.get_mut(&function_schema_key(database, schema))
        else {
            // No session-scoped function of that schema: the catalog owns it.
            return Ok(false);
        };
        let Some(mut moved) = schema_functions.remove(signature) else {
            return Ok(false);
        };
        moved.name = new_name.to_string();
        moved.touch();
        let destination_signature = moved.signature_key();
        if schema_functions.contains_key(&destination_signature) {
            // Put it back: the rename did not happen.
            schema_functions.insert(signature.to_string(), moved);
            return Err(EmulatorError::ObjectExists(new_name.to_string()));
        }
        schema_functions.insert(destination_signature, moved);
        Ok(true)
    }

    // -- temporary procedures ------------------------------------------------

    pub fn define_procedure(
        &self,
        database: &str,
        schema: &str,
        definition: ProcedureDefinition,
        replace: bool,
    ) -> Result<bool, EmulatorError> {
        self.ensure_schema(database, schema)?;
        let key = function_schema_key(database, schema);
        let signature = definition.signature_key();
        let mut procedures = self.procedures.write().map_err(|_| {
            EmulatorError::Sql("the temporary procedure namespace is poisoned".to_string())
        })?;
        let schema_procedures = procedures.entry(key).or_default();
        if !replace && schema_procedures.contains_key(&signature) {
            return Ok(false);
        }
        schema_procedures.insert(signature, definition);
        Ok(true)
    }

    pub fn procedure_definition(
        &self,
        database: &str,
        schema: &str,
        signature: &str,
    ) -> Option<ProcedureDefinition> {
        let procedures = self.procedures.read().ok()?;
        procedures
            .get(&function_schema_key(database, schema))
            .and_then(|items| items.get(signature))
            .cloned()
    }

    pub fn procedure_definitions(&self, database: &str, schema: &str) -> Vec<ProcedureDefinition> {
        let Ok(procedures) = self.procedures.read() else {
            return Vec::new();
        };
        let mut definitions = procedures
            .get(&function_schema_key(database, schema))
            .map(|items| items.values().cloned().collect::<Vec<_>>())
            .unwrap_or_default();
        definitions.sort_by_key(ProcedureDefinition::call_signature);
        definitions
    }

    pub fn drop_procedure(&self, database: &str, schema: &str, signature: &str) -> bool {
        let Ok(mut procedures) = self.procedures.write() else {
            return false;
        };
        procedures
            .get_mut(&function_schema_key(database, schema))
            .and_then(|items| items.remove(signature))
            .is_some()
    }

    pub fn update_procedure(
        &self,
        database: &str,
        schema: &str,
        signature: &str,
        change: impl FnOnce(&mut ProcedureDefinition),
    ) -> bool {
        let Ok(mut procedures) = self.procedures.write() else {
            return false;
        };
        let Some(definition) = procedures
            .get_mut(&function_schema_key(database, schema))
            .and_then(|items| items.get_mut(signature))
        else {
            return false;
        };
        change(definition);
        definition.touch();
        true
    }

    pub fn rename_procedure(
        &self,
        database: &str,
        schema: &str,
        signature: &str,
        new_name: &str,
    ) -> Result<bool, EmulatorError> {
        let mut procedures = self.procedures.write().map_err(|_| {
            EmulatorError::Sql("the temporary procedure namespace is poisoned".to_string())
        })?;
        let Some(schema_procedures) =
            procedures.get_mut(&function_schema_key(database, schema))
        else {
            return Ok(false);
        };
        let Some(mut moved) = schema_procedures.remove(signature) else {
            return Ok(false);
        };
        moved.name = new_name.to_string();
        moved.touch();
        let destination_signature = moved.signature_key();
        if schema_procedures.contains_key(&destination_signature) {
            schema_procedures.insert(signature.to_string(), moved);
            return Err(EmulatorError::ObjectExists(new_name.to_string()));
        }
        schema_procedures.insert(destination_signature, moved);
        Ok(true)
    }

    /// Remove the temporary tables of one schema, used by `DROP SCHEMA`.
    pub fn drop_schema(&self, database: &str, schema: &str) -> Result<(), EmulatorError> {
        super::validate_path_identifier("database", database)?;
        super::validate_path_identifier("schema", schema)?;
        if let Ok(mut functions) = self.functions.write() {
            functions.remove(&function_schema_key(database, schema));
        }
        if let Ok(mut procedures) = self.procedures.write() {
            procedures.remove(&function_schema_key(database, schema));
        }
        let database_key = normalize(database);
        let schema_key = normalize(schema);
        if let Some(catalog) = self.database(&database_key) {
            let _ = catalog.deregister_schema(&schema_key, true);
        }
        let path = self.root.join(&database_key).join(&schema_key);
        if path.exists() {
            std::fs::remove_dir_all(path)?;
        }
        Ok(())
    }

    /// Remove the temporary tables of one database, used by `DROP DATABASE`.
    pub fn drop_database(&self, database: &str) -> Result<(), EmulatorError> {
        super::validate_path_identifier("database", database)?;
        let prefix = format!("{}.", normalize(database));
        if let Ok(mut functions) = self.functions.write() {
            functions.retain(|key, _| !key.starts_with(&prefix));
        }
        if let Ok(mut procedures) = self.procedures.write() {
            procedures.retain(|key, _| !key.starts_with(&prefix));
        }
        let database_key = normalize(database);
        if let Ok(mut databases) = self.databases.write() {
            databases.remove(&database_key);
        }
        let path = self.root.join(&database_key);
        if path.exists() {
            std::fs::remove_dir_all(path)?;
        }
        Ok(())
    }

    /// Remove every temporary table and function of this session.
    pub fn drop_all(&self) {
        if self.root.exists() {
            let _ = std::fs::remove_dir_all(&self.root);
        }
        if let Ok(mut databases) = self.databases.write() {
            databases.clear();
        }
        if let Ok(mut functions) = self.functions.write() {
            functions.clear();
        }
        if let Ok(mut procedures) = self.procedures.write() {
            procedures.clear();
        }
    }

    /// A name for this session's temporary namespace, which keeps a temporary
    /// table's transaction claim apart from a permanent table of the same name.
    /// No database name can contain `/`, so the two can never be equal.
    pub fn claim_namespace(&self) -> String {
        match self.root.file_name() {
            Some(identity) => format!(".sf_temp/{}", identity.to_string_lossy()),
            None => ".sf_temp".to_string(),
        }
    }

    /// The temporary catalog for a database, created if this session has none.
    ///
    /// The transaction overlay needs a stable catalog even when the session has
    /// no temporary table yet: `register_table` (a merge's in-memory table, a
    /// stage relation) must land in a provider that outlives the lookup.
    pub fn database_or_create(&self, database: &str) -> Option<Arc<MemoryCatalogProvider>> {
        let key = normalize(database);
        if let Some(catalog) = self
            .databases
            .read()
            .ok()
            .and_then(|databases| databases.get(&key).cloned())
        {
            return Some(catalog);
        }
        let catalog = Arc::new(MemoryCatalogProvider::new());
        self.databases
            .write()
            .ok()?
            .insert(key, Arc::clone(&catalog));
        Some(catalog)
    }

    /// The temporary schema provider for a database/schema, created if absent.
    pub fn namespace(&self, database: &str, schema: &str) -> Option<Arc<dyn SchemaProvider>> {
        self.ensure_schema(database, schema).ok()
    }

    fn ensure_schema(
        &self,
        database: &str,
        schema: &str,
    ) -> Result<Arc<dyn SchemaProvider>, EmulatorError> {
        let key = normalize(database);
        if let Some(catalog) = self
            .databases
            .read()
            .ok()
            .and_then(|databases| databases.get(&key).cloned())
        {
            return self.schema_of(catalog.as_ref(), schema);
        }
        let catalog = Arc::new(MemoryCatalogProvider::new());
        let _ = self
            .databases
            .write()
            .map(|mut databases| databases.insert(key.clone(), catalog.clone()));
        self.schema_of(catalog.as_ref(), schema)
    }

    fn schema_of(
        &self,
        catalog: &MemoryCatalogProvider,
        schema: &str,
    ) -> Result<Arc<dyn SchemaProvider>, EmulatorError> {
        let schema_key = normalize(schema);
        if let Some(schema) = catalog.schema(&schema_key) {
            return Ok(schema);
        }
        let provider = Arc::new(datafusion::catalog::memory::MemorySchemaProvider::new());
        let _ = catalog.register_schema(&schema_key, provider.clone());
        Ok(provider)
    }
}

/// A `CatalogProviderList` that overlays one session's temporary tables on top
/// of the shared catalogs.
#[derive(Debug)]
pub struct SessionCatalogList {
    base: Arc<dyn CatalogProviderList>,
    temp: Arc<TempStore>,
    txn: Arc<TxnStore>,
    catalog: Weak<CatalogStore>,
}

impl SessionCatalogList {
    pub fn new(
        base: Arc<dyn CatalogProviderList>,
        temp: Arc<TempStore>,
        txn: Arc<TxnStore>,
        catalog: Weak<CatalogStore>,
    ) -> Self {
        Self {
            base,
            temp,
            txn,
            catalog,
        }
    }
}

impl CatalogProviderList for SessionCatalogList {
    fn register_catalog(
        &self,
        name: String,
        catalog: Arc<dyn CatalogProvider>,
    ) -> Option<Arc<dyn CatalogProvider>> {
        self.base.register_catalog(name, catalog)
    }

    fn catalog_names(&self) -> Vec<String> {
        self.base.catalog_names()
    }

    fn catalog(&self, name: &str) -> Option<Arc<dyn CatalogProvider>> {
        let base = self.base.catalog(name);
        let temp = self.temp.database(name);
        let overlay = |base: Arc<dyn CatalogProvider>, temp: Arc<MemoryCatalogProvider>| {
            Arc::new(TempCatalog {
                base,
                temp,
                store: Arc::clone(&self.temp),
                txn: Arc::clone(&self.txn),
                catalog: self.catalog.clone(),
                name: name.to_string(),
            }) as Arc<dyn CatalogProvider>
        };
        match (base, temp) {
            (Some(base), Some(temp)) => Some(overlay(base, temp)),
            // A database with staged tables needs the overlay even when this
            // session has no temporary table in it: without it the query plans
            // against the tables other sessions read.
            (Some(base), None) if self.txn.covers_database(name) => self
                .temp
                .database_or_create(name)
                .map(|temp| overlay(base, temp)),
            (None, Some(temp)) => Some(temp as Arc<dyn CatalogProvider>),
            (base, _) => base,
        }
    }
}

/// Catalog view where temporary "schemas" shadow the shared ones.
#[derive(Debug)]
struct TempCatalog {
    base: Arc<dyn CatalogProvider>,
    temp: Arc<MemoryCatalogProvider>,
    store: Arc<TempStore>,
    /// Staged tables of an open transaction, which shadow both `temp` and
    /// `base` for this session only.
    txn: Arc<TxnStore>,
    catalog: Weak<CatalogStore>,
    name: String,
}

impl CatalogProvider for TempCatalog {
    fn schema_names(&self) -> Vec<String> {
        let mut names = self.base.schema_names();
        for name in self.temp.schema_names() {
            if !names.contains(&name) {
                names.push(name);
            }
        }
        names
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        // The metadata views are rebuilt per session so that the querying
        // session's temporary tables show up in them and other sessions keep
        // seeing only the shared tables.
        if name == "information_schema"
            && let Some(catalog) = self.catalog.upgrade()
        {
            let temp = Some(Arc::clone(&self.store));
            return information_schema_provider(&self.name, &catalog, temp).ok();
        }
        let overlay = |base: Arc<dyn SchemaProvider>, temp: Arc<dyn SchemaProvider>| {
            Arc::new(TempSchema {
                base,
                temp,
                txn: Arc::clone(&self.txn),
                database: self.name.clone(),
                schema: name.to_string(),
            }) as Arc<dyn SchemaProvider>
        };
        match (self.base.schema(name), self.temp.schema(name)) {
            (Some(base), Some(temp)) => Some(overlay(base, temp)),
            // A staged table has to be visible even when this session has no
            // temporary table in the schema: without the overlay the query would
            // plan against the table other sessions read.
            (Some(base), None) if !self.txn.table_names(&self.name, name).is_empty() => self
                .store
                .namespace(&self.name, name)
                .map(|temp| overlay(base, temp)),
            // The temporary namespace may outlive the shared database/schema
            // (for example a namespace drop skipped because the session was
            // active). Keep the temporary schema visible in that case.
            (_, Some(temp)) => Some(temp),
            (base, None) => base,
        }
    }

    fn register_schema(
        &self,
        name: &str,
        schema: Arc<dyn SchemaProvider>,
    ) -> DfResult<Option<Arc<dyn SchemaProvider>>> {
        self.base.register_schema(name, schema)
    }

    fn deregister_schema(
        &self,
        name: &str,
        cascade: bool,
    ) -> DfResult<Option<Arc<dyn SchemaProvider>>> {
        self.base.deregister_schema(name, cascade)
    }
}

/// Schema view where temporary tables shadow the shared ones.
#[derive(Debug)]
struct TempSchema {
    base: Arc<dyn SchemaProvider>,
    temp: Arc<dyn SchemaProvider>,
    txn: Arc<TxnStore>,
    database: String,
    schema: String,
}

#[async_trait]
impl SchemaProvider for TempSchema {
    fn table_names(&self) -> Vec<String> {
        let mut names = self.base.table_names();
        for name in self.temp.table_names() {
            if !names.contains(&name) {
                names.push(name);
            }
        }
        for name in self.txn.table_names(&self.database, &self.schema) {
            if !names.contains(&name) {
                names.push(name);
            }
        }
        names
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>, DataFusionError> {
        // A table staged by this session's open transaction shadows every other
        // view of it: reads see the transaction's own writes, and a write lands
        // in the staged copy instead of the table other sessions read.
        if let Some(table) = self.txn.provider(&self.database, &self.schema, name) {
            return Ok(Some(table));
        }
        match self.temp.table(name).await? {
            Some(table) => Ok(Some(table)),
            None => self.base.table(name).await,
        }
    }

    fn register_table(
        &self,
        name: String,
        table: Arc<dyn TableProvider>,
    ) -> DfResult<Option<Arc<dyn TableProvider>>> {
        self.temp.register_table(name, table)
    }

    fn deregister_table(&self, name: &str) -> DfResult<Option<Arc<dyn TableProvider>>> {
        match self.temp.deregister_table(name)? {
            Some(table) => Ok(Some(table)),
            None => self.base.deregister_table(name),
        }
    }

    fn table_exist(&self, name: &str) -> bool {
        self.temp.table_exist(name) || self.base.table_exist(name)
    }
}

/// Remove leftover temporary tables from a previous run.
/// `"<db>.<schema>"` key of the session-scoped function map.
fn function_schema_key(database: &str, schema: &str) -> String {
    format!("{}.{}", normalize(database), normalize(schema))
}

pub fn purge(root: &Path) {
    let temp = root.join(TEMP_ROOT);
    if temp.exists() {
        let _ = std::fs::remove_dir_all(temp);
    }
}
