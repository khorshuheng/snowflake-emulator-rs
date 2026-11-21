pub mod bindings;
mod flatten_rewrite;
mod insert_rewrite;
mod json_rewrite;
mod json_udf;
pub mod session;
mod tz_rewrite;
mod tz_udf;

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, RecordBatch, StringArray};
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::{ParamValues, TableReference};
use datafusion::dataframe::DataFrame;
use datafusion::logical_expr::{Expr as LogicalExpr, LogicalPlan};
use datafusion::sql::sqlparser::ast::{
    AlterTableOperation, ColumnDef, Expr as SqlExpr, ObjectName, ObjectType, SchemaName, Set,
    SetExpr, Statement, TableFactor, Use, Value as SqlValue,
    helpers::key_value_options::{KeyValueOption, KeyValueOptionKind, KeyValueOptions},
};
use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
use datafusion::sql::sqlparser::parser::Parser;
use serde_json::Value;
use uuid::Uuid;

use crate::catalog::{CatalogStore, SnowflakeTable};
use crate::error::EmulatorError;
use crate::model::result::{QueryResult, StatementKind};
use crate::model::types::{
    DeclaredColumn, HIDDEN_OFFSET_PREFIX, ResultColumn, SnowflakeType, TimestampTypeMapping,
    snowflake_name,
};

use self::bindings::{
    DecodedBindings, decode_bindings, named_params, positional_params, rewrite_parameters,
};
use self::session::Session;

#[derive(Clone)]
pub struct Engine {
    catalog: Arc<CatalogStore>,
}

pub struct ExecuteRequest<'a> {
    pub sql: &'a str,
    pub bindings: Option<&'a Value>,
    pub describe_only: bool,
    pub multi_statement_count: Option<usize>,
    pub timezone: Option<String>,
}

impl Engine {
    pub fn new(catalog: Arc<CatalogStore>) -> Self {
        Self { catalog }
    }

    pub fn catalog(&self) -> &Arc<CatalogStore> {
        &self.catalog
    }

    pub async fn execute(
        &self,
        session: &mut Session,
        request: ExecuteRequest<'_>,
    ) -> Result<QueryResult, EmulatorError> {
        let dialect = SnowflakeDialect {};
        let normalized = normalize_json_path_quotes(&normalize_timestamp_tz_literals(request.sql));
        let statements = Parser::parse_sql(&dialect, &normalized)?;
        if statements.is_empty() {
            return Ok(QueryResult::empty(
                Uuid::new_v4().to_string(),
                StatementKind::Unknown,
            ));
        }
        check_multi_statement_count(statements.len(), request.multi_statement_count)?;

        if let Some(timezone) = &request.timezone {
            let escaped = timezone.replace('\'', "''");
            let _ = session
                .context
                .sql(&format!("SET datafusion.execution.time_zone = '{escaped}'"))
                .await;
        }

        let mut last = None;
        for statement in &statements {
            last = Some(self.execute_statement(session, statement, &request).await?);
        }
        if request.timezone.is_some() {
            let escaped = session.timezone.replace('\'', "''");
            let _ = session
                .context
                .sql(&format!("SET datafusion.execution.time_zone = '{escaped}'"))
                .await;
        }
        let mut last = last.expect("at least one statement was parsed");
        last.timezone = Some(session.timezone.clone());
        Ok(last)
    }

    async fn execute_statement(
        &self,
        session: &mut Session,
        statement: &Statement,
        request: &ExecuteRequest<'_>,
    ) -> Result<QueryResult, EmulatorError> {
        let kind = StatementKind::from_statement(statement);
        if request.describe_only {
            return self
                .describe_statement(session, statement, kind, request)
                .await;
        }

        match statement {
            Statement::Use(use_statement) => self.execute_use(session, use_statement).await,
            Statement::CreateDatabase {
                db_name,
                if_not_exists,
                or_replace,
                ..
            } => {
                self.create_database(session, db_name, *if_not_exists, *or_replace)
                    .await
            }
            Statement::CreateSchema {
                schema_name,
                if_not_exists,
                ..
            } => {
                self.create_schema(session, schema_name, *if_not_exists)
                    .await
            }
            Statement::CreateTable(create) => self.create_table(session, create, request).await,
            Statement::Drop {
                object_type,
                if_exists,
                names,
                ..
            } => {
                self.drop_objects(session, object_type, *if_exists, names)
                    .await
            }
            Statement::AlterTable(alter) => {
                self.alter_table(session, &alter.name, &alter.operations)
                    .await
            }
            Statement::Truncate(truncate) => {
                let mut deleted = 0u64;
                for target in &truncate.table_names {
                    let (database, schema, table) = resolve_table_name(&target.name, session)?;
                    let provider = self
                        .catalog
                        .table_provider(&database, &schema, &table)
                        .await?;
                    let table_provider =
                        (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>();
                    let Some(table_provider) = table_provider else {
                        return Err(EmulatorError::Unsupported(
                            "TRUNCATE on a non-Delta table".to_string(),
                        ));
                    };
                    let delta = table_provider.load_delta_table().await?;
                    let (_, metrics) = delta.delete().await?;
                    deleted += metrics.num_deleted_rows.unwrap_or(0) as u64;
                }
                Ok(QueryResult::dml(
                    Uuid::new_v4().to_string(),
                    StatementKind::Delete,
                    vec![deleted],
                ))
            }
            Statement::ShowTables { .. } => self.show_tables(session).await,
            Statement::ShowDatabases { .. } => self.show_databases().await,
            Statement::ShowSchemas { .. } => self.show_schemas(session).await,
            Statement::ShowColumns { show_options, .. } => {
                self.show_columns(session, show_options).await
            }
            Statement::ExplainTable { table_name, .. } => {
                self.describe_table(session, table_name).await
            }
            Statement::StartTransaction { .. }
            | Statement::Commit { .. }
            | Statement::Rollback { .. } => {
                Ok(QueryResult::empty(Uuid::new_v4().to_string(), kind))
            }
            Statement::AlterSession {
                set,
                session_params,
            } => {
                self.execute_alter_session(session, *set, session_params)
                    .await
            }
            Statement::Set(set) => self.execute_set(session, set).await,
            Statement::Insert(insert) => self.execute_insert(session, insert, request).await,
            Statement::Update(update) => self.execute_update(session, update, request).await,
            Statement::Delete(_) | Statement::Query(_) => {
                self.execute_query(session, statement, kind, request).await
            }
            Statement::Merge { .. } => Err(EmulatorError::Unsupported(
                "MERGE is not implemented by this emulator".to_string(),
            )),
            _ => {
                if kind == StatementKind::Unknown {
                    self.execute_query(session, statement, kind, request).await
                } else {
                    Err(EmulatorError::Unsupported(format!(
                        "statement is not implemented: {statement}"
                    )))
                }
            }
        }
    }

    async fn execute_alter_session(
        &self,
        session: &mut Session,
        set: bool,
        options: &KeyValueOptions,
    ) -> Result<QueryResult, EmulatorError> {
        for option in &options.options {
            let name = option.option_name.to_uppercase();
            if set {
                let value = session_option_value(option).ok_or_else(|| {
                    EmulatorError::Sql(format!(
                        "ALTER SESSION SET {} requires a value",
                        option.option_name
                    ))
                })?;
                self.apply_session_parameter(session, &name, &value)?;
            } else {
                self.reset_session_parameter(session, &name)?;
            }
        }
        Ok(QueryResult::status(
            Uuid::new_v4().to_string(),
            StatementKind::Unknown,
            "Statement executed successfully.",
        ))
    }

    async fn execute_set(
        &self,
        session: &mut Session,
        set: &Set,
    ) -> Result<QueryResult, EmulatorError> {
        match set {
            Set::SingleAssignment {
                variable, values, ..
            } => {
                let name = object_name_last(variable).to_uppercase();
                let value = values.first().and_then(session_value_from_expr);
                if let Some(value) = value
                    && self.apply_session_parameter(session, &name, &value)?
                {
                    return Ok(QueryResult::status(
                        Uuid::new_v4().to_string(),
                        StatementKind::Unknown,
                        "Statement executed successfully.",
                    ));
                }
            }
            Set::SetTimeZone { value, .. } => {
                if let Some(value) = session_value_from_expr(value) {
                    session.set_timezone(&value)?;
                    return Ok(QueryResult::status(
                        Uuid::new_v4().to_string(),
                        StatementKind::Unknown,
                        "Statement executed successfully.",
                    ));
                }
            }
            _ => {}
        }
        Err(EmulatorError::Unsupported(format!(
            "SET statement is not supported: {set}"
        )))
    }

    fn apply_session_parameter(
        &self,
        session: &mut Session,
        name: &str,
        value: &str,
    ) -> Result<bool, EmulatorError> {
        match name {
            "TIMEZONE" => {
                session.set_timezone(value)?;
                Ok(true)
            }
            "TIMESTAMP_TYPE_MAPPING" => {
                let mapping = TimestampTypeMapping::parse(value).ok_or_else(|| {
                    EmulatorError::Sql(format!(
                        "Invalid TIMESTAMP_TYPE_MAPPING '{value}'; expected TIMESTAMP_NTZ, TIMESTAMP_LTZ, or TIMESTAMP_TZ"
                    ))
                })?;
                session.set_timestamp_type_mapping(mapping)?;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    fn reset_session_parameter(
        &self,
        session: &mut Session,
        name: &str,
    ) -> Result<(), EmulatorError> {
        match name {
            "TIMEZONE" => {
                let value = session.default_timezone.clone();
                session.set_timezone(&value)?;
            }
            "TIMESTAMP_TYPE_MAPPING" => {
                session.set_timestamp_type_mapping(session.default_timestamp_type_mapping)?;
            }
            _ => {}
        }
        Ok(())
    }

    async fn execute_use(
        &self,
        session: &mut Session,
        use_statement: &Use,
    ) -> Result<QueryResult, EmulatorError> {
        match use_statement {
            Use::Database(name) => {
                let database = object_name_last(name);
                let _ = self.catalog.ensure_database(&database).await?;
                session.use_database(&database)?;
            }
            Use::Schema(name) => {
                let parts = object_name_parts(name);
                match parts.as_slice() {
                    [schema] => {
                        let _ = self
                            .catalog
                            .ensure_schema(&session.database, schema)
                            .await?;
                        session.use_schema(schema)?;
                    }
                    [database, schema] => {
                        let _ = self.catalog.ensure_database(database).await?;
                        let _ = self.catalog.ensure_schema(database, schema).await?;
                        session.use_database(database)?;
                        session.use_schema(schema)?;
                    }
                    _ => {
                        return Err(EmulatorError::InvalidIdentifier(format!(
                            "USE SCHEMA {name}"
                        )));
                    }
                }
            }
            Use::Warehouse(name) => {
                session.warehouse = object_name_last(name).to_uppercase();
                session.rebuild_context()?;
            }
            Use::Role(name) => {
                session.role = object_name_last(name).to_uppercase();
                session.rebuild_context()?;
            }
            _ => {}
        }
        Ok(QueryResult::empty(
            Uuid::new_v4().to_string(),
            StatementKind::Use,
        ))
    }

    async fn create_database(
        &self,
        session: &Session,
        name: &ObjectName,
        if_not_exists: bool,
        or_replace: bool,
    ) -> Result<QueryResult, EmulatorError> {
        let database = object_name_last(name);
        let exists = self
            .catalog
            .database_names()
            .await
            .iter()
            .any(|candidate| candidate == &crate::catalog::normalize(&database));
        if exists {
            if !if_not_exists && !or_replace {
                return Err(EmulatorError::Sql(format!(
                    "Database '{database}' already exists."
                )));
            }
            if or_replace {
                let _ = self.catalog.drop_database(&database).await?;
            }
        }
        let _ = self.catalog.ensure_database(&database).await?;
        let _ = session;
        Ok(QueryResult::status(
            Uuid::new_v4().to_string(),
            StatementKind::CreateDatabase,
            "Statement executed successfully.",
        ))
    }

    async fn create_schema(
        &self,
        session: &Session,
        name: &SchemaName,
        if_not_exists: bool,
    ) -> Result<QueryResult, EmulatorError> {
        let object_name = match name {
            SchemaName::Simple(name) => name,
            SchemaName::NamedAuthorization(name, _) => name,
            SchemaName::UnnamedAuthorization(_) => {
                return Err(EmulatorError::Unsupported(
                    "CREATE SCHEMA AUTHORIZATION is not supported".to_string(),
                ));
            }
        };
        let (database, schema) = resolve_schema_name(object_name, session)?;
        if schema.eq_ignore_ascii_case("information_schema") {
            return Err(EmulatorError::Unsupported(
                "INFORMATION_SCHEMA is read-only".to_string(),
            ));
        }
        let existing = self
            .catalog
            .schema_names(&database)
            .await
            .iter()
            .any(|candidate| candidate == &crate::catalog::normalize(&schema));
        if existing && !if_not_exists {
            return Err(EmulatorError::Sql(format!(
                "Schema '{database}.{schema}' already exists."
            )));
        }
        let _ = self.catalog.ensure_schema(&database, &schema).await?;
        Ok(QueryResult::status(
            Uuid::new_v4().to_string(),
            StatementKind::CreateSchema,
            "Statement executed successfully.",
        ))
    }

    async fn create_table(
        &self,
        session: &mut Session,
        create: &datafusion::sql::sqlparser::ast::CreateTable,
        request: &ExecuteRequest<'_>,
    ) -> Result<QueryResult, EmulatorError> {
        let (database, schema, table) = resolve_table_name(&create.name, session)?;
        if let Some(query) = &create.query {
            let mut query = query.as_ref().clone();
            self.rewrite_set_expr(session, &mut query.body).await?;
            let mut statement = Statement::Query(Box::new(query));
            self.rewrite_flatten_statement(session, &mut statement)
                .await;
            self.apply_json_rewrite(session, &mut statement).await;
            let Statement::Query(query) = statement else {
                unreachable!("CTAS always rewrites a query")
            };
            let (columns, batches, tz_offsets) = self
                .execute_query_data(session, query.to_string().as_str(), request)
                .await?;
            let declared = columns
                .iter()
                .map(|column| DeclaredColumn {
                    name: column.name.to_lowercase(),
                    snowflake_type: SnowflakeType::from_result_column(column),
                })
                .collect();
            let batches = attach_tz_offsets(batches, &columns, &tz_offsets)?;
            self.catalog
                .create_table_from_batches(
                    &database,
                    &schema,
                    &table,
                    declared,
                    batches,
                    create.or_replace,
                )
                .await?;
            return Ok(QueryResult::status(
                Uuid::new_v4().to_string(),
                StatementKind::CreateTableAs,
                "Table created successfully.",
            ));
        }

        let existing_schemas = self.catalog.schema_names(&database).await;
        if !existing_schemas
            .iter()
            .any(|candidate| candidate == &crate::catalog::normalize(&schema))
        {
            let _ = self.catalog.ensure_schema(&database, &schema).await?;
        }
        if create.if_not_exists && self.table_exists(&database, &schema, &table).await {
            return Ok(QueryResult::status(
                Uuid::new_v4().to_string(),
                StatementKind::CreateTable,
                "Table already exists.",
            ));
        }
        let columns = create
            .columns
            .iter()
            .map(|column| declared_column(column, session.timestamp_type_mapping))
            .collect::<Result<Vec<_>, _>>()?;
        self.catalog
            .create_table(&database, &schema, &table, columns, create.or_replace)
            .await?;
        Ok(QueryResult::status(
            Uuid::new_v4().to_string(),
            StatementKind::CreateTable,
            "Table created successfully.",
        ))
    }

    async fn table_exists(&self, database: &str, schema: &str, table: &str) -> bool {
        self.catalog
            .table_names(database, schema)
            .await
            .iter()
            .any(|candidate| candidate == &crate::catalog::normalize(table))
    }

    async fn drop_objects(
        &self,
        session: &Session,
        object_type: &ObjectType,
        if_exists: bool,
        names: &[ObjectName],
    ) -> Result<QueryResult, EmulatorError> {
        for name in names {
            match object_type {
                ObjectType::Table | ObjectType::View => {
                    let (database, schema, table) = resolve_table_name(name, session)?;
                    let removed = self.catalog.drop_table(&database, &schema, &table).await?;
                    if !removed && !if_exists {
                        return Err(EmulatorError::ObjectNotFound(format!(
                            "{database}.{schema}.{table}"
                        )));
                    }
                }
                ObjectType::Schema => {
                    let (database, schema) = resolve_schema_name(name, session)?;
                    let removed = self.catalog.drop_schema(&database, &schema).await?;
                    if !removed && !if_exists {
                        return Err(EmulatorError::ObjectNotFound(format!(
                            "{database}.{schema}"
                        )));
                    }
                }
                ObjectType::Database => {
                    let database = object_name_last(name);
                    let removed = self.catalog.drop_database(&database).await?;
                    if !removed && !if_exists {
                        return Err(EmulatorError::ObjectNotFound(database));
                    }
                }
                other => {
                    return Err(EmulatorError::Unsupported(format!(
                        "DROP {other} is not supported"
                    )));
                }
            }
        }
        Ok(QueryResult::status(
            Uuid::new_v4().to_string(),
            StatementKind::DropTable,
            "Statement executed successfully.",
        ))
    }

    async fn alter_table(
        &self,
        session: &Session,
        name: &ObjectName,
        operations: &[AlterTableOperation],
    ) -> Result<QueryResult, EmulatorError> {
        let (database, schema, table) = resolve_table_name(name, session)?;
        let provider = self
            .catalog
            .table_provider(&database, &schema, &table)
            .await?;
        let Some(table_provider) = (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
        else {
            return Err(EmulatorError::Unsupported(
                "ALTER TABLE on a non-Delta table".to_string(),
            ));
        };
        let mut columns = table_provider.columns().to_vec();
        for operation in operations {
            match operation {
                AlterTableOperation::AddColumn { column_def, .. } => {
                    let column = declared_column(column_def, session.timestamp_type_mapping)?;
                    if columns.iter().any(|existing| existing.name == column.name) {
                        continue;
                    }
                    columns.push(column);
                }
                other => {
                    return Err(EmulatorError::Unsupported(format!(
                        "ALTER TABLE {other:?} is not supported"
                    )));
                }
            }
        }
        let path = self.catalog.table_path(&database, &schema, &table);
        let delta = crate::catalog::load_table_for_alter(&path).await?;
        let fields = columns
            .iter()
            .skip(table_provider.columns().len())
            .flat_map(DeclaredColumn::storage_fields)
            .collect::<Vec<_>>();
        if !fields.is_empty() {
            let fields = fields
                .iter()
                .map(crate::catalog::delta_struct_field)
                .collect::<Result<Vec<_>, _>>()?;
            let _ = delta.add_columns().with_fields(fields).await?;
        }
        self.catalog.persist_column_types(&path, &columns).await;
        let replacement = SnowflakeTable::new(path, columns).await?;
        self.catalog
            .register_table_provider(&database, &schema, &table, Arc::new(replacement))
            .await?;
        Ok(QueryResult::status(
            Uuid::new_v4().to_string(),
            StatementKind::AlterTable,
            "Statement executed successfully.",
        ))
    }

    async fn result_columns(&self, session: &Session, frame: &DataFrame) -> Vec<ResultColumn> {
        let plan = frame.logical_plan();
        let schema = plan.schema();
        let mut columns = Vec::with_capacity(schema.fields().len());
        for (index, (qualifier, field)) in schema.iter().enumerate() {
            if field.name().starts_with(HIDDEN_OFFSET_PREFIX) {
                continue;
            }
            let mut declared = self
                .declared_column(session, qualifier.cloned(), field.name())
                .await;
            if declared.is_none() {
                // Aliases, casts, set operations and semi-structured function
                // calls lose the column qualifier, so recover the declared type
                // from the plan instead of falling back to Arrow.
                declared = self.declared_from_plan(session, plan, index).await;
            }
            match declared {
                Some(column) => {
                    columns.push(ResultColumn::from_declared_named(&column, field.name()))
                }
                None => columns.push(ResultColumn::from_arrow(
                    field.name(),
                    field.data_type(),
                    field.is_nullable(),
                )),
            }
        }
        columns
    }

    /// Recover the declared type of an output field that lost its qualifier by
    /// walking down through projections and set operations.
    async fn declared_from_plan(
        &self,
        session: &Session,
        plan: &LogicalPlan,
        index: usize,
    ) -> Option<DeclaredColumn> {
        match plan {
            LogicalPlan::Projection(projection) => {
                let expression = projection.expr.get(index)?;
                Box::pin(self.declared_expression(session, expression)).await
            }
            LogicalPlan::Union(union) => {
                for input in &union.inputs {
                    if let Some(declared) =
                        Box::pin(self.declared_from_plan(session, input, index)).await
                    {
                        return Some(declared);
                    }
                }
                None
            }
            LogicalPlan::SubqueryAlias(alias) => {
                Box::pin(self.declared_from_plan(session, &alias.input, index)).await
            }
            LogicalPlan::Filter(filter) => {
                Box::pin(self.declared_from_plan(session, &filter.input, index)).await
            }
            LogicalPlan::Sort(sort) => {
                Box::pin(self.declared_from_plan(session, &sort.input, index)).await
            }
            LogicalPlan::Limit(limit) => {
                Box::pin(self.declared_from_plan(session, &limit.input, index)).await
            }
            LogicalPlan::Distinct(distinct) => {
                Box::pin(self.declared_from_plan(session, distinct.input().as_ref(), index)).await
            }
            LogicalPlan::Repartition(repartition) => {
                Box::pin(self.declared_from_plan(session, &repartition.input, index)).await
            }
            _ => None,
        }
    }

    /// Recover the declared Snowflake type of a projection expression whose
    /// output field no longer carries a table qualifier.
    async fn declared_expression(
        &self,
        session: &Session,
        expression: &LogicalExpr,
    ) -> Option<DeclaredColumn> {
        match expression {
            LogicalExpr::Alias(alias) => {
                Box::pin(self.declared_expression(session, &alias.expr)).await
            }
            LogicalExpr::Column(column) => {
                self.declared_column(session, column.relation.clone(), &column.name)
                    .await
            }
            LogicalExpr::Cast(cast) if is_text_arrow_type(cast.field.data_type()) => {
                Box::pin(self.declared_expression(session, &cast.expr)).await
            }
            LogicalExpr::ScalarFunction(function) => json_udf::function_type(function.func.name())
                .map(|snowflake_type| DeclaredColumn {
                    name: function.func.name().to_string(),
                    snowflake_type,
                }),
            _ => None,
        }
    }

    /// Collect the semi-structured columns of every table referenced by the
    /// statement so the rewriter can recognise bare column references.
    async fn json_context(
        &self,
        session: &Session,
        statement: &Statement,
    ) -> json_rewrite::JsonContext {
        let mut relations = Vec::new();
        let _ = datafusion::sql::sqlparser::ast::visit_relations(statement, |name| {
            relations.push(name.clone());
            std::ops::ControlFlow::<()>::Continue(())
        });
        let mut columns = Vec::new();
        for name in relations {
            let Ok((database, schema, table)) = resolve_table_name(&name, session) else {
                continue;
            };
            let Some(provider) = self
                .catalog
                .lookup_table_provider(&database, &schema, &table)
                .await
            else {
                continue;
            };
            let Some(provider_table) =
                (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
            else {
                continue;
            };
            columns.extend(
                provider_table
                    .columns()
                    .iter()
                    .filter(|column| is_semi_structured(&column.snowflake_type))
                    .map(|column| column.name.clone()),
            );
        }
        json_rewrite::JsonContext::with_columns(columns)
    }

    /// Rewrite `FLATTEN` table functions into nested `UNNEST` derived tables.
    ///
    /// This covers every statement kind, including `INSERT ... SELECT` sources
    /// and nested subqueries. Statements that do not mention `FLATTEN` skip the
    /// catalog lookups entirely.
    async fn rewrite_flatten_statement(&self, session: &Session, statement: &mut Statement) {
        if !statement
            .to_string()
            .to_ascii_lowercase()
            .contains("flatten")
        {
            return;
        }
        let mut tables = flatten_rewrite::TableColumns::default();
        let mut relations = Vec::new();
        let _ = datafusion::sql::sqlparser::ast::visit_relations(statement, |name| {
            relations.push(name.clone());
            std::ops::ControlFlow::<()>::Continue(())
        });
        for name in relations {
            let Ok((database, schema, table)) = resolve_table_name(&name, session) else {
                continue;
            };
            let Some(provider) = self
                .catalog
                .lookup_table_provider(&database, &schema, &table)
                .await
            else {
                continue;
            };
            let Some(provider_table) =
                (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
            else {
                continue;
            };
            tables.insert(
                &table,
                provider_table
                    .columns()
                    .iter()
                    .map(|column| column.name.clone())
                    .collect(),
            );
        }
        flatten_rewrite::rewrite_statement(statement, &tables);
    }

    async fn apply_json_rewrite(&self, session: &Session, statement: &mut Statement) {
        let context = self.json_context(session, statement).await;
        json_rewrite::rewrite_statement(statement, &context);
    }

    async fn declared_column(
        &self,
        session: &Session,
        qualifier: Option<TableReference>,
        name: &str,
    ) -> Option<DeclaredColumn> {
        let qualifier = qualifier?;
        let (database, schema, table) = match qualifier {
            TableReference::Bare { table } => (
                session.database.clone(),
                session.schema.clone(),
                table.to_string(),
            ),
            TableReference::Partial { schema, table } => (
                session.database.clone(),
                schema.to_string(),
                table.to_string(),
            ),
            TableReference::Full {
                catalog,
                schema,
                table,
            } => (catalog.to_string(), schema.to_string(), table.to_string()),
        };
        let provider = self
            .catalog
            .lookup_table_provider(&database, &schema, &table)
            .await?;
        let table = (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()?;
        table
            .columns()
            .iter()
            .find(|column| column.name.eq_ignore_ascii_case(name))
            .cloned()
    }

    async fn describe_statement(
        &self,
        session: &mut Session,
        statement: &Statement,
        kind: StatementKind,
        request: &ExecuteRequest<'_>,
    ) -> Result<QueryResult, EmulatorError> {
        if let Some(columns) = kind.dml_columns() {
            let described = columns
                .iter()
                .map(|name| ResultColumn::dml_column(name))
                .collect();
            let mut result =
                QueryResult::new(Uuid::new_v4().to_string(), kind, described, Vec::new());
            let (_, bind_count) = rewrite_parameters(&statement.to_string());
            result.number_of_binds = bind_count;
            return Ok(result);
        }
        if !matches!(
            kind,
            StatementKind::Select | StatementKind::Unknown | StatementKind::Merge
        ) {
            return Ok(QueryResult::empty(Uuid::new_v4().to_string(), kind));
        }
        let mut statement = statement.clone();
        self.rewrite_flatten_statement(session, &mut statement)
            .await;
        self.apply_json_rewrite(session, &mut statement).await;
        let (sql, bind_count) = rewrite_parameters(&statement.to_string());
        let sql = rewrite_session_functions(&sql, session);
        let frame = session.context.sql(&sql).await?;
        let frame = apply_params(frame, &statement, request.bindings)?;
        let columns = self.result_columns(session, &frame).await;
        let mut result = QueryResult::new(Uuid::new_v4().to_string(), kind, columns, Vec::new());
        result.number_of_binds = bind_count;
        Ok(result)
    }

    async fn rewrite_tz_projection(
        &self,
        session: &Session,
        statement: &mut Statement,
    ) -> Result<(), EmulatorError> {
        let Statement::Query(query) = statement else {
            return Ok(());
        };
        self.rewrite_set_expr(session, &mut query.body).await
    }

    async fn rewrite_set_expr(
        &self,
        session: &Session,
        body: &mut SetExpr,
    ) -> Result<(), EmulatorError> {
        if let SetExpr::SetOperation { left, right, .. } = body {
            Box::pin(self.rewrite_set_expr(session, left)).await?;
            Box::pin(self.rewrite_set_expr(session, right)).await?;
            tz_rewrite::normalize_union_distinct(body);
            return Ok(());
        }
        match body {
            SetExpr::Select(select) => {
                let context = self.tz_context_for_select(session, select).await;
                tz_rewrite::rewrite_select(select, &context);
                Ok(())
            }
            SetExpr::Query(query) => {
                Box::pin(self.rewrite_set_expr(session, &mut query.body)).await
            }
            _ => Ok(()),
        }
    }

    /// Build the row-source context for a `SELECT`, including the user-visible
    /// column list used to expand wildcards before hidden offsets are added.
    pub(crate) async fn tz_context_for_select(
        &self,
        session: &Session,
        select: &datafusion::sql::sqlparser::ast::Select,
    ) -> tz_rewrite::TzContext {
        let context = tz_context(session);
        if select.from.len() != 1 || !select.from[0].joins.is_empty() {
            return context;
        }
        // A `FLATTEN` rewrites the row source into a derived table; look through
        // those levels so offset handling still sees the base table.
        let Some((table_key, name)) = row_source_identity(&select.from[0].relation) else {
            return context;
        };
        let Ok((database, schema, table)) = resolve_table_name(&name, session) else {
            return context;
        };
        let Some(provider) = self
            .catalog
            .lookup_table_provider(&database, &schema, &table)
            .await
        else {
            return context;
        };
        let Some(provider_table) = (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
        else {
            return context;
        };
        let columns = provider_table.columns();
        tz_rewrite::TzContext {
            table_key,
            table_name: table,
            tz_columns: columns
                .iter()
                .filter(|column| matches!(column.snowflake_type, SnowflakeType::TimestampTz { .. }))
                .map(|column| column.name.clone())
                .collect(),
            visible_columns: columns.iter().map(|column| column.name.clone()).collect(),
            ..context
        }
    }

    async fn execute_insert(
        &self,
        session: &mut Session,
        insert: &datafusion::sql::sqlparser::ast::Insert,
        request: &ExecuteRequest<'_>,
    ) -> Result<QueryResult, EmulatorError> {
        let mut insert = insert.clone();
        let source_is_values = matches!(
            insert.source.as_ref().map(|source| source.body.as_ref()),
            Some(SetExpr::Values(_))
        );
        let tz_rewritten =
            insert_rewrite::rewrite_insert_tz(self, session, &mut insert, request.bindings).await?;
        let binary_rewritten =
            insert_rewrite::rewrite_insert_binary(self, session, &mut insert, request.bindings)
                .await?;
        let variant_rewritten =
            insert_rewrite::rewrite_insert_variant(self, session, &mut insert, request.bindings)
                .await?;
        let rewritten = tz_rewritten || binary_rewritten || variant_rewritten;
        let bindings_inlined = tz_rewritten && source_is_values;
        let statement = Statement::Insert(insert);
        tracing::debug!("rewritten insert: {statement}");
        if rewritten {
            let request = ExecuteRequest {
                sql: "",
                bindings: if bindings_inlined {
                    None
                } else {
                    request.bindings
                },
                describe_only: request.describe_only,
                multi_statement_count: request.multi_statement_count,
                timezone: request.timezone.clone(),
            };
            self.execute_query(session, &statement, StatementKind::Insert, &request)
                .await
        } else {
            self.execute_query(session, &statement, StatementKind::Insert, request)
                .await
        }
    }

    async fn execute_update(
        &self,
        session: &mut Session,
        update: &datafusion::sql::sqlparser::ast::Update,
        request: &ExecuteRequest<'_>,
    ) -> Result<QueryResult, EmulatorError> {
        let mut update = update.clone();
        let tz_rewritten =
            insert_rewrite::rewrite_update_tz(self, session, &mut update, request.bindings).await?;
        let variant_rewritten =
            insert_rewrite::rewrite_update_variant(self, session, &mut update).await?;
        self.rewrite_update_functions(session, &mut update).await?;
        let statement = Statement::Update(update);
        if tz_rewritten {
            let request = ExecuteRequest {
                sql: "",
                bindings: None,
                describe_only: request.describe_only,
                multi_statement_count: request.multi_statement_count,
                timezone: request.timezone.clone(),
            };
            self.execute_query(session, &statement, StatementKind::Update, &request)
                .await
        } else {
            let _ = variant_rewritten;
            self.execute_query(session, &statement, StatementKind::Update, request)
                .await
        }
    }

    async fn rewrite_update_functions(
        &self,
        session: &Session,
        update: &mut datafusion::sql::sqlparser::ast::Update,
    ) -> Result<(), EmulatorError> {
        let datafusion::sql::sqlparser::ast::TableFactor::Table { name, alias, .. } =
            &update.table.relation
        else {
            return Ok(());
        };
        let (database, schema, table) = resolve_table_name(name, session)?;
        let Some(provider) = self
            .catalog
            .lookup_table_provider(&database, &schema, &table)
            .await
        else {
            return Ok(());
        };
        let Some(provider_table) = (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
        else {
            return Ok(());
        };
        let tz_columns = provider_table
            .columns()
            .iter()
            .filter(|column| matches!(column.snowflake_type, SnowflakeType::TimestampTz { .. }))
            .map(|column| column.name.clone())
            .collect::<Vec<_>>();
        if tz_columns.is_empty() {
            return Ok(());
        }
        let table_key = alias
            .as_ref()
            .map(|alias| alias.name.value.clone())
            .unwrap_or_else(|| table.clone());
        tz_rewrite::rewrite_update(
            update,
            &tz_rewrite::TzContext {
                table_key,
                table_name: table,
                tz_columns,
                visible_columns: provider_table
                    .columns()
                    .iter()
                    .map(|column| column.name.clone())
                    .collect(),
                ..tz_context(session)
            },
        );
        Ok(())
    }

    async fn execute_query(
        &self,
        session: &mut Session,
        statement: &Statement,
        kind: StatementKind,
        request: &ExecuteRequest<'_>,
    ) -> Result<QueryResult, EmulatorError> {
        let mut statement = statement.clone();
        self.rewrite_flatten_statement(session, &mut statement)
            .await;
        self.rewrite_tz_projection(session, &mut statement).await?;
        self.apply_json_rewrite(session, &mut statement).await;
        tracing::debug!("rewritten query: {statement}");
        let (sql, bind_count) = rewrite_parameters(&statement.to_string());
        let sql = rewrite_session_functions(&sql, session);
        let decoded = decode_bindings(request.bindings)?;
        let handle = Uuid::new_v4().to_string();

        match decoded {
            DecodedBindings::None => {
                let output = self
                    .run_sql(session, &sql, None, kind, bind_count, handle)
                    .await?;
                Ok(with_sql_output(
                    QueryResult::new(
                        Uuid::new_v4().to_string(),
                        kind,
                        output.columns,
                        output.batches,
                    ),
                    output.tz_offsets,
                    bind_count,
                ))
            }
            DecodedBindings::Positional(entries) => {
                let params = positional_params(&entries)?;
                let output = self
                    .run_sql(session, &sql, Some(params), kind, bind_count, handle)
                    .await?;
                Ok(with_sql_output(
                    QueryResult::new(
                        Uuid::new_v4().to_string(),
                        kind,
                        output.columns,
                        output.batches,
                    ),
                    output.tz_offsets,
                    bind_count,
                ))
            }
            DecodedBindings::Named(entries) => {
                let params = named_params(&entries)?;
                let output = self
                    .run_sql(session, &sql, Some(params), kind, bind_count, handle)
                    .await?;
                Ok(with_sql_output(
                    QueryResult::new(
                        Uuid::new_v4().to_string(),
                        kind,
                        output.columns,
                        output.batches,
                    ),
                    output.tz_offsets,
                    bind_count,
                ))
            }
            DecodedBindings::Batch(rows) => {
                let mut all_batches = Vec::new();
                let mut columns = Vec::new();
                let mut counts = Vec::new();
                for row in rows {
                    let params = positional_params(&row)?;
                    let output = self
                        .run_sql(
                            session,
                            &sql,
                            Some(params),
                            kind,
                            bind_count,
                            Uuid::new_v4().to_string(),
                        )
                        .await?;
                    if columns.is_empty() {
                        columns = output.columns;
                    }
                    if kind.is_dml() {
                        let count = output
                            .batches
                            .first()
                            .and_then(|batch| batch.columns().first())
                            .and_then(|column| {
                                column
                                    .as_any()
                                    .downcast_ref::<datafusion::arrow::array::UInt64Array>()
                            })
                            .and_then(|values| values.iter().flatten().next())
                            .unwrap_or(0);
                        counts.push(count);
                    } else {
                        all_batches.extend(output.batches);
                    }
                }
                if kind.is_dml() {
                    let total: u64 = counts.iter().sum();
                    let counts = match kind {
                        StatementKind::Update => vec![total, 0],
                        _ => vec![total],
                    };
                    Ok(with_binds(
                        QueryResult::dml(Uuid::new_v4().to_string(), kind, counts),
                        bind_count,
                    ))
                } else {
                    Ok(with_binds(
                        QueryResult::new(Uuid::new_v4().to_string(), kind, columns, all_batches),
                        bind_count,
                    ))
                }
            }
        }
    }

    async fn execute_query_data(
        &self,
        session: &mut Session,
        sql: &str,
        request: &ExecuteRequest<'_>,
    ) -> Result<
        (
            Vec<ResultColumn>,
            Vec<RecordBatch>,
            HashMap<usize, ArrayRef>,
        ),
        EmulatorError,
    > {
        let (sql, bind_count) = rewrite_parameters(sql);
        let sql = rewrite_session_functions(&sql, session);
        let decoded = decode_bindings(request.bindings)?;
        let params = match decoded {
            DecodedBindings::Positional(entries) => Some(positional_params(&entries)?),
            DecodedBindings::Named(entries) => Some(named_params(&entries)?),
            _ => None,
        };
        let handle = Uuid::new_v4().to_string();
        let output = self
            .run_sql(
                session,
                &sql,
                params,
                StatementKind::Select,
                bind_count,
                handle,
            )
            .await?;
        Ok((output.columns, output.batches, output.tz_offsets))
    }

    async fn run_sql(
        &self,
        session: &mut Session,
        sql: &str,
        params: Option<ParamValues>,
        kind: StatementKind,
        bind_count: usize,
        handle: String,
    ) -> Result<SqlOutput, EmulatorError> {
        let frame = session.context.sql(sql).await?;
        let frame = match params {
            Some(params) => frame.with_param_values(params)?,
            None => frame,
        };
        let columns = if kind.is_dml() {
            Vec::new()
        } else {
            self.result_columns(session, &frame).await
        };
        let batches = frame.collect().await?;
        if kind.is_dml() {
            let count = batches
                .first()
                .and_then(|batch| batch.column_by_name("count"))
                .and_then(|column| {
                    column
                        .as_any()
                        .downcast_ref::<datafusion::arrow::array::UInt64Array>()
                })
                .and_then(|values| values.iter().flatten().next())
                .unwrap_or_else(|| batches.iter().map(RecordBatch::num_rows).sum::<usize>() as u64);
            let counts = match kind {
                StatementKind::Update => vec![count, 0],
                _ => vec![count],
            };
            let names = kind.dml_columns().unwrap_or_default();
            let columns = names
                .iter()
                .map(|name| ResultColumn::dml_column(name))
                .collect();
            Ok(SqlOutput {
                columns,
                batches: vec![dml_count_batch(counts, kind)],
                tz_offsets: HashMap::new(),
            })
        } else {
            let _ = bind_count;
            let _ = handle;
            let (batches, tz_offsets) = strip_hidden_columns(batches)?;
            Ok(SqlOutput {
                columns,
                batches,
                tz_offsets,
            })
        }
    }

    async fn show_tables(&self, session: &Session) -> Result<QueryResult, EmulatorError> {
        let tables = self
            .catalog
            .table_names(&session.database, &session.schema)
            .await;
        let rows = tables
            .into_iter()
            .map(|name| {
                vec![
                    name.to_uppercase(),
                    session.database.clone(),
                    session.schema.clone(),
                    "TABLE".to_string(),
                ]
            })
            .collect::<Vec<_>>();
        Ok(string_result(
            StatementKind::Show,
            &["name", "database_name", "schema_name", "kind"],
            rows,
        ))
    }

    async fn show_databases(&self) -> Result<QueryResult, EmulatorError> {
        let databases = self.catalog.database_names().await;
        let rows = databases
            .into_iter()
            .map(|name| vec![name.to_uppercase()])
            .collect::<Vec<_>>();
        Ok(string_result(StatementKind::Show, &["name"], rows))
    }

    async fn show_schemas(&self, session: &Session) -> Result<QueryResult, EmulatorError> {
        let schemas = self.catalog.schema_names(&session.database).await;
        let rows = schemas
            .into_iter()
            .map(|name| vec![name.to_uppercase(), session.database.clone()])
            .collect::<Vec<_>>();
        Ok(string_result(
            StatementKind::Show,
            &["name", "database_name"],
            rows,
        ))
    }

    async fn show_columns(
        &self,
        session: &Session,
        options: &datafusion::sql::sqlparser::ast::ShowStatementOptions,
    ) -> Result<QueryResult, EmulatorError> {
        use datafusion::sql::sqlparser::ast::ShowStatementInParentType;

        let (databases, schema_filter, table_filter) = match &options.show_in {
            Some(show_in) => match show_in.parent_type {
                Some(ShowStatementInParentType::Table)
                | Some(ShowStatementInParentType::View)
                | None => {
                    let Some(name) = &show_in.parent_name else {
                        return Err(EmulatorError::InvalidIdentifier(
                            "SHOW COLUMNS IN TABLE".to_string(),
                        ));
                    };
                    let (database, schema, table) = resolve_table_name(name, session)?;
                    // An explicitly named table must exist, like DESCRIBE TABLE.
                    let provider = self
                        .catalog
                        .table_provider(&database, &schema, &table)
                        .await?;
                    if (provider.as_ref() as &dyn Any)
                        .downcast_ref::<SnowflakeTable>()
                        .is_none()
                    {
                        return Err(EmulatorError::ObjectNotFound(format!(
                            "{database}.{schema}.{table}"
                        )));
                    }
                    (vec![database], Some(schema), Some(table))
                }
                Some(ShowStatementInParentType::Schema) => {
                    let (database, schema) = match &show_in.parent_name {
                        Some(name) => resolve_schema_name(name, session)?,
                        None => (session.database.clone(), session.schema.clone()),
                    };
                    (vec![database], Some(schema), None)
                }
                Some(ShowStatementInParentType::Database) => {
                    let database = show_in
                        .parent_name
                        .as_ref()
                        .map(object_name_last)
                        .unwrap_or_else(|| session.database.clone());
                    (vec![database], None, None)
                }
                Some(ShowStatementInParentType::Account) => {
                    (self.catalog.database_names().await, None, None)
                }
            },
            None => (
                vec![session.database.clone()],
                Some(session.schema.clone()),
                None,
            ),
        };

        let pattern = match &options.filter_position {
            Some(
                datafusion::sql::sqlparser::ast::ShowStatementFilterPosition::Infix(filter)
                | datafusion::sql::sqlparser::ast::ShowStatementFilterPosition::Suffix(filter),
            ) => filter_value(filter),
            None => None,
        };
        let starts_with = options
            .starts_with
            .as_ref()
            .map(|value| value.value.to_string().trim_matches('\'').to_string());
        let limit = match &options.limit {
            Some(SqlExpr::Value(value)) => match &value.value {
                SqlValue::Number(number, _) => number.parse::<usize>().ok(),
                _ => None,
            },
            _ => None,
        };
        let limit_from = options
            .limit_from
            .as_ref()
            .map(|value| value.value.to_string().trim_matches('\'').to_uppercase());

        // Resolve the visible tables first so ordering, `LIMIT ... FROM`, and
        // row limits behave deterministically.
        let mut targets: Vec<(String, String, String)> = Vec::new();
        for database in databases {
            let schemas = match &schema_filter {
                Some(schema) => vec![schema.clone()],
                None => self.catalog.schema_names(&database).await,
            };
            for schema in schemas {
                for table in self.catalog.table_names(&database, &schema).await {
                    if let Some(filter) = &table_filter
                        && !table.eq_ignore_ascii_case(filter)
                    {
                        continue;
                    }
                    let upper = table.to_uppercase();
                    if let Some(starts_with) = &starts_with
                        && !upper.starts_with(&starts_with.to_uppercase())
                    {
                        continue;
                    }
                    if let Some(pattern) = &pattern
                        && !like_matches(pattern, &upper)
                    {
                        continue;
                    }
                    targets.push((database.clone(), schema.clone(), table));
                }
            }
        }
        targets.sort();
        if let Some(limit_from) = &limit_from {
            targets.retain(|(_, _, table)| table.to_uppercase().as_str() >= limit_from.as_str());
        }

        let mut rows: Vec<ShowColumnRow> = Vec::new();
        'targets: for (database, schema, table) in targets {
            let provider = self
                .catalog
                .table_provider(&database, &schema, &table)
                .await?;
            let Some(provider_table) =
                (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
            else {
                continue;
            };
            for column in provider_table.columns() {
                rows.push(ShowColumnRow {
                    table_name: table.to_uppercase(),
                    schema_name: schema.to_uppercase(),
                    column_name: snowflake_name(&column.name),
                    data_type: column.snowflake_type.show_data_type(),
                    nullable: true,
                    default: String::new(),
                    kind: "COLUMN".to_string(),
                    expression: String::new(),
                    comment: String::new(),
                    database_name: database.to_uppercase(),
                    autoincrement: String::new(),
                    schema_evolution_record: None,
                });
                if let Some(limit) = limit
                    && rows.len() >= limit
                {
                    break 'targets;
                }
            }
        }

        Ok(show_columns_result(rows))
    }

    async fn describe_table(
        &self,
        session: &Session,
        table_name: &ObjectName,
    ) -> Result<QueryResult, EmulatorError> {
        let (database, schema, table) = resolve_table_name(table_name, session)?;
        let provider = self
            .catalog
            .table_provider(&database, &schema, &table)
            .await?;
        let declared = (provider.as_ref() as &dyn Any)
            .downcast_ref::<SnowflakeTable>()
            .map(|table| table.columns())
            .ok_or_else(|| {
                EmulatorError::Unsupported("DESCRIBE on a non-Delta table".to_string())
            })?;
        let rows = declared
            .iter()
            .map(|column| {
                vec![
                    snowflake_name(&column.name),
                    column.snowflake_type.sql_type(),
                    "COLUMN".to_string(),
                    "Y".to_string(),
                    String::new(),
                    "N".to_string(),
                    "N".to_string(),
                    String::new(),
                    String::new(),
                    String::new(),
                ]
            })
            .collect::<Vec<_>>();
        Ok(string_result(
            StatementKind::Describe,
            &[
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
            ],
            rows,
        ))
    }
}

struct SqlOutput {
    columns: Vec<ResultColumn>,
    batches: Vec<RecordBatch>,
    tz_offsets: HashMap<usize, ArrayRef>,
}

fn strip_hidden_columns(
    batches: Vec<RecordBatch>,
) -> Result<(Vec<RecordBatch>, HashMap<usize, ArrayRef>), EmulatorError> {
    if batches.is_empty() {
        return Ok((batches, HashMap::new()));
    }
    let schema = batches[0].schema();
    let hidden_indices = schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| field.name().starts_with(HIDDEN_OFFSET_PREFIX))
        .map(|(index, _)| index)
        .collect::<Vec<_>>();
    if hidden_indices.is_empty() {
        return Ok((batches, HashMap::new()));
    }
    let combined = if batches.len() == 1 {
        batches[0].clone()
    } else {
        concat_batches(&schema, &batches)?
    };
    let visible_indices = (0..schema.fields().len())
        .filter(|index| !hidden_indices.contains(index))
        .collect::<Vec<_>>();
    let visible_schema = Arc::new(Schema::new(
        visible_indices
            .iter()
            .map(|index| schema.field(*index).clone())
            .collect::<Vec<_>>(),
    ));
    let visible_arrays = visible_indices
        .iter()
        .map(|index| combined.column(*index).clone())
        .collect::<Vec<_>>();
    let visible_batch = RecordBatch::try_new(visible_schema, visible_arrays)?;
    let mut offsets = HashMap::new();
    for hidden_index in hidden_indices {
        let name = schema.field(hidden_index).name();
        let suffix = name.strip_prefix(HIDDEN_OFFSET_PREFIX).unwrap_or(name);
        if let Some(position) = suffix
            .strip_prefix('#')
            .and_then(|position| position.parse::<usize>().ok())
        {
            if position < visible_indices.len() {
                offsets.insert(position, combined.column(hidden_index).clone());
            }
            continue;
        }
        if let Some(visible_index) = visible_indices
            .iter()
            .position(|index| schema.field(*index).name().eq_ignore_ascii_case(suffix))
        {
            offsets.insert(visible_index, combined.column(hidden_index).clone());
        }
    }
    Ok((vec![visible_batch], offsets))
}

fn attach_tz_offsets(
    batches: Vec<RecordBatch>,
    columns: &[ResultColumn],
    offsets: &HashMap<usize, ArrayRef>,
) -> Result<Vec<RecordBatch>, EmulatorError> {
    if offsets.is_empty() {
        return Ok(batches);
    }
    let mut output = Vec::with_capacity(batches.len());
    for batch in batches {
        let schema = batch.schema();
        let mut fields = schema
            .fields()
            .iter()
            .map(|field| field.as_ref().clone())
            .collect::<Vec<_>>();
        let mut arrays = batch.columns().to_vec();
        for (index, offset) in offsets {
            let Some(column) = columns.get(*index) else {
                continue;
            };
            let name = format!("{HIDDEN_OFFSET_PREFIX}{}", column.name.to_lowercase());
            if batch.column_by_name(&name).is_some() {
                continue;
            }
            fields.push(Field::new(name, offset.data_type().clone(), true));
            arrays.push(offset.clone());
        }
        output.push(RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?);
    }
    Ok(output)
}

fn tz_context(session: &Session) -> tz_rewrite::TzContext {
    let timezone = session
        .timezone
        .parse::<chrono_tz::Tz>()
        .unwrap_or(chrono_tz::UTC);
    tz_rewrite::TzContext::empty(timezone)
}

/// Alias and base table behind a row source, looking through the derived tables
/// that `FLATTEN` rewriting introduces.
fn row_source_identity(relation: &TableFactor) -> Option<(String, ObjectName)> {
    match relation {
        TableFactor::Table { name, alias, .. } => Some((
            alias
                .as_ref()
                .map(|alias| alias.name.value.clone())
                .unwrap_or_else(|| object_name_last(name)),
            name.clone(),
        )),
        TableFactor::Derived {
            subquery, alias, ..
        } => {
            let alias = alias.as_ref()?.name.value.clone();
            let SetExpr::Select(select) = subquery.body.as_ref() else {
                return None;
            };
            for element in &select.from {
                if flatten_rewrite::is_flatten_factor(&element.relation) {
                    continue;
                }
                return Some((alias, row_source_identity(&element.relation)?.1));
            }
            None
        }
        _ => None,
    }
}

fn is_semi_structured(snowflake_type: &SnowflakeType) -> bool {
    matches!(
        snowflake_type,
        SnowflakeType::Variant | SnowflakeType::Object | SnowflakeType::Array
    )
}

fn is_text_arrow_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

/// Snowflake allows a single-quoted variant key directly after `:`
/// (`v:'a'`), but the bundled sqlparser build only accepts an identifier or a
/// double-quoted key there. Normalize the form to `v:['a']` before parsing.
fn normalize_json_path_quotes(sql: &str) -> String {
    let characters = sql.chars().collect::<Vec<_>>();
    let mut output = String::with_capacity(sql.len() + 8);
    let mut index = 0;
    let mut single_quote = false;
    let mut double_quote = false;
    let mut line_comment = false;
    let mut block_comment = false;
    while index < characters.len() {
        let character = characters[index];
        let next = characters.get(index + 1).copied();
        if line_comment {
            output.push(character);
            if character == '\n' {
                line_comment = false;
            }
            index += 1;
            continue;
        }
        if block_comment {
            output.push(character);
            if character == '*' && next == Some('/') {
                output.push('/');
                index += 2;
                block_comment = false;
            } else {
                index += 1;
            }
            continue;
        }
        if single_quote {
            output.push(character);
            if character == '\'' {
                if next == Some('\'') {
                    output.push('\'');
                    index += 2;
                    continue;
                }
                single_quote = false;
            }
            index += 1;
            continue;
        }
        if double_quote {
            output.push(character);
            if character == '"' {
                if next == Some('"') {
                    output.push('"');
                    index += 2;
                    continue;
                }
                double_quote = false;
            }
            index += 1;
            continue;
        }
        match character {
            '\'' => {
                single_quote = true;
                output.push(character);
                index += 1;
            }
            '"' => {
                double_quote = true;
                output.push(character);
                index += 1;
            }
            '-' if next == Some('-') => {
                line_comment = true;
                output.push(character);
                output.push('-');
                index += 2;
            }
            '/' if next == Some('*') => {
                block_comment = true;
                output.push(character);
                output.push('*');
                index += 2;
            }
            ':' if next != Some(':') => {
                let mut cursor = index + 1;
                while characters
                    .get(cursor)
                    .map(|character| character.is_whitespace())
                    .unwrap_or(false)
                {
                    cursor += 1;
                }
                if characters.get(cursor) == Some(&'\'') {
                    output.push(':');
                    output.push('[');
                    output.push('\'');
                    cursor += 1;
                    while cursor < characters.len() {
                        let character = characters[cursor];
                        output.push(character);
                        if character == '\'' {
                            if characters.get(cursor + 1) == Some(&'\'') {
                                output.push('\'');
                                cursor += 2;
                                continue;
                            }
                            cursor += 1;
                            break;
                        }
                        cursor += 1;
                    }
                    output.push(']');
                    index = cursor;
                    continue;
                }
                output.push(character);
                index += 1;
            }
            _ => {
                output.push(character);
                index += 1;
            }
        }
    }
    output
}

/// Snowflake accepts `TIMESTAMP_TZ '...'` typed literals, but the bundled
/// sqlparser build only recognizes built-in typed literals. Normalize the form
/// to a cast before parsing.
fn normalize_timestamp_tz_literals(sql: &str) -> String {
    let characters = sql.chars().collect::<Vec<_>>();
    let mut output = String::with_capacity(sql.len());
    let mut index = 0;
    let mut single_quote = false;
    let mut double_quote = false;
    let mut line_comment = false;
    let mut block_comment = false;
    while index < characters.len() {
        let character = characters[index];
        let next = characters.get(index + 1).copied();
        if line_comment {
            output.push(character);
            if character == '\n' {
                line_comment = false;
            }
            index += 1;
            continue;
        }
        if block_comment {
            output.push(character);
            if character == '*' && next == Some('/') {
                output.push('/');
                index += 2;
                block_comment = false;
            } else {
                index += 1;
            }
            continue;
        }
        if single_quote {
            output.push(character);
            if character == '\'' {
                if next == Some('\'') {
                    output.push('\'');
                    index += 2;
                    continue;
                }
                single_quote = false;
            }
            index += 1;
            continue;
        }
        if double_quote {
            output.push(character);
            if character == '"' {
                if next == Some('"') {
                    output.push('"');
                    index += 2;
                    continue;
                }
                double_quote = false;
            }
            index += 1;
            continue;
        }
        match character {
            '\'' => {
                single_quote = true;
                output.push(character);
                index += 1;
            }
            '"' => {
                double_quote = true;
                output.push(character);
                index += 1;
            }
            '-' if next == Some('-') => {
                line_comment = true;
                output.push(character);
                output.push('-');
                index += 2;
            }
            '/' if next == Some('*') => {
                block_comment = true;
                output.push(character);
                output.push('*');
                index += 2;
            }
            _ => {
                let identifier = "TIMESTAMP_TZ";
                if matches_word_at(&characters, index, identifier)
                    && (index == 0 || !is_identifier_part(characters[index - 1]))
                {
                    let mut cursor = index + identifier.len();
                    if characters.get(cursor) == Some(&'(') {
                        while cursor < characters.len() && characters[cursor] != ')' {
                            cursor += 1;
                        }
                        if cursor < characters.len() {
                            cursor += 1;
                        }
                    }
                    let mut literal_start = cursor;
                    while characters
                        .get(literal_start)
                        .map(|character| character.is_whitespace())
                        .unwrap_or(false)
                    {
                        literal_start += 1;
                    }
                    if characters.get(literal_start) == Some(&'\'') {
                        let mut end = literal_start + 1;
                        while end < characters.len() {
                            if characters[end] == '\'' {
                                if characters.get(end + 1) == Some(&'\'') {
                                    end += 2;
                                    continue;
                                }
                                break;
                            }
                            end += 1;
                        }
                        if end < characters.len() {
                            let literal = characters[literal_start + 1..end]
                                .iter()
                                .collect::<String>();
                            output.push_str("CAST('");
                            output.push_str(&literal);
                            output.push_str("' AS TIMESTAMP_TZ)");
                            index = end + 1;
                            continue;
                        }
                    }
                }
                output.push(character);
                index += 1;
            }
        }
    }
    output
}

fn matches_word_at(characters: &[char], index: usize, word: &str) -> bool {
    let word = word.chars().collect::<Vec<_>>();
    if index + word.len() > characters.len() {
        return false;
    }
    characters[index..index + word.len()]
        .iter()
        .zip(word.iter())
        .all(|(left, right)| left.eq_ignore_ascii_case(right))
}

fn is_identifier_part(character: char) -> bool {
    character.is_ascii_alphanumeric() || character == '_'
}

fn with_sql_output(
    mut result: QueryResult,
    tz_offsets: HashMap<usize, ArrayRef>,
    bind_count: usize,
) -> QueryResult {
    result.tz_offsets = tz_offsets;
    result.number_of_binds = bind_count;
    result
}

fn with_binds(mut result: QueryResult, bind_count: usize) -> QueryResult {
    result.number_of_binds = bind_count;
    result
}

fn declared_column(
    column: &ColumnDef,
    timestamp_mapping: TimestampTypeMapping,
) -> Result<DeclaredColumn, EmulatorError> {
    Ok(DeclaredColumn {
        name: column.name.value.to_lowercase(),
        snowflake_type: SnowflakeType::from_sql_with_mapping(&column.data_type, timestamp_mapping)?,
    })
}

fn session_option_value(option: &KeyValueOption) -> Option<String> {
    match &option.option_value {
        KeyValueOptionKind::Single(value) => Some(sql_value_string(&value.value)),
        _ => None,
    }
}

fn session_value_from_expr(expr: &SqlExpr) -> Option<String> {
    match expr {
        SqlExpr::Value(value) => Some(sql_value_string(&value.value)),
        SqlExpr::Identifier(identifier) => Some(identifier.value.clone()),
        _ => None,
    }
}

fn sql_value_string(value: &SqlValue) -> String {
    match value {
        SqlValue::SingleQuotedString(value)
        | SqlValue::DoubleQuotedString(value)
        | SqlValue::Placeholder(value) => value.clone(),
        other => other.to_string(),
    }
}

fn dml_count_batch(counts: Vec<u64>, kind: StatementKind) -> RecordBatch {
    let names = kind.dml_columns().unwrap_or_default();
    let fields = names
        .iter()
        .map(|name| Field::new(*name, DataType::UInt64, false))
        .collect::<Vec<_>>();
    let arrays = counts
        .into_iter()
        .map(|count| Arc::new(datafusion::arrow::array::UInt64Array::from(vec![count])) as ArrayRef)
        .collect::<Vec<_>>();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).expect("DML count batch is valid")
}

fn filter_value(filter: &datafusion::sql::sqlparser::ast::ShowStatementFilter) -> Option<String> {
    use datafusion::sql::sqlparser::ast::ShowStatementFilter;
    match filter {
        ShowStatementFilter::Like(pattern)
        | ShowStatementFilter::ILike(pattern)
        | ShowStatementFilter::NoKeyword(pattern) => Some(pattern.to_uppercase()),
        ShowStatementFilter::Where(SqlExpr::Value(value)) => match &value.value {
            SqlValue::SingleQuotedString(pattern) => Some(pattern.to_uppercase()),
            _ => None,
        },
        _ => None,
    }
}

/// Minimal SQL `LIKE` matcher supporting `%` and `_`.
fn like_matches(pattern: &str, value: &str) -> bool {
    let pattern = pattern.chars().collect::<Vec<_>>();
    let value = value.chars().collect::<Vec<_>>();
    let (mut pattern_index, mut value_index) = (0usize, 0usize);
    let (mut star, mut resume) = (None, 0usize);
    while value_index < value.len() {
        if pattern_index < pattern.len()
            && (pattern[pattern_index] == '_' || pattern[pattern_index] == value[value_index])
        {
            pattern_index += 1;
            value_index += 1;
        } else if pattern_index < pattern.len() && pattern[pattern_index] == '%' {
            star = Some(pattern_index);
            pattern_index += 1;
            resume = value_index;
        } else if let Some(star) = star {
            pattern_index = star + 1;
            resume += 1;
            value_index = resume;
        } else {
            return false;
        }
    }
    while pattern_index < pattern.len() && pattern[pattern_index] == '%' {
        pattern_index += 1;
    }
    pattern_index == pattern.len()
}

struct ShowColumnRow {
    table_name: String,
    schema_name: String,
    column_name: String,
    data_type: String,
    nullable: bool,
    default: String,
    kind: String,
    expression: String,
    comment: String,
    database_name: String,
    autoincrement: String,
    schema_evolution_record: Option<String>,
}

fn show_columns_result(rows: Vec<ShowColumnRow>) -> QueryResult {
    let text = |values: Vec<String>| -> ArrayRef { Arc::new(StringArray::from(values)) };
    let arrays: Vec<ArrayRef> = vec![
        text(rows.iter().map(|row| row.table_name.clone()).collect()),
        text(rows.iter().map(|row| row.schema_name.clone()).collect()),
        text(rows.iter().map(|row| row.column_name.clone()).collect()),
        text(rows.iter().map(|row| row.data_type.clone()).collect()),
        Arc::new(datafusion::arrow::array::BooleanArray::from(
            rows.iter().map(|row| row.nullable).collect::<Vec<_>>(),
        )),
        text(rows.iter().map(|row| row.default.clone()).collect()),
        text(rows.iter().map(|row| row.kind.clone()).collect()),
        text(rows.iter().map(|row| row.expression.clone()).collect()),
        text(rows.iter().map(|row| row.comment.clone()).collect()),
        text(rows.iter().map(|row| row.database_name.clone()).collect()),
        text(rows.iter().map(|row| row.autoincrement.clone()).collect()),
        Arc::new(StringArray::from(
            rows.iter()
                .map(|row| row.schema_evolution_record.clone())
                .collect::<Vec<_>>(),
        )),
    ];
    let names = [
        "table_name",
        "schema_name",
        "column_name",
        "data_type",
        "null?",
        "default",
        "kind",
        "expression",
        "comment",
        "database_name",
        "autoincrement",
        "schema_evolution_record",
    ];
    let fields = names
        .iter()
        .zip(arrays.iter())
        .map(|(name, array)| Field::new(*name, array.data_type().clone(), true))
        .collect::<Vec<_>>();
    let columns = names
        .iter()
        .zip(arrays.iter())
        .map(|(name, array)| ResultColumn::from_arrow(name, array.data_type(), true))
        .collect();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
        .expect("show columns batch is valid");
    QueryResult::new(
        Uuid::new_v4().to_string(),
        StatementKind::Show,
        columns,
        vec![batch],
    )
}

fn string_result(kind: StatementKind, names: &[&str], rows: Vec<Vec<String>>) -> QueryResult {
    let fields = names
        .iter()
        .map(|name| Field::new(*name, DataType::Utf8, true))
        .collect::<Vec<_>>();
    let arrays = names
        .iter()
        .enumerate()
        .map(|(index, _)| {
            let values = rows
                .iter()
                .map(|row| row.get(index).cloned().unwrap_or_default())
                .collect::<Vec<_>>();
            Arc::new(StringArray::from(values)) as ArrayRef
        })
        .collect::<Vec<_>>();
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema, arrays).expect("string result batch is valid");
    let columns = names
        .iter()
        .map(|name| ResultColumn::from_arrow(name, &DataType::Utf8, true))
        .collect();
    QueryResult::new(Uuid::new_v4().to_string(), kind, columns, vec![batch])
}

fn apply_params(
    frame: DataFrame,
    _statement: &Statement,
    bindings: Option<&Value>,
) -> Result<DataFrame, EmulatorError> {
    match decode_bindings(bindings)? {
        DecodedBindings::None => Ok(frame),
        DecodedBindings::Positional(entries) => {
            Ok(frame.with_param_values(positional_params(&entries)?)?)
        }
        DecodedBindings::Named(entries) => Ok(frame.with_param_values(named_params(&entries)?)?),
        DecodedBindings::Batch(rows) => {
            let Some(row) = rows.first() else {
                return Ok(frame);
            };
            Ok(frame.with_param_values(positional_params(row)?)?)
        }
    }
}

fn check_multi_statement_count(
    actual: usize,
    requested: Option<usize>,
) -> Result<(), EmulatorError> {
    let Some(requested) = requested else {
        return Ok(());
    };
    if requested == 0 || requested == actual {
        return Ok(());
    }
    Err(EmulatorError::Sql(format!(
        "MULTI_STATEMENT_COUNT is {requested}, but the request contains {actual} statements."
    )))
}

fn resolve_table_name(
    name: &ObjectName,
    session: &Session,
) -> Result<(String, String, String), EmulatorError> {
    let parts = object_name_parts(name);
    match parts.as_slice() {
        [table] => Ok((
            session.database.clone(),
            session.schema.clone(),
            table.clone(),
        )),
        [schema, table] => Ok((session.database.clone(), schema.clone(), table.clone())),
        [database, schema, table] => Ok((database.clone(), schema.clone(), table.clone())),
        _ => Err(EmulatorError::InvalidIdentifier(name.to_string())),
    }
}

fn resolve_schema_name(
    name: &ObjectName,
    session: &Session,
) -> Result<(String, String), EmulatorError> {
    let parts = object_name_parts(name);
    match parts.as_slice() {
        [schema] => Ok((session.database.clone(), schema.clone())),
        [database, schema] => Ok((database.clone(), schema.clone())),
        _ => Err(EmulatorError::InvalidIdentifier(name.to_string())),
    }
}

fn object_name_parts(name: &ObjectName) -> Vec<String> {
    name.0
        .iter()
        .filter_map(|part| {
            part.as_ident()
                .map(|identifier| identifier.value.to_lowercase())
        })
        .collect()
}

fn object_name_last(name: &ObjectName) -> String {
    object_name_parts(name).last().cloned().unwrap_or_default()
}

fn rewrite_session_functions(sql: &str, session: &Session) -> String {
    let replacements = [
        ("CURRENT_DATABASE()", quote_literal(&session.database)),
        ("CURRENT_SCHEMA()", quote_literal(&session.schema)),
        ("CURRENT_USER()", quote_literal(&session.user)),
        ("CURRENT_ROLE()", quote_literal(&session.role)),
        ("CURRENT_WAREHOUSE()", quote_literal(&session.warehouse)),
    ];
    let mut output = sql.to_string();
    for (needle, replacement) in replacements {
        output = replace_case_insensitive(&output, needle, &replacement);
    }
    replace_case_insensitive(&output, "NVL(", "COALESCE(")
}

fn quote_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

fn replace_case_insensitive(haystack: &str, needle: &str, replacement: &str) -> String {
    let upper_haystack = haystack.to_ascii_uppercase();
    let upper_needle = needle.to_ascii_uppercase();
    let mut output = String::with_capacity(haystack.len());
    let mut cursor = 0;
    while let Some(relative) = upper_haystack[cursor..].find(&upper_needle) {
        let start = cursor + relative;
        output.push_str(&haystack[cursor..start]);
        output.push_str(replacement);
        cursor = start + needle.len();
    }
    output.push_str(&haystack[cursor..]);
    output
}
