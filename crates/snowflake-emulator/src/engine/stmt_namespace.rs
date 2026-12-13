//! Statement handlers for namespaces: USE, CREATE DATABASE, CREATE SCHEMA.

use super::*;

impl Engine {
    pub(crate) async fn execute_use(
        &self,
        session: &mut Session,
        use_statement: &Use,
    ) -> Result<QueryResult, EmulatorError> {
        match use_statement {
            Use::Database(name) => {
                let database = ast_helpers::last_ident_key(name);
                crate::catalog::validate_path_identifier("database", &database)?;
                // Snowflake refuses to switch to a database that does not exist,
                // and names no object when it does: `USE` answers the payload-free
                // `002043 (02000)`, not the object-shaped `002003`.
                self.require_namespace_database(&database)
                    .await
                    .map_err(|_| EmulatorError::ObjectMissing)?;
                session.use_database(&database)?;
            }
            Use::Schema(name) => {
                let parts = ast_helpers::object_name_parts(name);
                match parts.as_slice() {
                    [schema] => {
                        crate::catalog::validate_path_identifier("schema", schema)?;
                        self.require_namespace(&session.database, schema)
                            .await
                            .map_err(|_| EmulatorError::ObjectMissing)?;
                        session.use_schema(schema)?;
                    }
                    [database, schema] => {
                        crate::catalog::validate_path_identifier("database", database)?;
                        crate::catalog::validate_path_identifier("schema", schema)?;
                        self.require_namespace(database, schema)
                            .await
                            .map_err(|_| EmulatorError::ObjectMissing)?;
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
                session.warehouse = ast_helpers::last_ident_key(name).to_uppercase();
                session.rebuild_context()?;
            }
            Use::Role(name) => {
                session.role = ast_helpers::last_ident_key(name).to_uppercase();
                session.rebuild_context()?;
            }
            _ => {}
        }
        // Snowflake reports "Statement executed successfully." rather than an
        // empty result, and a result set with neither columns nor rows cannot be
        // decoded by the driver's arrow reader.
        Ok(QueryResult::status(
            Uuid::new_v4().to_string(),
            StatementKind::Use,
            "Statement executed successfully.",
        ))
    }

    pub(crate) async fn create_database(
        &self,
        session: &Session,
        name: &ObjectName,
        if_not_exists: bool,
        or_replace: bool,
        transient: bool,
        clone: Option<&ObjectName>,
        clone_clause: Option<&str>,
    ) -> Result<QueryResult, EmulatorError> {
        let database = ast_helpers::last_ident_key(name);
        crate::catalog::validate_path_identifier("database", &database)?;
        if let Some(clone) = clone {
            if clone_clause.is_some() {
                return Err(EmulatorError::Unsupported(
                    "CREATE DATABASE ... CLONE with AT|BEFORE is not implemented".to_string(),
                ));
            }
            let source = ast_helpers::last_ident_key(clone);
            if if_not_exists
                && self
                    .catalog
                    .database_names()
                    .await
                    .iter()
                    .any(|candidate| candidate == &crate::catalog::normalize(&database))
            {
                return Ok(QueryResult::status(
                    Uuid::new_v4().to_string(),
                    StatementKind::CreateDatabase,
                    "Statement executed successfully.",
                ));
            }
            self.catalog
                .clone_database(&source, &database, or_replace)
                .await?;
            let _ = session;
            return Ok(QueryResult::status(
                Uuid::new_v4().to_string(),
                StatementKind::CreateDatabase,
                "Statement executed successfully.",
            ));
        }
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
        // The name it was created under: the directory is the folded key, which
        // cannot say whether `"MixedDb"` or `mixeddb` created it.
        self.catalog
            .record_database_name(&database, &crate::model::ident::display_object_last(name))
            .await?;
        if transient {
            self.catalog.set_database_transient(&database, true).await?;
        }
        // Snowflake creates a PUBLIC schema in every new database.
        let _ = self.catalog.ensure_schema(&database, "PUBLIC").await?;
        let _ = session;
        Ok(QueryResult::status(
            Uuid::new_v4().to_string(),
            StatementKind::CreateDatabase,
            "Statement executed successfully.",
        ))
    }

    pub(crate) async fn create_schema(
        &self,
        session: &Session,
        name: &SchemaName,
        if_not_exists: bool,
        transient_schemas: &std::collections::HashSet<String>,
        clone: Option<&ObjectName>,
        clone_clause: Option<&str>,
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
        if let Some(clone) = clone {
            if clone_clause.is_some() {
                return Err(EmulatorError::Unsupported(
                    "CREATE SCHEMA ... CLONE with AT|BEFORE is not implemented".to_string(),
                ));
            }
            let (source_database, source_schema) = resolve_schema_name(clone, session)?;
            let existing = self
                .catalog
                .schema_names(&database)
                .await
                .iter()
                .any(|candidate| candidate == &crate::catalog::normalize(&schema));
            if existing && if_not_exists {
                return Ok(QueryResult::status(
                    Uuid::new_v4().to_string(),
                    StatementKind::CreateSchema,
                    "Statement executed successfully.",
                ));
            }
            self.catalog
                .clone_schema(&source_database, &source_schema, &database, &schema, false)
                .await?;
            return Ok(QueryResult::status(
                Uuid::new_v4().to_string(),
                StatementKind::CreateSchema,
                "Statement executed successfully.",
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
        self.catalog
            .record_schema_name(
                &database,
                &schema,
                &crate::model::ident::display_object_last(object_name),
            )
            .await?;
        // The `TRANSIENT` keyword is recovered from the pre-parse rewrite.
        let transient = transient_schemas.contains(&schema.to_lowercase())
            || transient_schemas.contains(&format!(
                "{}.{}",
                database.to_lowercase(),
                schema.to_lowercase()
            ));
        if transient {
            self.catalog
                .set_schema_transient(&database, &schema, true)
                .await?;
        }
        Ok(QueryResult::status(
            Uuid::new_v4().to_string(),
            StatementKind::CreateSchema,
            "Statement executed successfully.",
        ))
    }
}
