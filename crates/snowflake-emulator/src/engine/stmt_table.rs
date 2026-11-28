//! Statement handlers for table DDL: CREATE TABLE (CTAS/LIKE/CLONE), the namespace checks a create needs, and DROP.

use super::*;

impl Engine {
    pub(crate) async fn create_table(
        &self,
        session: &mut Session,
        create: &datafusion::sql::sqlparser::ast::CreateTable,
        request: &ExecuteRequest<'_>,
        clone_clause: Option<&str>,
    ) -> Result<QueryResult, EmulatorError> {
        let (database, schema, table) = resolve_table_name(&create.name, session)?;
        if create.or_replace && create.if_not_exists {
            return Err(EmulatorError::Sql(
                "The OR REPLACE and IF NOT EXISTS clauses are mutually exclusive.".to_string(),
            ));
        }
        let properties = table_properties(create)?;
        let temporary = properties.kind == TableKind::Temporary;
        if !temporary {
            self.require_namespace(&database, &schema).await?;
            // A table and a view cannot share a name in Snowflake.
            if self
                .catalog
                .view_definition(&database, &schema, &table)
                .await
                .is_some()
            {
                return Err(EmulatorError::Sql(format!(
                    "Object '{}' already exists as VIEW{}",
                    table,
                    if create.or_replace {
                        "; drop the view first"
                    } else {
                        ""
                    }
                )));
            }
        }
        // `IF NOT EXISTS` for a temporary table only looks at the temporary
        // namespace: a permanent table of the same name is shadowed, not
        // replaced, and Snowflake still creates the temporary one.
        let exists = if temporary {
            session
                .temp()
                .table_provider(&database, &schema, &table)
                .await
                .is_some()
        } else {
            self.table_exists(session, &database, &schema, &table).await
        };
        if create.if_not_exists && exists {
            return Ok(QueryResult::status(
                Uuid::new_v4().to_string(),
                StatementKind::CreateTable,
                format!(
                    "Table {} already exists, statement succeeded.",
                    properties.display(&table)
                )
                .as_str(),
            ));
        }

        if let Some(like) = create_like(create)? {
            let (source_database, source_schema, source_table) =
                resolve_table_name(&like, session)?;
            let source = self
                .table_provider(session, &source_database, &source_schema, &source_table)
                .await?;
            let mut columns = self.catalog.columns_of(&source, &source_table)?;
            let mut properties = properties.clone();
            // `LIKE` copies the column definitions, their constraints, and the
            // source table's clustering key (create-table.md, "Usage notes").
            if let Some(source) = (source.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>() {
                properties.constraints = source.properties().constraints.clone();
                properties.cluster_by = source.properties().cluster_by.clone();
            }
            if properties.constraints.is_empty() {
                properties.constraints = TableProperties::derived_constraints(&columns);
            }
            normalize_check_constraints(session, &mut properties.constraints)?;
            if like_excludes_defaults(create) {
                for column in &mut columns {
                    column.default_sql = None;
                    column.identity = None;
                }
            }
            self.validate_check_definitions_for_columns(
                session,
                &table,
                &columns,
                &properties.constraints,
            )
            .await?;
            self.create_table_target(
                session,
                temporary,
                &database,
                &schema,
                &table,
                columns,
                properties.clone(),
                create.or_replace,
            )
            .await?;
            return Ok(QueryResult::status(
                Uuid::new_v4().to_string(),
                StatementKind::CreateTable,
                format!("Table {} successfully created.", properties.display(&table)).as_str(),
            ));
        }

        if let Some(clone) = &create.clone {
            let (source_database, source_schema, source_table) =
                resolve_table_name(clone, session)?;
            let source = self
                .table_provider(session, &source_database, &source_schema, &source_table)
                .await?;
            let Some(source_provider) =
                (source.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
            else {
                return Err(EmulatorError::Unsupported(
                    "only Delta-backed tables can be cloned".to_string(),
                ));
            };
            let mut source_path = if session
                .temp()
                .table_provider(&source_database, &source_schema, &source_table)
                .await
                .is_some()
            {
                session
                    .temp()
                    .path(&source_database, &source_schema, &source_table)
            } else {
                self.catalog
                    .table_path(&source_database, &source_schema, &source_table)
            };
            let mut columns = self.catalog.columns_of(&source, &source_table)?;
            // A clone keeps the source table's definition (clustering key,
            // comment, retention, constraints); only the name and the table kind
            // come from this statement.
            let mut clone_properties = source_provider.properties().clone();
            // `CLONE ... AT|BEFORE` uses the same history-aware resolution as a
            // query, including pre-rebuild snapshots.
            let version = match clone_clause {
                Some(clause_text) => {
                    let clause = time_travel::parse_clone_clause(clause_text)?;
                    let (chosen, resolved) =
                        time_travel::resolve_table(session, source_provider, &clause).await?;
                    source_path = chosen.path().to_path_buf();
                    columns = chosen.columns().to_vec();
                    clone_properties = chosen.properties().clone();
                    Some(resolved)
                }
                None => None,
            };
            clone_properties.display_name = properties.display_name.clone();
            clone_properties.kind = properties.kind;
            if clone_properties.constraints.is_empty() {
                clone_properties.constraints = TableProperties::derived_constraints(&columns);
            }
            normalize_check_constraints(session, &mut clone_properties.constraints)?;
            if temporary {
                if version.is_some() {
                    return Err(EmulatorError::Unsupported(
                        "Time Travel is not available for temporary tables".to_string(),
                    ));
                }
                session
                    .temp()
                    .clone_table(
                        &database,
                        &schema,
                        &table,
                        &source_path,
                        columns,
                        clone_properties,
                        create.or_replace,
                    )
                    .await?;
            } else {
                self.catalog
                    .clone_table(
                        &database,
                        &schema,
                        &table,
                        &source_path,
                        version,
                        columns,
                        clone_properties,
                        create.or_replace,
                    )
                    .await?;
            }
            return Ok(QueryResult::status(
                Uuid::new_v4().to_string(),
                StatementKind::CreateTable,
                format!("Table {} successfully created.", properties.display(&table)).as_str(),
            ));
        }

        if let Some(query) = &create.query {
            // The same query normalisation `execute_query` applies, and for a
            // reason: the wildcard expansion and the derived/CTE/view output
            // names it settles have to agree with what the planner will call
            // those fields. Without this pass `SELECT * FROM (SELECT UPPER(g)
            // FROM t) q` expanded to `"upper"` while the plan named the field
            // `upper(t.g)`, so the statement failed with "No field named upper".
            let mut statement = Statement::Query(query.clone());
            let alias_display = crate::model::ident::alias_display(&statement);
            let registered =
                Box::pin(select_rewrite::rewrite_statement(session, &mut statement)).await?;
            let _temporary = select_rewrite::TempTables::new(session.context.clone(), registered);
            let Statement::Query(mut query) = statement else {
                unreachable!("a CREATE TABLE AS query rewrites to a query")
            };
            let scope = select_rewrite::scope_for_query(session, &query).await;
            self.rewrite_set_expr(session, &mut query.body, &scope)
                .await?;
            // The CTAS path hands `execute_query_data` text, so the anchor typing
            // that `execute_query` performs has to happen here — on the statement
            // that is then serialised, not on a copy of it.
            let mut typed = Statement::Query(query);
            Box::pin(self.type_recursive_anchors(session, &mut typed)).await?;
            let Statement::Query(query) = typed else {
                unreachable!("a CREATE TABLE AS source is a query")
            };
            let mut query = *query;
            crate::model::ident::lowercase_quoted_identifiers_in_query(&mut query);
            let (columns, batches, tz_offsets) = self
                .execute_query_data(
                    session,
                    &str_lex::escape_literals(&query.to_string()),
                    request,
                    &alias_display,
                )
                .await?;
            let declared = ctas_columns(create, &columns, session.timestamp_type_mapping)?;
            let batches = attach_tz_offsets(batches, &columns, &tz_offsets)?;
            self.create_table_from_batches_target(
                session,
                temporary,
                &database,
                &schema,
                &table,
                declared,
                properties.clone(),
                batches,
                create.or_replace,
            )
            .await?;
            return Ok(QueryResult::status(
                Uuid::new_v4().to_string(),
                StatementKind::CreateTableAs,
                format!("Table {} successfully created.", properties.display(&table)).as_str(),
            ));
        }

        let columns = create
            .columns
            .iter()
            .map(|column| declared_column(column, session.timestamp_type_mapping))
            .collect::<Result<Vec<_>, _>>()?;
        let columns = apply_table_constraints(columns, &create.constraints)?;
        let mut constraints = collect_constraints(create, &columns)?;
        normalize_check_constraints(session, &mut constraints)?;
        self.validate_check_definitions_for_columns(session, &table, &columns, &constraints)
            .await?;
        let mut properties = properties.clone();
        properties.constraints = constraints;
        self.create_table_target(
            session,
            temporary,
            &database,
            &schema,
            &table,
            columns,
            properties.clone(),
            create.or_replace,
        )
        .await?;
        Ok(QueryResult::status(
            Uuid::new_v4().to_string(),
            StatementKind::CreateTable,
            format!("Table {} successfully created.", properties.display(&table)).as_str(),
        ))
    }

    /// Snowflake requires the database and schema to exist before a table can be
    /// created inside them; nothing is created on demand here.
    pub(crate) async fn require_namespace(
        &self,
        database: &str,
        schema: &str,
    ) -> Result<(), EmulatorError> {
        self.require_namespace_database(database).await?;
        let schema_key = crate::catalog::normalize(schema);
        if !self
            .catalog
            .schema_names(database)
            .await
            .iter()
            .any(|candidate| candidate == &schema_key)
        {
            return Err(EmulatorError::ObjectNotFound(format!(
                "{database}.{schema}"
            )));
        }
        Ok(())
    }

    pub(crate) async fn require_namespace_database(
        &self,
        database: &str,
    ) -> Result<(), EmulatorError> {
        let database_key = crate::catalog::normalize(database);
        if !self
            .catalog
            .database_names()
            .await
            .iter()
            .any(|candidate| candidate == &database_key)
        {
            return Err(EmulatorError::ObjectNotFound(database.to_string()));
        }
        Ok(())
    }

    /// `CREATE OR ALTER TABLE`: create the table, or add the columns it declares.
    pub(crate) async fn create_or_alter_table(
        &self,
        session: &mut Session,
        create: &datafusion::sql::sqlparser::ast::CreateTable,
        request: &ExecuteRequest<'_>,
    ) -> Result<QueryResult, EmulatorError> {
        let (database, schema, table) = resolve_table_name(&create.name, session)?;
        if !self.table_exists(session, &database, &schema, &table).await {
            let mut create = create.clone();
            create.or_replace = false;
            create.if_not_exists = false;
            return self.create_table(session, &create, request, None).await;
        }
        let provider = self
            .table_provider(session, &database, &schema, &table)
            .await?;
        let Some(table_provider) = (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
        else {
            return Err(EmulatorError::Unsupported(
                "CREATE OR ALTER TABLE on a view is not supported".to_string(),
            ));
        };
        let existing = table_provider.columns().to_vec();
        let temporary = session
            .temp()
            .table_provider(&database, &schema, &table)
            .await
            .is_some();
        let declared = create
            .columns
            .iter()
            .map(|column| declared_column(column, session.timestamp_type_mapping))
            .collect::<Result<Vec<_>, _>>()?;
        // The statement is the table's target state: columns keep their
        // position, declared ones are updated, undeclared ones are dropped, and
        // new ones are appended.
        let mut columns = Vec::new();
        let mut projection = Vec::new();
        let mut rewrite = false;
        for old in &existing {
            let Some(declared) = declared.iter().find(|column| column.name == old.name) else {
                rewrite = true;
                continue;
            };
            let type_changed = old.snowflake_type != declared.snowflake_type;
            if type_changed {
                rewrite = true;
                projection.push(format!(
                    "CAST({} AS {})",
                    sql_quoted(&old.name),
                    declared.snowflake_type.sql_type()
                ));
            } else {
                projection.push(sql_quoted(&old.name));
            }
            if old.nullable != declared.nullable {
                rewrite = true;
            }
            let mut kept = declared.clone();
            kept.default_locked = old.default_locked || declared.default_locked;
            columns.push(kept);
        }
        for declared in &declared {
            if existing.iter().any(|old| old.name == declared.name) {
                continue;
            }
            let mut added = declared.clone();
            if added.default_sql.is_some() {
                added.default_locked = true;
            }
            if added_column_needs_rewrite(&added) {
                rewrite = true;
            }
            projection.push(added_column_projection(&added)?);
            columns.push(added);
        }
        let mut properties = table_provider.properties().clone();
        properties.constraints = collect_constraints(create, &columns)?;
        normalize_check_constraints(session, &mut properties.constraints)?;
        let declared_properties = table_properties(create)?;
        if declared_properties.comment.is_some() {
            properties.comment = declared_properties.comment;
        }
        if declared_properties.data_retention_time_in_days.is_some() {
            properties.data_retention_time_in_days =
                declared_properties.data_retention_time_in_days;
        }
        if declared_properties
            .max_data_extension_time_in_days
            .is_some()
        {
            properties.max_data_extension_time_in_days =
                declared_properties.max_data_extension_time_in_days;
        }
        if declared_properties.change_tracking.is_some() {
            properties.change_tracking = declared_properties.change_tracking;
        }
        if declared_properties.default_ddl_collation.is_some() {
            properties.default_ddl_collation = declared_properties.default_ddl_collation;
        }
        if declared_properties.enable_schema_evolution.is_some() {
            properties.enable_schema_evolution = declared_properties.enable_schema_evolution;
        }
        if create.cluster_by.is_some() {
            properties.cluster_by = declared_properties.cluster_by;
        }
        apply_constraint_flags(&mut columns, &properties.constraints);
        properties.cluster_by.retain(|expr| {
            expression_columns(expr)
                .iter()
                .all(|name| columns.iter().any(|column| &column.name == name))
        });
        // A check that names a new column cannot be validated against the old
        // table; forcing the rebuild lets the copy validate it atomically.
        let existing_names = existing
            .iter()
            .map(|column| column.name.clone())
            .collect::<std::collections::HashSet<_>>();
        let check_only_existing = |constraint: &ConstraintDefinition| {
            constraint.kind == ConstraintKind::Check
                && constraint
                    .columns
                    .iter()
                    .all(|column| existing_names.contains(column))
        };
        if properties.constraints.iter().any(|constraint| {
            constraint.kind == ConstraintKind::Check && !check_only_existing(constraint)
        }) {
            rewrite = true;
        }
        let old_checks = properties
            .constraints
            .iter()
            .filter(|constraint| check_only_existing(constraint))
            .cloned()
            .collect::<Vec<_>>();
        self.validate_check_definitions(session, table_provider, &table, &old_checks)
            .await?;
        for (index, constraint) in properties.constraints.iter().enumerate() {
            if !check_only_existing(constraint) {
                continue;
            }
            let expression = constraint
                .enforced_sql
                .as_ref()
                .or(constraint.expression.as_ref());
            if let Some(expression) = expression {
                let name = constraint.resolved_name(&table, index);
                self.validate_check_expression(
                    session, &database, &schema, &table, expression, &name,
                )
                .await?;
            }
        }
        if rewrite {
            self.rebuild_table(
                session, &database, &schema, &table, temporary, columns, properties, projection,
            )
            .await?;
        } else {
            if columns.len() > existing.len() {
                self.add_columns(
                    session,
                    &database,
                    &schema,
                    &table,
                    table_provider,
                    columns[existing.len()..].to_vec(),
                )
                .await?;
            }
            self.update_table_metadata(
                session,
                temporary,
                &database,
                &schema,
                &table,
                &columns,
                &properties,
            )
            .await?;
        }
        Ok(QueryResult::status(
            Uuid::new_v4().to_string(),
            StatementKind::AlterTable,
            format!(
                "Table {} successfully altered.",
                crate::model::ident::display_object_last(&create.name)
            )
            .as_str(),
        ))
    }

    pub(crate) async fn table_exists(
        &self,
        session: &Session,
        database: &str,
        schema: &str,
        table: &str,
    ) -> bool {
        if session
            .table_provider(database, schema, table)
            .await
            .is_ok()
        {
            return true;
        }
        self.catalog
            .table_names(database, schema)
            .await
            .iter()
            .any(|candidate| candidate == &crate::catalog::normalize(table))
    }

    /// Look up a table in the session's temporary tables first, then the shared
    /// catalog.
    /// Look a table up the way the session sees it, temporary tables first.
    ///
    /// The metadata rewrites (JSON, FLATTEN, timezone offsets, INSERT defaults)
    /// have to resolve the same object DataFusion will plan, otherwise a
    /// temporary table that shadows a permanent one is described by the
    /// permanent table's columns.
    pub(crate) async fn lookup_table_provider(
        &self,
        session: &Session,
        database: &str,
        schema: &str,
        table: &str,
    ) -> Option<Arc<dyn datafusion::datasource::TableProvider>> {
        session.table_provider(database, schema, table).await.ok()
    }

    pub(crate) async fn table_provider(
        &self,
        session: &Session,
        database: &str,
        schema: &str,
        table: &str,
    ) -> Result<Arc<dyn datafusion::datasource::TableProvider>, EmulatorError> {
        session.table_provider(database, schema, table).await
    }

    async fn create_table_target(
        &self,
        session: &Session,
        temporary: bool,
        database: &str,
        schema: &str,
        table: &str,
        columns: Vec<DeclaredColumn>,
        properties: TableProperties,
        or_replace: bool,
    ) -> Result<(), EmulatorError> {
        if temporary {
            return session
                .temp()
                .create_table(database, schema, table, columns, properties, or_replace)
                .await;
        }
        self.catalog
            .create_table(database, schema, table, columns, properties, or_replace)
            .await
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "the arguments are the statement context the caller already holds; bundling them would only move the unpacking"
    )]
    async fn create_table_from_batches_target(
        &self,
        session: &Session,
        temporary: bool,
        database: &str,
        schema: &str,
        table: &str,
        columns: Vec<DeclaredColumn>,
        properties: TableProperties,
        batches: Vec<RecordBatch>,
        or_replace: bool,
    ) -> Result<(), EmulatorError> {
        if temporary {
            return session
                .temp()
                .create_table_from_batches(
                    database, schema, table, columns, properties, batches, or_replace,
                )
                .await;
        }
        self.catalog
            .create_table_from_batches(
                database, schema, table, columns, properties, batches, or_replace,
            )
            .await
    }

    pub(crate) async fn drop_objects(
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
                    let removed = session
                        .temp()
                        .drop_table(&database, &schema, &table)
                        .await?
                        || self.catalog.drop_table(&database, &schema, &table).await?;
                    if !removed && !if_exists {
                        return Err(EmulatorError::ObjectNotFound(format!(
                            "{database}.{schema}.{table}"
                        )));
                    }
                }
                ObjectType::Schema => {
                    let (database, schema) = resolve_schema_name(name, session)?;
                    session.temp().drop_schema(&database, &schema)?;
                    let removed = self.catalog.drop_schema(&database, &schema).await?;
                    if !removed && !if_exists {
                        return Err(EmulatorError::ObjectNotFound(format!(
                            "{database}.{schema}"
                        )));
                    }
                }
                ObjectType::Database => {
                    let database = ast_helpers::last_ident_key(name);
                    crate::catalog::validate_path_identifier("database", &database)?;
                    session.temp().drop_database(&database)?;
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
}
