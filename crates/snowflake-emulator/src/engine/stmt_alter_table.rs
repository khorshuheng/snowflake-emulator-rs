//! ALTER TABLE: ADD/DROP/RENAME/ALTER COLUMN, SET/UNSET properties, clustering, and the rebuild path some of those need.

use super::*;

impl Engine {
    pub(crate) async fn alter_table(
        &self,
        session: &mut Session,
        name: &ObjectName,
        operations: &[AlterTableOperation],
        if_exists: bool,
        add_column_if_not_exists: &[String],
    ) -> Result<QueryResult, EmulatorError> {
        let (database, schema, table) = resolve_table_name(name, session)?;
        let temporary = session
            .temp()
            .table_provider(&database, &schema, &table)
            .await
            .is_some();
        let provider = match self
            .table_provider(session, &database, &schema, &table)
            .await
        {
            Ok(provider) => provider,
            Err(_) if if_exists => return Ok(Self::alter_status()),
            Err(error) => return Err(error),
        };
        let Some(table_provider) = (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
        else {
            return Err(EmulatorError::Unsupported(
                "ALTER TABLE on a non-Delta table".to_string(),
            ));
        };
        let original = table_provider.columns().to_vec();
        let mut columns = original.clone();
        let mut properties = table_provider.properties().clone();
        // Source expression for each target column, in declared order. Populated
        // lazily so a metadata-only ALTER never builds a projection.
        let mut projection: Vec<String> = original
            .iter()
            .map(|column| sql_quoted(&column.name))
            .collect();
        let mut rewrite = false;

        for operation in operations {
            match operation {
                AlterTableOperation::AddColumn {
                    column_def,
                    if_not_exists,
                    ..
                } => {
                    let mut column = declared_column(column_def, session.timestamp_type_mapping)?;
                    let absent = !columns.iter().any(|existing| existing.name == column.name);
                    if !absent {
                        let tolerated = *if_not_exists
                            || add_column_if_not_exists
                                .iter()
                                .any(|name| name == &column.name);
                        if tolerated {
                            continue;
                        }
                        return Err(EmulatorError::Sql(format!(
                            "Column '{}' already exists in table '{}'.",
                            column.display_name(),
                            table
                        )));
                    }
                    column.name = column.name.to_lowercase();
                    let needs_rewrite = added_column_needs_rewrite(&column);
                    let projection_sql = added_column_projection(&column)?;
                    if column.default_sql.is_some() {
                        // `alter-table-column` forbids dropping this default later.
                        column.default_locked = true;
                    }
                    columns.push(column);
                    projection.push(projection_sql);
                    if needs_rewrite {
                        // The existing rows have to receive the default/identity
                        // value (or a NOT NULL column makes the rebuild fail
                        // cleanly instead of leaving an unreadable table).
                        rewrite = true;
                    }
                    let mut definitions = column_constraint_definitions(column_def, &columns)?;
                    if definitions
                        .iter()
                        .any(|constraint| constraint.kind == ConstraintKind::Check)
                    {
                        // The new column only exists on the target, so let the
                        // rebuild validate the check atomically.
                        rewrite = true;
                    }
                    normalize_check_constraints(session, &mut definitions)?;
                    properties.constraints.extend(definitions);
                }
                AlterTableOperation::RenameColumn {
                    old_column_name,
                    new_column_name,
                } => {
                    let old_key = old_column_name.value.to_lowercase();
                    let new_key = new_column_name.value.to_lowercase();
                    let Some(index) = columns.iter().position(|column| column.name == old_key)
                    else {
                        return Err(EmulatorError::Sql(format!(
                            "Column '{}' does not exist in table '{}'.",
                            old_column_name.value, table
                        )));
                    };
                    if columns
                        .iter()
                        .any(|column| column.name == new_key && column.name != old_key)
                    {
                        return Err(EmulatorError::Sql(format!(
                            "Column '{}' already exists in table '{}'.",
                            new_column_name.value, table
                        )));
                    }
                    if properties
                        .cluster_by
                        .iter()
                        .any(|expr| expression_references_column(expr, &old_key))
                    {
                        return Err(EmulatorError::Sql(format!(
                            "Cannot rename column '{}' because it is part of a clustering key.",
                            old_column_name.value
                        )));
                    }
                    rename_identifier_in_metadata(
                        &mut columns,
                        &mut properties,
                        &old_key,
                        &new_key,
                    );
                    columns[index].name = new_key;
                    columns[index].display =
                        Some(crate::model::ident::display_ident(new_column_name));
                    rewrite = true;
                }
                AlterTableOperation::DropColumn {
                    column_names,
                    if_exists,
                    ..
                } => {
                    for column_name in column_names {
                        let key = column_name.value.to_lowercase();
                        let Some(index) = columns.iter().position(|column| column.name == key)
                        else {
                            if *if_exists {
                                continue;
                            }
                            return Err(EmulatorError::Sql(format!(
                                "Column '{}' does not exist in table '{}'.",
                                column_name.value, table
                            )));
                        };
                        columns.remove(index);
                        projection.remove(index);
                        properties
                            .constraints
                            .retain(|constraint| !constraint.columns.contains(&key));
                        properties
                            .cluster_by
                            .retain(|expr| !expression_references_column(expr, &key));
                        rewrite = true;
                    }
                    if columns.is_empty() {
                        return Err(EmulatorError::Unsupported(
                            "a table must keep at least one column".to_string(),
                        ));
                    }
                }
                AlterTableOperation::AlterColumn { column_name, op } => {
                    let key = column_name.value.to_lowercase();
                    let Some(index) = columns.iter().position(|column| column.name == key) else {
                        return Err(EmulatorError::Sql(format!(
                            "Column '{}' does not exist in table '{}'.",
                            column_name.value, table
                        )));
                    };
                    match op {
                        datafusion::sql::sqlparser::ast::AlterColumnOperation::SetNotNull => {
                            columns[index].nullable = false;
                            rewrite = true;
                        }
                        datafusion::sql::sqlparser::ast::AlterColumnOperation::DropNotNull => {
                            columns[index].nullable = true;
                            rewrite = true;
                        }
                        datafusion::sql::sqlparser::ast::AlterColumnOperation::SetDefault {
                            value,
                        } => {
                            // `create-table`: "DEFAULT and AUTOINCREMENT are mutually
                            // exclusive", whether the default is declared with the
                            // column or attached to it later.
                            let mut candidate = columns[index].clone();
                            candidate.default_sql = Some(value.to_string());
                            check_default_and_identity(&candidate)?;
                            columns[index] = candidate;
                        }
                        datafusion::sql::sqlparser::ast::AlterColumnOperation::DropDefault => {
                            if columns[index].default_locked {
                                return Err(EmulatorError::Sql(format!(
                                    "Cannot drop the default value of column '{}' because it was added to an existing table with a default",
                                    columns[index].display_name()
                                )));
                            }
                            columns[index].default_sql = None;
                        }
                        datafusion::sql::sqlparser::ast::AlterColumnOperation::SetDataType {
                            data_type,
                            ..
                        } => {
                            let new_type = SnowflakeType::from_sql_with_mapping(
                                data_type,
                                session.timestamp_type_mapping,
                            )?;
                            // `alter-table-column`: the target type must be NUMBER
                            // or a text type, and a text column can only widen.
                            let allowed = matches!(
                                new_type,
                                SnowflakeType::Number { .. } | SnowflakeType::Text { .. }
                            );
                            if !allowed {
                                return Err(EmulatorError::Unsupported(format!(
                                    "ALTER COLUMN ... SET DATA TYPE {} is not supported: only NUMBER and text types can be changed",
                                    new_type.sql_type()
                                )));
                            }
                            if let (
                                SnowflakeType::Text { length: old_length },
                                SnowflakeType::Text { length: new_length },
                            ) = (&columns[index].snowflake_type, &new_type)
                            {
                                let old_length = old_length
                                    .unwrap_or(crate::model::types::DEFAULT_VARCHAR_LENGTH);
                                let new_length = new_length
                                    .unwrap_or(crate::model::types::DEFAULT_VARCHAR_LENGTH);
                                if new_length < old_length {
                                    return Err(EmulatorError::Sql(format!(
                                        "Cannot reduce the length of column '{}' from {} to {}",
                                        columns[index].display_name(),
                                        old_length,
                                        new_length
                                    )));
                                }
                            }
                            if new_type != columns[index].snowflake_type {
                                let cast = format!(
                                    "CAST({} AS {})",
                                    projection[index],
                                    new_type.sql_type()
                                );
                                columns[index].snowflake_type = new_type;
                                projection[index] = cast;
                                rewrite = true;
                            }
                        }
                        other => {
                            return Err(EmulatorError::Unsupported(format!(
                                "ALTER TABLE ... ALTER COLUMN {other:?} is not supported"
                            )));
                        }
                    }
                }
                AlterTableOperation::AddConstraint { constraint, .. } => {
                    let Some(mut definition) = constraint_definition(constraint, &columns)? else {
                        return Err(EmulatorError::Unsupported(
                            "constraint type is not implemented".to_string(),
                        ));
                    };
                    normalize_check_constraints(session, std::slice::from_mut(&mut definition))?;
                    if let Some(name) = &definition.name
                        && constraint_index(&properties.constraints, &table, name).is_some()
                    {
                        return Err(EmulatorError::Sql(format!(
                            "Constraint '{name}' already exists."
                        )));
                    }
                    if definition.kind == ConstraintKind::Check {
                        // `ALTER TABLE ... ADD CONSTRAINT ... CHECK` validates the
                        // rows already in the table (ENABLE VALIDATE is the
                        // default for CHECK constraints).
                        let index = properties.constraints.len();
                        let name = definition.resolved_name(&table, index);
                        self.validate_check_definitions(
                            session,
                            table_provider,
                            &table,
                            std::slice::from_ref(&definition),
                        )
                        .await?;
                        let expression = definition
                            .enforced_sql
                            .as_ref()
                            .or(definition.expression.as_ref());
                        if let Some(expression) = expression {
                            self.validate_check_expression(
                                session, &database, &schema, &table, expression, &name,
                            )
                            .await?;
                        }
                    }
                    properties.constraints.push(definition);
                }
                AlterTableOperation::DropConstraint {
                    name, if_exists, ..
                } => {
                    let Some(index) =
                        constraint_index(&properties.constraints, &table, &name.value)
                    else {
                        if *if_exists {
                            continue;
                        }
                        return Err(EmulatorError::Sql(format!(
                            "Constraint '{}' does not exist.",
                            name.value
                        )));
                    };
                    properties.constraints.remove(index);
                }
                AlterTableOperation::RenameConstraint { old_name, new_name } => {
                    let Some(index) =
                        constraint_index(&properties.constraints, &table, &old_name.value)
                    else {
                        return Err(EmulatorError::Sql(format!(
                            "Constraint '{}' does not exist.",
                            old_name.value
                        )));
                    };
                    properties.constraints[index].name =
                        Some(crate::model::ident::display_ident(new_name));
                }
                AlterTableOperation::RenameTable { table_name } => {
                    let target = match table_name {
                        datafusion::sql::sqlparser::ast::RenameTableNameKind::To(name)
                        | datafusion::sql::sqlparser::ast::RenameTableNameKind::As(name) => name,
                    };
                    let (to_database, to_schema, to_table) = resolve_table_name(target, session)?;
                    properties.display_name =
                        Some(crate::model::ident::display_object_last(target));
                    if temporary {
                        session
                            .temp()
                            .move_table(
                                &database,
                                &schema,
                                &table,
                                &to_database,
                                &to_schema,
                                &to_table,
                                properties,
                            )
                            .await?;
                    } else {
                        self.catalog
                            .move_table(
                                &database,
                                &schema,
                                &table,
                                &to_database,
                                &to_schema,
                                &to_table,
                                properties,
                            )
                            .await?;
                    }
                    return Ok(Self::alter_status());
                }
                AlterTableOperation::SwapWith { table_name } => {
                    let (other_database, other_schema, other_table) =
                        resolve_table_name(table_name, session)?;
                    if temporary || other_database != database || other_schema != schema {
                        return Err(EmulatorError::Unsupported(
                            "SWAP WITH requires two permanent tables in the same schema"
                                .to_string(),
                        ));
                    }
                    self.catalog
                        .swap_tables(&database, &schema, &table, &other_table)
                        .await?;
                    return Ok(Self::alter_status());
                }
                AlterTableOperation::ClusterBy { exprs } => {
                    properties.cluster_by = exprs.iter().map(|expr| expr.to_string()).collect();
                }
                AlterTableOperation::DropClusteringKey => {
                    properties.cluster_by.clear();
                }
                AlterTableOperation::SuspendRecluster | AlterTableOperation::ResumeRecluster => {}
                AlterTableOperation::SetTblProperties { table_properties } => {
                    apply_alter_markers(&mut columns, &mut properties, table_properties)?;
                }
                other => {
                    return Err(EmulatorError::Unsupported(format!(
                        "ALTER TABLE {other} is not supported"
                    )));
                }
            }
        }

        apply_constraint_flags(&mut columns, &properties.constraints);
        // A column removed by another action cannot stay in the clustering key.
        properties.cluster_by.retain(|expr| {
            expression_columns(expr)
                .iter()
                .all(|name| columns.iter().any(|column| &column.name == name))
        });
        if rewrite {
            debug_assert_eq!(columns.len(), projection.len());
            self.rebuild_table(
                session, &database, &schema, &table, temporary, columns, properties, projection,
            )
            .await?;
            return Ok(Self::alter_status());
        }
        if columns.len() > original.len() {
            self.add_columns(
                session,
                &database,
                &schema,
                &table,
                table_provider,
                columns[original.len()..].to_vec(),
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
        Ok(Self::alter_status())
    }

    fn alter_status() -> QueryResult {
        QueryResult::status(
            Uuid::new_v4().to_string(),
            StatementKind::AlterTable,
            "Statement executed successfully.",
        )
    }

    pub(crate) async fn update_table_metadata(
        &self,
        session: &Session,
        temporary: bool,
        database: &str,
        schema: &str,
        table: &str,
        columns: &[DeclaredColumn],
        properties: &TableProperties,
    ) -> Result<(), EmulatorError> {
        if temporary {
            session
                .temp()
                .update_table_metadata(
                    database,
                    schema,
                    table,
                    columns.to_vec(),
                    properties.clone(),
                )
                .await
        } else {
            self.catalog
                .update_table_metadata(
                    database,
                    schema,
                    table,
                    columns.to_vec(),
                    properties.clone(),
                )
                .await
        }
    }

    /// Compile `CHECK` expressions against a set of column definitions before
    /// the table exists, so a failed validation cannot replace an existing
    /// table (the `OR REPLACE` case).
    pub(crate) async fn validate_check_definitions_for_columns(
        &self,
        session: &Session,
        table: &str,
        columns: &[DeclaredColumn],
        constraints: &[ConstraintDefinition],
    ) -> Result<(), EmulatorError> {
        let checks = constraints
            .iter()
            .enumerate()
            .filter(|(_, constraint)| constraint.kind == ConstraintKind::Check)
            .filter_map(|(index, constraint)| {
                let sql = constraint
                    .enforced_sql
                    .as_ref()
                    .or(constraint.expression.as_ref())?;
                Some((constraint.resolved_name(table, index), sql.clone()))
            })
            .collect::<Vec<_>>();
        if checks.is_empty() {
            return Ok(());
        }
        let schema = SnowflakeTable::planner_schema_for_columns(columns)?;
        let state = session.context.state();
        for (name, sql) in checks {
            SnowflakeTable::validate_check_sql_on_schema(&state, &schema, &name, &sql).await?;
        }
        Ok(())
    }

    /// Compile every `CHECK` against the table's schema, so an invalid
    /// expression fails the DDL instead of every later write.
    pub(crate) async fn validate_check_definitions(
        &self,
        session: &Session,
        table_provider: &SnowflakeTable,
        table: &str,
        constraints: &[ConstraintDefinition],
    ) -> Result<(), EmulatorError> {
        let checks = constraints
            .iter()
            .enumerate()
            .filter(|(_, constraint)| constraint.kind == ConstraintKind::Check)
            .filter_map(|(index, constraint)| {
                let sql = constraint
                    .enforced_sql
                    .as_ref()
                    .or(constraint.expression.as_ref())?;
                Some((constraint.resolved_name(table, index), sql.clone()))
            })
            .collect::<Vec<_>>();
        if checks.is_empty() {
            return Ok(());
        }
        let state = session.context.state();
        for (name, sql) in checks {
            table_provider
                .validate_check_sql(&state, &name, &sql)
                .await?;
        }
        Ok(())
    }

    /// Evaluate a `CHECK` expression over the rows already in a table.
    pub(crate) async fn validate_check_expression(
        &self,
        session: &mut Session,
        database: &str,
        schema: &str,
        table: &str,
        expression: &str,
        name: &str,
    ) -> Result<(), EmulatorError> {
        let reference = format!(
            "{}.{}.{}",
            sql_quoted(&database.to_lowercase()),
            sql_quoted(&schema.to_lowercase()),
            sql_quoted(&table.to_lowercase())
        );
        let sql =
            format!("SELECT COUNT(*) AS violations FROM {reference} WHERE ({expression}) IS FALSE");
        // The expression is already normalised (engine UDF names, lower-case
        // identifiers), so it can be planned directly instead of re-entering
        // the full engine inside an ALTER's own call chain.
        let frame = session
            .context
            .sql(&sql)
            .await
            .map_err(EmulatorError::from)?;
        let batches = frame.collect().await.map_err(EmulatorError::from)?;
        let violations = batches
            .first()
            .and_then(|batch| {
                let column = batch.column(0);
                if let Some(values) = column
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::Int64Array>()
                {
                    return Some(values.value(0));
                }
                column
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::UInt64Array>()
                    .map(|values| values.value(0) as i64)
            })
            .unwrap_or(0);
        if violations > 0 {
            return Err(EmulatorError::CheckViolation(name.to_string()));
        }
        Ok(())
    }

    /// Rebuild a table's storage for a schema change Delta cannot express as
    /// metadata (rename, drop, type or nullability change).
    ///
    /// The new definition is created under a temporary name, the rows are copied
    /// with the projection, and the old table is replaced only after the copy
    /// succeeds.
    pub(crate) async fn rebuild_table(
        &self,
        session: &mut Session,
        database: &str,
        schema: &str,
        table: &str,
        temporary: bool,
        columns: Vec<DeclaredColumn>,
        properties: TableProperties,
        projection: Vec<String>,
    ) -> Result<(), EmulatorError> {
        let target = format!("__sfemu_alter_{}", Uuid::new_v4().simple());
        if temporary {
            session
                .temp()
                .create_table(
                    database,
                    schema,
                    &target,
                    columns.clone(),
                    properties.clone(),
                    false,
                )
                .await?;
        } else {
            self.catalog
                .create_table(
                    database,
                    schema,
                    &target,
                    columns.clone(),
                    properties.clone(),
                    false,
                )
                .await?;
        }
        // Storage keys are lower case; quoting them verbatim keeps a mixed-case
        // session name from missing the registered table.
        let target_reference = format!(
            "{}.{}.{}",
            sql_quoted(&database.to_lowercase()),
            sql_quoted(&schema.to_lowercase()),
            sql_quoted(&target.to_lowercase())
        );
        let source_reference = format!(
            "{}.{}.{}",
            sql_quoted(&database.to_lowercase()),
            sql_quoted(&schema.to_lowercase()),
            sql_quoted(&table.to_lowercase())
        );
        let column_list = columns
            .iter()
            .map(|column| sql_quoted(&column.name))
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!(
            "INSERT INTO {target_reference} ({column_list}) SELECT {} FROM {source_reference}",
            projection.join(", ")
        );
        let outcome = self.execute_rebuild_copy(
            session,
            ExecuteRequest {
                sql: &sql,
                bindings: None,
                describe_only: false,
                multi_statement_count: None,
                timezone: None,
            },
        );
        if let Err(error) = outcome {
            self.drop_alter_target(session, temporary, database, schema, &target)
                .await;
            return Err(error);
        }
        if temporary {
            session.temp().drop_table(database, schema, table).await?;
            if let Err(error) = session
                .temp()
                .move_table(
                    database, schema, &target, database, schema, table, properties,
                )
                .await
            {
                self.drop_alter_target(session, temporary, database, schema, &target)
                    .await;
                return Err(error);
            }
        } else {
            let archived = match self.catalog.archive_table(database, schema, table).await {
                Ok(archived) => archived,
                Err(error) => {
                    self.drop_alter_target(session, temporary, database, schema, &target)
                        .await;
                    return Err(error);
                }
            };
            let retention = properties.retention_days();
            if let Err(error) = self
                .catalog
                .move_table(
                    database, schema, &target, database, schema, table, properties,
                )
                .await
            {
                if let Some(snapshot) = &archived {
                    let _ = self
                        .catalog
                        .restore_archived(database, schema, table, snapshot)
                        .await;
                }
                self.drop_alter_target(session, temporary, database, schema, &target)
                    .await;
                return Err(error);
            }
            self.catalog
                .purge_history(database, schema, table, retention);
        }
        Ok(())
    }

    /// Run the copy an `ALTER TABLE` rebuild performs.
    ///
    /// The copy is an ordinary `INSERT ... SELECT` re-entering the engine, and
    /// the nested planning needs more stack than a 2 MB test/worker thread has.
    /// Running it on a dedicated thread with a roomier stack keeps a schema
    /// change from aborting the process (or the test suite) with a stack
    /// overflow.
    fn execute_rebuild_copy(
        &self,
        session: &mut Session,
        request: ExecuteRequest<'_>,
    ) -> Result<QueryResult, EmulatorError> {
        let run = || {
            std::thread::scope(|scope| {
                let handle = std::thread::Builder::new()
                    .stack_size(16 * 1024 * 1024)
                    .name("sfemu-alter-rebuild".to_string())
                    .spawn_scoped(scope, || {
                        let _internal = InternalExecutionGuard::enter();
                        let runtime = tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                            .map_err(|error| EmulatorError::Sql(error.to_string()))?;
                        runtime.block_on(self.execute(session, request))
                    })
                    .map_err(|error| EmulatorError::Sql(error.to_string()))?;
                handle.join().unwrap_or_else(|_| {
                    Err(EmulatorError::Sql(
                        "the table rewrite terminated unexpectedly".to_string(),
                    ))
                })
            })
        };
        // The copy blocks this thread. On a multi-thread runtime tell tokio to
        // move other tasks to a spare worker; a current-thread runtime (tests)
        // has no spare worker and would panic on `block_in_place`.
        let multi_thread = tokio::runtime::Handle::try_current()
            .map(|handle| {
                matches!(
                    handle.runtime_flavor(),
                    tokio::runtime::RuntimeFlavor::MultiThread
                )
            })
            .unwrap_or(false);
        if multi_thread {
            tokio::task::block_in_place(run)
        } else {
            run()
        }
    }

    async fn drop_alter_target(
        &self,
        session: &Session,
        temporary: bool,
        database: &str,
        schema: &str,
        target: &str,
    ) {
        if temporary {
            let _ = session.temp().drop_table(database, schema, target).await;
        } else {
            let _ = self.catalog.drop_table(database, schema, target).await;
        }
    }

    /// Add columns to an existing table, widening the Delta schema.
    pub(crate) async fn add_columns(
        &self,
        session: &Session,
        database: &str,
        schema: &str,
        table: &str,
        table_provider: &SnowflakeTable,
        added: Vec<DeclaredColumn>,
    ) -> Result<(), EmulatorError> {
        let mut columns = table_provider.columns().to_vec();
        for column in added {
            if columns.iter().any(|existing| existing.name == column.name) {
                continue;
            }
            columns.push(column);
        }
        if columns.len() == table_provider.columns().len() {
            return Ok(());
        }
        let temporary = session
            .temp()
            .table_provider(database, schema, table)
            .await
            .is_some();
        let path = if temporary {
            session.temp().path(database, schema, table)
        } else {
            self.catalog.table_path(database, schema, table)
        };
        let delta = crate::catalog::load_table_for_alter(&path).await?;
        let fields = columns
            .iter()
            .skip(table_provider.columns().len())
            .flat_map(DeclaredColumn::storage_fields)
            .map(|field| crate::catalog::delta_struct_field(&field))
            .collect::<Result<Vec<_>, _>>()?;
        if !fields.is_empty() {
            let _ = delta.add_columns().with_fields(fields).await?;
        }
        self.catalog.persist_column_types(&path, &columns).await;
        let replacement =
            SnowflakeTable::new(path, columns, table_provider.properties().clone()).await?;
        if temporary {
            session.temp().register_table(
                database,
                schema,
                table,
                Arc::new(replacement) as Arc<dyn datafusion::datasource::TableProvider>,
            )?;
        } else {
            self.catalog
                .register_table_provider(database, schema, table, Arc::new(replacement))
                .await?;
        }
        Ok(())
    }
}
