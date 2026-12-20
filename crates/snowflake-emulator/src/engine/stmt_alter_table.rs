//! ALTER TABLE: ADD/DROP/RENAME/ALTER COLUMN, SET/UNSET properties, clustering, and the rebuild path some of those need.

use super::*;

/// The spelling a column operation compares against a stored column's display
/// name: unquoted folds to upper case, quoted is kept exactly as written.
fn written_column_spelling(ident: &Ident) -> String {
    match ident.quote_style {
        Some(_) => ident.value.clone(),
        None => ident.value.to_uppercase(),
    }
}

fn column_index_by_spelling(columns: &[DeclaredColumn], ident: &Ident) -> Option<usize> {
    let spelling = written_column_spelling(ident);
    columns
        .iter()
        .position(|column| column.display_name() == spelling)
}

fn invalid_column_identifier(column: &str) -> EmulatorError {
    EmulatorError::Compile {
        code: "000904",
        sql_state: "42000",
        message: format!("invalid identifier '{column}'"),
    }
}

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
                    // A column is a duplicate when its *spelling* is taken, not when
                    // its folded key is: `a` and `"a"` are two columns, `a` and
                    // `"A"` are one name twice.
                    let spelling = column.display_name();
                    let absent = !columns
                        .iter()
                        .any(|existing| existing.display_name() == spelling);
                    if !absent {
                        // `IF NOT EXISTS` names the spelling the statement wrote:
                        // with `"a"` and `a` both present, `ADD IF NOT EXISTS a`
                        // tolerates `A` and does not hide a different spelling.
                        let tolerated = *if_not_exists
                            || add_column_if_not_exists
                                .iter()
                                .any(|name| name == &spelling);
                        if tolerated {
                            continue;
                        }
                        return Err(EmulatorError::AlterColumnExists(spelling));
                    }
                    let taken = columns
                        .iter()
                        .map(|existing| existing.name.clone())
                        .collect::<std::collections::HashSet<_>>();
                    let spellings = columns
                        .iter()
                        .map(DeclaredColumn::display_name)
                        .collect::<std::collections::HashSet<_>>();
                    column.name = crate::catalog::column_key(&spelling, &taken, &spellings);
                    let non_constant_default = column.identity.is_some()
                        || column
                            .default_sql
                            .as_deref()
                            .is_some_and(|default| !is_literal_default(default));
                    if non_constant_default
                        && self
                            .table_has_rows(session, &database, &schema, &table)
                            .await?
                    {
                        return Err(EmulatorError::Compile {
                            code: "002201",
                            sql_state: "22023",
                            message: format!(
                                "Cannot add column '{}' with non-constant default to non-empty table '{}'.",
                                column.display_name(),
                                properties.display(&table)
                            ),
                        });
                    }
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
                    let old_spelling = written_column_spelling(old_column_name);
                    let new_spelling = written_column_spelling(new_column_name);
                    let Some(index) = column_index_by_spelling(&columns, old_column_name) else {
                        return Err(EmulatorError::AlterColumnObjectNotFound(old_spelling));
                    };
                    if columns
                        .iter()
                        .any(|column| column.display_name() == new_spelling)
                    {
                        return Err(EmulatorError::AlterColumnRenameExists(format!(
                            "{}.{}",
                            properties.display(&table),
                            new_spelling
                        )));
                    }
                    let old_key = columns[index].name.clone();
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
                    let taken = columns
                        .iter()
                        .enumerate()
                        .filter(|(position, _)| *position != index)
                        .map(|(_, column)| column.name.clone())
                        .collect::<std::collections::HashSet<_>>();
                    let spellings = columns
                        .iter()
                        .enumerate()
                        .filter(|(position, _)| *position != index)
                        .map(|(_, column)| column.display_name())
                        .chain(std::iter::once(new_spelling.clone()))
                        .collect::<std::collections::HashSet<_>>();
                    let new_key = crate::catalog::column_key(&new_spelling, &taken, &spellings);
                    rename_identifier_in_metadata(
                        &mut columns,
                        &mut properties,
                        &old_key,
                        &new_key,
                    );
                    columns[index].name = new_key;
                    columns[index].display = Some(new_spelling);
                    rewrite = true;
                }
                AlterTableOperation::DropColumn {
                    column_names,
                    if_exists,
                    ..
                } => {
                    for column_name in column_names {
                        let Some(index) = column_index_by_spelling(&columns, column_name) else {
                            if *if_exists {
                                continue;
                            }
                            return Err(EmulatorError::AlterColumnNotFound(
                                written_column_spelling(column_name),
                            ));
                        };
                        let key = columns[index].name.clone();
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
                    let Some(index) = column_index_by_spelling(&columns, column_name) else {
                        return Err(invalid_column_identifier(
                            &crate::model::ident::display_ident(column_name),
                        ));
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
                    let (to_database, to_schema, _to_table) = resolve_table_name(target, session)?;
                    properties.display_name =
                        Some(crate::model::ident::display_object_last(target));
                    // The key the new name is stored under: renaming onto a name
                    // whose folded key another spelling holds takes that spelling's
                    // own key, as `CREATE` would, instead of reporting a duplicate.
                    let to_table = session.catalog().creation_key(
                        &to_database,
                        &to_schema,
                        properties.display_name.as_deref().unwrap_or(&_to_table),
                    );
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
            let source_path = session.temp().path(database, schema, table);
            let target_path = session.temp().path(database, schema, &target);
            if let Err(error) = crate::catalog::copy_identity_sidecar(&source_path, &target_path) {
                self.drop_alter_target(session, temporary, database, schema, &target)
                    .await;
                return Err(error);
            }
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
            if let Some(snapshot) = &archived
                && let Err(error) = crate::catalog::copy_identity_sidecar(
                    snapshot,
                    &self.catalog.table_path(database, schema, &target),
                )
            {
                let _ = self
                    .catalog
                    .restore_archived(database, schema, table, snapshot)
                    .await;
                self.drop_alter_target(session, temporary, database, schema, &target)
                    .await;
                return Err(error);
            }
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

    async fn table_has_rows(
        &self,
        session: &mut Session,
        database: &str,
        schema: &str,
        table: &str,
    ) -> Result<bool, EmulatorError> {
        let reference = format!(
            "{}.{}.{}",
            sql_quoted(&database.to_lowercase()),
            sql_quoted(&schema.to_lowercase()),
            sql_quoted(&table.to_lowercase())
        );
        let frame = session
            .context
            .sql(&format!("SELECT 1 AS x FROM {reference} LIMIT 1"))
            .await
            .map_err(EmulatorError::from)?;
        let batches = frame.collect().await.map_err(EmulatorError::from)?;
        Ok(batches.iter().any(|batch| batch.num_rows() > 0))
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
            let committed = delta.add_columns().with_fields(fields).await?;
            // The added column exists as of this snapshot; a provider that keeps
            // reading the one before it would project a column the data files do
            // not have.
            crate::catalog::snapshots::remember(&path, committed);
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

/// `create-table`: "DEFAULT and AUTOINCREMENT are mutually exclusive; only one
/// can be specified for a column".
///
/// The rule has to hold after every statement that can set either property, so
/// the check is shared by the column definition (`CREATE TABLE`, `CREATE OR ALTER
/// TABLE`, `ADD COLUMN`) and `ALTER TABLE … ALTER COLUMN … SET DEFAULT`; without
/// it an identity column silently stops generating values.
pub(crate) fn check_default_and_identity(column: &DeclaredColumn) -> Result<(), EmulatorError> {
    if column.identity.is_some() && column.default_sql.is_some() {
        return Err(EmulatorError::Sql(format!(
            "DEFAULT and AUTOINCREMENT are mutually exclusive for column '{}'",
            column.display_name()
        )));
    }
    Ok(())
}

pub(crate) fn apply_column_option(
    column: &mut DeclaredColumn,
    option: &ColumnOption,
) -> Result<(), EmulatorError> {
    match option {
        ColumnOption::Null => column.nullable = true,
        ColumnOption::NotNull => column.nullable = false,
        ColumnOption::Default(expr) => column.default_sql = Some(expr.to_string()),
        ColumnOption::Comment(comment) => column.comment = Some(comment.clone()),
        ColumnOption::Collation(name) => column.collation = Some(name.to_string()),
        ColumnOption::PrimaryKey(_) => {
            column.primary_key = true;
            column.nullable = false;
        }
        ColumnOption::Unique(_) => column.unique = true,
        ColumnOption::Check(constraint) => column.check_sql = Some(constraint.expr.to_string()),
        ColumnOption::ForeignKey(constraint) => {
            check_foreign_key_arity(1, constraint)?;
            // A foreign key with non-default actions is accepted but not
            // recorded, as live answers; the per-column flag stays unset so
            // DESCRIBE and the derived constraints agree.
            if foreign_key_is_recorded(constraint) {
                column.references = Some(foreign_key_target(constraint));
            }
        }
        ColumnOption::Identity(kind) => {
            // An identity column is not implicitly `NOT NULL`: `show-columns`’
            // documented output shows `N3_BIGINT BIGINT AUTOINCREMENT` with
            // `null?` `true` and `"nullable":true`, and `create-table` never
            // says otherwise. `NOT NULL` has to be spelled out.
            column.identity = Some(identity_from_kind(kind)?);
        }
        ColumnOption::DialectSpecific(tokens) => {
            // Snowflake parses `COLLATE '<spec>'` into dialect-specific tokens.
            let text = tokens
                .iter()
                .map(|token| token.to_string())
                .collect::<Vec<_>>()
                .join(" ");
            if text.to_uppercase().starts_with("COLLATE") {
                let value = text
                    .split_whitespace()
                    .skip(1)
                    .collect::<Vec<_>>()
                    .join(" ");
                column.collation = Some(value.trim_matches('\'').to_string());
            }
        }
        ColumnOption::Policy(policy) => {
            return Err(EmulatorError::Unsupported(format!(
                "column policies (masking/projection) are not implemented: {policy}"
            )));
        }
        ColumnOption::Tags(tags) => {
            return Err(EmulatorError::Unsupported(format!(
                "column tags are not implemented: {tags}"
            )));
        }
        ColumnOption::Generated { .. } | ColumnOption::Materialized(_) | ColumnOption::Alias(_) => {
            return Err(EmulatorError::Unsupported(
                "generated/virtual columns are not implemented".to_string(),
            ));
        }
        ColumnOption::Invisible
        | ColumnOption::Ephemeral(_)
        | ColumnOption::OnUpdate(_)
        | ColumnOption::CharacterSet(_)
        | ColumnOption::Options(_)
        | ColumnOption::OnConflict(_)
        | ColumnOption::Srid(_) => {}
    }
    Ok(())
}

fn identity_from_kind(kind: &IdentityPropertyKind) -> Result<ColumnIdentity, EmulatorError> {
    let property = match kind {
        IdentityPropertyKind::Autoincrement(property)
        | IdentityPropertyKind::Identity(property) => property,
    };
    let mut identity = ColumnIdentity::default();
    if let Some(parameters) = &property.parameters {
        let parameters = match parameters {
            IdentityPropertyFormatKind::FunctionCall(parameters)
            | IdentityPropertyFormatKind::StartAndIncrement(parameters) => parameters,
        };
        let parse = |expr: &SqlExpr, clause: &str| -> Result<i64, EmulatorError> {
            let value = signed_integer_literal(expr).ok_or_else(|| EmulatorError::Compile {
                code: "001003",
                sql_state: "42000",
                message: format!("syntax error: unexpected '{expr}'"),
            })?;
            i64::try_from(value).map_err(|_| EmulatorError::Compile {
                code: "001008",
                sql_state: "22023",
                message: format!("invalid value [{value}] for parameter 'SEQUENCE_{clause}'"),
            })
        };
        identity.start = parse(&parameters.seed, "START")?;
        identity.step = parse(&parameters.increment, "INCREMENT")?;
        // `create-sequence`: "any **non-zero** value"; a zero step would hand the
        // same value to every row.
        if identity.step == 0 {
            return Err(EmulatorError::Compile {
                code: "001422",
                sql_state: "22023",
                message: "invalid value '0' for property 'SEQUENCE_INCREMENT'".to_string(),
            });
        }
    }
    // Snowflake's default is NOORDER; only an explicit `ORDER` turns it on.
    identity.order = matches!(property.order, Some(IdentityPropertyOrder::Order));
    Ok(identity)
}

/// Resolve the identifier of a table-level constraint column reference.
pub(crate) fn column_expr_ident(
    column: &datafusion::sql::sqlparser::ast::IndexColumn,
) -> Result<Ident, EmulatorError> {
    match &column.column.expr {
        SqlExpr::Identifier(ident) => Ok(ident.clone()),
        other => Err(EmulatorError::Unsupported(format!(
            "constraint expressions are not implemented: {other}"
        ))),
    }
}

/// Column keys an expression refers to, lowercased and de-duplicated.
pub(crate) fn expr_column_keys(expr: &SqlExpr) -> Vec<String> {
    let mut keys = Vec::new();
    let _ = datafusion::sql::sqlparser::ast::visit_expressions(expr, |expr| {
        if let SqlExpr::Identifier(ident) = expr {
            let key = ident.value.to_lowercase();
            if !keys.contains(&key) {
                keys.push(key);
            }
        }
        std::ops::ControlFlow::<()>::Continue(())
    });
    keys
}

/// The identifier as the statement wrote it: a quoted one keeps its quotes
/// (and doubled internal quotes), an unquoted one keeps its spelling.
fn written_ident(ident: &Ident) -> String {
    match ident.quote_style {
        Some(quote) => format!(
            "{quote}{}{quote}",
            ident.value.replace(quote, &format!("{quote}{quote}"))
        ),
        None => ident.value.clone(),
    }
}

/// `FOREIGN KEY` target rendered the way `DESCRIBE` and `SHOW IMPORTED KEYS`
/// show it: `TABLE(COL, ...)`, each column keeping the quoting the statement
/// wrote so the same parser can recover the referenced column's spelling.
pub(crate) fn foreign_key_target(
    foreign: &datafusion::sql::sqlparser::ast::ForeignKeyConstraint,
) -> String {
    let mut target = foreign.foreign_table.to_string();
    if !foreign.referred_columns.is_empty() {
        target.push('(');
        target.push_str(
            &foreign
                .referred_columns
                .iter()
                .map(written_ident)
                .collect::<Vec<_>>()
                .join(", "),
        );
        target.push(')');
    }
    target
}

/// Snowflake refuses a foreign key whose column count differs from its
/// reference column list. An empty reference list stays legal: it takes the
/// referenced table's primary key, whose width is known only when the target
/// resolves, so the mismatch surfaces there as an unnamed reference rather
/// than a DDL error.
pub(crate) fn check_foreign_key_arity(
    foreign_key_columns: usize,
    foreign: &datafusion::sql::sqlparser::ast::ForeignKeyConstraint,
) -> Result<(), EmulatorError> {
    if !foreign.referred_columns.is_empty() && foreign.referred_columns.len() != foreign_key_columns
    {
        return Err(EmulatorError::Sql(format!(
            "SQL compilation error: Number of columns in foreign key ({foreign_key_columns}) does not match number of reference columns ({}).",
            foreign.referred_columns.len()
        )));
    }
    Ok(())
}

/// Live Snowflake accepts a foreign key whose referential actions are not the
/// defaults — `ON DELETE CASCADE`, `ON UPDATE SET NULL`, `MATCH SIMPLE`,
/// `MATCH PARTIAL`, inline or out-of-line — but records no constraint for it:
/// it is absent from `SHOW IMPORTED KEYS` and from every INFORMATION_SCHEMA
/// view. Only a foreign key whose actions are all the default `NO ACTION` and
/// whose match option is `FULL` (or absent) is recorded, so the emulator
/// skips the others at DDL time rather than reporting rules live never shows.
pub(crate) fn foreign_key_is_recorded(
    foreign: &datafusion::sql::sqlparser::ast::ForeignKeyConstraint,
) -> bool {
    let (update_rule, delete_rule, match_option) = foreign_key_rules(foreign);
    let is_default_action = |rule: &Option<String>| {
        rule.as_deref().is_none_or(|rule| rule == "NO ACTION")
    };
    is_default_action(&update_rule)
        && is_default_action(&delete_rule)
        && match_option.as_deref().is_none_or(|m| m == "FULL")
}

/// The `ON UPDATE`, `ON DELETE` and `MATCH` properties of a foreign key; each
/// `None` is the documented default (`NO ACTION`, `NO ACTION`, `FULL`).
pub(crate) fn foreign_key_rules(
    foreign: &datafusion::sql::sqlparser::ast::ForeignKeyConstraint,
) -> (Option<String>, Option<String>, Option<String>) {
    use datafusion::sql::sqlparser::ast::ConstraintReferenceMatchKind;
    let match_option = foreign.match_kind.map(|kind| {
        match kind {
            ConstraintReferenceMatchKind::Full => "FULL",
            ConstraintReferenceMatchKind::Partial => "PARTIAL",
            ConstraintReferenceMatchKind::Simple => "SIMPLE",
        }
        .to_string()
    });
    let update_rule = foreign.on_update.map(|action| action.to_string());
    let delete_rule = foreign.on_delete.map(|action| action.to_string());
    (update_rule, delete_rule, match_option)
}

/// The inline constraints declared on one column definition.
pub(crate) fn column_constraint_definitions(
    column: &ColumnDef,
    columns: &[DeclaredColumn],
) -> Result<Vec<ConstraintDefinition>, EmulatorError> {
    let key = column.name.value.to_lowercase();
    let name = |ident: &Option<Ident>| ident.as_ref().map(crate::model::ident::display_ident);
    let mut constraints = Vec::new();
    for option in &column.options {
        match &option.option {
            ColumnOption::PrimaryKey(primary) => constraints.push(ConstraintDefinition {
                name: name(&primary.name),
                kind: ConstraintKind::PrimaryKey,
                columns: vec![key.clone()],
                expression: None,
                enforced_sql: None,
                references: None,
                update_rule: None,
                delete_rule: None,
                match_option: None,
                rely: false,
            }),
            ColumnOption::Unique(unique) => constraints.push(ConstraintDefinition {
                name: name(&unique.name),
                kind: ConstraintKind::Unique,
                columns: vec![key.clone()],
                expression: None,
                enforced_sql: None,
                references: None,
                update_rule: None,
                delete_rule: None,
                match_option: None,
                rely: false,
            }),
            ColumnOption::Check(check) => {
                let mut covered = expr_column_keys(&check.expr);
                covered.retain(|key| columns.iter().any(|column| &column.name == key));
                if covered.is_empty() {
                    covered.push(key.clone());
                }
                constraints.push(ConstraintDefinition::check(
                    name(&check.name),
                    check.expr.to_string(),
                    covered,
                ));
            }
            ColumnOption::ForeignKey(foreign) => {
                check_foreign_key_arity(1, foreign)?;
                if !foreign_key_is_recorded(foreign) {
                    continue;
                }
                let (update_rule, delete_rule, match_option) = foreign_key_rules(foreign);
                constraints.push(ConstraintDefinition {
                    name: name(&foreign.name),
                    kind: ConstraintKind::ForeignKey,
                    columns: vec![key.clone()],
                    expression: None,
                    enforced_sql: None,
                    references: Some(foreign_key_target(foreign)),
                    update_rule,
                    delete_rule,
                    match_option,
                    rely: false,
                });
            }
            _ => {}
        }
    }
    Ok(constraints)
}

/// Snowflake only accepts a literal default on a non-empty table when a column
/// is *added* (`alter-table`, ADD COLUMN).
fn is_literal_default(default: &str) -> bool {
    let expression = Parser::new(&SnowflakeDialect {})
        .try_with_sql(default)
        .and_then(|mut parser| parser.parse_expr());
    match expression {
        Ok(SqlExpr::Value(_)) => true,
        Ok(SqlExpr::UnaryOp { expr, .. }) => matches!(expr.as_ref(), SqlExpr::Value(_)),
        _ => false,
    }
}

/// Source expression that fills an added column for the rows already present
/// (Snowflake populates them with the default; an identity column gets values).
pub(crate) fn added_column_projection(column: &DeclaredColumn) -> Result<String, EmulatorError> {
    if let Some(identity) = &column.identity {
        return Ok(format!(
            "CAST({} + {} * (ROW_NUMBER() OVER () - 1) AS {})",
            identity.start,
            identity.step,
            column.snowflake_type.sql_type()
        ));
    }
    if let Some(default) = &column.default_sql {
        return Ok(default.clone());
    }
    Ok(format!(
        "CAST(NULL AS {})",
        column.snowflake_type.sql_type()
    ))
}

/// `true` when adding the column cannot be metadata-only: the existing rows
/// need the default/identity value, or a NOT NULL column has to be refused.
pub(crate) fn added_column_needs_rewrite(column: &DeclaredColumn) -> bool {
    column.identity.is_some() || column.default_sql.is_some() || !column.nullable
}

/// Quote a storage key for use in generated SQL.
pub(crate) fn sql_quoted(name: &str) -> String {
    crate::model::ident::quoted_sql(name)
}

/// Position of a constraint by its Snowflake name (explicit or generated).
fn constraint_index(
    constraints: &[ConstraintDefinition],
    table: &str,
    name: &str,
) -> Option<usize> {
    constraints
        .iter()
        .enumerate()
        .position(|(index, constraint)| {
            constraint
                .resolved_name(table, index)
                .eq_ignore_ascii_case(name)
        })
}

/// One out-of-line constraint from `ALTER TABLE ... ADD CONSTRAINT`.
fn constraint_definition(
    constraint: &TableConstraint,
    columns: &[DeclaredColumn],
) -> Result<Option<ConstraintDefinition>, EmulatorError> {
    let name = |ident: &Option<Ident>| ident.as_ref().map(crate::model::ident::display_ident);
    let definition = match constraint {
        TableConstraint::PrimaryKey(primary) => ConstraintDefinition {
            name: name(&primary.name),
            kind: ConstraintKind::PrimaryKey,
            columns: primary
                .columns
                .iter()
                .map(|column| column_expr_ident(column).map(|ident| ident.value.to_lowercase()))
                .collect::<Result<Vec<_>, _>>()?,
            expression: None,
            enforced_sql: None,
            references: None,
            update_rule: None,
            delete_rule: None,
            match_option: None,
            rely: false,
        },
        TableConstraint::Unique(unique) => ConstraintDefinition {
            name: name(&unique.name),
            kind: ConstraintKind::Unique,
            columns: unique
                .columns
                .iter()
                .map(|column| column_expr_ident(column).map(|ident| ident.value.to_lowercase()))
                .collect::<Result<Vec<_>, _>>()?,
            expression: None,
            enforced_sql: None,
            references: None,
            update_rule: None,
            delete_rule: None,
            match_option: None,
            rely: false,
        },
        TableConstraint::Check(check) => {
            let mut covered = expr_column_keys(&check.expr);
            covered.retain(|key| columns.iter().any(|column| &column.name == key));
            ConstraintDefinition::check(name(&check.name), check.expr.to_string(), covered)
        }
        TableConstraint::ForeignKey(foreign) => {
            check_foreign_key_arity(foreign.columns.len(), foreign)?;
            if !foreign_key_is_recorded(foreign) {
                return Ok(None);
            }
            let (update_rule, delete_rule, match_option) = foreign_key_rules(foreign);
            ConstraintDefinition {
                name: name(&foreign.name),
                kind: ConstraintKind::ForeignKey,
                columns: foreign
                    .columns
                    .iter()
                    .map(|column| column.value.to_lowercase())
                    .collect(),
                expression: None,
                enforced_sql: None,
                references: Some(foreign_key_target(foreign)),
                update_rule,
                delete_rule,
                match_option,
                rely: false,
            }
        }
        _ => return Ok(None),
    };
    Ok(Some(definition))
}

/// Fill in the write-path form of every `CHECK` expression.
///
/// The user's text is kept for `DESCRIBE`; the engine's string/number/date
/// rewrites (`LEFT` -> `sf_str_left`, `SUBSTR` shapes, numeric casts) and the
/// identifier normalisation are what the write path evaluates, so a `CHECK`
/// behaves like the same expression in a `SELECT`.
pub(crate) fn normalize_check_constraints(
    session: &Session,
    constraints: &mut [ConstraintDefinition],
) -> Result<(), EmulatorError> {
    for constraint in constraints.iter_mut() {
        if constraint.kind != ConstraintKind::Check || constraint.enforced_sql.is_some() {
            continue;
        }
        let Some(expression) = constraint.expression.clone() else {
            continue;
        };
        constraint.enforced_sql = Some(normalize_check_sql(session, &expression)?);
    }
    Ok(())
}

fn normalize_check_sql(session: &Session, expression: &str) -> Result<String, EmulatorError> {
    let sql = format!("SELECT ({expression})");
    let mut statements = Parser::parse_sql(&SnowflakeDialect {}, &sql)
        .map_err(|error| EmulatorError::Sql(format!("invalid CHECK expression: {error}")))?;
    let Some(statement) = statements.first_mut() else {
        return Ok(expression.to_string());
    };
    num_rewrite::rewrite_statement(statement)?;
    crate::model::ident::lowercase_quoted_identifiers(statement);
    str_rewrite::rewrite_statement(statement);
    dt_rewrite::rewrite_statement(statement, &dt_context(session))?;
    cast_rewrite::rewrite_statement(statement)?;
    let Statement::Query(query) = &*statement else {
        return Ok(expression.to_string());
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        return Ok(expression.to_string());
    };
    let Some(item) = select.projection.first() else {
        return Ok(expression.to_string());
    };
    let mut expression = match item {
        SelectItem::UnnamedExpr(expression) => expression.clone(),
        SelectItem::ExprWithAlias { expr, .. } => expr.clone(),
        _ => return Ok(expression.to_string()),
    };
    let _ = expression.visit(&mut CheckIdentifierNormalizer);
    Ok(expression.to_string())
}

/// Lower-case every identifier and drop a table qualifier, because the check
/// is evaluated against a one-row-source alias, not the table itself.
struct CheckIdentifierNormalizer;

impl VisitorMut for CheckIdentifierNormalizer {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &mut SqlExpr) -> std::ops::ControlFlow<()> {
        match expr {
            SqlExpr::Identifier(ident) => ident.value = ident.value.to_lowercase(),
            SqlExpr::CompoundIdentifier(idents) => {
                if let Some(last) = idents.last() {
                    *expr = SqlExpr::Identifier(Ident::new(last.value.to_lowercase()));
                }
            }
            _ => {}
        }
        std::ops::ControlFlow::Continue(())
    }
}

/// Recompute the per-column constraint flags from the recorded constraints.
pub(crate) fn apply_constraint_flags(
    columns: &mut [DeclaredColumn],
    constraints: &[ConstraintDefinition],
) {
    for column in columns.iter_mut() {
        column.primary_key = false;
        column.unique = false;
        column.check_sql = None;
        column.references = None;
    }
    for constraint in constraints {
        match constraint.kind {
            ConstraintKind::PrimaryKey => {
                for key in &constraint.columns {
                    if let Some(column) = columns.iter_mut().find(|column| &column.name == key) {
                        column.primary_key = true;
                        column.nullable = false;
                    }
                }
            }
            ConstraintKind::Unique => {
                for key in &constraint.columns {
                    if let Some(column) = columns.iter_mut().find(|column| &column.name == key) {
                        column.unique = true;
                    }
                }
            }
            ConstraintKind::ForeignKey => {
                for key in &constraint.columns {
                    if let Some(column) = columns.iter_mut().find(|column| &column.name == key) {
                        column.references = constraint.references.clone();
                    }
                }
            }
            ConstraintKind::Check => {
                for key in &constraint.columns {
                    if let Some(column) = columns.iter_mut().find(|column| &column.name == key) {
                        column.check_sql = constraint.expression.clone();
                    }
                }
            }
        }
    }
}

/// Rewrite every stored expression that names a renamed column.
fn rename_identifier_in_metadata(
    columns: &mut [DeclaredColumn],
    properties: &mut TableProperties,
    old: &str,
    new: &str,
) {
    for column in columns.iter_mut() {
        column.default_sql = column
            .default_sql
            .as_ref()
            .map(|sql| rename_identifier(sql, old, new));
        column.check_sql = column
            .check_sql
            .as_ref()
            .map(|sql| rename_identifier(sql, old, new));
    }
    for constraint in &mut properties.constraints {
        constraint.expression = constraint
            .expression
            .as_ref()
            .map(|sql| rename_identifier(sql, old, new));
        constraint.enforced_sql = constraint
            .enforced_sql
            .as_ref()
            .map(|sql| rename_identifier(sql, old, new));
        for column in &mut constraint.columns {
            if column == old {
                *column = new.to_string();
            }
        }
    }
}

struct RenameIdentifier {
    old: String,
    new: Ident,
}

impl VisitorMut for RenameIdentifier {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &mut SqlExpr) -> std::ops::ControlFlow<()> {
        if let SqlExpr::Identifier(ident) = expr
            && ident.value.eq_ignore_ascii_case(&self.old)
        {
            *expr = SqlExpr::Identifier(self.new.clone());
        }
        std::ops::ControlFlow::Continue(())
    }
}

/// Column keys an expression names.
pub(crate) fn expression_columns(sql: &str) -> Vec<String> {
    let Ok(expression) = Parser::new(&SnowflakeDialect {})
        .try_with_sql(sql)
        .and_then(|mut parser| parser.parse_expr())
    else {
        return Vec::new();
    };
    let mut keys = Vec::new();
    let _ = datafusion::sql::sqlparser::ast::visit_expressions(&expression, |expr| {
        if let SqlExpr::Identifier(ident) = expr {
            keys.push(ident.value.to_lowercase());
        }
        std::ops::ControlFlow::<()>::Continue(())
    });
    keys
}

fn expression_references_column(sql: &str, key: &str) -> bool {
    expression_columns(sql).iter().any(|column| column == key)
}

fn rename_identifier(sql: &str, old: &str, new: &str) -> String {
    let Ok(mut expr) = Parser::new(&SnowflakeDialect {})
        .try_with_sql(sql)
        .and_then(|mut parser| parser.parse_expr())
    else {
        return sql.to_string();
    };
    let mut renamer = RenameIdentifier {
        old: old.to_string(),
        new: crate::model::ident::quote(new),
    };
    let _ = expr.visit(&mut renamer);
    expr.to_string()
}

/// Interpret the `SET TBLPROPERTIES` markers produced by
/// [`ddl_rewrite::rewrite_alter_set`].
fn apply_alter_markers(
    columns: &mut [DeclaredColumn],
    properties: &mut TableProperties,
    options: &[SqlOption],
) -> Result<(), EmulatorError> {
    for option in options {
        let SqlOption::KeyValue { key, value } = option else {
            return Err(EmulatorError::Unsupported(format!(
                "ALTER TABLE ... SET {option} is not implemented"
            )));
        };
        let key_text = key.value.to_lowercase();
        let value_text = match value {
            SqlExpr::Value(value) => sql_value_string(&value.value),
            other => other.to_string(),
        };
        // A column comment carries the spelling the statement wrote, which the
        // lower-cased property keys would erase (`"MiXeD"` and `MIXED` differ).
        if let Some(spelling) = key.value.strip_prefix("__sf_col_comment_unset_") {
            let Some(column) = columns
                .iter_mut()
                .find(|entry| entry.display_name() == spelling)
            else {
                return Err(invalid_column_identifier(spelling));
            };
            column.comment = None;
        } else if let Some(spelling) = key.value.strip_prefix("__sf_col_comment_") {
            let Some(column) = columns
                .iter_mut()
                .find(|entry| entry.display_name() == spelling)
            else {
                return Err(invalid_column_identifier(spelling));
            };
            column.comment = Some(value_text);
        } else if let Some(property) = key_text.strip_prefix("__sf_set_") {
            set_table_property(properties, property, &value_text)?;
        } else if let Some(property) = key_text.strip_prefix("__sf_unset_") {
            unset_table_property(properties, property)?;
        } else if let Some(old_name) = key_text.strip_prefix("__sf_rename_constraint_") {
            let Some(index) = constraint_index(properties.constraints.as_slice(), "", old_name)
                .or_else(|| {
                    properties.constraints.iter().position(|constraint| {
                        constraint
                            .name
                            .as_deref()
                            .is_some_and(|name| name.eq_ignore_ascii_case(old_name))
                    })
                })
            else {
                return Err(EmulatorError::Sql(format!(
                    "Constraint '{old_name}' does not exist."
                )));
            };
            properties.constraints[index].name = Some(value_text);
        } else {
            return Err(EmulatorError::Unsupported(format!(
                "ALTER TABLE ... SET {} is not implemented",
                key.value
            )));
        }
    }
    Ok(())
}

fn set_table_property(
    properties: &mut TableProperties,
    property: &str,
    value: &str,
) -> Result<(), EmulatorError> {
    match property {
        "comment" => properties.comment = Some(value.to_string()),
        "data_retention_time_in_days" => {
            properties.data_retention_time_in_days = Some(property_u64(property, value)?);
        }
        "max_data_extension_time_in_days" => {
            properties.max_data_extension_time_in_days = Some(property_u64(property, value)?);
        }
        "change_tracking" => properties.change_tracking = Some(property_bool(property, value)?),
        "default_ddl_collation" => properties.default_ddl_collation = Some(value.to_string()),
        "enable_schema_evolution" => {
            properties.enable_schema_evolution = Some(property_bool(property, value)?)
        }
        other => {
            return Err(EmulatorError::Unsupported(format!(
                "ALTER TABLE ... SET {} is not implemented",
                other.to_uppercase()
            )));
        }
    }
    Ok(())
}

fn unset_table_property(
    properties: &mut TableProperties,
    property: &str,
) -> Result<(), EmulatorError> {
    match property {
        "comment" => properties.comment = None,
        "data_retention_time_in_days" => properties.data_retention_time_in_days = None,
        "max_data_extension_time_in_days" => properties.max_data_extension_time_in_days = None,
        "change_tracking" => properties.change_tracking = None,
        "default_ddl_collation" => properties.default_ddl_collation = None,
        "enable_schema_evolution" => properties.enable_schema_evolution = None,
        other => {
            return Err(EmulatorError::Unsupported(format!(
                "ALTER TABLE ... UNSET {} is not implemented",
                other.to_uppercase()
            )));
        }
    }
    Ok(())
}

fn property_u64(property: &str, value: &str) -> Result<u64, EmulatorError> {
    value.parse().map_err(|_| {
        EmulatorError::Sql(format!(
            "invalid value '{value}' for {}",
            property.to_uppercase()
        ))
    })
}

fn property_bool(property: &str, value: &str) -> Result<bool, EmulatorError> {
    match value.to_ascii_uppercase().as_str() {
        "TRUE" => Ok(true),
        "FALSE" => Ok(false),
        _ => Err(EmulatorError::Sql(format!(
            "invalid value '{value}' for {}",
            property.to_uppercase()
        ))),
    }
}

/// Snowflake accepts `COMMENT = '<text>'`, which sqlparser collects into the
/// table options rather than into `CreateTable::comment`.
pub(crate) fn table_comment(
    create: &datafusion::sql::sqlparser::ast::CreateTable,
) -> Option<String> {
    if let Some(comment) = &create.comment {
        return Some(match comment {
            CommentDef::WithEq(comment) | CommentDef::WithoutEq(comment) => comment.clone(),
        });
    }
    let options = match &create.table_options {
        CreateTableOptions::With(options)
        | CreateTableOptions::Options(options)
        | CreateTableOptions::Plain(options)
        | CreateTableOptions::TableProperties(options) => options,
        CreateTableOptions::None => return None,
    };
    for option in options {
        match option {
            SqlOption::Comment(comment) => {
                return Some(match comment {
                    CommentDef::WithEq(comment) | CommentDef::WithoutEq(comment) => comment.clone(),
                });
            }
            SqlOption::KeyValue { key, value } if key.value.eq_ignore_ascii_case("COMMENT") => {
                let text = match value {
                    SqlExpr::Value(value) => sql_value_string(value),
                    other => other.to_string(),
                };
                return Some(text.trim_matches('\'').to_string());
            }
            _ => {}
        }
    }
    None
}
