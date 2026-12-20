//! Transaction bookkeeping around a statement run: what a write records, what a commit captures, and what a rollback restores.

use super::*;

impl Engine {
    /// Refresh the bookkeeping of the tables a statement wrote to: their
    /// statistics sidecar, and their Time Travel history.
    ///
    /// Snowflake purges data older than `DATA_RETENTION_TIME_IN_DAYS` in the
    /// background; the emulator does it after a write so the retention window is
    /// observable. Failures are logged rather than turned into statement errors:
    /// the write itself already committed.
    pub(crate) async fn after_write(&self, session: &Session, statements: &[Statement]) {
        let mut relations = Vec::new();
        for statement in statements {
            let writes = match statement {
                Statement::Insert(_)
                | Statement::Update(_)
                | Statement::Delete(_)
                | Statement::Truncate(_)
                | Statement::Merge { .. }
                | Statement::AlterTable(_) => true,
                Statement::CopyIntoSnowflake { .. } => true,
                Statement::CreateTable(create) => create.query.is_some(),
                _ => false,
            };
            if !writes {
                continue;
            }
            let _ = datafusion::sql::sqlparser::ast::visit_relations(statement, |name| {
                relations.push(name.clone());
                std::ops::ControlFlow::<()>::Continue(())
            });
        }
        for name in relations {
            let parts = name
                .0
                .iter()
                .filter_map(|part| part.as_ident())
                .map(|ident| ident.value.to_lowercase())
                .collect::<Vec<_>>();
            let (database, schema, table) = match parts.as_slice() {
                [table] => (
                    session.database.clone(),
                    session.schema.clone(),
                    table.clone(),
                ),
                [schema, table] => (session.database.clone(), schema.clone(), table.clone()),
                [database, schema, table] => (database.clone(), schema.clone(), table.clone()),
                _ => continue,
            };
            let Ok(provider) = session.table_provider(&database, &schema, &table).await else {
                continue;
            };
            let Some(snowflake) = (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
            else {
                continue;
            };
            // Keep the statistics sidecar current so `SHOW TABLES` and
            // `INFORMATION_SCHEMA` never have to parse this table's log.
            if let Err(error) = snowflake.refresh_stats().await {
                tracing::debug!("statistics refresh of {table} skipped: {error}");
            }
            // Serialize the purge with Time Travel readers: a reader holds the
            // table's read lock, so an expired snapshot cannot disappear under it.
            // An internal statement (the copy inside a rebuild) already runs
            // under the outer statement's write lock; taking it again would
            // deadlock.
            if internal_execution() {
                crate::catalog::purge_history_path(
                    snowflake.path(),
                    snowflake.properties().retention_days(),
                );
            } else {
                let lock = self.catalog.table_lock(&database, &schema, &table);
                let _guard = lock.write_owned().await;
                crate::catalog::purge_history_path(
                    snowflake.path(),
                    snowflake.properties().retention_days(),
                );
            }
        }
    }

    /// Execute one statement of a request: the `OR ALTER` recovery, `@stage`
    /// tables, and the statement itself.
    // The DDL side of a statement (the `OR ALTER` and `CLONE` recoveries, and the
    // `ADD COLUMN IF NOT EXISTS` names) arrives as separate slices the caller
    // already has; bundling them would only move the unpacking elsewhere.
    /// The current Delta version of every table a statement writes to.
    /// `DESCRIBE TRANSACTION <id>` (`sql-reference/sql/desc-transaction`).
    ///
    /// Answers for any transaction this emulator still remembers — running,
    /// committed, rolled back, or aborted, and whichever session started it. An
    /// id it does not know is the error a live account gives.
    pub(crate) fn describe_transaction(
        &self,
        session: &Session,
        id: &str,
    ) -> Result<QueryResult, EmulatorError> {
        let parsed: i64 = id
            .parse()
            .map_err(|_| txn_rewrite::invalid_transaction(id))?;
        let Some(record) = session.catalog_store().txn_registry().by_id(parsed) else {
            return Err(txn_rewrite::invalid_transaction(id));
        };
        Ok(transaction_report(
            StatementKind::Describe,
            &[TransactionReport::of(&record)],
            true,
        ))
    }

    /// Whether one of these statements commits the open transaction.
    ///
    /// Snowflake documents "most DDL" (`sql-reference/transactions`); the set here
    /// is what a live account does, recorded in `docs/transactions.md`. Creating a
    /// namespace or a stage does not commit, and a `CREATE … IF NOT EXISTS` that
    /// finds the object already present is a no-op that does not commit either.
    pub(crate) async fn commits_transaction(
        &self,
        session: &Session,
        statements: &[Statement],
    ) -> Result<bool, EmulatorError> {
        for statement in statements {
            let commits = match statement {
                Statement::AlterTable(_) => true,
                Statement::Drop { object_type, .. } => matches!(
                    object_type,
                    ObjectType::Table
                        | ObjectType::View
                        | ObjectType::Stage
                        | ObjectType::Schema
                        | ObjectType::Database
                ),
                Statement::CreateTable(create) => {
                    !create.if_not_exists || !self.create_table_is_noop(session, create).await
                }
                Statement::CreateView(create) => {
                    !create.if_not_exists || !self.view_exists(session, &create.name).await
                }
                _ => false,
            };
            if commits {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// A `CREATE TABLE … IF NOT EXISTS` whose table is already there does
    /// nothing, so it does not commit an open transaction.
    pub(crate) async fn create_table_is_noop(
        &self,
        session: &Session,
        create: &datafusion::sql::sqlparser::ast::CreateTable,
    ) -> bool {
        if create.or_replace {
            return false;
        }
        let Ok((database, schema, table)) = resolve_table_name(&create.name, session) else {
            return false;
        };
        self.table_exists(session, &database, &schema, &table).await
    }

    pub(crate) async fn view_exists(&self, session: &Session, name: &ObjectName) -> bool {
        let Ok((database, schema, view)) = resolve_table_name(name, session) else {
            return false;
        };
        self.catalog
            .view_definitions(&database, &schema)
            .await
            .iter()
            .any(|definition| definition.name.eq_ignore_ascii_case(&view))
    }

    /// The tables these statements write rows into, in name order, each with
    /// whether every statement writing it only appends rows.
    ///
    /// Resolving is shared by staging and by the table claims, so the copy a
    /// transaction stages and the claim it holds are the same table. The order
    /// is fixed so a transaction that writes several tables cannot claim them in
    /// an order another transaction claims in reverse.
    ///
    /// `appends` is true when nothing in the batch removes or rewrites a row of
    /// that table — a plain `INSERT`, a `COPY INTO`: rows land as new files, so
    /// the write cannot conflict with another session's. A table written both
    /// ways is not append-only.
    pub(crate) fn write_targets(
        &self,
        session: &Session,
        statements: &[Statement],
    ) -> impl std::future::Future<Output = Vec<(String, String, String, bool)>> {
        let mut targets: Vec<(String, String, String, bool)> = Vec::new();
        for statement in statements {
            let appends = appends_rows(statement);
            for name in statement_write_targets(statement) {
                let Ok(target) = resolve_table_name(&name, session) else {
                    continue;
                };
                match targets.iter_mut().find(|(database, schema, table, _)| {
                    *database == target.0 && *schema == target.1 && *table == target.2
                }) {
                    Some(existing) => existing.3 = existing.3 && appends,
                    None => targets.push((target.0, target.1, target.2, appends)),
                }
            }
        }
        targets.sort();
        std::future::ready(targets)
    }

    /// Copy every table these statements write to, before they run.
    ///
    /// A statement inside a transaction must resolve its target to this
    /// session's staged copy, and that has to be true before the statement is
    /// planned, not when the write executes.
    pub(crate) async fn stage_statement_targets(
        &self,
        session: &Session,
        statements: &[Statement],
    ) -> Result<(), EmulatorError> {
        for (database, schema, table, appends) in self.write_targets(session, statements).await {
            match session
                .stage_table(&database, &schema, &table, !appends)
                .await
            {
                Ok(()) => {}
                // A target that does not exist is the statement's error to
                // report, not the staging's.
                Err(EmulatorError::ObjectNotFound(_)) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    pub(crate) async fn capture_versions(
        &self,
        session: &Session,
        statements: &[Statement],
    ) -> Vec<(String, String, String, u64)> {
        let mut captured: Vec<(String, String, String, u64)> = Vec::new();
        for statement in statements {
            for name in statement_targets(statement) {
                let Ok((database, schema, table)) = resolve_table_name(&name, session) else {
                    continue;
                };
                if captured.iter().any(|(d, s, t, _)| {
                    d.eq_ignore_ascii_case(&database)
                        && s.eq_ignore_ascii_case(&schema)
                        && t.eq_ignore_ascii_case(&table)
                }) {
                    continue;
                }
                let Some(provider) = self
                    .lookup_table_provider(session, &database, &schema, &table)
                    .await
                else {
                    continue;
                };
                let Some(provider_table) =
                    (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
                else {
                    continue;
                };
                if let Ok(version) = provider_table.current_version().await {
                    captured.push((database, schema, table, version));
                }
            }
        }
        captured
    }

    /// Undo the commits a failed statement made, newest table first.
    /// Returns the tables the undo could not restore: the caller appends them
    /// to the statement's error, so a partly-undone failure is not mistaken for
    /// a clean one.
    pub(crate) async fn restore_versions(
        &self,
        session: &Session,
        captured: &[(String, String, String, u64)],
    ) -> Vec<String> {
        let mut failures = Vec::new();
        for (database, schema, table, version) in captured.iter().rev() {
            let Some(provider) = self
                .lookup_table_provider(session, database, schema, table)
                .await
            else {
                continue;
            };
            let Some(provider_table) =
                (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
            else {
                continue;
            };
            match provider_table.restore_to(*version).await {
                // The statistics sidecar described the writes that were just
                // undone, and `after_write` does not run for a failed statement.
                Ok(()) => {
                    if let Err(error) = provider_table.refresh_stats().await {
                        tracing::debug!("statistics refresh after undo skipped: {error}");
                    }
                }
                Err(error) => {
                    tracing::warn!(
                        "could not undo a failed statement on {database}.{schema}.{table}: {error}"
                    );
                    failures.push(format!("{database}.{schema}.{table}: {error}"));
                }
            }
        }
        failures
    }

    /// Run the `DELETE`/`INSERT` pair of a conditional overwrite.
    ///
    /// The insertion goes first when the rows to delete can be pinned by value:
    /// a rejected insertion (the common failure — a value rule, a cast, an
    /// unknown column) then changes nothing, instead of leaving the deletion
    /// committed. When the matched set is too large to pin, the pair runs in
    /// Snowflake's written order and the deletion cannot be taken back.
    ///
    /// Returns `None` when the statements are not the pair this handles.
    pub(crate) async fn run_conditional_overwrite(
        &self,
        session: &mut Session,
        statements: &mut [Statement],
        request: &ExecuteRequest<'_>,
        transient_schemas: &std::collections::HashSet<String>,
    ) -> Result<Option<(QueryResult, QueryResult)>, EmulatorError> {
        let [delete_statement, insert_statement] = statements else {
            return Ok(None);
        };
        let Statement::Delete(delete) = &*delete_statement else {
            return Ok(None);
        };
        let snapshot = dml_rewrite::plan_snapshot_delete(self, session, request, delete).await?;
        // The insert runs before the delete for the pinned case, and the delete
        // first otherwise; only one of them borrows the session at a time.
        match snapshot {
            dml_rewrite::DeletePlan::Nothing => {
                let inserted = Box::pin(self.run_statement(
                    session,
                    insert_statement,
                    request,
                    transient_schemas,
                    &StatementText::default(),
                ))
                .await?;
                let deleted =
                    QueryResult::dml(Uuid::new_v4().to_string(), StatementKind::Delete, vec![0]);
                Ok(Some((deleted, inserted)))
            }
            dml_rewrite::DeletePlan::ByIdentity(mut identity) => {
                let inserted = Box::pin(self.run_statement(
                    session,
                    insert_statement,
                    request,
                    transient_schemas,
                    &StatementText::default(),
                ))
                .await?;
                let deleted = self
                    .delete_by_identity(session, delete, &mut identity, request)
                    .await?;
                let deleted = QueryResult::dml(
                    Uuid::new_v4().to_string(),
                    StatementKind::Delete,
                    vec![deleted],
                );
                Ok(Some((deleted, inserted)))
            }
            _ => {
                let deleted = Box::pin(self.run_statement(
                    session,
                    delete_statement,
                    request,
                    transient_schemas,
                    &StatementText::default(),
                ))
                .await?;
                let inserted = Box::pin(self.run_statement(
                    session,
                    insert_statement,
                    request,
                    transient_schemas,
                    &StatementText::default(),
                ))
                .await?;
                Ok(Some((deleted, inserted)))
            }
        }
    }

    /// Delete the rows selected by an identity predicate, returning how many.
    ///
    /// The rows are read one chunk at a time and the chunk is removed before the
    /// next one is read, so the matched set is never held in memory.
    pub(crate) async fn delete_by_identity(
        &self,
        session: &mut Session,
        delete: &datafusion::sql::sqlparser::ast::Delete,
        plan: &mut dml_rewrite::IdentityDelete,
        request: &ExecuteRequest<'_>,
    ) -> Result<u64, EmulatorError> {
        // `plan_delete` only takes this path for a single plain-table target.
        let tables = match &delete.from {
            datafusion::sql::sqlparser::ast::FromTable::WithFromKeyword(tables)
            | datafusion::sql::sqlparser::ast::FromTable::WithoutKeyword(tables) => tables,
        };
        let Some(datafusion::sql::sqlparser::ast::TableFactor::Table { name, .. }) =
            tables.first().map(|table| &table.relation)
        else {
            return Err(EmulatorError::Unsupported(
                "DELETE requires a plain target table".to_string(),
            ));
        };
        let (database, schema, table) = resolve_table_name(name, session)?;
        let Some(provider) = self
            .lookup_table_provider(session, &database, &schema, &table)
            .await
        else {
            return Err(EmulatorError::ObjectNotFound(format!(
                "{database}.{schema}.{table}"
            )));
        };
        let mut deleted = 0u64;
        loop {
            let chunk = plan.next_chunk(self, session, request).await?;
            if chunk.is_empty() {
                break;
            }
            // The session state is taken per chunk: reading the next chunk runs
            // a query, which may register tables in it.
            let state = session.context.state();
            let mut chunk_deleted = 0u64;
            for filter in &chunk {
                let plan = provider.delete_from(&state, vec![filter.clone()]).await?;
                let batches = datafusion::physical_plan::collect(plan, state.task_ctx()).await?;
                chunk_deleted += batches
                    .first()
                    .and_then(|batch| batch.column_by_name("count"))
                    .and_then(|column| {
                        column
                            .as_any()
                            .downcast_ref::<datafusion::arrow::array::UInt64Array>()
                    })
                    .and_then(|values| values.iter().flatten().next())
                    .unwrap_or(0);
            }
            if chunk_deleted == 0 {
                // The rows the identity selected are still there; continuing
                // would read the same chunk forever.
                return Err(EmulatorError::Unsupported(
                    "DELETE matched rows that its storage could not remove; the statement was \
                     stopped to avoid deleting the same rows again"
                        .to_string(),
                ));
            }
            deleted += chunk_deleted;
        }
        Ok(deleted)
    }

    pub(crate) async fn execute_statement(
        &self,
        session: &mut Session,
        statement: &Statement,
        request: &ExecuteRequest<'_>,
        transient_schemas: &std::collections::HashSet<String>,
        text: &StatementText,
    ) -> Result<QueryResult, EmulatorError> {
        let StatementText {
            recursive_view,
            clone_clause,
            add_column_if_not_exists,
            transaction_name,
            source_named,
            ..
        } = text;
        let clone_clause = clone_clause.as_deref();
        let transaction_name = transaction_name.as_deref();
        // `INTERSECT` and `MINUS`/`EXCEPT` take no `ALL` or `BY NAME` in
        // Snowflake's grammar (`sql-reference/operators-query`); DataFusion
        // would happily run them.
        set_operations::reject_unsupported_quantifiers(statement)?;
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
                transient,
                clone,
                ..
            } => {
                self.create_database(
                    session,
                    db_name,
                    *if_not_exists,
                    *or_replace,
                    *transient,
                    clone.as_ref(),
                    clone_clause,
                )
                .await
            }
            Statement::CreateSchema {
                schema_name,
                if_not_exists,
                clone,
                ..
            } => {
                self.create_schema(
                    session,
                    schema_name,
                    *if_not_exists,
                    transient_schemas,
                    clone.as_ref(),
                    clone_clause,
                )
                .await
            }
            Statement::CreateTable(create) => {
                self.create_table(session, create, request, clone_clause, *source_named)
                    .await
            }
            Statement::CreateStage { .. } => self.create_stage(session, statement).await,
            Statement::CreateView(create) => {
                self.create_view(
                    session,
                    create,
                    request,
                    text,
                    *recursive_view,
                    *source_named,
                )
                .await
            }
            Statement::List(staging) => {
                self.list_stage(session, &staging.stage, staging.pattern.as_ref())
                    .await
            }
            Statement::Remove(staging) => {
                self.remove_stage_files(session, &staging.stage, staging.pattern.as_ref())
                    .await
            }
            Statement::CopyIntoSnowflake { .. } => {
                self.copy_into(session, statement, request).await
            }
            Statement::Drop {
                object_type,
                if_exists,
                names,
                ..
            } => {
                if matches!(
                    object_type,
                    datafusion::sql::sqlparser::ast::ObjectType::View
                ) {
                    self.drop_view(session, names, *if_exists).await
                } else if matches!(
                    object_type,
                    datafusion::sql::sqlparser::ast::ObjectType::Stage
                ) {
                    self.drop_stage(session, names, *if_exists).await
                } else {
                    self.drop_objects(session, object_type, *if_exists, names)
                        .await
                }
            }
            Statement::AlterTable(alter) => {
                self.alter_table(
                    session,
                    &alter.name,
                    &alter.operations,
                    alter.if_exists,
                    add_column_if_not_exists,
                )
                .await
            }
            Statement::Truncate(truncate) => {
                let mut deleted = 0u64;
                for target in &truncate.table_names {
                    let (database, schema, table) = resolve_table_name(&target.name, session)?;
                    let provider = session.table_provider(&database, &schema, &table).await?;
                    let table_provider =
                        (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>();
                    let Some(table_provider) = table_provider else {
                        return Err(EmulatorError::Unsupported(
                            "TRUNCATE on a non-Delta table".to_string(),
                        ));
                    };
                    let delta = table_provider.load_delta_table().await?;
                    let (committed, metrics) = delta.delete().await?;
                    // The rows are gone as of this snapshot; the next statement must
                    // not read the one before it.
                    table_provider.remember_after_write(committed);
                    deleted += metrics.num_deleted_rows.unwrap_or(0) as u64;
                }
                Ok(QueryResult::dml(
                    Uuid::new_v4().to_string(),
                    StatementKind::Delete,
                    vec![deleted],
                ))
            }
            Statement::ShowTables {
                terse,
                history,
                extended,
                full,
                external,
                show_options,
            } => {
                show_scope::reject_output_flags(
                    &show_scope::TABLES,
                    *terse,
                    *extended,
                    *full,
                    *external,
                )?;
                show_scope::reject_history(*history)?;
                // Boxed: the resolved scope and the per-table metadata give this
                // branch a large future, and a debug build overflows the test
                // thread's 2 MiB stack when it is inlined here.
                Box::pin(self.show_tables(session, show_options, *terse)).await
            }
            Statement::ShowVariable { variable }
                if variable
                    .first()
                    .is_some_and(|name| name.value.eq_ignore_ascii_case("STAGES")) =>
            {
                let pattern = show_stages_pattern(variable);
                self.show_stages(session, pattern.as_deref()).await
            }
            // `SHOW TRANSACTIONS` has no AST node either: it parses as
            // `SHOW VARIABLE TRANSACTIONS`.
            Statement::ShowVariable { variable }
                if variable
                    .first()
                    .is_some_and(|name| name.value.eq_ignore_ascii_case("TRANSACTIONS")) =>
            {
                Ok(show_transactions(session))
            }
            Statement::ShowVariable { variable }
                if variable
                    .first()
                    .is_some_and(|name| name.value.eq_ignore_ascii_case("LOCKS")) =>
            {
                Ok(show_locks(session))
            }
            Statement::ShowVariable { variable }
                if variable
                    .first()
                    .is_some_and(|name| name.value.eq_ignore_ascii_case("WAREHOUSES")) =>
            {
                // `SHOW WAREHOUSES` documents `LIKE '<pattern>'` only. The text
                // scanner answers that form; anything else reaches this arm as
                // trailing idents (`WITH PRIVILEGES MONITOR`, `IN ACCOUNT`), and a
                // clause the statement does not document is rejected by name - not
                // answered with the clause silently dropped.
                let pattern = match variable.as_slice() {
                    [_] => None,
                    [_, marker] => match marker.value.strip_prefix(SHOW_LIKE_MARKER) {
                        Some(pattern) => Some(pattern.to_string()),
                        None => return Err(undocumented_show_clause("WAREHOUSES", variable)),
                    },
                    _ => return Err(undocumented_show_clause("WAREHOUSES", variable)),
                };
                Ok(show_warehouses(session, pattern.as_deref()))
            }
            Statement::ShowVariable { variable }
                if variable
                    .first()
                    .is_some_and(|name| name.value.eq_ignore_ascii_case("PARAMETERS")) =>
            {
                // A `LIKE` filter inside a batch loses its pattern in the parse,
                // so answering it with every parameter would be a wrong answer.
                if variable.len() > 1 {
                    return Err(EmulatorError::Unsupported(
                        "SHOW PARAMETERS LIKE is only supported as a statement of its own"
                            .to_string(),
                    ));
                }
                Ok(show_parameters::result(session, None))
            }
            Statement::ShowDatabases {
                terse,
                history,
                show_options,
            } => {
                // `TERSE` and `HISTORY` reach the handler: the first selects a
                // shape and the second adds a column.
                show_scope::reject_output_flags(
                    &show_scope::DATABASES,
                    *terse,
                    false,
                    false,
                    false,
                )?;
                // Boxed: the resolved scope and the per-table metadata give this
                // branch a large future, and a debug build overflows the test
                // thread's 2 MiB stack when it is inlined here.
                Box::pin(self.show_databases(session, show_options, *terse, *history)).await
            }
            Statement::ShowSchemas {
                terse,
                history,
                show_options,
            } => {
                // `TERSE` passes the policy gate because the handler produces that
                // shape, and `HISTORY` is passed through because it adds a column —
                // so neither is the no-op `reject_history` documents.
                show_scope::reject_output_flags(&show_scope::SCHEMAS, *terse, false, false, false)?;
                // Boxed: the resolved scope and the per-table metadata give this
                // branch a large future, and a debug build overflows the test
                // thread's 2 MiB stack when it is inlined here.
                Box::pin(self.show_schemas(session, show_options, *terse, *history)).await
            }
            // Boxed, like `run_piece`: this match already holds the largest
            // future in the engine, and the session-variable arms push a debug
            // build past the test thread's stack.
            Statement::ShowVariables { filter, .. } => {
                Box::pin(self.show_variables(session, filter.as_ref())).await
            }
            Statement::ShowObjects(show_objects) => {
                show_scope::reject_output_flags(
                    &show_scope::OBJECTS,
                    show_objects.terse,
                    false,
                    false,
                    false,
                )?;
                Box::pin(self.show_objects(session, &show_objects.show_options, show_objects.terse))
                    .await
            }
            Statement::ShowViews {
                terse,
                materialized,
                show_options,
            } => {
                show_scope::reject_output_flags(&show_scope::VIEWS, *terse, false, false, false)?;
                if *materialized {
                    return Err(EmulatorError::Unsupported(
                        "SHOW MATERIALIZED VIEWS is not supported: materialized views are not modelled"
                            .to_string(),
                    ));
                }
                self.show_views(session, show_options, *terse).await
            }
            Statement::ShowColumns {
                extended,
                full,
                show_options,
            } => {
                show_scope::reject_output_flags(
                    &show_scope::COLUMNS,
                    false,
                    *extended,
                    *full,
                    false,
                )?;
                self.show_columns(session, show_options).await
            }
            Statement::ExplainTable { table_name, .. } => {
                self.describe_table(session, table_name).await
            }
            // A `BEGIN` while a transaction is open is ignored (the open one
            // continues, id and name unchanged); `COMMIT`/`ROLLBACK` with none
            // open are no-ops. All three answer with the same `status` row.
            Statement::StartTransaction { .. } => {
                session.begin_transaction(transaction_name.map(str::to_string));
                Ok(tcl_result(kind))
            }
            Statement::Commit { .. } => {
                // `commit_transaction` refuses and closes an aborted transaction
                // with `000670`, whatever state the statement started in.
                session.commit_transaction().await?;
                Ok(tcl_result(kind))
            }
            Statement::Rollback { .. } => {
                session.rollback_transaction();
                Ok(tcl_result(kind))
            }
            Statement::AlterSession {
                set,
                session_params,
            } => {
                self.execute_alter_session(session, *set, session_params)
                    .await
            }
            Statement::Set(set) => Box::pin(self.execute_set(session, set, request)).await,
            Statement::Insert(insert) => self.execute_insert(session, insert, request).await,
            Statement::Update(update) => self.execute_update(session, update, request).await,
            Statement::Delete(delete) => {
                // A user-defined call in the predicate has to be inlined before
                // the delete is planned: the plan runs the predicate to choose
                // its shape (nothing, everything, filtered, by identity).
                let mut expanded = Statement::Delete(delete.clone());
                Box::pin(udf_rewrite::expand(session, &mut expanded)).await?;
                let Statement::Delete(delete) = &expanded else {
                    return Err(EmulatorError::Sql(
                        "the DELETE rewrite changed the statement".to_string(),
                    ));
                };
                // DataFusion hands the table provider only the filters it could
                // push into the scan; a subquery predicate or a predicate it
                // folds to a constant leaves *no* filter, which deletes every
                // row. The statement is therefore reduced to a shape that cannot
                // be misread before anything is written.
                let delete = dml_rewrite::normalize_target_alias(delete);
                match dml_rewrite::plan_delete(self, session, request, &delete).await? {
                    dml_rewrite::DeletePlan::Nothing => Ok(QueryResult::dml(
                        Uuid::new_v4().to_string(),
                        StatementKind::Delete,
                        vec![0],
                    )),
                    dml_rewrite::DeletePlan::Everything => {
                        // The predicate is true for every row, so the delete does
                        // not need one, nor the joins that found it.
                        let mut delete = dml_rewrite::delete_target_only(&delete);
                        delete.selection = None;
                        Box::pin(self.execute_query(
                            session,
                            &Statement::Delete(delete),
                            kind,
                            request,
                        ))
                        .await
                    }
                    dml_rewrite::DeletePlan::Filtered => {
                        Box::pin(self.execute_query(
                            session,
                            &Statement::Delete(delete),
                            kind,
                            request,
                        ))
                        .await
                    }
                    dml_rewrite::DeletePlan::ByIdentity(mut identity) => {
                        let deleted = self
                            .delete_by_identity(session, &delete, &mut identity, request)
                            .await?;
                        Ok(QueryResult::dml(
                            Uuid::new_v4().to_string(),
                            StatementKind::Delete,
                            vec![deleted],
                        ))
                    }
                }
            }
            Statement::Query(_) => {
                Box::pin(self.execute_query(session, statement, kind, request)).await
            }
            Statement::Call(function) => {
                Box::pin(self.execute_procedure_call(session, function, request, 0)).await
            }
            Statement::Merge(merge) => {
                // A user-defined call in the source or the clauses is inlined
                // before MERGE builds its plan, the same way the query path does.
                let mut expanded = Statement::Merge(merge.clone());
                Box::pin(udf_rewrite::expand(session, &mut expanded)).await?;
                let Statement::Merge(merge) = &expanded else {
                    return Err(EmulatorError::Sql(
                        "the MERGE rewrite changed the statement".to_string(),
                    ));
                };

                Box::pin(merge::execute(self, session, merge, request)).await
            }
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
}

/// Whether a statement only adds rows to its write target.
///
/// A plain `INSERT` and a `COPY INTO` land new files and never remove or rewrite
/// one, so they cannot conflict with another session's write; `INSERT OVERWRITE`
/// is the `DELETE`/`INSERT` pair of a conditional overwrite and is not included.
pub(crate) fn appends_rows(statement: &Statement) -> bool {
    match statement {
        Statement::Insert(insert) => !insert.overwrite,
        Statement::CopyIntoSnowflake {
            kind: datafusion::sql::sqlparser::ast::CopyIntoSnowflakeKind::Table,
            ..
        } => true,
        _ => false,
    }
}

/// Attach the tables an undo could not restore to a statement's error.
pub(crate) fn with_undo_failure(error: EmulatorError, failures: Vec<String>) -> EmulatorError {
    if failures.is_empty() {
        return error;
    }
    EmulatorError::Sql(format!(
        "{error} (the statement could not be fully undone: {})",
        failures.join("; ")
    ))
}

/// Whether a statement is DML, and therefore opens a transaction when
/// `AUTOCOMMIT` is off.
///
/// The documented DML list is `INSERT`, `UPDATE`, `DELETE`, `MERGE`, and
/// `TRUNCATE`; `COPY INTO` writes rows the same way and a live account opens a
/// transaction for it too (measured).
pub(crate) fn opens_transaction(statements: &[Statement]) -> bool {
    statements.iter().any(|statement| {
        matches!(
            statement,
            Statement::Insert(_)
                | Statement::Update(_)
                | Statement::Delete(_)
                | Statement::Merge { .. }
                | Statement::Truncate(_)
                | Statement::CopyIntoSnowflake {
                    kind: datafusion::sql::sqlparser::ast::CopyIntoSnowflakeKind::Table,
                    ..
                }
        )
    })
}
