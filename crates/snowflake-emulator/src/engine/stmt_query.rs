//! Query execution: planning, the dispatch to DataFusion, and the SQL-text rewrites that precede it.

use super::*;

impl Engine {
    pub(crate) async fn execute_query(
        &self,
        session: &mut Session,
        statement: &Statement,
        kind: StatementKind,
        request: &ExecuteRequest<'_>,
    ) -> Result<QueryResult, EmulatorError> {
        let mut statement = statement.clone();
        // Before the rewrites: the wildcard expansion invents quoted aliases for
        // the expanded columns, and those must not be mistaken for the user's own
        // (`SELECT *` has to keep the table's display names).
        let alias_display = crate::model::ident::alias_display(&statement);
        // User-defined calls are expanded twice around the view pass: once
        // before, so a body that reads a view is expanded by it, and once after,
        // so a call written inside a view is expanded too (§5.7).
        Box::pin(udf_rewrite::expand(session, &mut statement)).await?;
        let registered = select_rewrite::rewrite_statement(session, &mut statement).await?;
        // Time Travel and RESULT_SCAN reads register temporary tables; they live
        // exactly as long as this statement.
        let _temporary = select_rewrite::TempTables::new(session.context.clone(), registered);
        self.rewrite_row_sources(session, &mut statement).await;
        Box::pin(udf_rewrite::expand(session, &mut statement)).await?;
        self.rewrite_tz_projection(session, &mut statement).await?;
        crate::model::ident::lowercase_quoted_identifiers(&mut statement);
        self.apply_column_rewrites(session, &mut statement).await?;
        str_rewrite::rewrite_statement(&mut statement);
        agg_rewrite::rewrite_statement(&mut statement)?;
        window_rewrite::rewrite_statement(&mut statement)?;
        dt_rewrite::rewrite_statement(&mut statement, &dt_context(session))?;
        cast_rewrite::rewrite_statement(&mut statement);
        type_rewrite::rewrite_statement(&mut statement);
        // A recursive CTE's anchor may leave a column untyped; the planner would
        // type the whole recursion from it (`recursive_typing`).
        Box::pin(self.type_recursive_anchors(session, &mut statement)).await?;
        tracing::debug!("rewritten query: {statement}");
        let (sql, bind_count) =
            rewrite_parameters(&str_lex::escape_literals(&statement.to_string()));
        let sql = rewrite_session_functions(&sql, session);
        let decoded = decode_bindings(request.bindings)?;
        let handle = Uuid::new_v4().to_string();

        match decoded {
            DecodedBindings::None => {
                let output = self
                    .run_sql(
                        session,
                        &sql,
                        None,
                        kind,
                        bind_count,
                        handle,
                        &alias_display,
                    )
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
                    .run_sql(
                        session,
                        &sql,
                        Some(params),
                        kind,
                        bind_count,
                        handle,
                        &alias_display,
                    )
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
                    .run_sql(
                        session,
                        &sql,
                        Some(params),
                        kind,
                        bind_count,
                        handle,
                        &alias_display,
                    )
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
                            &alias_display,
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

    pub(crate) async fn execute_query_data(
        &self,
        session: &mut Session,
        sql: &str,
        request: &ExecuteRequest<'_>,
        alias_display: &std::collections::HashMap<String, String>,
    ) -> Result<
        (
            Vec<ResultColumn>,
            Vec<RecordBatch>,
            HashMap<usize, ArrayRef>,
        ),
        EmulatorError,
    > {
        let sql = self.rewrite_statement_sql(session, sql).await?;
        let (sql, bind_count) = rewrite_parameters(&sql);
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
                alias_display,
            )
            .await?;
        Ok((output.columns, output.batches, output.tz_offsets))
    }

    /// Re-apply every statement rewrite to raw SQL text.
    ///
    /// [`execute_query_data`] is handed text by the CTAS path (and by the row
    /// count helper) rather than an AST, so the rewrites that every other path
    /// applies to the statement have to be applied here too; without them the
    /// same expression would behave differently inside a `CREATE TABLE AS
    /// SELECT`. The chain is the same one `execute_query` runs: row sources
    /// (FLATTEN / SPLIT_TO_TABLE), the semi-structured rewrite, then the string,
    /// aggregate, window, date/time and cast rewrites. An unparseable statement is
    /// passed through unchanged so the normal error path still reports the parse
    /// error with better context.
    pub(crate) async fn rewrite_statement_sql(
        &self,
        session: &Session,
        sql: &str,
    ) -> Result<String, EmulatorError> {
        let dialect = SnowflakeDialect {};
        let normalized = normalize_date_time_sql(&str_lex::decode_literals(sql));
        let Ok(mut statements) = Parser::parse_sql(&dialect, &normalized) else {
            tracing::debug!("statement rewrite skipped; SQL does not parse: {sql}");
            return Ok(sql.to_string());
        };
        for statement in &mut statements {
            // The JSON context reads the catalog, so it is built after the row
            // sources have been rewritten and before the JSON pass runs.
            self.rewrite_row_sources(session, statement).await;
            self.apply_column_rewrites(session, statement).await?;
            str_rewrite::rewrite_statement(statement);
            agg_rewrite::rewrite_statement(statement)?;
            window_rewrite::rewrite_statement(statement)?;
            dt_rewrite::rewrite_statement(statement, &dt_context(session))?;
            cast_rewrite::rewrite_statement(statement);
            type_rewrite::rewrite_statement(statement);
        }
        Ok(str_lex::escape_literals(
            &statements
                .iter()
                .map(|statement| statement.to_string())
                .collect::<Vec<_>>()
                .join("; "),
        ))
    }

    async fn run_sql(
        &self,
        session: &mut Session,
        sql: &str,
        params: Option<ParamValues>,
        kind: StatementKind,
        bind_count: usize,
        handle: String,
        alias_display: &std::collections::HashMap<String, String>,
    ) -> Result<SqlOutput, EmulatorError> {
        let frame = session.context.sql(sql).await?;
        // A set operation whose branches disagree on a column type is converted
        // rather than rejected: Snowflake resolves a common type per column
        // (`sql-reference/operators-query`). DataFusion keeps the first branch's
        // schema instead, so the plan has to be rewritten before it runs.
        let frame = match set_operations::coerce(frame.logical_plan().clone())? {
            Some(plan) => DataFrame::new(session.context.state(), plan),
            None => frame,
        };
        // `SYSTEM$TYPEOF` needs the plan's declared types, not the values.
        let plan = self
            .resolve_system_typeof(session, frame.logical_plan().clone())
            .await?;
        let frame = DataFrame::new(session.context.state(), plan);
        let frame = match params {
            Some(params) => frame.with_param_values(params)?,
            None => frame,
        };
        let columns = if kind.is_dml() {
            Vec::new()
        } else {
            self.result_columns(session, &frame, alias_display).await
        };
        let plan_schema = frame.logical_plan().schema().clone();
        let batches = frame.collect().await?;
        if !kind.is_dml() {
            validate_batch_schemas(&batches, &plan_schema)?;
        }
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
            let (mut batches, tz_offsets) = strip_hidden_columns(batches)?;
            align_declared_numerics(&columns, &mut batches)?;
            Ok(SqlOutput {
                columns,
                batches,
                tz_offsets,
            })
        }
    }
}
