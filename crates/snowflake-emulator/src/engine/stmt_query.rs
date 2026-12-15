//! Query execution: planning, the dispatch to DataFusion, and the SQL-text rewrites that precede it.

use super::sql_text::normalize_statement_sql;
use super::sql_text::rewrite_session_functions;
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
        normalize_placeholders(&mut statement);
        inline_typed_placeholders(&mut statement, request.bindings)?;
        // Before the rewrites: the wildcard expansion invents quoted aliases for
        // the expanded columns, and those must not be mistaken for the user's own
        // (`SELECT *` has to keep the table's display names).
        let mut alias_display = crate::model::ident::alias_display(&statement);
        // User-defined calls are expanded twice around the view pass: once
        // before, so a body that reads a view is expanded by it, and once after,
        // so a call written inside a view is expanded too (§5.7).
        Box::pin(udf_rewrite::expand(session, &mut statement)).await?;
        sequence::rewrite_statement(session, &mut statement)?;
        let rewrites = select_rewrite::rewrite_statement(session, &mut statement).await?;
        // Time Travel and RESULT_SCAN reads register temporary tables; they live
        // exactly as long as this statement.
        let _temporary =
            select_rewrite::TempTables::new(session.context.clone(), rewrites.registered);
        // A body an outer query reads is named before planning; those names are
        // resolved against the aliases captured above.
        alias_display.extend(rewrites.names);
        self.rewrite_row_sources(session, &mut statement).await;
        Box::pin(udf_rewrite::expand(session, &mut statement)).await?;
        // A second pass for a `<seq>.NEXTVAL` that the view pass or a function
        // body brought in after the first one.
        sequence::rewrite_statement(session, &mut statement)?;
        self.rewrite_tz_projection(session, &mut statement).await?;
        crate::model::ident::lowercase_quoted_identifiers(&mut statement);
        self.apply_column_rewrites(session, &mut statement).await?;
        self.rewrite_ddl_functions(session, &mut statement).await?;
        str_rewrite::rewrite_statement(&mut statement);
        agg_rewrite::rewrite_statement(&mut statement)?;
        window_rewrite::rewrite_statement(&mut statement)?;
        context_rewrite::rewrite_statement(&mut statement);
        dt_rewrite::rewrite_statement(&mut statement, &dt_context(session))?;
        cast_rewrite::rewrite_statement(&mut statement)?;
        type_rewrite::rewrite_statement(&mut statement);
        // Last, so the expression it moves already carries every rewrite, and
        // before the projection names: the column it adds is hidden, and a name
        // pass would otherwise give it a client-visible one.
        correlated_rewrite::rewrite_statement(&mut statement)?;
        // A recursive CTE's anchor may leave a column untyped; the planner would
        // type the whole recursion from it (`recursive_typing`).
        Box::pin(self.type_recursive_anchors(session, &mut statement)).await?;
        // Last, so the names it sees are the ones the planner would have been
        // given: every rewrite has already restored the user's text.
        alias_display.extend(query_names::unique_projection_aliases(
            &mut statement,
            &alias_display,
        )?);
        tracing::debug!("rewritten query: {statement}");
        let (sql, bind_count) = rewrite_parameters(&str_lex::render(&mut statement));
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
        let sql = self
            .rewrite_statement_sql(session, sql, request.bindings)
            .await?;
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
        bindings: Option<&Value>,
    ) -> Result<String, EmulatorError> {
        let dialect = SnowflakeDialect {};
        let normalized = normalize_statement_sql(&str_lex::decode_literals(sql));
        let Ok(mut statements) = Parser::parse_sql(&dialect, &normalized) else {
            tracing::debug!("statement rewrite skipped; SQL does not parse: {sql}");
            return Ok(sql.to_string());
        };
        for statement in &mut statements {
            normalize_placeholders(statement);
            inline_typed_placeholders(statement, bindings)?;
            // The JSON context reads the catalog, so it is built after the row
            // sources have been rewritten and before the JSON pass runs.
            self.rewrite_row_sources(session, statement).await;
            sequence::rewrite_statement(session, statement)?;
            self.apply_column_rewrites(session, statement).await?;
            self.rewrite_ddl_functions(session, statement).await?;
            str_rewrite::rewrite_statement(statement);
            agg_rewrite::rewrite_statement(statement)?;
            window_rewrite::rewrite_statement(statement)?;
            context_rewrite::rewrite_statement(statement);
            dt_rewrite::rewrite_statement(statement, &dt_context(session))?;
            cast_rewrite::rewrite_statement(statement)?;
            type_rewrite::rewrite_statement(statement);
            correlated_rewrite::rewrite_statement(statement)?;
        }
        let mut rendered = Vec::with_capacity(statements.len());
        for statement in &mut statements {
            rendered.push(str_lex::render(statement));
        }
        Ok(rendered.join("; "))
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
        // A `CASE`/`IFF` whose branches disagree on a numeric type is converted,
        // not rejected: Snowflake resolves one type for the column and prints
        // every row at its scale. DataFusion declares the first `THEN` branch's
        // type and converts the rest, so the plan has to be rewritten before it
        // runs (`case_types`).
        let plan = match case_types::coerce(frame.logical_plan().clone())? {
            Some(plan) => plan,
            None => frame.logical_plan().clone(),
        };
        let frame = DataFrame::new(session.context.state(), plan);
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
        // A TRY_CAST whose AST source type was unknown is validated against the
        // planned Arrow type here; the pass also strips its marker.
        let plan = try_cast_rules::validate_plan(frame.logical_plan().clone())?;
        let frame = DataFrame::new(session.context.state(), plan);
        // A string cast the AST could not see — a VARCHAR column's type is only
        // known after planning — takes Snowflake's number grammar through the
        // same UDF a literal cast is rewritten to.
        let plan = num_rewrite::rewrite_plan(frame.logical_plan().clone())?;
        let frame = DataFrame::new(session.context.state(), plan);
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

struct SqlOutput {
    columns: Vec<ResultColumn>,
    batches: Vec<RecordBatch>,
    tz_offsets: HashMap<usize, ArrayRef>,
}

/// Reject a result whose data does not match the plan's schema.
///
/// A set operation with incompatible column types plans against the first
/// branch's schema, but can still yield Arrow arrays of the other branch's type.
/// Encoding those values would put text into a numeric column, so the mismatch is
/// reported instead (Snowflake rejects the statement at compile time).
fn validate_batch_schemas(
    batches: &[RecordBatch],
    schema: &datafusion::common::DFSchema,
) -> Result<(), EmulatorError> {
    let fields = schema.fields();
    for batch in batches {
        for (index, field) in batch.schema().fields().iter().enumerate() {
            let Some(expected) = fields.get(index) else {
                return Err(EmulatorError::Sql(format!(
                    "Result column {} is not part of the query's schema",
                    index + 1
                )));
            };
            if field.data_type() != expected.data_type() {
                return Err(EmulatorError::Sql(format!(
                    "Result column '{}' has incompatible types {} and {}; set operation branches \
                     must select compatible types",
                    expected.name(),
                    expected.data_type(),
                    field.data_type()
                )));
            }
        }
        if batch.num_columns() != fields.len() {
            return Err(EmulatorError::Sql(format!(
                "Result row has {} columns but the query declares {}",
                batch.num_columns(),
                fields.len()
            )));
        }
    }
    Ok(())
}

/// Make numeric batch columns match the declared `NUMBER(p, s)`.
///
/// `cursor.description` reports the declared type while the driver parses the
/// value string against that scale, so the two must agree. `AVG` is the case
/// that needs the widening: Snowflake declares `NUMBER(38, s + 6)` but
/// DataFusion returns scale `s + 4`, and widening is exact (padding zeros).
/// `PERCENTILE_CONT` and `MEDIAN` need the other direction: Snowflake declares a
/// fixed-point type where DataFusion returns a double (or the narrower input
/// scale), and the docs' own examples print the extra decimals.
fn align_declared_numerics(
    columns: &[ResultColumn],
    batches: &mut [RecordBatch],
) -> Result<(), EmulatorError> {
    for (index, column) in columns.iter().enumerate() {
        let target = &column.arrow_type;
        if !matches!(target, DataType::Decimal128(..)) {
            continue;
        }
        for batch in batches.iter_mut() {
            if index >= batch.num_columns() {
                break;
            }
            let array = batch.column(index);
            if array.data_type() == target
                || !matches!(
                    array.data_type(),
                    DataType::Decimal128(..) | DataType::Float32 | DataType::Float64
                )
            {
                continue;
            }
            let casted = datafusion::arrow::compute::cast(array, target)?;
            let mut arrays = batch.columns().to_vec();
            arrays[index] = casted;
            let fields = batch
                .schema()
                .fields()
                .iter()
                .enumerate()
                .map(|(position, field)| {
                    if position == index {
                        Arc::new(Field::new(
                            field.name(),
                            target.clone(),
                            field.is_nullable(),
                        ))
                    } else {
                        Arc::clone(field)
                    }
                })
                .collect::<Vec<_>>();
            let schema = Arc::new(Schema::new_with_metadata(
                fields,
                batch.schema().metadata().clone(),
            ));
            *batch = RecordBatch::try_new(schema, arrays)?;
        }
    }
    Ok(())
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
        .filter(|(_, field)| is_hidden_column(field.name()))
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
        let Some(suffix) = name.strip_prefix(HIDDEN_OFFSET_PREFIX) else {
            // Other hidden columns (for example the `TOP ... WITH TIES` ranking
            // keys) are dropped without further interpretation.
            continue;
        };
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
