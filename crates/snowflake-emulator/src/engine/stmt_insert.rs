//! Statement handlers for INSERT: the value checks, defaults, identity reservations, and the statement shapes that copy rows.

use super::bindings::{
    DecodedBindings, array_bind_unsupported_error, count_placeholders, decode_bindings,
    encode_positional_bindings, insert_supports_array_bind,
};
use super::str_lex;
use super::*;

impl Engine {
    pub(crate) async fn execute_insert(
        &self,
        session: &mut Session,
        insert: &datafusion::sql::sqlparser::ast::Insert,
        request: &ExecuteRequest<'_>,
    ) -> Result<QueryResult, EmulatorError> {
        let array_bind_supported = insert_supports_array_bind(insert);
        if let DecodedBindings::Batch(rows) = decode_bindings(request.bindings)? {
            if !array_bind_supported {
                return Err(array_bind_unsupported_error());
            }
            if rows.is_empty() {
                let dummy_bindings = empty_batch_dummy_bindings(request.bindings);
                let dummy_request = ExecuteRequest {
                    sql: request.sql,
                    bindings: dummy_bindings.as_ref(),
                    describe_only: request.describe_only,
                    multi_statement_count: request.multi_statement_count,
                    timezone: request.timezone.clone(),
                };
                self.validate_insert_target(session, insert).await?;
                let mut dummy = insert.clone();
                self.prepare_insert(session, &mut dummy, &dummy_request, false)
                    .await?;
                let mut result =
                    QueryResult::dml(Uuid::new_v4().to_string(), StatementKind::Insert, vec![0]);
                result.number_of_binds = count_placeholders(&Statement::Insert(insert.clone()));
                result.array_bind_supported = true;
                return Ok(result);
            }
            let mut total = 0u64;
            let mut number_of_binds = 0;
            let mut first = true;
            for row in rows {
                let bindings = encode_positional_bindings(&row);
                let row_request = ExecuteRequest {
                    sql: request.sql,
                    bindings: Some(&bindings),
                    describe_only: request.describe_only,
                    multi_statement_count: request.multi_statement_count,
                    timezone: request.timezone.clone(),
                };
                let result = Box::pin(self.execute_insert(session, insert, &row_request)).await?;
                total += result.dml_first_count();
                if first {
                    number_of_binds = result.number_of_binds;
                    first = false;
                }
            }
            let mut result = QueryResult::dml(
                Uuid::new_v4().to_string(),
                StatementKind::Insert,
                vec![total],
            );
            result.number_of_binds = number_of_binds;
            result.array_bind_supported = true;
            return Ok(result);
        }

        let mut insert = insert.clone();
        let prepared = self
            .prepare_insert(session, &mut insert, request, true)
            .await?;
        let rewritten = prepared.rewritten;
        let prepared_bindings = prepared.bindings;
        let statement = Statement::Insert(insert);
        tracing::debug!("rewritten insert: {statement}");
        if rewritten {
            let request = ExecuteRequest {
                sql: "",
                bindings: prepared_bindings.as_ref(),
                describe_only: request.describe_only,
                multi_statement_count: request.multi_statement_count,
                timezone: request.timezone.clone(),
            };
            let mut result = self
                .execute_query(session, &statement, StatementKind::Insert, &request)
                .await?;
            result.array_bind_supported = array_bind_supported;
            Ok(result)
        } else {
            let mut result = self
                .execute_query(session, &statement, StatementKind::Insert, request)
                .await?;
            result.array_bind_supported = array_bind_supported;
            Ok(result)
        }
    }

    /// Resolve the INSERT target (and any explicit column list) for a batch
    /// that has no rows to run through the normal execution path.
    async fn validate_insert_target(
        &self,
        session: &Session,
        insert: &datafusion::sql::sqlparser::ast::Insert,
    ) -> Result<(), EmulatorError> {
        use datafusion::sql::sqlparser::ast::TableObject;

        let TableObject::TableName(name) = &insert.table else {
            return Ok(());
        };
        let (database, schema, table) = resolve_table_name(name, session)?;
        let provider = session.table_provider(&database, &schema, &table).await?;
        let Some(provider_table) = (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
        else {
            return Ok(());
        };
        for column in &insert.columns {
            let Some(name) = column.0.last().and_then(|part| part.as_ident()) else {
                continue;
            };
            let key = name.value.to_lowercase();
            if !provider_table
                .columns()
                .iter()
                .any(|column| column.name.eq_ignore_ascii_case(&key))
            {
                return Err(EmulatorError::Sql(format!(
                    "column '{}' does not exist",
                    name.value
                )));
            }
        }
        Ok(())
    }

    /// Apply the value rewrites an `INSERT` needs before it is planned.
    ///
    /// `reserve` controls whether an `AUTOINCREMENT`/`IDENTITY` column takes
    /// sequence values: a validation pass must not consume them.
    async fn prepare_insert(
        &self,
        session: &mut Session,
        insert: &mut datafusion::sql::sqlparser::ast::Insert,
        request: &ExecuteRequest<'_>,
        reserve: bool,
    ) -> Result<PreparedInsert, EmulatorError> {
        self.check_multi_insert_tz(session, insert).await?;
        let defaults_applied = self
            .apply_insert_defaults(session, insert, request, reserve)
            .await?;
        // The fill wrapper and a user's own `SELECT *` both leave a wildcard whose
        // width only the row source knows, while the value rewrites below index the
        // projection by target position. Widen it once here, before any of them
        // reads a position.
        let wildcards_expanded =
            insert_rewrite::expand_insert_source_wildcards(session, insert).await?;
        // Before the insert rewrites, which wrap values in internal
        // `sf_json_*` calls of their own.
        self.reject_values_semi_structured(session, insert).await?;
        // First, because the timezone and binary rewrites read the value's own
        // shape: a semi-structured source has to become the `TO_TIMESTAMP_TZ`
        // call the offset plumbing can split before that pass looks for an
        // offset, and a `VARIANT` headed for `BINARY` is Snowflake's `002023`
        // rather than text the hex decoder rejects.
        let converted = insert_rewrite::coerce_insert_values(self, session, insert).await?;
        let tz = insert_rewrite::rewrite_insert_tz(self, session, insert, request.bindings).await?;
        let tz_rewritten = tz.rewritten;
        let bindings = if tz_rewritten {
            tz.remaining_bindings
        } else {
            request.bindings.cloned()
        };
        let ntz_rewritten = insert_rewrite::rewrite_insert_ntz(self, session, insert).await?;
        let binary_rewritten =
            insert_rewrite::rewrite_insert_binary(self, session, insert, bindings.as_ref()).await?;
        let variant_rewritten =
            insert_rewrite::rewrite_insert_variant(self, session, insert, bindings.as_ref())
                .await?;
        let length_guarded = self.guard_insert_text_lengths(session, insert).await?;
        // After the rewrites that widen a row: the timezone pass appends a hidden
        // offset value beside each `TIMESTAMP_TZ` one, so the width it checks has
        // to be the final one.
        let target_width = self.check_insert_value_width(session, insert).await?;
        // Last: every rewrite above reads the `VALUES` node it was written for.
        let values_lowered = match target_width {
            Some(target_width) => insert_rewrite::lower_nested_values(insert, target_width)?,
            None => false,
        };
        Ok(PreparedInsert {
            rewritten: defaults_applied
                || wildcards_expanded
                || tz_rewritten
                || ntz_rewritten
                || binary_rewritten
                || variant_rewritten
                || converted
                || length_guarded
                || values_lowered,
            bindings,
        })
    }

    /// The width the INSERT's source has to return, and the value-list check.
    ///
    /// The planner reports a value-list defect as "Inconsistent data length
    /// across values list", naming the row and the width it expected rather
    /// than the mismatch a client understands. `sql-reference/sql/insert` states
    /// the rule as the number of target columns matching the number of values,
    /// and a live account words the failure that way.
    ///
    /// `None` when the target cannot be resolved here: the planner reports the
    /// missing table instead.
    async fn check_insert_value_width(
        &self,
        session: &Session,
        insert: &datafusion::sql::sqlparser::ast::Insert,
    ) -> Result<Option<usize>, EmulatorError> {
        use datafusion::sql::sqlparser::ast::{SetExpr, TableObject};

        let expected = if insert.columns.is_empty() {
            // No column list means every column of the table, including the
            // hidden `TIMESTAMP_TZ` offset columns the planner schema carries.
            let TableObject::TableName(name) = &insert.table else {
                return Ok(None);
            };
            let (database, schema, table) = match resolve_table_name(name, session) {
                Ok(names) => names,
                Err(_) => return Ok(None),
            };
            let Some(provider) = self
                .lookup_table_provider(session, &database, &schema, &table)
                .await
            else {
                return Ok(None);
            };
            provider.schema().fields().len()
        } else {
            insert.columns.len()
        };
        let Some(source) = insert.source.as_deref() else {
            return Ok(Some(expected));
        };
        if let SetExpr::Values(values) = &*source.body {
            // The rows first: a list whose rows disagree is `002012`, whatever the
            // target width is, and the numbers are the first row's against the
            // offending row's.
            let width = values.rows.first().map(|row| row.content.len());
            if let Some(width) = width {
                for row in values.rows.iter().skip(1) {
                    if row.content.len() != width {
                        return Err(insert_rewrite::values_row_width(width, row.content.len()));
                    }
                }
                if width != expected {
                    return Err(insert_rewrite::value_list_width(expected, width));
                }
            }
            return Ok(Some(expected));
        }
        // A `SELECT` source has to return the target width too, and Snowflake
        // words that mismatch the same way; the planner's own message names no
        // numbers. A width that cannot be resolved here is left to the planner.
        if let Some(columns) =
            super::select_rewrite::query_output_columns(session, source, &Default::default()).await
            && columns.len() != expected
        {
            return Err(insert_rewrite::value_list_width(expected, columns.len()));
        }
        Ok(Some(expected))
    }

    /// Refuse a multi-table clause that cannot expose a `TIMESTAMP_TZ` offset.
    ///
    /// The rewrite reads a tz column's hidden offset from the relation it sees;
    /// the multi-table clause reads a derived table built from the user's source
    /// projection, so only a wildcard source carries the offset through.
    async fn check_multi_insert_tz(
        &self,
        session: &Session,
        insert: &datafusion::sql::sqlparser::ast::Insert,
    ) -> Result<(), EmulatorError> {
        use datafusion::sql::sqlparser::ast::{SetExpr, TableFactor, TableObject};

        let Some(source) = insert.source.as_deref() else {
            return Ok(());
        };
        let SetExpr::Select(select) = &*source.body else {
            return Ok(());
        };
        let Some(datafusion::sql::sqlparser::ast::TableWithJoins {
            relation: TableFactor::Derived {
                alias: Some(alias), ..
            },
            ..
        }) = select.from.first()
        else {
            return Ok(());
        };
        if !alias.name.value.eq_ignore_ascii_case("__sf_multi_insert") {
            return Ok(());
        }
        // A wildcard spreads the hidden offset columns; a named list does not.
        if select.projection.len() == 1
            && matches!(
                select.projection[0],
                datafusion::sql::sqlparser::ast::SelectItem::Wildcard(_)
            )
        {
            return Ok(());
        }
        let TableObject::TableName(name) = &insert.table else {
            return Ok(());
        };
        let (database, schema, table) = resolve_table_name(name, session)?;
        let Some(provider) = self
            .lookup_table_provider(session, &database, &schema, &table)
            .await
        else {
            return Ok(());
        };
        let Some(provider_table) = (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
        else {
            return Ok(());
        };
        if provider_table
            .columns()
            .iter()
            .any(|column| matches!(column.snowflake_type, SnowflakeType::TimestampTz { .. }))
        {
            return Err(EmulatorError::Unsupported(
                "a multi-table insert into a TIMESTAMP_TZ column needs the source's offsets: \
                 select the source columns with `*` instead of an explicit list"
                    .to_string(),
            ));
        }
        Ok(())
    }

    /// Evaluate an `INSERT`'s source without writing, so a value a rule rejects
    /// fails before any target table is touched.
    ///
    /// Used by the multi-table insert, whose clauses commit one target at a time:
    /// validating them all first is the closest the emulator gets to the atomic
    /// statement Snowflake runs. It costs one extra evaluation of the shared
    /// source per clause.
    pub(crate) async fn validate_insert(
        &self,
        session: &mut Session,
        insert: &datafusion::sql::sqlparser::ast::Insert,
        request: &ExecuteRequest<'_>,
    ) -> Result<(), EmulatorError> {
        let mut prepared = insert.clone();
        self.prepare_insert(session, &mut prepared, request, false)
            .await?;
        let Some(mut source) = prepared.source.clone() else {
            return Ok(());
        };
        let sql = format!(
            "SELECT * FROM ({}) AS __sf_validate",
            str_lex::render(&mut source)
        );
        let (_, _, _) = self
            .execute_query_data(session, &sql, request, &Default::default())
            .await?;
        Ok(())
    }

    /// Fill columns omitted by `INSERT` with their declared `DEFAULT`.
    ///
    /// Snowflake applies a column default when the column is missing from the
    /// insert column list; DataFusion would insert `NULL` instead.
    async fn apply_insert_defaults(
        &self,
        session: &mut Session,
        insert: &mut datafusion::sql::sqlparser::ast::Insert,
        request: &ExecuteRequest<'_>,
        reserve: bool,
    ) -> Result<bool, EmulatorError> {
        use datafusion::sql::sqlparser::ast::{ObjectNamePart, TableObject};

        /// How a column is filled for every inserted row.
        enum Fill {
            /// The same expression for every row.
            Constant(Box<SqlExpr>),
            /// `AUTOINCREMENT`/`IDENTITY`: one value per row from `first`.
            Sequence { first: i64, step: i64 },
        }

        let TableObject::TableName(name) = &insert.table else {
            return Ok(false);
        };
        let (database, schema, table) = resolve_table_name(name, session)?;
        let Ok(provider) = self
            .table_provider(session, &database, &schema, &table)
            .await
        else {
            return Ok(false);
        };
        let Some(table_provider) = (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
        else {
            return Ok(false);
        };
        let declared = table_provider.columns().to_vec();
        // Target columns: the explicit list, or every declared column in order.
        let explicit = insert
            .columns
            .iter()
            .map(ast_helpers::last_ident_key)
            .collect::<Vec<_>>();
        let has_column_list = !insert.columns.is_empty();
        let target_names = if has_column_list {
            explicit.clone()
        } else {
            declared
                .iter()
                .map(|column| column.name.clone())
                .collect::<Vec<_>>()
        };
        // `DEFAULT` may also stand in for a value inside a `VALUES` row
        // (INSERT page: "`DEFAULT`: Inserts the default value for the corresponding
        // column"). `sqlparser` has no DEFAULT expression, so it arrives as a
        // plain identifier; remember which positions need filling.
        let markers = match insert.source.as_deref().map(|source| &*source.body) {
            Some(SetExpr::Values(values)) => values
                .rows
                .iter()
                .map(|row| {
                    row.content
                        .iter()
                        .map(is_default_marker)
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>(),
            _ => Vec::new(),
        };
        // A `DEFAULT` marker can also sit in an `INSERT … SELECT` projection: the
        // documented multi-table form `INTO t (a, b) VALUES (x, DEFAULT)` becomes
        // one after the multi-table rewrite.
        let select_markers = match insert.source.as_deref().map(|source| &*source.body) {
            Some(SetExpr::Select(select)) => select
                .projection
                .iter()
                .map(|item| match item {
                    datafusion::sql::sqlparser::ast::SelectItem::UnnamedExpr(expr)
                    | datafusion::sql::sqlparser::ast::SelectItem::ExprWithAlias { expr, .. } => {
                        is_default_marker(expr)
                    }
                    _ => false,
                })
                .collect::<Vec<_>>(),
            _ => Vec::new(),
        };
        let marker_columns = declared
            .iter()
            .filter(|column| {
                markers.iter().any(|row| {
                    row.iter().enumerate().any(|(index, marker)| {
                        *marker
                            && target_names
                                .get(index)
                                .is_some_and(|name| name.eq_ignore_ascii_case(&column.name))
                    })
                }) || select_markers.iter().enumerate().any(|(index, marker)| {
                    *marker
                        && target_names
                            .get(index)
                            .is_some_and(|name| name.eq_ignore_ascii_case(&column.name))
                })
            })
            .cloned()
            .collect::<Vec<_>>();
        // Replace the markers of a query source before anything counts its rows:
        // `SELECT …, DEFAULT` is not valid SQL, so the source has to be repaired
        // first. A sequence value cannot be spelled as a projection position, so
        // that case is refused instead of guessed.
        if select_markers.iter().any(|marker| *marker) {
            let Some(source) = insert.source.as_mut() else {
                return Ok(false);
            };
            let SetExpr::Select(select) = source.body.as_mut() else {
                return Ok(false);
            };
            for (index, item) in select.projection.iter_mut().enumerate() {
                if !select_markers.get(index).copied().unwrap_or(false) {
                    continue;
                }
                let column = target_names.get(index).and_then(|name| {
                    declared
                        .iter()
                        .find(|column| column.name.eq_ignore_ascii_case(name))
                });
                let Some(column) = column else {
                    return Err(insert_rewrite::value_list_width(
                        target_names.len(),
                        select.projection.len(),
                    ));
                };
                if column.default_sql.is_none() && column.identity.is_some() {
                    return Err(EmulatorError::Unsupported(format!(
                        "DEFAULT for IDENTITY column '{}' in an INSERT … SELECT is not supported",
                        column.display_name()
                    )));
                }
                let value = if column.default_sql.is_some() {
                    parse_column_default(column)?
                } else {
                    SqlExpr::Value(SqlValue::Null.into())
                };
                match item {
                    datafusion::sql::sqlparser::ast::SelectItem::UnnamedExpr(expr) => {
                        *expr = value;
                    }
                    datafusion::sql::sqlparser::ast::SelectItem::ExprWithAlias { expr, .. } => {
                        *expr = value;
                    }
                    _ => {}
                }
            }
        }
        // Only an explicit target list can leave a column out; a `DEFAULT`
        // marker works either way.
        let omitted = if has_column_list {
            declared
                .iter()
                .filter(|column| !explicit.iter().any(|name| name == &column.name))
                .cloned()
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        let has_marker = markers.iter().any(|row| row.iter().any(|marker| *marker))
            || select_markers.iter().any(|marker| *marker);
        if omitted.is_empty() && marker_columns.is_empty() && !has_marker {
            return Ok(false);
        }

        // A sequence has to know how many values this statement consumes before
        // it can reserve them: one per row for an omitted column, and one per
        // `DEFAULT` marker for a column that keeps its place in the list.
        let values_rows = match insert.source.as_deref().map(|source| &*source.body) {
            Some(SetExpr::Values(values)) => Some(values.rows.len() as i64),
            _ => None,
        };
        let fill_count = if omitted
            .iter()
            .any(|column| column.default_sql.is_none() && column.identity.is_some())
        {
            match values_rows {
                Some(count) => count,
                None => match insert.source.as_deref() {
                    Some(source) => {
                        self.count_query_rows(
                            session,
                            request,
                            &str_lex::render(&mut source.clone()),
                        )
                        .await?
                    }
                    None => return Ok(false),
                },
            }
        } else {
            0
        };

        let mut fills: Vec<(String, Fill)> = Vec::new();
        // Sequence state for a column that keeps its place in the target list
        // because some (or all) rows spell `DEFAULT`.
        let mut marker_sequences: Vec<(String, i64, i64)> = Vec::new();
        for column in &declared {
            let omitted_here = omitted
                .iter()
                .any(|candidate| candidate.name == column.name);
            let marked_here = marker_columns
                .iter()
                .any(|candidate| candidate.name == column.name);
            if !omitted_here && !marked_here {
                continue;
            }
            if column.default_sql.is_some() {
                if omitted_here {
                    fills.push((
                        column.name.clone(),
                        Fill::Constant(Box::new(parse_column_default(column)?)),
                    ));
                }
                continue;
            }
            let Some(identity) = &column.identity else {
                continue;
            };
            // A validation pass starts at the declared origin instead of
            // consuming sequence values it will never insert.
            if omitted_here {
                let first = if reserve {
                    self.reserve_identity_block(
                        session, request, &database, &schema, &table, column, identity, fill_count,
                    )
                    .await?
                } else {
                    identity.start
                };
                fills.push((
                    column.name.clone(),
                    Fill::Sequence {
                        first,
                        step: identity.step,
                    },
                ));
            }
            if marked_here {
                let markers = marker_occurrences(&markers, &target_names, &column.name);
                let first = if reserve {
                    self.reserve_identity_block(
                        session, request, &database, &schema, &table, column, identity, markers,
                    )
                    .await?
                } else {
                    identity.start
                };
                marker_sequences.push((column.name.clone(), first, identity.step));
            }
        }
        if fills.is_empty() && marker_sequences.is_empty() && !has_marker {
            return Ok(false);
        }

        for (name, _) in &fills {
            insert
                .columns
                .push(ObjectName(vec![ObjectNamePart::Identifier(Ident::new(
                    name,
                ))]));
        }
        let Some(source) = insert.source.as_mut() else {
            return Ok(false);
        };
        if let SetExpr::Values(values) = source.body.as_mut() {
            // One cursor per sequenced column: only the rows that spell `DEFAULT`
            // consume a value, so an explicit value does not leave a gap.
            let mut cursors = marker_sequences.clone();
            for (row_index, row) in values.rows.iter_mut().enumerate() {
                for (index, value) in row.content.iter_mut().enumerate() {
                    if !is_default_marker(value) {
                        continue;
                    }
                    let column = target_names.get(index).and_then(|name| {
                        declared
                            .iter()
                            .find(|column| column.name.eq_ignore_ascii_case(name))
                    });
                    let Some(column) = column else {
                        return Err(insert_rewrite::value_list_width(
                            target_names.len(),
                            row.content.len(),
                        ));
                    };
                    *value = if column.default_sql.is_some() {
                        parse_column_default(column)?
                    } else if let Some(cursor) =
                        cursors.iter_mut().find(|(name, _, _)| name == &column.name)
                    {
                        let value = cursor.1;
                        cursor.1 += cursor.2;
                        sequence_literal(value)
                    } else {
                        SqlExpr::Value(SqlValue::Null.into())
                    };
                }
                for (_, fill) in &fills {
                    row.push(match fill {
                        Fill::Constant(expr) => expr.as_ref().clone(),
                        Fill::Sequence { first, step } => {
                            sequence_literal(*first + *step * row_index as i64)
                        }
                    });
                }
            }
            return Ok(true);
        }
        let projection = fills
            .iter()
            .map(|(_, fill)| match fill {
                Fill::Constant(expr) => expr.to_string(),
                // One value per row for set-based inserts.
                Fill::Sequence { first, step } => {
                    format!("{first} + {step} * (ROW_NUMBER() OVER () - 1)")
                }
            })
            .collect::<Vec<_>>()
            .join(", ");
        // The derived table's output names are whatever the planner infers for the
        // user's projection; only its positions are known here. Naming the columns
        // positionally gives the wildcard a resolvable width, so the value rewrites
        // can widen it and address each fill by its position instead of by a
        // shifted index.
        let aliases = (0..target_names.len())
            .map(|index| format!("c{index}"))
            .collect::<Vec<_>>()
            .join(", ");
        let wrapped = if projection.is_empty() {
            format!("SELECT * FROM ({source}) AS __sf_defaults({aliases})")
        } else {
            format!("SELECT *, {projection} FROM ({source}) AS __sf_defaults({aliases})")
        };
        let statements = Parser::parse_sql(&SnowflakeDialect {}, &wrapped)?;
        if let Some(Statement::Query(query)) = statements.first() {
            **source = query.as_ref().clone();
            return Ok(true);
        }
        Ok(false)
    }

    pub(crate) async fn count_query_rows(
        &self,
        session: &mut Session,
        request: &ExecuteRequest<'_>,
        source: &str,
    ) -> Result<i64, EmulatorError> {
        let sql = format!("SELECT COUNT(*) FROM ({source}) AS __sf_count");
        let (_, batches, _) = self
            .execute_query_data(session, &sql, request, &Default::default())
            .await?;
        let count = batches
            .first()
            .filter(|batch| batch.num_columns() > 0 && batch.num_rows() > 0)
            .and_then(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::Int64Array>()
                    .map(|values| values.value(0))
            })
            .unwrap_or(0);
        Ok(count)
    }

    /// Reserve `count` values of an `AUTOINCREMENT`/`IDENTITY` column and return
    /// the first one.
    ///
    /// The sequence is seeded from the column's own extreme — its maximum for a
    /// positive step, its minimum for a negative one — the first time it is used,
    /// then advanced in memory, so two sessions inserting at the same time cannot
    /// draw the same value and a column that already holds explicit values keeps
    /// producing distinct ones. A range with no value left is an error, not a
    /// wrapped or repeated one (`querying-sequences`).
    pub(crate) async fn reserve_identity_block(
        &self,
        session: &mut Session,
        request: &ExecuteRequest<'_>,
        database: &str,
        schema: &str,
        table: &str,
        column: &DeclaredColumn,
        identity: &ColumnIdentity,
        count: i64,
    ) -> Result<i64, EmulatorError> {
        let key = crate::catalog::sequence_key(database, schema, table, &column.name);
        let mut observed = None;
        if !self.catalog.has_sequence(&key) {
            // Internal lookups address storage keys (always lower case) and skip
            // the quoted-identifier lowering pass, so quote the key.
            let qualified = format!(
                "{}.{}.{}",
                crate::model::ident::quote(&crate::catalog::normalize(database)),
                crate::model::ident::quote(&crate::catalog::normalize(schema)),
                crate::model::ident::quote(&crate::catalog::normalize(table))
            );
            observed = self
                .identity_bound(session, request, &qualified, column, identity.step)
                .await?;
        }
        self.catalog
            .reserve_sequence(&key, identity.start, observed, identity.step, count.max(1))
            .ok_or_else(|| {
                EmulatorError::NumberOutOfRange(format!(
                    "the AUTOINCREMENT/IDENTITY sequence of column '{}' in {}.{} has no \
                     values left in the 64-bit range",
                    column.display_name(),
                    schema,
                    table
                ))
            })
    }

    /// The stored value an `AUTOINCREMENT`/`IDENTITY` column continues from,
    /// truncated to whole numbers: the highest one for a positive `step`, the
    /// lowest for a negative one.
    ///
    /// The value is read in the column's own storage type, so a `NUMBER`/`INT`
    /// column seeds exactly (a `DOUBLE` round trip loses the low bits above 2^53
    /// and could re-issue an existing key), while a `FLOAT` column — which cannot
    /// hold every integer past 2^53 anyway — truncates. A value past the 64-bit
    /// range clamps to the boundary, so the reservation reports the exhausted
    /// range instead of restarting from `START`.
    async fn identity_bound(
        &self,
        session: &mut Session,
        request: &ExecuteRequest<'_>,
        qualified_table: &str,
        column: &DeclaredColumn,
        step: i64,
    ) -> Result<Option<i64>, EmulatorError> {
        // A negative step runs downward, so the column's *minimum* is the value it
        // continues from; seeding from the maximum would re-issue the value just
        // below it.
        let aggregate = if step < 0 { "MIN" } else { "MAX" };
        let sql = format!(
            "SELECT {aggregate}({column}) FROM {qualified_table}",
            column = crate::model::ident::quote(&column.name),
        );
        let (_, batches, _) = self
            .execute_query_data(session, &sql, request, &Default::default())
            .await?;
        let Some(values) = batches
            .first()
            .filter(|batch| batch.num_columns() > 0 && batch.num_rows() > 0)
            .map(|batch| batch.column(0))
        else {
            return Ok(None);
        };
        use datafusion::arrow::array::Array;
        use datafusion::arrow::datatypes::DataType;
        // An aggregate over an empty table is one NULL row, so every branch skips
        // NULLs: reading the slot directly would turn "no rows yet" into `0` and
        // seed the sequence from zero instead of `START`.
        let bound = match values.data_type() {
            // `INT`/`NUMBER` are `Decimal128`; an `Int64` column is storage written
            // before the numeric types were widened.
            DataType::Int64 => values
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .map(|values| values.iter().flatten().next()),
            DataType::Decimal128(_, scale) => values
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Decimal128Array>()
                .map(|values| {
                    let divisor = 10_i128.checked_pow(*scale as u32).unwrap_or(i128::MAX);
                    values.iter().flatten().next().map(|value| {
                        (value / divisor).clamp(i64::MIN as i128, i64::MAX as i128) as i64
                    })
                }),
            // A `FLOAT` cannot hold every integer past 2^53 anyway, so truncating is
            // the closest it can get to the stored maximum.
            DataType::Float64 => values
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Float64Array>()
                .map(|values| {
                    values
                        .iter()
                        .flatten()
                        .next()
                        .map(|value| value.trunc() as i64)
                }),
            other => {
                return Err(EmulatorError::Unsupported(format!(
                    "AUTOINCREMENT/IDENTITY cannot read the stored bound of a '{other}' column"
                )));
            }
        };
        Ok(bound.flatten())
    }

    /// Wrap insert values that target a `VARCHAR(n)` column in a length guard.
    ///
    /// `INSERT` is planned by DataFusion through the Delta provider's
    /// `insert_into`, which never sees `catalog::write_batches`, so the declared
    /// length limit has to be enforced on the value expression. Snowflake raises
    /// error 100078 instead of truncating.
    /// Refuse a semi-structured constructor in an `INSERT … VALUES` clause.
    ///
    /// Snowflake allows these in the *source* of an `INSERT … SELECT` but not as
    /// a VALUES expression: `INSERT INTO t VALUES (PARSE_JSON('1'))` is
    /// `002014 (22000) Invalid expression [PARSE_JSON('1')] in VALUES clause`.
    /// `PARSE_JSON`/`TO_VARIANT` are rejected wherever they appear; the other
    /// constructors (`OBJECT_CONSTRUCT`, `ARRAY_CONSTRUCT`, …) only when the
    /// target column is semi-structured, because into a `VARCHAR` Snowflake
    /// reports its type mismatch instead.
    async fn reject_values_semi_structured(
        &self,
        session: &Session,
        insert: &datafusion::sql::sqlparser::ast::Insert,
    ) -> Result<(), EmulatorError> {
        use datafusion::sql::sqlparser::ast::TableObject;

        let Some(source) = &insert.source else {
            return Ok(());
        };
        let SetExpr::Values(values) = source.body.as_ref() else {
            return Ok(());
        };
        if values.rows.is_empty() {
            return Ok(());
        }

        // Which target columns are semi-structured, in VALUES order.
        let mut semi_structured: Vec<bool> = Vec::new();
        if let TableObject::TableName(name) = &insert.table
            && let Ok((database, schema, table)) = resolve_table_name(name, session)
            && let Some(provider) = self
                .catalog
                .lookup_table_provider(&database, &schema, &table)
                .await
            && let Some(provider_table) =
                (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
        {
            let declared = provider_table.columns();
            let order: Vec<usize> = if insert.columns.is_empty() {
                (0..declared.len()).collect()
            } else {
                insert
                    .columns
                    .iter()
                    .filter_map(|name| {
                        let column = ast_helpers::last_ident_key(name);
                        declared
                            .iter()
                            .position(|declared| declared.name.eq_ignore_ascii_case(&column))
                    })
                    .collect()
            };
            semi_structured = order
                .iter()
                .map(|index| {
                    matches!(
                        declared[*index].snowflake_type,
                        SnowflakeType::Variant | SnowflakeType::Object | SnowflakeType::Array
                    )
                })
                .collect();
        }

        for row in &values.rows {
            for (position, value) in row.iter().enumerate() {
                let target_is_semi_structured =
                    semi_structured.get(position).copied().unwrap_or(false);
                if has_values_forbidden_call(value, target_is_semi_structured) {
                    return Err(EmulatorError::InvalidValueExpression(value.to_string()));
                }
            }
        }
        Ok(())
    }

    async fn guard_insert_text_lengths(
        &self,
        session: &Session,
        insert: &mut datafusion::sql::sqlparser::ast::Insert,
    ) -> Result<bool, EmulatorError> {
        use datafusion::sql::sqlparser::ast::SelectItem;

        // `insert.table` is a `TableObject`; only a plain table reference has a
        // resolvable name.
        let name = match &insert.table {
            datafusion::sql::sqlparser::ast::TableObject::TableName(name) => name,
            _ => return Ok(false),
        };
        let (database, schema, table) = resolve_table_name(name, session)?;
        let Some(provider) = self
            .catalog
            .lookup_table_provider(&database, &schema, &table)
            .await
        else {
            return Ok(false);
        };
        let Some(provider_table) = (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
        else {
            return Ok(false);
        };
        let declared = provider_table.columns();
        let limits: Vec<Option<u64>> = declared
            .iter()
            .map(|column| match column.snowflake_type {
                SnowflakeType::Text {
                    length: Some(length),
                } if length < crate::model::types::DEFAULT_VARCHAR_LENGTH => Some(length),
                _ => None,
            })
            .collect();
        if limits.iter().all(Option::is_none) {
            return Ok(false);
        }
        // An explicit column list reorders the target columns.
        let order: Vec<usize> = if insert.columns.is_empty() {
            (0..limits.len()).collect()
        } else {
            insert
                .columns
                .iter()
                .filter_map(|name| {
                    let column = ast_helpers::last_ident_key(name);
                    declared
                        .iter()
                        .position(|declared| declared.name.eq_ignore_ascii_case(&column))
                })
                .collect()
        };
        let limit_for = |index: usize| -> Option<i64> {
            order
                .get(index)
                .and_then(|target| limits.get(*target).copied().flatten())
                .map(|length| length as i64)
        };
        if (0..order.len()).all(|index| limit_for(index).is_none()) {
            return Ok(false);
        }

        let mut guarded = false;
        let Some(source) = insert.source.as_deref_mut() else {
            return Ok(false);
        };
        match source.body.as_mut() {
            SetExpr::Values(values) => {
                for row in &mut values.rows {
                    for (index, value) in row.iter_mut().enumerate() {
                        if let Some(limit) = limit_for(index) {
                            *value = length_guard(value.clone(), limit);
                            guarded = true;
                        }
                    }
                }
            }
            SetExpr::Select(select) => {
                for (index, item) in select.projection.iter_mut().enumerate() {
                    match item {
                        // A wildcard spreads an unknown number of columns, so
                        // every position after it is unknown and a limit looked
                        // up by projection index would land on the wrong
                        // column. Stop here and leave the rest to the write's
                        // own check.
                        SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..) => break,
                        // One expression, several aliases: it fills more than
                        // one column, the same problem as a wildcard.
                        SelectItem::ExprWithAliases { .. } => break,
                        SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => {
                            let Some(limit) = limit_for(index) else {
                                continue;
                            };
                            *expr = length_guard(expr.clone(), limit);
                            guarded = true;
                        }
                    }
                }
            }
            _ => {}
        }
        Ok(guarded)
    }
}

/// Does this VALUES expression call a function that yields a semi-structured
/// value?
///
/// `unsupported_anywhere` is set for the functions live rejects even into a
/// `VARCHAR` (`PARSE_JSON`, `TO_VARIANT`); the other constructors are rejected
/// only by a semi-structured target column.
fn has_values_forbidden_call(expr: &SqlExpr, unsupported_anywhere: bool) -> bool {
    use datafusion::sql::sqlparser::ast::visit_expressions;
    let mut found = false;
    let _ = visit_expressions(expr, |expr| {
        let SqlExpr::Function(function) = expr else {
            return std::ops::ControlFlow::Continue(());
        };
        let Some(name) = function
            .name
            .0
            .last()
            .and_then(|part| part.as_ident())
            .map(|ident| ident.value.to_ascii_lowercase())
        else {
            return std::ops::ControlFlow::Continue(());
        };
        // The insert rewrites add their own `sf_json_*` calls; only the user's
        // spelling is checked.
        if name.starts_with("sf_") {
            return std::ops::ControlFlow::Continue(());
        }
        if matches!(
            name.as_str(),
            "parse_json" | "try_parse_json" | "to_variant" | "as_variant"
        ) || (unsupported_anywhere
            && json_udf::function_type(&name)
                .or_else(|| array_udf::function_type(&name))
                .is_some_and(|snowflake_type| {
                    matches!(
                        snowflake_type,
                        SnowflakeType::Variant | SnowflakeType::Object | SnowflakeType::Array
                    )
                }))
        {
            found = true;
            return std::ops::ControlFlow::Break(());
        }
        std::ops::ControlFlow::Continue(())
    });
    found
}

/// Replace an empty array binding's columns with scalar NULL entries so the
/// normal INSERT preparation can validate the target without touching rows.
fn empty_batch_dummy_bindings(bindings: Option<&Value>) -> Option<Value> {
    let Some(Value::Object(bindings)) = bindings else {
        return None;
    };
    let mut dummy = serde_json::Map::new();
    for (key, entry) in bindings {
        let type_name = entry.get("type").and_then(Value::as_str).unwrap_or("TEXT");
        dummy.insert(
            key.clone(),
            serde_json::json!({ "type": type_name, "value": Value::Null }),
        );
    }
    Some(Value::Object(dummy))
}

/// What [`Engine::prepare_insert`] changed, so the caller knows whether the
/// rewritten statement has to replace the original and whether the bindings were
/// inlined into it.
struct PreparedInsert {
    rewritten: bool,
    bindings: Option<Value>,
}

fn sequence_literal(value: i64) -> SqlExpr {
    SqlExpr::Value(datafusion::sql::sqlparser::ast::ValueWithSpan::from(
        SqlValue::Number(value.to_string(), false),
    ))
}

/// Is this expression the `DEFAULT` keyword of a `VALUES` row?
///
/// `sqlparser` has no DEFAULT expression, so the keyword arrives as an unquoted
/// identifier; a column named `default` has to be quoted, so this cannot shadow
/// a real column reference.
fn is_default_marker(expr: &SqlExpr) -> bool {
    matches!(expr, SqlExpr::Identifier(ident)
        if ident.quote_style.is_none() && ident.value.eq_ignore_ascii_case("default"))
}

/// How many `VALUES` rows spell `DEFAULT` for `column`.
fn marker_occurrences(markers: &[Vec<bool>], target_names: &[String], column: &str) -> i64 {
    markers
        .iter()
        .map(|row| {
            row.iter()
                .enumerate()
                .filter(|(index, marker)| {
                    **marker
                        && target_names
                            .get(*index)
                            .is_some_and(|name| name.eq_ignore_ascii_case(column))
                })
                .count() as i64
        })
        .sum()
}

/// Parse a column's declared `DEFAULT` so it can be inlined into an `INSERT`.
fn parse_column_default(column: &DeclaredColumn) -> Result<SqlExpr, EmulatorError> {
    let Some(default) = &column.default_sql else {
        return Ok(SqlExpr::Value(SqlValue::Null.into()));
    };
    Parser::new(&SnowflakeDialect {})
        .try_with_sql(default)
        .and_then(|mut parser| parser.parse_expr())
        .map_err(|error| {
            EmulatorError::Unsupported(format!(
                "column '{}' has a DEFAULT that the emulator cannot evaluate: {error}",
                column.display_name()
            ))
        })
}

pub(crate) fn signed_integer_literal(expr: &SqlExpr) -> Option<i128> {
    match expr {
        SqlExpr::Value(value) => match &value.value {
            SqlValue::Number(number, _) => number.parse().ok(),
            _ => None,
        },
        SqlExpr::UnaryOp { op, expr } => {
            let value = signed_integer_literal(expr)?;
            match op {
                datafusion::sql::sqlparser::ast::UnaryOperator::Minus => value.checked_neg(),
                _ => Some(value),
            }
        }
        _ => None,
    }
}
