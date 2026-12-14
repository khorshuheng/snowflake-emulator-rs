//! Statement handlers for UPDATE and DELETE: the offset-bearing rewrite, text-length guards, and function rewriting in .

use super::*;

impl Engine {
    pub(crate) async fn execute_update(
        &self,
        session: &mut Session,
        update: &datafusion::sql::sqlparser::ast::Update,
        request: &ExecuteRequest<'_>,
    ) -> Result<QueryResult, EmulatorError> {
        let mut update = update.clone();
        // The value rules of the column (hex text, JSON canonicalisation, the
        // declared length, the hidden `TIMESTAMP_TZ` offset) are rewrite passes
        // over the assignments, so they have to run for `UPDATE … FROM` too:
        // that path writes through the Delta provider as well.
        let converted = insert_rewrite::coerce_update_values(self, session, &mut update).await?;
        let tz_rewritten =
            insert_rewrite::rewrite_update_tz(self, session, &mut update, request.bindings).await?;
        let ntz_rewritten = insert_rewrite::rewrite_update_ntz(self, session, &mut update).await?;
        // After the conversion, which turns a semi-structured value into the
        // `TO_TIMESTAMP_TZ` call the offset plumbing splits; the binary rewrite
        // would otherwise decode a `VARIANT` as hex text instead of rejecting it
        // with Snowflake's `002023`.
        let binary_rewritten =
            insert_rewrite::rewrite_update_binary(self, session, &mut update, request.bindings)
                .await?;
        let variant_rewritten =
            insert_rewrite::rewrite_update_variant(self, session, &mut update).await?;
        let length_guarded = self.guard_update_text_lengths(session, &mut update).await?;
        // DataFusion has no `UPDATE … FROM`; the rows are computed and applied
        // one at a time, which is the only write path that can join. A plain
        // `UPDATE` whose assignment reads the target through a subquery needs the
        // same path: the Delta update builder sees one row and no outer query.
        let assigns_from_a_subquery = update
            .assignments
            .iter()
            .any(|assignment| correlated_rewrite::contains_correlated_subquery(&assignment.value));
        // A predicate containing any subquery is dropped by the write path
        // below: the subquery is planned as a join above the provider, so the
        // update sees no filter and rewrites every row. That is a silent wrong
        // write, so such a statement takes the row-at-a-time path as well.
        let selects_through_a_subquery = update
            .selection
            .as_ref()
            .is_some_and(correlated_rewrite::contains_subquery);
        if update.from.is_some() || assigns_from_a_subquery || selects_through_a_subquery {
            return Box::pin(self.execute_update_from(session, &update, request)).await;
        }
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
            let _ = (
                binary_rewritten,
                variant_rewritten,
                converted,
                ntz_rewritten,
                length_guarded,
            );
            self.execute_query(session, &statement, StatementKind::Update, request)
                .await
        }
    }

    /// Execute the documented `UPDATE … FROM` form one matched row at a time.
    async fn execute_update_from(
        &self,
        session: &mut Session,
        update: &datafusion::sql::sqlparser::ast::Update,
        request: &ExecuteRequest<'_>,
    ) -> Result<QueryResult, EmulatorError> {
        let (targets, rows, multi_joined) =
            update_from::rows_to_update(self, session, request, update).await?;
        if session.error_on_nondeterministic_update && multi_joined > 0 {
            let offending = rows
                .iter()
                .find(|row| row.matches > 1)
                .map(|row| row.values_text.as_slice())
                .unwrap_or_default();
            return Err(update_from::duplicate_row_error(offending));
        }
        let datafusion::sql::sqlparser::ast::TableFactor::Table { name, .. } =
            &update.table.relation
        else {
            return Err(EmulatorError::Unsupported(
                "UPDATE … FROM requires a plain target table".to_string(),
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
        if rows.is_empty() {
            return Ok(QueryResult::dml(
                Uuid::new_v4().to_string(),
                StatementKind::Update,
                vec![0, multi_joined],
            ));
        }
        // One update for the whole statement: the filter selects every matched
        // row and each assignment is a `CASE` that picks that row's value. A
        // single Delta commit keeps the statement atomic, and the row-by-row
        // alternative would commit once per row.
        let filter = dml_rewrite::or_all(rows.iter().map(|row| row.filter.clone()).collect());
        let assignments = targets
            .iter()
            .enumerate()
            .map(|(index, target)| {
                let branches = rows
                    .iter()
                    .filter_map(|row| {
                        row.values.get(index).cloned().map(|value| {
                            (
                                Box::new(row.filter.clone()),
                                Box::new(datafusion::logical_expr::Expr::Literal(value, None)),
                            )
                        })
                    })
                    .collect::<Vec<_>>();
                let expression =
                    datafusion::logical_expr::Expr::Case(datafusion::logical_expr::expr::Case {
                        expr: None,
                        when_then_expr: branches,
                        // The filter already restricts the update to the matched
                        // rows, so the fallback is never used.
                        else_expr: Some(Box::new(datafusion::logical_expr::Expr::Column(
                            datafusion::common::Column::new_unqualified(target.name.clone()),
                        ))),
                    });
                (target.name.clone(), expression)
            })
            .collect::<Vec<_>>();
        let state = session.context.state();
        let plan = provider.update(&state, assignments, vec![filter]).await?;
        let batches = datafusion::physical_plan::collect(plan, state.task_ctx()).await?;
        let updated = batches
            .first()
            .and_then(|batch| batch.column_by_name("count"))
            .and_then(|column| {
                column
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::UInt64Array>()
            })
            .and_then(|values| values.iter().flatten().next())
            .unwrap_or(0);
        Ok(QueryResult::dml(
            Uuid::new_v4().to_string(),
            StatementKind::Update,
            vec![updated, multi_joined],
        ))
    }

    /// Wrap `UPDATE ... SET` values that target a `VARCHAR(n)` column in a length
    /// guard.
    ///
    /// `UPDATE` is planned through the Delta provider's `update`, which never
    /// sees `catalog::write_batches`, so the declared length limit has to be
    /// enforced on the assigned value. Snowflake raises error 100078 instead of
    /// truncating, exactly as the `INSERT` guard does.
    async fn guard_update_text_lengths(
        &self,
        session: &Session,
        update: &mut datafusion::sql::sqlparser::ast::Update,
    ) -> Result<bool, EmulatorError> {
        use datafusion::sql::sqlparser::ast::AssignmentTarget;

        let datafusion::sql::sqlparser::ast::TableFactor::Table { name, .. } =
            &update.table.relation
        else {
            return Ok(false);
        };
        let (database, schema, table) = resolve_table_name(name, session)?;
        let Some(provider) = self
            .lookup_table_provider(session, &database, &schema, &table)
            .await
        else {
            return Ok(false);
        };
        let Some(provider_table) = (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
        else {
            return Ok(false);
        };
        let limits = provider_table
            .columns()
            .iter()
            .filter_map(|column| match column.snowflake_type {
                SnowflakeType::Text {
                    length: Some(length),
                } if length < crate::model::types::DEFAULT_VARCHAR_LENGTH => {
                    Some((column.name.clone(), length as i64))
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        if limits.is_empty() {
            return Ok(false);
        }
        let mut guarded = false;
        for assignment in &mut update.assignments {
            let AssignmentTarget::ColumnName(target) = &assignment.target else {
                continue;
            };
            let target = ast_helpers::last_ident_key(target);
            let Some((_, limit)) = limits
                .iter()
                .find(|(column, _)| column.eq_ignore_ascii_case(&target))
            else {
                continue;
            };
            assignment.value = length_guard(assignment.value.clone(), *limit);
            guarded = true;
        }
        Ok(guarded)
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
            .lookup_table_provider(session, &database, &schema, &table)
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
}
