//! Row-source rewriting: the relations a query reads, the column rewrites applied to them, and the timezone projection a SELECT needs.

use super::*;

impl Engine {
    /// Rewrite row-generating table functions (`FLATTEN`, `SPLIT_TO_TABLE`,
    /// `STRTOK_SPLIT_TO_TABLE`) into nested `UNNEST` derived tables.
    ///
    /// This covers every statement kind, including `INSERT ... SELECT` sources
    /// and nested subqueries. Statements that mention none of those functions
    /// skip the catalog lookups entirely.
    pub(crate) async fn rewrite_row_sources(&self, session: &Session, statement: &mut Statement) {
        if !flatten_rewrite::mentions_row_source(&statement.to_string()) {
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

    /// The rewrites that need the statement's column types: semi-structured
    /// values first (so a `VARIANT` path becomes a call the boolean layer sees
    /// as opaque), then the boolean conversions.
    pub(crate) async fn apply_column_rewrites(
        &self,
        session: &Session,
        statement: &mut Statement,
    ) -> Result<json_rewrite::JsonContext, EmulatorError> {
        let (mut json, boolean) = self.column_context(session, statement).await;
        // A derived table's, a CTE's and a view's own output columns are not in
        // the catalog pass, and a reference to one has no type of its own.
        self.resolve_statement_relations(session, statement, &mut json)
            .await;
        // The TRY_CAST source-type rule runs before the JSON and date/time
        // rewrites: both would otherwise accept a variant or temporal source
        // that live refuses at compile time.
        try_cast_rules::rewrite_statement(statement, &json, session.timestamp_type_mapping)?;
        // First, so the JSON pass below sees the branches a `COALESCE` duplicates,
        // and the branch-type pass sees the `CASE` it produced.
        conditional_rewrite::rewrite_statement(statement);
        json_rewrite::rewrite_statement(statement, &json)?;
        // After the JSON pass, so a path read is the call whose type the function
        // tables declare.
        conditional_rewrite::rewrite_branches(statement, &json);
        // A text operand compared with a timestamp is read by the engine's own
        // reader: DataFusion's coercion would build an `i64` nanosecond literal,
        // which cannot hold year 1 (see `dt_operands`).
        dt_operands::rewrite_statement(statement, &json);
        bool_rewrite::rewrite_statement(
            statement,
            &boolean,
            &json,
            session.timestamp_type_mapping,
        )?;
        Ok(json)
    }

    /// Snowflake-visible spelling of a view's output column.
    ///
    /// A view is expanded into a derived table, whose planned field carries the
    /// *storage* spelling; the view's own record holds the one Snowflake reports
    /// (`CREATE VIEW v AS SELECT 1 AS "out col"` → `out col`). Returns `None` when
    /// the qualifier is not a view, or the view's sidecar predates the field.
    pub(crate) async fn view_output_display(
        &self,
        session: &Session,
        qualifier: Option<&TableReference>,
        name: &str,
    ) -> Option<String> {
        let (database, schema, view) = match qualifier? {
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
        let definition = self
            .catalog
            .view_definition(&database, &schema, &view)
            .await?;
        let index = definition
            .columns
            .iter()
            .position(|column| column.eq_ignore_ascii_case(name))?;
        definition.column_display.get(index).cloned()
    }

    pub(crate) async fn declared_column(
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
            .lookup_table_provider(session, &database, &schema, &table)
            .await?;
        let table = (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()?;
        table
            .columns()
            .iter()
            .find(|column| column.name.eq_ignore_ascii_case(name))
            .cloned()
    }

    pub(crate) async fn describe_statement(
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
            result.number_of_binds = count_placeholders(statement);
            result.array_bind_supported = matches!(
                (kind, statement),
                (StatementKind::Insert, Statement::Insert(insert))
                    if crate::engine::bindings::insert_supports_array_bind(insert)
            );
            return Ok(result);
        }
        if !matches!(
            kind,
            StatementKind::Select | StatementKind::Unknown | StatementKind::Merge
        ) {
            return Ok(QueryResult::empty(Uuid::new_v4().to_string(), kind));
        }
        let mut statement = statement.clone();
        let (columns, bind_count) =
            Box::pin(self.planned_columns(session, &mut statement, request.bindings)).await?;
        let mut result = QueryResult::new(Uuid::new_v4().to_string(), kind, columns, Vec::new());
        result.number_of_binds = bind_count;
        Ok(result)
    }

    /// The wire columns of a statement, planned without executing it.
    ///
    /// The same normalisation as a real execution, so the caller sees views,
    /// user-defined functions, Time Travel and the other query rewrites. Boxed:
    /// the rewrite future is large and this runs inside the engine's own chain.
    pub(crate) async fn planned_columns(
        &self,
        session: &Session,
        statement: &mut Statement,
        bindings: Option<&Value>,
    ) -> Result<(Vec<ResultColumn>, usize), EmulatorError> {
        let bind_count = count_placeholders(statement);
        let named_positions = normalize_placeholders(statement);
        inline_typed_placeholders(statement, bindings)?;
        let mut alias_display = crate::model::ident::alias_display(statement);
        Box::pin(udf_rewrite::expand(session, statement)).await?;
        super::sequence::rewrite_statement(session, statement)?;
        let rewrites = Box::pin(select_rewrite::rewrite_statement(session, statement)).await?;
        let _temporary =
            select_rewrite::TempTables::new(session.context.clone(), rewrites.registered);
        alias_display.extend(rewrites.names);
        crate::model::ident::lowercase_quoted_identifiers(statement);
        self.rewrite_row_sources(session, statement).await;
        Box::pin(udf_rewrite::expand(session, statement)).await?;
        super::sequence::rewrite_statement(session, statement)?;
        let _ = self.apply_column_rewrites(session, statement).await?;
        str_rewrite::rewrite_statement(statement);
        agg_rewrite::rewrite_statement(statement)?;
        window_rewrite::rewrite_statement(statement)?;
        context_rewrite::rewrite_statement(statement);
        dt_rewrite::rewrite_statement(statement, &dt_context(session))?;
        cast_rewrite::rewrite_statement(statement)?;
        type_rewrite::rewrite_statement(statement);
        // After the rewrites, so the recursive branch's projection is in the form
        // the planner sees when its type is read (`recursive_typing`).
        Box::pin(self.type_recursive_anchors(session, statement)).await?;
        alias_display.extend(query_names::unique_projection_aliases(
            statement,
            &alias_display,
        )?);
        let (sql, _) = rewrite_parameters(&str_lex::render(statement));
        let sql = rewrite_session_functions(&sql, session);
        let frame = session.context.sql(&sql).await?;
        let frame = apply_params(frame, statement, bindings, &named_positions)?;
        let plan = try_cast_rules::validate_plan(frame.logical_plan().clone())?;
        let frame = DataFrame::new(session.context.state(), plan);
        // main resolves `SYSTEM$TYPEOF` before the columns are named; the alias
        // spelling is restored on top of that plan.
        let plan = self
            .resolve_system_typeof(session, frame.logical_plan().clone())
            .await?;
        let frame = DataFrame::new(session.context.state(), plan);
        let columns = self.result_columns(session, &frame, &alias_display).await?;
        Ok((columns, bind_count))
    }

    pub(crate) async fn rewrite_tz_projection(
        &self,
        session: &Session,
        statement: &mut Statement,
    ) -> Result<(), EmulatorError> {
        let Statement::Query(query) = statement else {
            return Ok(());
        };
        let scope = select_rewrite::scope_for_query(session, query).await;
        self.rewrite_set_expr(session, &mut query.body, &scope)
            .await
    }

    pub(crate) async fn rewrite_set_expr(
        &self,
        session: &Session,
        body: &mut SetExpr,
        scope: &select_rewrite::Scope,
    ) -> Result<(), EmulatorError> {
        if let SetExpr::SetOperation { left, right, .. } = body {
            Box::pin(self.rewrite_set_expr(session, left, scope)).await?;
            Box::pin(self.rewrite_set_expr(session, right, scope)).await?;
            tz_rewrite::normalize_set_operation(body);
            return Ok(());
        }
        match body {
            SetExpr::Select(select) => {
                let context = self.tz_context_for_select(session, select, scope).await;
                tz_rewrite::rewrite_select(select, &context);
                Ok(())
            }
            SetExpr::Query(query) => {
                // A nested query brings its own `WITH` bindings, so a name bound
                // there is not read as the catalog table of the same name.
                let mut inner = scope.clone();
                Box::pin(select_rewrite::register_query_ctes(
                    session, query, &mut inner,
                ))
                .await;
                Box::pin(self.rewrite_set_expr(session, &mut query.body, &inner)).await
            }
            _ => Ok(()),
        }
    }

    /// Build the row-source context for a `SELECT`, including the user-visible
    /// column list that expands wildcards before hidden offsets are added.
    pub(crate) async fn tz_context_for_select(
        &self,
        session: &Session,
        select: &datafusion::sql::sqlparser::ast::Select,
        scope: &select_rewrite::Scope,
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
        // A row source bound by `WITH` is not the catalog table of the same name:
        // its offsets would have to come from the CTE's own body, which this pass
        // does not visit, so it is left alone rather than expanded from the table.
        // Only an unqualified name can be a binding, so `db.sch.t` is the table
        // whatever `t` names in the enclosing `WITH`.
        if name.0.len() == 1
            && scope
                .cte_columns(&ast_helpers::last_ident_key(&name))
                .is_some()
        {
            return context;
        }
        let Ok((database, schema, table)) = resolve_table_name(&name, session) else {
            return context;
        };
        let Some(provider) = self
            .lookup_table_provider(session, &database, &schema, &table)
            .await
        else {
            return context;
        };
        let Some(provider_table) = (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
        else {
            return context;
        };
        let columns = provider_table.columns();
        // The wildcard expander must see the columns the row source *produces*.
        // For an aliased derived table that is the subquery's own projection, not
        // the base table's catalog columns.
        let visible_columns =
            select_rewrite::visible_relation_columns(session, &select.from[0].relation, scope)
                .await
                .unwrap_or_default();
        tz_rewrite::TzContext {
            table_key,
            table_name: table,
            tz_columns: columns
                .iter()
                .filter(|column| matches!(column.snowflake_type, SnowflakeType::TimestampTz { .. }))
                .map(|column| column.name.clone())
                .collect(),
            visible_columns,
            ..context
        }
    }
}

/// Alias and base table behind a row source, looking through the derived tables
/// that `FLATTEN` rewriting introduces.
fn row_source_identity(relation: &TableFactor) -> Option<(String, ObjectName)> {
    match relation {
        TableFactor::Table { name, alias, .. } => Some((
            alias
                .as_ref()
                .map(|alias| alias.name.value.clone())
                .unwrap_or_else(|| ast_helpers::last_ident_key(name)),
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
                if flatten_rewrite::is_row_source_factor(&element.relation) {
                    continue;
                }
                return Some((alias, row_source_identity(&element.relation)?.1));
            }
            None
        }
        _ => None,
    }
}
