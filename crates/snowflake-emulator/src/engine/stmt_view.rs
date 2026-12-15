//! Statement handlers for views: CREATE and DROP.

use super::*;

impl Engine {
    /// `CREATE [OR REPLACE] [SECURE] VIEW <name> [(<columns>)] AS <query>`
    /// (<https://docs.snowflake.com/en/sql-reference/sql/create-view>).
    ///
    /// The view's SQL is stored as text and expanded when it is referenced, so a
    /// view sees its base tables as they are at query time. The body is planned
    /// once here to reject a view that cannot be resolved, as Snowflake does.
    pub(crate) async fn create_view(
        &self,
        session: &mut Session,
        create: &datafusion::sql::sqlparser::ast::CreateView,
        request: &ExecuteRequest<'_>,
        text: &StatementText,
        recursive_view: bool,
        source_named: bool,
    ) -> Result<QueryResult, EmulatorError> {
        let _ = request;
        if create.materialized {
            return Err(EmulatorError::Unsupported(
                "materialized views are not implemented".to_string(),
            ));
        }
        let (database, schema, resolved) = resolve_table_name(&create.name, session)?;
        // The key this `CREATE` writes under: a name whose folded key another
        // spelling holds gets its own key, so neither the duplicate check nor the
        // definition collides with it.
        let name = session.catalog().creation_key(
            &database,
            &schema,
            &crate::model::ident::display_object_last(&create.name),
        );
        let _ = resolved;
        self.require_namespace(&database, &schema).await?;
        let existing_view = self
            .catalog
            .view_definition(&database, &schema, &name)
            .await
            .is_some();
        // Snowflake reports the name as the statement wrote it, which is not the
        // folded key the catalog stores: `"MixedCase"` keeps its case here.
        let display = crate::model::ident::display_object_last(&create.name);
        if existing_view && !(create.or_replace || create.or_alter) && !create.if_not_exists {
            return Err(EmulatorError::ObjectExists(display));
        }
        if self
            .catalog
            .lookup_table_provider(&database, &schema, &name)
            .await
            .is_some()
        {
            return Err(EmulatorError::ObjectExistsAs {
                name: display,
                kind: "TABLE",
            });
        }
        if create.if_not_exists && existing_view {
            return Ok(QueryResult::empty(
                Uuid::new_v4().to_string(),
                StatementKind::CreateView,
            ));
        }
        // A named column list supplies the names; without one, every column the
        // body produces has to name itself.
        if create.columns.is_empty() {
            require_named_output(&create.query, source_named)?;
        }
        // Validate the body and learn its column names without running it: the
        // rewrite resolves every row source of the view, so an unknown table or
        // column is reported here, and the view stays late-bound.
        let mut query = (*create.query).clone();
        // A recursive view is stored as the recursive CTE it stands for, so the
        // rest of creation (column derivation, qualification, validation) sees an
        // ordinary body that reads a CTE.
        let mut derived_display: Vec<String> = Vec::new();
        if recursive_view {
            // The CTE maps its columns by position, and the rest of the engine
            // addresses a quoted name by its lower-case storage form, so the
            // wrapper is built from that form rather than the spelling.
            let columns = create
                .columns
                .iter()
                .map(|column| column.name.clone())
                .collect::<Vec<_>>();
            (query, derived_display) = select_rewrite::recursive_view_body(&name, &columns, query)?;
        }
        // The body is qualified to the view's own schema, as Snowflake resolves a
        // view's unqualified references against the schema that holds the view
        // rather than the caller's.
        select_rewrite::qualify_view_tables(&mut query, &database, &schema);
        // A recursive anchor left untyped is typed once, here, so the stored
        // definition carries the cast and reading the view plans its body once.
        let mut typed_body = Statement::Query(Box::new(query));
        Box::pin(self.type_recursive_anchors(session, &mut typed_body)).await?;
        let Statement::Query(query) = typed_body else {
            unreachable!("a view body is a query")
        };
        let query = *query;
        // The user's own aliases, before any rewrite invents one.
        let mut alias_display = crate::model::ident::alias_display_in_query(&query);
        let mut stored = query.clone();
        let sql = str_lex::render(&mut stored);
        // Validate the body through the same rewrite chain a top-level `SELECT`
        // runs (predicates, casts, the function families), so a definition
        // Snowflake would reject at creation fails here too. The stored text is
        // the one rendered above, so reading the view parses the same values it
        // was created with.
        self.rewrite_statement_sql(session, &sql, None).await?;
        // Kept for the type pass below, which records the same body's types.
        let validated_query = query.clone();
        let mut statement = Statement::Query(Box::new(query));
        let rewrites = Box::pin(select_rewrite::rewrite_statement(session, &mut statement)).await?;
        let _temporary =
            select_rewrite::TempTables::new(session.context.clone(), rewrites.registered);
        alias_display.extend(rewrites.names);
        let planned_columns = match &statement {
            Statement::Query(query) => {
                match select_rewrite::query_output_columns(session, query, &Default::default())
                    .await
                {
                    Some(columns) => columns,
                    None => return Err(unresolved_view_query(&sql)),
                }
            }
            _ => Vec::new(),
        };
        // `CREATE VIEW v (a, b) AS …`: the listed names *are* the view's columns,
        // so they carry both the storage form and the spelling Snowflake reports.
        let listed = create
            .columns
            .iter()
            .map(|column| {
                (
                    column.name.value.to_lowercase(),
                    crate::model::ident::display_ident(&column.name),
                )
            })
            .collect::<Vec<_>>();
        let mut columns = listed
            .iter()
            .map(|(storage, _)| storage.clone())
            .collect::<Vec<_>>();
        if columns.is_empty() {
            columns = planned_columns;
        } else if columns.len() != planned_columns.len() {
            return Err(EmulatorError::Sql(format!(
                "CREATE VIEW lists {} columns but the query returns {}",
                columns.len(),
                planned_columns.len()
            )));
        }
        // The column types are recorded because `INFORMATION_SCHEMA.COLUMNS`
        // (a catalog-side view) has no planner to derive them from the body.
        // `columns` is already computed, so this only needs the types.
        // The same body, so a recursive view's types come from its wrapper.
        let mut type_query = validated_query;
        select_rewrite::qualify_view_tables(&mut type_query, &database, &schema);
        let mut type_statement = Statement::Query(Box::new(type_query));
        let (typed, _) = Box::pin(self.planned_columns(session, &mut type_statement, None)).await?;
        let column_types = typed
            .iter()
            .map(|column| crate::model::types::SnowflakeType::from_result_column(column).sql_type())
            .collect::<Vec<_>>();
        // Snowflake reports a quoted alias as written, so the visible spelling is
        // captured here (the alias map is from the query *before* the rewrites,
        // i.e. what the user wrote) and stored beside the storage names.
        // A listed column keeps its own spelling. A recursive view without a list
        // is named by its anchor branch, and the plan carries the spelling
        // Snowflake reports for it (an unquoted alias folded to upper case);
        // anything else keeps whatever its source reports.
        let named_by_anchor = !derived_display.is_empty();
        let column_display = if !listed.is_empty() {
            listed.iter().map(|(_, display)| display.clone()).collect()
        } else if named_by_anchor {
            derived_display
        } else {
            columns
                .iter()
                .enumerate()
                .map(|(position, column)| {
                    alias_display
                        .get(&column.to_lowercase())
                        .map(|display| {
                            display
                                .strip_prefix(crate::engine::query_names::COLUMN_DISPLAY_MARKER)
                                .unwrap_or(display)
                                .to_string()
                        })
                        .filter(|display| !display.is_empty())
                        .or_else(|| typed.get(position).map(|column| column.name.clone()))
                        .unwrap_or_default()
                })
                .collect()
        };
        // A repeated output name is legal in a `SELECT` but not as a view's
        // column list, which is keyed by name. The display spelling is what live
        // names in the message (`duplicate column name 'A'`); a column whose
        // spelling is not recorded falls back to the unquoted-identifier fold.
        reject_duplicate_names(
            columns
                .iter()
                .zip(&column_display)
                .map(|(storage, display)| {
                    if display.is_empty() {
                        snowflake_name(storage)
                    } else {
                        display.clone()
                    }
                }),
        )?;
        // The statement the user issued, which every surface that reports a view's
        // definition echoes (`SHOW VIEWS`' `text`, `VIEW_DEFINITION`): its own
        // spacing and identifier case, and no qualification the user did not
        // write. Only a piece holding this one statement carries it.
        let issued = text.issued.clone();
        let definition = crate::catalog::ViewDefinition {
            // The spelling Snowflake reports, from the name the user wrote: an
            // unquoted identifier is upper-cased and a quoted one is kept. The
            // folded storage key stays the directory name (`table_path` folds
            // whatever it is given) and the map key (`normalize`), so a view
            // created as `"MixedView"` is reported as `MixedView`.
            name: crate::model::ident::display_object_last(&create.name),
            sql,
            text: issued,
            // A recursive view without a list is named by its anchor branch, so
            // its names are declared ones too (`DESCRIBE`, `SHOW COLUMNS`).
            columns_declared: !create.columns.is_empty() || named_by_anchor,
            columns,
            column_display,
            comment: create.comment.clone(),
            secure: create.secure,
            created_on: Some(chrono::Utc::now().timestamp_millis()),
            column_types,
        };
        self.catalog
            .define_view(&database, &schema, definition)
            .await?;
        Ok(QueryResult::status(
            Uuid::new_v4().to_string(),
            StatementKind::CreateView,
            "View successfully created.",
        ))
    }

    pub(crate) async fn drop_view(
        &self,
        session: &Session,
        names: &[ObjectName],
        if_exists: bool,
    ) -> Result<QueryResult, EmulatorError> {
        for name in names {
            let (database, schema, view) = resolve_table_name(name, session)?;
            if !self.catalog.drop_view(&database, &schema, &view).await && !if_exists {
                return Err(EmulatorError::ObjectNotFound(format!(
                    "{database}.{schema}.{view}"
                )));
            }
        }
        Ok(QueryResult::status(
            Uuid::new_v4().to_string(),
            StatementKind::DropView,
            "Statement executed successfully.",
        ))
    }
}

/// Name the object a `CREATE VIEW` body could not resolve, so the error matches
/// Snowflake's "object does not exist or not authorized".
fn unresolved_view_query(sql: &str) -> EmulatorError {
    let mut names = Vec::new();
    if let Ok(statements) = Parser::parse_sql(&SnowflakeDialect {}, sql)
        && let Some(statement) = statements.first()
    {
        let _ = datafusion::sql::sqlparser::ast::visit_relations(statement, |name| {
            names.push(name.to_string());
            std::ops::ControlFlow::<()>::Continue(())
        });
    }
    match names.last() {
        Some(name) => EmulatorError::ObjectNotFound(name.clone()),
        None => EmulatorError::Sql(
            "the view's query cannot be resolved: it references an unknown object".to_string(),
        ),
    }
}
