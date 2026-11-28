//! Statement handlers for the  and  families: SHOW TABLES/VIEWS/DATABASES/SCHEMAS/COLUMNS and DESCRIBE TABLE/VIEW.

use super::*;

impl Engine {
    /// `SHOW TABLES [ LIKE ] [ IN … ] [ STARTS WITH ] [ LIMIT n [ FROM ] ]`.
    ///
    /// Rows are ordered lexicographically by database, schema and name: the
    /// documented order, and what makes `LIMIT … FROM '<cursor>'` a stable page,
    /// since the cursor compares against the object name.
    pub(crate) async fn show_tables(
        &self,
        session: &Session,
        options: &datafusion::sql::sqlparser::ast::ShowStatementOptions,
    ) -> Result<QueryResult, EmulatorError> {
        let policy = &show_scope::TABLES;
        let filters = show_scope::filters(policy, options)?;
        let scope = show_scope::resolve(self, session, options, policy).await?;

        let databases = self.scoped_databases(&scope).await;
        let mut objects: Vec<ShowObjectRow> = Vec::new();
        for database in databases {
            let schemas = self.scoped_schemas(&scope, &database).await;
            for schema in schemas {
                objects.extend(
                    Box::pin(self.show_objects_in_namespace(session, &database, &schema, &filters))
                        .await?,
                );
            }
        }
        let mut rows: Vec<Vec<String>> = objects
            .into_iter()
            .map(|object| {
                vec![
                    object.name,
                    object.database,
                    object.schema,
                    object.kind,
                    object.comment,
                    object.cluster_by,
                    object
                        .row_count
                        .map(|count| count.to_string())
                        .unwrap_or_default(),
                    object
                        .bytes
                        .map(|bytes| bytes.to_string())
                        .unwrap_or_default(),
                    object
                        .retention
                        .map(|days| days.to_string())
                        .unwrap_or_default(),
                ]
            })
            .collect();
        rows.sort_by(|a, b| (&a[1], &a[2], &a[0]).cmp(&(&b[1], &b[2], &b[0])));
        show_scope::apply_limit(&mut rows, 0, filters.from.as_deref(), filters.limit);
        Ok(string_result(
            StatementKind::Show,
            &[
                "name",
                "database_name",
                "schema_name",
                "kind",
                "comment",
                "cluster_by",
                "rows",
                "bytes",
                "retention_time",
            ],
            rows,
        ))
    }

    /// The objects of one (database, schema): tables, views, and the session's
    /// temporary tables.
    ///
    /// `SHOW TABLES` and `SHOW OBJECTS` list the same objects and differ only in
    /// the columns they project, so the walk and the metadata reads happen once.
    pub(crate) async fn show_objects_in_namespace(
        &self,
        session: &Session,
        database: &str,
        schema: &str,
        filters: &show_scope::Filters,
    ) -> Result<Vec<ShowObjectRow>, EmulatorError> {
        // A view's sidecar carries its creation time and comment; a table's comes
        // from the stats sidecar, so the two are collected separately.
        let views: std::collections::HashMap<String, crate::catalog::ViewDefinition> = self
            .catalog
            .view_definitions(database, schema)
            .await
            .into_iter()
            .map(|view| {
                (
                    crate::model::types::snowflake_name(&view.name).to_lowercase(),
                    view,
                )
            })
            .collect();
        // A temporary table belongs to its session's namespace alone, so it is
        // merged into that namespace's listing and no other.
        let in_session = database.eq_ignore_ascii_case(&session.database)
            && schema.eq_ignore_ascii_case(&session.schema);
        let mut tables = Vec::new();
        if in_session {
            tables.extend(session.temp().table_names(database, schema));
        }
        for name in self.catalog.table_names(database, schema).await {
            if !tables.contains(&name) {
                tables.push(name);
            }
        }
        for name in views.keys() {
            if !tables.contains(name) {
                tables.push(name.clone());
            }
        }
        let mut rows = Vec::new();
        for name in tables {
            let view = views.get(&name);
            // A temporary table shadows a permanent one of the same name.
            let temporary = if in_session && view.is_none() {
                session
                    .temp()
                    .table_provider(database, schema, &name)
                    .await
                    .and_then(|provider| {
                        (provider.as_ref() as &dyn Any)
                            .downcast_ref::<SnowflakeTable>()
                            .map(|table| (table.properties().clone(), table.path().to_path_buf()))
                    })
            } else {
                None
            };
            let (properties, stats) = match temporary {
                Some((properties, path)) => {
                    (Some(properties), self.catalog.stats_by_path(&path).await)
                }
                None if view.is_none() => (
                    self.catalog.table_properties(database, schema, &name).await,
                    self.catalog.table_stats(database, schema, &name).await,
                ),
                None => (None, None),
            };
            let kind = match view {
                Some(_) => "VIEW",
                None if properties.is_some() => properties
                    .as_ref()
                    .map(|properties| properties.label())
                    .unwrap_or("VIEW"),
                None => "VIEW",
            };
            let properties = properties.unwrap_or_default();
            let display = properties.display(&name);
            if !keeps_name(filters.like.as_deref(), &display) {
                continue;
            }
            if !show_scope::keeps_prefix(filters.starts_with.as_deref(), &display) {
                continue;
            }
            rows.push(ShowObjectRow {
                name: display,
                database: database.to_uppercase(),
                schema: schema.to_uppercase(),
                kind: kind.to_string(),
                comment: view
                    .and_then(|view| view.comment.clone())
                    .or(properties.comment.clone())
                    .unwrap_or_default(),
                cluster_by: properties.cluster_by_display(),
                row_count: stats.as_ref().and_then(|stats| stats.row_count),
                bytes: stats.as_ref().and_then(|stats| stats.bytes),
                retention: properties
                    .data_retention_time_in_days
                    .map(|days| days as i64),
                created_micros: stats
                    .as_ref()
                    .and_then(|stats| stats.created_micros)
                    .or_else(|| view.and_then(|view| view.created_on.map(|millis| millis * 1000))),
            });
        }
        Ok(rows)
    }

    /// `SHOW OBJECTS [ LIKE ] [ IN … ] [ STARTS WITH ] [ LIMIT n [ FROM ] ]`
    /// (`sql-reference/sql/show-objects`).
    ///
    /// The same objects `SHOW TABLES` lists, in the documented sixteen columns.
    /// Objects with the same name appear once when no `IN` clause is given
    /// (documented in the page's usage notes).
    pub(crate) async fn show_objects(
        &self,
        session: &Session,
        options: &datafusion::sql::sqlparser::ast::ShowStatementOptions,
    ) -> Result<QueryResult, EmulatorError> {
        let policy = &show_scope::OBJECTS;
        let filters = show_scope::filters(policy, options)?;
        let scope = show_scope::resolve(self, session, options, policy).await?;
        let mut objects: Vec<ShowObjectRow> = Vec::new();
        for database in self.scoped_databases(&scope).await {
            for schema in self.scoped_schemas(&scope, &database).await {
                objects.extend(
                    Box::pin(self.show_objects_in_namespace(session, &database, &schema, &filters))
                        .await?,
                );
            }
        }
        if options.show_in.is_none() {
            // "Objects with the same name are only displayed once if no IN clause
            // is used." The survivor is the first in (database, schema, name)
            // order, so the kept row is deterministic.
            objects.sort_by(|a, b| {
                (&a.database, &a.schema, &a.name).cmp(&(&b.database, &b.schema, &b.name))
            });
            let mut seen = std::collections::HashSet::new();
            objects.retain(|object| seen.insert(object.name.clone()));
        }
        let mut rows: Vec<Vec<String>> = objects
            .into_iter()
            .map(|object| {
                let created_on = object
                    .created_micros
                    .and_then(chrono::DateTime::from_timestamp_micros)
                    .map(|time| show_timestamp(time, &session.timezone))
                    .unwrap_or_default();
                vec![
                    created_on,
                    object.name,
                    object.database,
                    object.schema,
                    object.kind,
                    object.comment,
                    object.cluster_by,
                    object
                        .row_count
                        .map(|count| count.to_string())
                        .unwrap_or_default(),
                    object
                        .bytes
                        .map(|bytes| bytes.to_string())
                        .unwrap_or_default(),
                    "EMULATOR_USER".to_string(),
                    object
                        .retention
                        .map(|days| days.to_string())
                        .unwrap_or_default(),
                    "ROLE".to_string(),
                    "N".to_string(), // is_hybrid
                    "N".to_string(), // is_dynamic
                    "N".to_string(), // is_iceberg
                    "N".to_string(), // is_interactive
                ]
            })
            .collect();
        rows.sort_by(|a, b| (&a[2], &a[3], &a[1]).cmp(&(&b[2], &b[3], &b[1])));
        show_scope::apply_limit(&mut rows, 1, filters.from.as_deref(), filters.limit);
        Ok(string_result(
            StatementKind::Show,
            &[
                "created_on",
                "name",
                "database_name",
                "schema_name",
                "kind",
                "comment",
                "cluster_by",
                "rows",
                "bytes",
                "owner",
                "retention_time",
                "owner_role_type",
                "is_hybrid",
                "is_dynamic",
                "is_iceberg",
                "is_interactive",
            ],
            rows,
        ))
    }

    /// `SHOW VIEWS [ LIKE ] [ IN … ] [ STARTS WITH ] [ LIMIT n [ FROM ] ]`
    /// (`sql-reference/sql/show-views`).
    ///
    /// A view has no Delta table, so its metadata comes from the sidecar; the
    /// `text` column is the stored `SELECT`, which is what a live account reports
    /// for a secure or non-secure view alike.
    pub(crate) async fn show_views(
        &self,
        session: &Session,
        options: &datafusion::sql::sqlparser::ast::ShowStatementOptions,
    ) -> Result<QueryResult, EmulatorError> {
        let policy = &show_scope::VIEWS;
        let filters = show_scope::filters(policy, options)?;
        let scope = show_scope::resolve(self, session, options, policy).await?;
        let mut rows: Vec<Vec<String>> = Vec::new();
        for database in self.scoped_databases(&scope).await {
            for schema in self.scoped_schemas(&scope, &database).await {
                for view in self.catalog.view_definitions(&database, &schema).await {
                    // `created_on` is a TIMESTAMP_LTZ like every other SHOW
                    // timestamp: rendered in the session timezone with its offset.
                    let created_on = view
                        .created_on
                        .and_then(chrono::DateTime::from_timestamp_millis)
                        .map(|time| show_timestamp(time, &session.timezone))
                        .unwrap_or_default();
                    let name = view.name.clone();
                    if !keeps_name(filters.like.as_deref(), &name) {
                        continue;
                    }
                    if !show_scope::keeps_prefix(filters.starts_with.as_deref(), &name) {
                        continue;
                    }
                    rows.push(vec![
                        created_on,
                        name,
                        String::new(), // reserved
                        "VIEW".to_string(),
                        database.to_uppercase(),
                        schema.to_uppercase(),
                        "EMULATOR_USER".to_string(),
                        view.comment.clone().unwrap_or_default(),
                        view.sql.clone(),
                        if view.secure { "Y" } else { "N" }.to_string(),
                        "N".to_string(),    // is_materialized
                        "ROLE".to_string(), // owner_role_type
                        "OFF".to_string(),  // change_tracking
                    ]);
                }
            }
        }
        rows.sort_by(|a, b| (&a[4], &a[5], &a[1]).cmp(&(&b[4], &b[5], &b[1])));
        show_scope::apply_limit(&mut rows, 1, filters.from.as_deref(), filters.limit);
        Ok(string_result(
            StatementKind::Show,
            &[
                "created_on",
                "name",
                "reserved",
                "kind",
                "database_name",
                "schema_name",
                "owner",
                "comment",
                "text",
                "is_secure",
                "is_materialized",
                "owner_role_type",
                "change_tracking",
            ],
            rows,
        ))
    }

    pub(crate) async fn show_databases(
        &self,
        options: &datafusion::sql::sqlparser::ast::ShowStatementOptions,
    ) -> Result<QueryResult, EmulatorError> {
        let policy = &show_scope::DATABASES;
        let filters = show_scope::filters(policy, options)?;
        if options.show_in.is_some() {
            return Err(EmulatorError::Unsupported(
                "SHOW DATABASES IN is not documented".to_string(),
            ));
        }
        let mut rows = self
            .catalog
            .database_names()
            .await
            .into_iter()
            .map(|name| name.to_uppercase())
            .filter(|name| keeps_name(filters.like.as_deref(), name))
            .filter(|name| show_scope::keeps_prefix(filters.starts_with.as_deref(), name))
            .map(|name| vec![name])
            .collect::<Vec<_>>();
        rows.sort_by(|a, b| a[0].cmp(&b[0]));
        show_scope::apply_limit(&mut rows, 0, filters.from.as_deref(), filters.limit);
        Ok(string_result(StatementKind::Show, &["name"], rows))
    }

    pub(crate) async fn show_schemas(
        &self,
        session: &Session,
        options: &datafusion::sql::sqlparser::ast::ShowStatementOptions,
    ) -> Result<QueryResult, EmulatorError> {
        let policy = &show_scope::SCHEMAS;
        let filters = show_scope::filters(policy, options)?;
        let scope = show_scope::resolve(self, session, options, policy).await?;
        let mut rows: Vec<Vec<String>> = Vec::new();
        for database in self.scoped_databases(&scope).await {
            for schema in self.scoped_schemas(&scope, &database).await {
                let name = schema.to_uppercase();
                if !keeps_name(filters.like.as_deref(), &name) {
                    continue;
                }
                if !show_scope::keeps_prefix(filters.starts_with.as_deref(), &name) {
                    continue;
                }
                rows.push(vec![name, database.to_uppercase()]);
            }
        }
        rows.sort_by(|a, b| (&a[1], &a[0]).cmp(&(&b[1], &b[0])));
        show_scope::apply_limit(&mut rows, 0, filters.from.as_deref(), filters.limit);
        Ok(string_result(
            StatementKind::Show,
            &["name", "database_name"],
            rows,
        ))
    }

    pub(crate) async fn show_columns(
        &self,
        session: &Session,
        options: &datafusion::sql::sqlparser::ast::ShowStatementOptions,
    ) -> Result<QueryResult, EmulatorError> {
        use datafusion::sql::sqlparser::ast::ShowStatementInParentType;

        // A single named table or view is fully specified, and live ignores
        // `STARTS WITH`/`LIMIT` there (they filter object names).
        let named_table = matches!(
            options.show_in.as_ref().map(|show_in| &show_in.parent_type),
            Some(
                Some(ShowStatementInParentType::Table)
                    | Some(ShowStatementInParentType::View)
                    | None
            )
        ) && options
            .show_in
            .as_ref()
            .is_some_and(|show_in| show_in.parent_name.is_some());
        let pattern = show_like_filter_impl(options, "COLUMNS", named_table)?;

        // A named view is an object with columns too, but it has no Delta table to
        // read them from: plan it, as DESCRIBE does, instead of answering "does
        // not exist" for an object `SHOW TABLES` lists.
        if let Some(show_in) = &options.show_in
            && matches!(
                show_in.parent_type,
                Some(ShowStatementInParentType::Table)
                    | Some(ShowStatementInParentType::View)
                    | None
            )
            && let Some(name) = &show_in.parent_name
        {
            let (database, schema, table) = resolve_table_name(name, session)?;
            // A table and a view cannot share a name, so the sidecar decides
            // before the table path is tried: `session.table_provider` answers
            // "does not exist" for a view.
            if let Some(definition) = self
                .catalog
                .view_definition(&database, &schema, &table)
                .await
            {
                return Box::pin(self.show_view_columns(
                    session,
                    &database,
                    &schema,
                    &definition,
                    pattern.as_deref(),
                ))
                .await;
            }
        }
        let (databases, schema_filter, table_filter) = match &options.show_in {
            Some(show_in) => match show_in.parent_type {
                Some(ShowStatementInParentType::Table)
                | Some(ShowStatementInParentType::View)
                | None => {
                    let Some(name) = &show_in.parent_name else {
                        return Err(EmulatorError::InvalidIdentifier(
                            "SHOW COLUMNS IN TABLE".to_string(),
                        ));
                    };
                    let (database, schema, table) = resolve_table_name(name, session)?;
                    // An explicitly named table must exist, like DESCRIBE TABLE.
                    let provider = session.table_provider(&database, &schema, &table).await?;
                    if (provider.as_ref() as &dyn Any)
                        .downcast_ref::<SnowflakeTable>()
                        .is_none()
                    {
                        return Err(EmulatorError::ObjectNotFound(format!(
                            "{database}.{schema}.{table}"
                        )));
                    }
                    (vec![database], Some(schema), Some(table))
                }
                Some(ShowStatementInParentType::Schema) => {
                    let (database, schema) = match &show_in.parent_name {
                        Some(name) => resolve_schema_name(name, session)?,
                        None => (session.database.clone(), session.schema.clone()),
                    };
                    // A schema that does not exist is an error, like the named
                    // table above: zero rows would read as "no columns here".
                    self.require_database(&database).await?;
                    self.require_schema(&database, &schema).await?;
                    (vec![database], Some(schema), None)
                }
                Some(ShowStatementInParentType::Database) => {
                    let database = show_in
                        .parent_name
                        .as_ref()
                        .map(ast_helpers::last_ident_key)
                        .unwrap_or_else(|| session.database.clone());
                    self.require_database(&database).await?;
                    (vec![database], None, None)
                }
                Some(ShowStatementInParentType::Account) => {
                    (self.catalog.database_names().await, None, None)
                }
            },
            None => (
                vec![session.database.clone()],
                Some(session.schema.clone()),
                None,
            ),
        };

        // `SHOW COLUMNS` documents only `LIKE` and `IN`
        // (`sql-reference/sql/show-columns`), and `LIKE` filters the **column**
        // name — the table comes from `IN TABLE <name>`.
        //
        // Resolve the visible tables first so the output is deterministic.
        let mut targets: Vec<(String, String, String)> = Vec::new();
        for database in databases {
            let schemas = match &schema_filter {
                Some(schema) => vec![schema.clone()],
                None => self.catalog.schema_names(&database).await,
            };
            for schema in schemas {
                for table in self.catalog.table_names(&database, &schema).await {
                    if let Some(filter) = &table_filter
                        && !table.eq_ignore_ascii_case(filter)
                    {
                        continue;
                    }
                    targets.push((database.clone(), schema.clone(), table));
                }
            }
        }
        targets.sort();

        let mut rows: Vec<ShowColumnRow> = Vec::new();
        for (database, schema, table) in targets {
            let provider = self
                .catalog
                .table_provider(&database, &schema, &table)
                .await?;
            let Some(provider_table) =
                (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
            else {
                continue;
            };
            for column in provider_table.columns() {
                let column_name = snowflake_name(&column.name);
                if !keeps_name(pattern.as_deref(), &column_name) {
                    continue;
                }
                rows.push(ShowColumnRow {
                    table_name: table.to_uppercase(),
                    schema_name: schema.to_uppercase(),
                    column_name: column_name.clone(),
                    data_type: column.snowflake_type.show_data_type(column.nullable),
                    // Snowflake puts `NOT_NULL` (the constraint) or `true` here,
                    // as text, rather than a boolean.
                    nullable: if column.nullable { "true" } else { "NOT_NULL" }.to_string(),
                    default: column.default_sql.clone().unwrap_or_default(),
                    kind: "COLUMN".to_string(),
                    expression: String::new(),
                    comment: column.comment.clone().unwrap_or_default(),
                    database_name: database.to_uppercase(),
                    autoincrement: column.identity_display().unwrap_or_default(),
                    schema_evolution_record: None,
                    write_default: None,
                });
            }
        }

        Ok(show_columns_result(rows))
    }

    /// A view's output columns: `(display name, Snowflake type)`, derived from
    /// its **stored body** and renamed by a declared column list.
    ///
    /// One helper for `SHOW COLUMNS IN VIEW`, `DESCRIBE TABLE <view>` and (through
    /// the sidecar's recorded types) `INFORMATION_SCHEMA.COLUMNS`: the body is
    /// planned, never the view's name, because a view name can need quoting and
    /// the expansion path does not re-quote it.
    pub(crate) async fn view_output_columns(
        &self,
        session: &Session,
        view: &crate::catalog::ViewDefinition,
    ) -> Result<Vec<(String, crate::model::types::SnowflakeType)>, EmulatorError> {
        use datafusion::sql::sqlparser::{dialect::SnowflakeDialect, parser::Parser};

        let mut statements = Parser::parse_sql(&SnowflakeDialect {}, &view.sql)?;
        let mut statement = statements
            .pop()
            .ok_or_else(|| EmulatorError::Sql("the view definition did not parse".to_string()))?;
        let columns = match Box::pin(self.planned_columns(session, &mut statement, None)).await {
            Ok((columns, _)) => columns,
            // A view whose body no longer resolves is *invalid*, and Snowflake
            // says so: the planner's own message names our internals.
            Err(_) => {
                return Err(EmulatorError::Sql(format!(
                    "View '{}' is invalid.",
                    view.name.to_uppercase()
                )));
            }
        };
        Ok(columns
            .into_iter()
            .enumerate()
            .map(|(index, column)| {
                let name = if view.columns_declared {
                    view.column_display
                        .get(index)
                        .filter(|display| !display.is_empty())
                        .cloned()
                        .unwrap_or_else(|| column.name.clone())
                } else {
                    column.name.clone()
                };
                let snowflake_type =
                    crate::model::types::SnowflakeType::from_result_column(&column);
                (name, snowflake_type)
            })
            .collect())
    }

    /// `SHOW COLUMNS IN VIEW <v>`: the view's own output columns.
    ///
    /// The columns are planned from the view's **stored body**, never from a
    /// `SELECT * FROM <name>` the emulator builds: a view name can need quoting
    /// (`"v w"`, a dot, a reserved word), and resolving it through statement text
    /// loses that - the expansion path does not re-quote it either.
    pub(crate) async fn show_view_columns(
        &self,
        session: &Session,
        database: &str,
        schema: &str,
        view: &crate::catalog::ViewDefinition,
        pattern: Option<&str>,
    ) -> Result<QueryResult, EmulatorError> {
        let mut rows = Vec::new();
        for (column_name, snowflake_type) in self.view_output_columns(session, view).await? {
            if !keeps_name(pattern, &column_name) {
                continue;
            }
            rows.push(ShowColumnRow {
                table_name: view.name.to_uppercase(),
                schema_name: schema.to_uppercase(),
                column_name,
                data_type: snowflake_type.sql_type(),
                // A view's output is nullable unless the body says otherwise, and
                // the emulator keeps no per-view nullability.
                nullable: "true".to_string(),
                default: String::new(),
                kind: "COLUMN".to_string(),
                expression: String::new(),
                comment: String::new(),
                database_name: database.to_uppercase(),
                autoincrement: String::new(),
                schema_evolution_record: None,
                write_default: None,
            });
        }
        Ok(show_columns_result(rows))
    }

    /// `DESCRIBE TABLE <view>`: the view's output columns in the DESCRIBE shape.
    ///
    /// `kind` is `COLUMN` and every column is nullable, which is what the
    /// emulator can say about a planned view body.
    pub(crate) async fn describe_view(
        &self,
        session: &Session,
        view: &crate::catalog::ViewDefinition,
    ) -> Result<QueryResult, EmulatorError> {
        let rows = self
            .view_output_columns(session, view)
            .await?
            .into_iter()
            .map(|(name, snowflake_type)| DescribeColumnRow {
                name,
                sql_type: snowflake_type.sql_type(),
                kind: "COLUMN".to_string(),
                nullable: "Y".to_string(),
                default: None,
                primary_key: "N".to_string(),
                unique: "N".to_string(),
                check: None,
                expression: None,
                comment: None,
                policy_name: None,
                privacy_domain: None,
                write_default: None,
            })
            .collect::<Vec<_>>();
        Ok(describe_result(rows))
    }

    pub(crate) async fn describe_table(
        &self,
        session: &Session,
        table_name: &ObjectName,
    ) -> Result<QueryResult, EmulatorError> {
        let (database, schema, table) = resolve_table_name(table_name, session)?;
        // A view has no declared columns: its shape is what its body produces, so
        // it is planned the way `SHOW COLUMNS IN VIEW` plans it. The sidecar is
        // checked first because the table lookup answers "does not exist" for a
        // view, and a table and a view cannot share a name.
        if let Some(definition) = self
            .catalog
            .view_definition(&database, &schema, &table)
            .await
        {
            return Box::pin(self.describe_view(session, &definition)).await;
        }
        let provider = self
            .table_provider(session, &database, &schema, &table)
            .await?;
        let declared = (provider.as_ref() as &dyn Any)
            .downcast_ref::<SnowflakeTable>()
            .map(|table| table.columns())
            .ok_or_else(|| {
                EmulatorError::Unsupported("DESCRIBE on a non-Delta table".to_string())
            })?;
        let rows = declared
            .iter()
            .map(|column| DescribeColumnRow {
                name: column.display_name(),
                sql_type: column.snowflake_type.sql_type(),
                kind: "COLUMN".to_string(),
                nullable: if column.nullable { "Y" } else { "N" }.to_string(),
                default: column.default_display(),
                primary_key: if column.primary_key { "Y" } else { "N" }.to_string(),
                unique: if column.unique { "Y" } else { "N" }.to_string(),
                check: column.check_sql.clone(),
                expression: None,
                comment: column.comment.clone(),
                policy_name: None,
                privacy_domain: None,
                write_default: None,
            })
            .collect::<Vec<_>>();
        Ok(describe_result(rows))
    }
}
