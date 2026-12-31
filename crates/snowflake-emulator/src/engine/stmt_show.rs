//! Statement handlers for the  and  families: SHOW TABLES/VIEWS/DATABASES/SCHEMAS/COLUMNS and DESCRIBE TABLE/VIEW.

use super::*;
use datafusion::catalog::CatalogProvider;

impl Engine {
    /// `SHOW [TERSE] TABLES [ LIKE ] [ IN … ] [ STARTS WITH ] [ LIMIT n [ FROM ] ]`
    /// (`sql-reference/sql/show-tables`).
    ///
    /// Tables only — the page says `kind` is `TABLE` (permanent), `TEMPORARY` or
    /// `TRANSIENT`. Views are `SHOW VIEWS` and, with tables, `SHOW OBJECTS`.
    ///
    /// Rows are ordered lexicographically by database, schema and name: the
    /// documented order, and what makes `LIMIT … FROM '<cursor>'` a stable page,
    /// since the cursor compares against the object name.
    pub(crate) async fn show_tables(
        &self,
        session: &Session,
        options: &datafusion::sql::sqlparser::ast::ShowStatementOptions,
        terse: bool,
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
                    Box::pin(self.show_objects_in_namespace(
                        session,
                        &database,
                        &schema,
                        &filters,
                        Listing::Tables,
                    ))
                    .await?,
                );
            }
        }
        // Sorted on the object rather than on the row, because `TERSE` and the
        // full shape put the same three fields at different indices.
        objects.sort_by(|a, b| {
            (&a.database, &a.schema, &a.name).cmp(&(&b.database, &b.schema, &b.name))
        });
        let mut rows: Vec<Vec<Option<String>>> = objects
            .into_iter()
            .map(|object| show_table_row(&object, session, terse))
            .collect();
        show_scope::apply_limit(&mut rows, 1, filters.from.as_deref(), filters.limit);
        let names: Vec<&str> = if terse {
            show_scope::TERSE_NAMESPACE.to_vec()
        } else {
            vec![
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
                "automatic_clustering",
                "change_tracking",
                "search_optimization",
                "search_optimization_progress",
                "search_optimization_bytes",
                "is_external",
                "enable_schema_evolution",
                "owner_role_type",
                "is_event",
                "is_hybrid",
                "is_iceberg",
                "is_dynamic",
                "is_immutable",
                "is_interactive",
                "row_timestamp",
                "error_logging",
            ]
        };
        Ok(nullable_string_result(StatementKind::Show, &names, rows))
    }

    /// The objects of one (database, schema) the listing asks for: tables, a
    /// session's temporary tables, and — for `SHOW OBJECTS` — views.
    ///
    /// `SHOW OBJECTS` lists tables and views (`sql-reference/sql/show-objects`),
    /// `SHOW TABLES` lists tables only, and the two differ otherwise only in the
    /// columns they project, so the walk and the metadata reads happen once.
    pub(crate) async fn show_objects_in_namespace(
        &self,
        session: &Session,
        database: &str,
        schema: &str,
        filters: &show_scope::Filters,
        listing: Listing,
    ) -> Result<Vec<ShowObjectRow>, EmulatorError> {
        // A view's sidecar carries its creation time and comment; a table's comes
        // from the stats sidecar, so the two are collected separately.
        let views: std::collections::HashMap<String, crate::catalog::ViewDefinition> =
            match listing {
                Listing::Tables => std::collections::HashMap::new(),
                Listing::TablesAndViews => self
                    .catalog
                    .view_definitions(database, schema)
                    .await
                    .into_iter()
                    .map(|view| {
                        // The *storage* key, not a folded display name: two views
                        // whose names differ only by case are two objects, and
                        // folding their names here would drop one of them from the
                        // listing.
                        (
                            self.catalog
                                .resolve_storage_key(database, schema, &view.name),
                            view,
                        )
                    })
                    .collect(),
            };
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
            // `VIEW` is the only kind a view reports: `SHOW TABLES` has no view
            // rows, and `SHOW VIEWS` projects its own shape.
            let kind = match view {
                Some(_) => "VIEW",
                None => properties
                    .as_ref()
                    .map(|properties| properties.label())
                    .unwrap_or("TABLE"),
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

    /// `SHOW [TERSE] OBJECTS [ LIKE ] [ IN … ] [ STARTS WITH ] [ LIMIT n [ FROM ] ]`
    /// (`sql-reference/sql/show-objects`).
    ///
    /// Tables and views, in the documented sixteen columns. Objects with the
    /// same name appear once when no `IN` clause is given (documented in the
    /// page's usage notes).
    pub(crate) async fn show_objects(
        &self,
        session: &Session,
        options: &datafusion::sql::sqlparser::ast::ShowStatementOptions,
        terse: bool,
    ) -> Result<QueryResult, EmulatorError> {
        let policy = &show_scope::OBJECTS;
        let filters = show_scope::filters(policy, options)?;
        let scope = show_scope::resolve(self, session, options, policy).await?;
        let mut objects: Vec<ShowObjectRow> = Vec::new();
        for database in self.scoped_databases(&scope).await {
            for schema in self.scoped_schemas(&scope, &database).await {
                objects.extend(
                    Box::pin(self.show_objects_in_namespace(
                        session,
                        &database,
                        &schema,
                        &filters,
                        Listing::TablesAndViews,
                    ))
                    .await?,
                );
            }
        }
        // "Objects with the same name are only displayed once if no IN clause is
        // used." The survivor is the first in (database, schema, name) order, so
        // the kept row is deterministic. Sorting before the projection keeps the
        // order independent of where each shape puts those three fields.
        objects.sort_by(|a, b| {
            (&a.database, &a.schema, &a.name).cmp(&(&b.database, &b.schema, &b.name))
        });
        if options.show_in.is_none() {
            let mut seen = std::collections::HashSet::new();
            objects.retain(|object| seen.insert(object.name.clone()));
        }
        let mut rows: Vec<Vec<Option<String>>> = objects
            .into_iter()
            .map(|object| {
                let created_on = object
                    .created_micros
                    .and_then(chrono::DateTime::from_timestamp_micros)
                    .map(|time| show_timestamp(time, &session.timezone));
                let retention = Some(retention_days(&object).to_string());
                if terse {
                    return vec![
                        created_on,
                        Some(object.name),
                        Some(object.kind),
                        Some(object.database),
                        Some(object.schema),
                    ];
                }
                vec![
                    created_on,
                    Some(object.name),
                    Some(object.database),
                    Some(object.schema),
                    Some(object.kind),
                    Some(object.comment),
                    Some(object.cluster_by),
                    object.row_count.map(|count| count.to_string()),
                    object.bytes.map(|bytes| bytes.to_string()),
                    Some("EMULATOR_USER".to_string()),
                    retention,
                    Some("ROLE".to_string()), // owner_role_type
                    Some("N".to_string()),    // is_hybrid
                    Some("N".to_string()),    // is_dynamic
                    Some("N".to_string()),    // is_iceberg
                    Some("N".to_string()),    // is_interactive
                ]
            })
            .collect();
        show_scope::apply_limit(&mut rows, 1, filters.from.as_deref(), filters.limit);
        let names: Vec<&str> = if terse {
            show_scope::TERSE_NAMESPACE.to_vec()
        } else {
            vec![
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
            ]
        };
        Ok(nullable_string_result(StatementKind::Show, &names, rows))
    }

    /// `SHOW [TERSE] VIEWS [ LIKE ] [ IN … ] [ STARTS WITH ] [ LIMIT n [ FROM ] ]`
    /// (`sql-reference/sql/show-views`).
    ///
    /// A view has no Delta table, so its metadata comes from the sidecar; the
    /// `text` column is the `CREATE VIEW` statement as issued, which is what a live
    /// account reports for a secure or non-secure view alike. The shape has no
    /// `kind` column — `reserved` sits where the other listings put it, and a live
    /// account leaves it empty — and `is_secure`/`is_materialized` are the strings
    /// `true`/`false`, not `Y`/`N`.
    pub(crate) async fn show_views(
        &self,
        session: &Session,
        options: &datafusion::sql::sqlparser::ast::ShowStatementOptions,
        terse: bool,
    ) -> Result<QueryResult, EmulatorError> {
        let policy = &show_scope::VIEWS;
        let filters = show_scope::filters(policy, options)?;
        let scope = show_scope::resolve(self, session, options, policy).await?;
        let mut views: Vec<(String, String, crate::catalog::ViewDefinition)> = Vec::new();
        for database in self.scoped_databases(&scope).await {
            for schema in self.scoped_schemas(&scope, &database).await {
                for view in self.catalog.view_definitions(&database, &schema).await {
                    let name = view.name.clone();
                    if !keeps_name(filters.like.as_deref(), &name) {
                        continue;
                    }
                    if !show_scope::keeps_prefix(filters.starts_with.as_deref(), &name) {
                        continue;
                    }
                    views.push((database.to_uppercase(), schema.to_uppercase(), view));
                }
            }
        }
        // Sorted on the object, because `TERSE` and the full shape put the three
        // ordering fields at different indices.
        views.sort_by(|a, b| (&a.0, &a.1, &a.2.name).cmp(&(&b.0, &b.1, &b.2.name)));
        let mut rows: Vec<Vec<Option<String>>> = views
            .into_iter()
            .map(|(database, schema, view)| {
                // `created_on` is a TIMESTAMP_LTZ like every other SHOW timestamp:
                // rendered in the session timezone with its offset.
                let created_on = view
                    .created_on
                    .and_then(chrono::DateTime::from_timestamp_millis)
                    .map(|time| show_timestamp(time, &session.timezone));
                if terse {
                    return vec![
                        created_on,
                        Some(view.name),
                        Some("VIEW".to_string()),
                        Some(database),
                        Some(schema),
                    ];
                }
                vec![
                    created_on,
                    Some(view.name.clone()),
                    Some(String::new()), // reserved
                    Some(database),
                    Some(schema),
                    Some("EMULATOR_USER".to_string()),
                    view.comment.clone(),
                    Some(view.definition_text()),
                    Some(if view.secure { "true" } else { "false" }.to_string()),
                    Some("false".to_string()), // is_materialized
                    Some("ROLE".to_string()),  // owner_role_type
                    Some("OFF".to_string()),   // change_tracking
                ]
            })
            .collect();
        show_scope::apply_limit(&mut rows, 1, filters.from.as_deref(), filters.limit);
        let names: Vec<&str> = if terse {
            show_scope::TERSE_NAMESPACE.to_vec()
        } else {
            vec![
                "created_on",
                "name",
                "reserved",
                "database_name",
                "schema_name",
                "owner",
                "comment",
                "text",
                "is_secure",
                "is_materialized",
                "owner_role_type",
                "change_tracking",
            ]
        };
        Ok(nullable_string_result(StatementKind::Show, &names, rows))
    }

    /// `SHOW [TERSE] DATABASES [ HISTORY ] [ LIKE ] [ IN ACCOUNT ] [ STARTS WITH ]
    /// [ LIMIT n [ FROM ] ]` (`sql-reference/sql/show-databases`).
    ///
    /// The columns, their order and their NULLs are a live account's. Every
    /// database the emulator holds is `STANDARD`: a live account reports
    /// `APPLICATION`, `IMPORTED DATABASE` and `PERSONAL DATABASE` for kinds the
    /// emulator does not model, and a transient database is not one of them.
    ///
    /// The rows are the whole account, so `IN ACCOUNT` — which a live account
    /// accepts although the page's syntax block omits `IN` — is the only scope;
    /// `WITH PRIVILEGES` is removed from the text by
    /// [`strip_show_with_privileges`] because there is no grant to filter by.
    pub(crate) async fn show_databases(
        &self,
        session: &Session,
        options: &datafusion::sql::sqlparser::ast::ShowStatementOptions,
        terse: bool,
        history: bool,
    ) -> Result<QueryResult, EmulatorError> {
        let policy = &show_scope::DATABASES;
        let filters = show_scope::filters(policy, options)?;
        let scope = show_scope::resolve(self, session, options, policy).await?;
        let mut rows: Vec<Vec<Option<String>>> = Vec::new();
        for database in self.scoped_databases(&scope).await {
            // The name the database was created under, like `SHOW SCHEMAS`: an
            // unquoted identifier is stored upper-cased and a quoted one as
            // written, and the folded key cannot tell the two apart.
            let name = self.catalog.database_display(&database).await;
            if !keeps_name(filters.like.as_deref(), &name) {
                continue;
            }
            if !show_scope::keeps_prefix(filters.starts_with.as_deref(), &name) {
                continue;
            }
            // `created_on` is a TIMESTAMP_LTZ like every other SHOW timestamp.
            let created_on = self
                .catalog
                .database_created_millis(&database)
                .await
                .and_then(chrono::DateTime::from_timestamp_millis)
                .map(|time| show_timestamp(time, &session.timezone));
            let name = Some(name);
            let kind = Some("STANDARD".to_string());
            if terse {
                rows.push(vec![
                    created_on, name, kind, None, // database_name
                    None, // schema_name
                ]);
                continue;
            }
            // A live account reports `is_default = 'N'` on every row and
            // `is_current = 'Y'` for the session's database.
            let is_current = if database.eq_ignore_ascii_case(&session.database) {
                "Y"
            } else {
                "N"
            };
            let mut row = vec![
                created_on,
                name,
                Some("N".to_string()), // is_default
                Some(is_current.to_string()),
                Some(String::new()), // origin: no database here came from a share
                Some("EMULATOR_USER".to_string()), // owner
                Some(String::new()), // comment
                Some(String::new()), // options
                Some("1".to_string()), // retention_time
            ];
            if history {
                row.push(None); // dropped_on
            }
            row.extend([
                kind,
                Some("ROLE".to_string()), // owner_role_type
                None,                     // object_visibility
                None,                     // data_quality_monitoring_settings
                None,                     // resharing_settings
            ]);
            rows.push(row);
        }
        rows.sort_by(|a, b| a[1].cmp(&b[1]));
        show_scope::apply_limit(&mut rows, 1, filters.from.as_deref(), filters.limit);
        let names: Vec<&str> = if terse {
            show_scope::TERSE_NAMESPACE.to_vec()
        } else {
            let mut names = vec![
                "created_on",
                "name",
                "is_default",
                "is_current",
                "origin",
                "owner",
                "comment",
                "options",
                "retention_time",
            ];
            if history {
                names.push("dropped_on");
            }
            names.extend([
                "kind",
                "owner_role_type",
                "object_visibility",
                "data_quality_monitoring_settings",
                "resharing_settings",
            ]);
            names
        };
        Ok(nullable_string_result(StatementKind::Show, &names, rows))
    }

    /// `SHOW [TERSE] SCHEMAS [ HISTORY ] [ LIKE ] [ IN … ] [ STARTS WITH ]
    /// [ LIMIT n [ FROM ] ]` (`sql-reference/sql/show-schemas`).
    ///
    /// The column set, its order and its NULLs are a live account's. `is_current`
    /// marks the session's schema whichever scope listed it, and the facets the
    /// emulator does not model — `classification_profile*`, `object_visibility`,
    /// and `kind`/`schema_name` in `TERSE`, which are documented as always NULL —
    /// are reported as NULL rather than invented. `dropped_on` joins the shape
    /// under `HISTORY`; no dropped schema is retained, so it is NULL on every row.
    pub(crate) async fn show_schemas(
        &self,
        session: &Session,
        options: &datafusion::sql::sqlparser::ast::ShowStatementOptions,
        terse: bool,
        history: bool,
    ) -> Result<QueryResult, EmulatorError> {
        let policy = &show_scope::SCHEMAS;
        let filters = show_scope::filters(policy, options)?;
        let scope = show_scope::resolve(self, session, options, policy).await?;
        let mut rows: Vec<Vec<Option<String>>> = Vec::new();
        for database in self.scoped_databases(&scope).await {
            let database_name = self.catalog.database_display(&database).await;
            for schema in self.scoped_schemas(&scope, &database).await {
                // The names the namespaces were created under: an unquoted
                // identifier is stored upper-cased and a quoted one as written.
                let name = self.catalog.schema_display(&database, &schema).await;
                if !keeps_name(filters.like.as_deref(), &name) {
                    continue;
                }
                if !show_scope::keeps_prefix(filters.starts_with.as_deref(), &name) {
                    continue;
                }
                // `created_on` is a TIMESTAMP_LTZ like every other SHOW timestamp.
                let created_on = self
                    .catalog
                    .schema_created_millis(&database, &schema)
                    .await
                    .and_then(chrono::DateTime::from_timestamp_millis)
                    .map(|time| show_timestamp(time, &session.timezone));
                let name = Some(name);
                if terse {
                    rows.push(vec![
                        created_on,
                        name,
                        None, // kind
                        Some(database_name.clone()),
                        None, // schema_name
                    ]);
                    continue;
                }
                // A live account reports `is_default = 'N'` for every schema, and
                // `is_current = 'Y'` for the session's own.
                let is_current = database.eq_ignore_ascii_case(&session.database)
                    && schema.eq_ignore_ascii_case(&session.schema);
                let mut row = vec![
                    created_on,
                    name,
                    Some("N".to_string()), // is_default
                    Some(if is_current { "Y" } else { "N" }.to_string()),
                    Some(database_name.clone()),
                    // A schema is owned by the user who created it, not by a role.
                    Some("EMULATOR_USER".to_string()),
                    Some(
                        if schema.eq_ignore_ascii_case("information_schema") {
                            "Views describing the contents of schemas in this database"
                        } else {
                            ""
                        }
                        .to_string(),
                    ),
                    Some(String::new()),   // options
                    Some("1".to_string()), // retention_time
                ];
                if history {
                    row.push(None); // dropped_on
                }
                row.extend([
                    Some("ROLE".to_string()),  // owner_role_type
                    None,                      // classification_profile_database
                    None,                      // classification_profile_schema
                    None,                      // classification_profile
                    None,                      // object_visibility
                    Some("false".to_string()), // is_nested
                ]);
                rows.push(row);
            }
        }
        // Documented order: lexicographic by database, then by schema name.
        rows.sort_by(|a, b| (&a[4], &a[1]).cmp(&(&b[4], &b[1])));
        show_scope::apply_limit(&mut rows, 1, filters.from.as_deref(), filters.limit);
        let names: Vec<&str> = if terse {
            show_scope::TERSE_NAMESPACE.to_vec()
        } else {
            let mut names = vec![
                "created_on",
                "name",
                "is_default",
                "is_current",
                "database_name",
                "owner",
                "comment",
                "options",
                "retention_time",
            ];
            if history {
                names.push("dropped_on");
            }
            names.extend([
                "owner_role_type",
                "classification_profile_database",
                "classification_profile_schema",
                "classification_profile",
                "object_visibility",
                "is_nested",
            ]);
            names
        };
        Ok(nullable_string_result(StatementKind::Show, &names, rows))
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
        // not exist" for an object `SHOW VIEWS` lists.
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
                    // `SHOW COLUMNS` is the one listing that names the namespace
                    // kind it could not resolve (`002003`), where the others
                    // answer the payload-free `002043`.
                    self.require_describable_database(&database).await?;
                    self.require_describable_schema(&database, &schema).await?;
                    (vec![database], Some(schema), None)
                }
                Some(ShowStatementInParentType::Database) => {
                    let database = show_in
                        .parent_name
                        .as_ref()
                        .map(ast_helpers::last_ident_key)
                        .unwrap_or_else(|| session.database.clone());
                    self.require_describable_database(&database).await?;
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
        for database in &databases {
            let schemas = match &schema_filter {
                Some(schema) => vec![schema.clone()],
                None => self.catalog.schema_names(database).await,
            };
            for schema in schemas {
                for table in self.catalog.table_names(database, &schema).await {
                    if let Some(filter) = &table_filter
                        && !table.eq_ignore_ascii_case(filter)
                    {
                        continue;
                    }
                    targets.push((database.clone(), schema.clone(), table));
                }
            }
        }
        // Session temp tables are not in the shared catalog's enumeration.
        // Merge them in, including schemas that exist only in the temp store.
        for database in &databases {
            let temp_schemas: Vec<String> = match &schema_filter {
                Some(schema) => vec![schema.clone()],
                None => session
                    .temp()
                    .database(database)
                    .map(|catalog| catalog.schema_names())
                    .unwrap_or_default(),
            };
            for schema in temp_schemas {
                for table in session.temp().table_names(database, &schema) {
                    if let Some(filter) = &table_filter
                        && !table.eq_ignore_ascii_case(filter)
                    {
                        continue;
                    }
                    let key = (database.clone(), schema.clone(), table);
                    if !targets.contains(&key) {
                        targets.push(key);
                    }
                }
            }
        }
        targets.sort();

        let mut rows: Vec<ShowColumnRow> = Vec::new();
        for (database, schema, table) in targets {
            let provider = session
                .table_provider(&database, &schema, &table)
                .await?;
            let Some(provider_table) =
                (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
            else {
                continue;
            };
            for column in provider_table.columns() {
                // "the values in the `column_name` column reflect the column name
                // that is stored" (`sql-reference/sql/show-columns`, Usage notes),
                // so a `"MiXeD"` column reports `MiXeD` and an unquoted one reports
                // its upper-cased form. The page says nothing about the other name
                // columns, which keep their existing fold.
                let column_name = column.display_name();
                if !keeps_name(pattern.as_deref(), &column_name) {
                    continue;
                }
                rows.push(ShowColumnRow {
                    // The object's stored name, like `column_name` above: an
                    // unquoted name is stored upper-cased and a quoted one as
                    // written, so `SHOW COLUMNS` reports the table the same way
                    // `SHOW TABLES` and `INFORMATION_SCHEMA` do.
                    table_name: provider_table.properties().display(&table),
                    schema_name: self.catalog.schema_display(&database, &schema).await,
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
                // The view's stored name, for the same reason.
                table_name: view.name.clone(),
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

/// One row of `DESCRIBE TABLE`, in Snowflake's 13-column shape.
struct DescribeColumnRow {
    name: String,
    sql_type: String,
    kind: String,
    nullable: String,
    default: Option<String>,
    primary_key: String,
    unique: String,
    check: Option<String>,
    expression: Option<String>,
    comment: Option<String>,
    policy_name: Option<String>,
    privacy_domain: Option<String>,
    write_default: Option<String>,
}

fn describe_result(rows: Vec<DescribeColumnRow>) -> QueryResult {
    let required = |values: Vec<String>| -> ArrayRef { Arc::new(StringArray::from(values)) };
    let optional =
        |values: Vec<Option<String>>| -> ArrayRef { Arc::new(StringArray::from(values)) };
    let arrays: Vec<ArrayRef> = vec![
        required(rows.iter().map(|row| row.name.clone()).collect()),
        required(rows.iter().map(|row| row.sql_type.clone()).collect()),
        required(rows.iter().map(|row| row.kind.clone()).collect()),
        required(rows.iter().map(|row| row.nullable.clone()).collect()),
        optional(rows.iter().map(|row| row.default.clone()).collect()),
        required(rows.iter().map(|row| row.primary_key.clone()).collect()),
        required(rows.iter().map(|row| row.unique.clone()).collect()),
        optional(rows.iter().map(|row| row.check.clone()).collect()),
        optional(rows.iter().map(|row| row.expression.clone()).collect()),
        optional(rows.iter().map(|row| row.comment.clone()).collect()),
        optional(rows.iter().map(|row| row.policy_name.clone()).collect()),
        optional(rows.iter().map(|row| row.privacy_domain.clone()).collect()),
        optional(rows.iter().map(|row| row.write_default.clone()).collect()),
    ];
    let names = [
        "name",
        "type",
        "kind",
        "null?",
        "default",
        "primary key",
        "unique key",
        "check",
        "expression",
        "comment",
        "policy name",
        "privacy domain",
        "write default",
    ];
    let fields = names
        .iter()
        .zip(arrays.iter())
        .map(|(name, array)| Field::new(*name, array.data_type().clone(), true))
        .collect::<Vec<_>>();
    let columns = names
        .iter()
        .zip(arrays.iter())
        .map(|(name, array)| ResultColumn::from_arrow_verbatim(name, array.data_type(), true))
        .collect();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
        .expect("describe batch is valid");
    QueryResult::new(
        Uuid::new_v4().to_string(),
        StatementKind::Describe,
        columns,
        vec![batch],
    )
}

struct ShowColumnRow {
    table_name: String,
    schema_name: String,
    column_name: String,
    data_type: String,
    /// `NOT_NULL` for a `NOT NULL` column, `true` otherwise — as text.
    nullable: String,
    default: String,
    kind: String,
    expression: String,
    comment: String,
    database_name: String,
    autoincrement: String,
    schema_evolution_record: Option<String>,
    write_default: Option<String>,
}

fn show_columns_result(rows: Vec<ShowColumnRow>) -> QueryResult {
    let text = |values: Vec<String>| -> ArrayRef { Arc::new(StringArray::from(values)) };
    let arrays: Vec<ArrayRef> = vec![
        text(rows.iter().map(|row| row.table_name.clone()).collect()),
        text(rows.iter().map(|row| row.schema_name.clone()).collect()),
        text(rows.iter().map(|row| row.column_name.clone()).collect()),
        text(rows.iter().map(|row| row.data_type.clone()).collect()),
        text(rows.iter().map(|row| row.nullable.clone()).collect()),
        text(rows.iter().map(|row| row.default.clone()).collect()),
        text(rows.iter().map(|row| row.kind.clone()).collect()),
        text(rows.iter().map(|row| row.expression.clone()).collect()),
        text(rows.iter().map(|row| row.comment.clone()).collect()),
        text(rows.iter().map(|row| row.database_name.clone()).collect()),
        text(rows.iter().map(|row| row.autoincrement.clone()).collect()),
        Arc::new(StringArray::from(
            rows.iter()
                .map(|row| row.schema_evolution_record.clone())
                .collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            rows.iter()
                .map(|row| row.write_default.clone())
                .collect::<Vec<_>>(),
        )),
    ];
    let names = [
        "table_name",
        "schema_name",
        "column_name",
        "data_type",
        "null?",
        "default",
        "kind",
        "expression",
        "comment",
        "database_name",
        "autoincrement",
        "schema_evolution_record",
        "write_default",
    ];
    let fields = names
        .iter()
        .zip(arrays.iter())
        .map(|(name, array)| Field::new(*name, array.data_type().clone(), true))
        .collect::<Vec<_>>();
    let columns = names
        .iter()
        .zip(arrays.iter())
        .map(|(name, array)| ResultColumn::from_arrow_verbatim(name, array.data_type(), true))
        .collect();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
        .expect("show columns batch is valid");
    QueryResult::new(
        Uuid::new_v4().to_string(),
        StatementKind::Show,
        columns,
        vec![batch],
    )
}

/// The `LIKE` pattern of `SHOW COLUMNS`, tolerating the clauses live Snowflake
/// ignores there.
///
/// A filter that is silently dropped returns *everything*, which is the one
/// outcome a pattern must never produce, so an unsupported spelling (`WHERE`, a
/// suffix-position filter this dialect parses) is an error rather than a no-op.
/// The scope and pagination clauses of the other `SHOW` statements live in
/// [`show_scope`].
///
/// `SHOW COLUMNS IN TABLE <t> STARTS WITH 'x'` and `… LIMIT n` return every
/// column of the named table on a live account — the clauses filter *object*
/// names, and the object is already named exactly. Accepting them can therefore
/// only produce the right rows, which is why this is a tolerance rather than a
/// silent drop: with a named table there is no wider set to fall back to.
fn show_like_filter_impl(
    options: &datafusion::sql::sqlparser::ast::ShowStatementOptions,
    what: &str,
    ignore_unimplemented: bool,
) -> Result<Option<String>, EmulatorError> {
    use datafusion::sql::sqlparser::ast::{ShowStatementFilter, ShowStatementFilterPosition};
    if (options.starts_with.is_some() || options.limit.is_some()) && !ignore_unimplemented {
        return Err(EmulatorError::Unsupported(format!(
            "SHOW {what} STARTS WITH/LIMIT is not implemented"
        )));
    }
    match &options.filter_position {
        None => Ok(None),
        Some(
            ShowStatementFilterPosition::Infix(filter)
            | ShowStatementFilterPosition::Suffix(filter),
        ) => match filter {
            ShowStatementFilter::Like(pattern) => Ok(Some(pattern.clone())),
            other => Err(EmulatorError::Unsupported(format!(
                "SHOW {what} {other} is not implemented"
            ))),
        },
    }
}

/// Whether a `SHOW … LIKE '<pattern>'` filter keeps a name.
///
/// "The filter uses case-insensitive pattern matching, with support for SQL
/// wildcard characters (`%` and `_`)" (`sql-reference/sql/show-tables`).
pub(crate) fn keeps_name(pattern: Option<&str>, name: &str) -> bool {
    pattern.is_none_or(|pattern| str_semantics::like_match(name, pattern, None, true))
}

/// Marker ident that carries a `SHOW STAGES … LIKE` pattern.
///
/// `<https://docs.snowflake.com/en/sql-reference/sql/show-stages>` documents
/// `LIKE`, but this dialect has no `SHOW STAGES` node — it parses as
/// `SHOW VARIABLE STAGES`, and `parse_identifiers` keeps only the word `STAGES`
/// (the pattern is dropped), so the statement is read from the text and the
/// pattern travels in an internal ident. That is the same convention
/// `ddl_rewrite` uses for `OR ALTER` and the `SET`/`UNSET` property clauses.
pub(crate) const SHOW_LIKE_MARKER: &str = "__sf_show_like__";

/// `SHOW [TERSE] STAGES [ LIKE '<pattern>' ]` → the pattern, or `None` when the
/// text is not a `SHOW STAGES`.
pub(crate) fn parse_show_stages(sql: &str) -> Result<Option<Option<String>>, EmulatorError> {
    let text = variables::strip_comments(sql);
    let text = text.trim().trim_end_matches(';').trim();
    let Some(rest) = variables::strip_keyword(text, "SHOW") else {
        return Ok(None);
    };
    let rest = variables::strip_keyword(rest, "TERSE").unwrap_or(rest);
    let Some(rest) = variables::strip_keyword(rest, "STAGES") else {
        return Ok(None);
    };
    if rest.is_empty() {
        return Ok(Some(None));
    }
    let Some(pattern) = variables::strip_keyword(rest, "LIKE") else {
        // `SHOW STAGES IN SCHEMA …` and friends keep their documented behaviour
        // (the session schema's stages); only `LIKE` is handled here.
        return Ok(None);
    };
    let pattern = pattern.trim();
    let inner = pattern
        .strip_prefix('\'')
        .and_then(|pattern| pattern.strip_suffix('\''))
        .ok_or_else(|| {
            EmulatorError::Sql("SHOW STAGES LIKE expects a pattern in single quotes".to_string())
        })?;
    Ok(Some(Some(inner.replace("''", "'"))))
}

/// `SHOW WAREHOUSES [ LIKE '<pattern>' ]` -> the `LIKE` pattern.
///
/// `sqlparser` has no `SHOW WAREHOUSES` node (the statement would reach DataFusion
/// as an unsupported `SHOW VARIABLE`), so it is recognised from the text and
/// answered from the emulator's static warehouse model, like `SHOW STAGES`.
pub(crate) fn parse_show_warehouses(sql: &str) -> Result<Option<Option<String>>, EmulatorError> {
    let text = variables::strip_comments(sql);
    let text = text.trim().trim_end_matches(';').trim();
    let Some(rest) = variables::strip_keyword(text, "SHOW") else {
        return Ok(None);
    };
    let Some(rest) = variables::strip_keyword(rest, "WAREHOUSES") else {
        return Ok(None);
    };
    if rest.is_empty() {
        return Ok(Some(None));
    }
    let Some(pattern) = variables::strip_keyword(rest, "LIKE") else {
        return Ok(None);
    };
    let pattern = pattern.trim();
    let inner = pattern
        .strip_prefix('\'')
        .and_then(|pattern| pattern.strip_suffix('\''))
        .ok_or_else(|| {
            EmulatorError::Sql(
                "SHOW WAREHOUSES LIKE expects a pattern in single quotes".to_string(),
            )
        })?;
    Ok(Some(Some(inner.replace("''", "'"))))
}

/// `SHOW [TERSE] DATABASES … WITH PRIVILEGES <privilege> [ , … ]` → the statement
/// text with that clause removed.
///
/// `sqlparser` has no node for the clause and stops at `WITH`, so the statement is
/// read from the text. The clause is the last one `sql-reference/sql/show-databases`
/// allows, and it only narrows the rows — the emulator has no grant model, so
/// every database is visible to the session and removing the clause cannot change
/// which rows it would list. Two consequences are named here rather than hidden:
/// the listed privileges are not resolved against a catalog (so `WITH PRIVILEGES
/// NOSUCH`, a live syntax error, is accepted), and a privilege the role does not
/// hold would narrow the rows on a live account where this answers all of them.
///
/// `HISTORY` is the one combination a live account refuses as an unsupported
/// feature, so it is refused here too.
pub(crate) fn strip_show_with_privileges(sql: &str) -> Result<Option<String>, EmulatorError> {
    let mut scan = text_scan::Cursor::new(sql);
    scan.skip_trivia();
    match scan.keyword() {
        Some((_, word)) if word == "SHOW" => {}
        _ => return Ok(None),
    }
    scan.skip_trivia();
    // Peek: `DATABASES` is the next word when there is no `TERSE`, and consuming
    // it here is what a `keyword()` check would do.
    let after_show = scan.at;
    if scan.keyword().is_some_and(|(_, word)| word == "TERSE") {
        scan.skip_trivia();
    } else {
        scan.at = after_show;
    }
    match scan.keyword() {
        Some((_, word)) if word == "DATABASES" => {}
        _ => return Ok(None),
    }
    // Walk to the `WITH` that starts the clause. A `LIKE` pattern and a quoted
    // name are stepped over whole, so their contents cannot look like it.
    let mut history = false;
    let clause = loop {
        scan.skip_trivia();
        if scan.at_end() {
            return Ok(None);
        }
        if scan.skip_quoted() {
            continue;
        }
        let Some(first) = scan.rest().chars().next() else {
            return Ok(None);
        };
        if !(first.is_ascii_alphabetic() || first == '_') {
            scan.at += first.len_utf8();
            continue;
        }
        let (start, word) = scan.keyword().expect("a leading word character");
        if word == "WITH" {
            break start;
        }
        history |= word == "HISTORY";
    };
    scan.skip_trivia();
    match scan.keyword() {
        Some((_, word)) if word == "PRIVILEGES" => {}
        _ => return Ok(None),
    }
    if history {
        return Err(EmulatorError::Unsupported(
            "SHOW DATABASES HISTORY … WITH PRIVILEGES is not documented: the two clauses \
             are mutually exclusive"
                .to_string(),
        ));
    }
    // One or more privilege names, comma separated, then the end of the statement.
    // A privilege such as `CREATE SCHEMA` is two words, so an entry is a run of
    // identifiers.
    loop {
        scan.skip_trivia();
        scan.name()?;
        loop {
            scan.skip_trivia();
            let word = scan
                .rest()
                .chars()
                .next()
                .is_some_and(|character| character.is_ascii_alphabetic() || character == '_');
            if !word {
                break;
            }
            scan.name()?;
        }
        scan.skip_trivia();
        if scan.rest().starts_with(',') {
            scan.at += 1;
            continue;
        }
        if scan.at_end() || scan.rest().trim() == ";" {
            break;
        }
        let token = text_scan::first_token(scan.rest());
        return Err(text_scan::syntax_error(scan.at, &token));
    }
    let terminated = scan.rest().trim().ends_with(';');
    let prefix = sql.get(..clause).unwrap_or("").trim_end();
    Ok(Some(if terminated {
        format!("{prefix};")
    } else {
        prefix.to_string()
    }))
}

/// The statement [`parse_show_stages`] produces.
pub(crate) fn show_stages_statement(pattern: Option<String>) -> Statement {
    let mut variable = vec![Ident::new("STAGES")];
    if let Some(pattern) = pattern {
        let marker = format!("{SHOW_LIKE_MARKER}{pattern}");
        variable.push(Ident::new(marker));
    }
    Statement::ShowVariable { variable }
}

/// The pattern [`show_stages_statement`] carried, if any.
pub(crate) fn show_stages_pattern(variable: &[Ident]) -> Option<String> {
    variable
        .get(1)
        .and_then(|ident| ident.value.strip_prefix(SHOW_LIKE_MARKER))
        .map(str::to_string)
}

/// `DATA_RETENTION_TIME_IN_DAYS` as both listings report it.
///
/// An unset property means the documented default of one day, which is what a
/// live account reports for a table or a view that never set one.
fn retention_days(object: &ShowObjectRow) -> i64 {
    object.retention.unwrap_or(1)
}

/// One `SHOW [TERSE] TABLES` row, in the shape a live account reports.
///
/// A live account gives a plain internal table `N` for `is_external`,
/// `is_hybrid`, `is_iceberg`, `is_dynamic`, `is_immutable`, `is_interactive` and
/// `enable_schema_evolution`, `OFF` for `change_tracking`, `search_optimization`,
/// `row_timestamp` and `error_logging`, and NULL for the two
/// `search_optimization` metrics. `automatic_clustering` follows the clustering
/// key, which is the one of these the emulator models.
fn show_table_row(object: &ShowObjectRow, session: &Session, terse: bool) -> Vec<Option<String>> {
    // `created_on` is a TIMESTAMP_LTZ like every other SHOW timestamp.
    let created_on = object
        .created_micros
        .and_then(chrono::DateTime::from_timestamp_micros)
        .map(|time| show_timestamp(time, &session.timezone));
    if terse {
        return vec![
            created_on,
            Some(object.name.clone()),
            Some(object.kind.clone()),
            Some(object.database.clone()),
            Some(object.schema.clone()),
        ];
    }
    let automatic_clustering = if object.cluster_by.is_empty() {
        "OFF"
    } else {
        "ON"
    };
    vec![
        created_on,
        Some(object.name.clone()),
        Some(object.database.clone()),
        Some(object.schema.clone()),
        Some(object.kind.clone()),
        Some(object.comment.clone()),
        Some(object.cluster_by.clone()),
        object.row_count.map(|count| count.to_string()),
        object.bytes.map(|bytes| bytes.to_string()),
        Some("EMULATOR_USER".to_string()),
        Some(retention_days(object).to_string()),
        Some(automatic_clustering.to_string()),
        Some("OFF".to_string()),  // change_tracking
        Some("OFF".to_string()),  // search_optimization
        None,                     // search_optimization_progress
        None,                     // search_optimization_bytes
        Some("N".to_string()),    // is_external
        Some("N".to_string()),    // enable_schema_evolution
        Some("ROLE".to_string()), // owner_role_type
        Some("N".to_string()),    // is_event
        Some("N".to_string()),    // is_hybrid
        Some("N".to_string()),    // is_iceberg
        Some("N".to_string()),    // is_dynamic
        Some("N".to_string()),    // is_immutable
        Some("N".to_string()),    // is_interactive
        Some("OFF".to_string()),  // row_timestamp
        Some("OFF".to_string()),  // error_logging
    ]
}

/// What a namespace listing includes: `SHOW OBJECTS` tables and views,
/// `SHOW TABLES` tables only.
#[derive(Clone, Copy)]
pub(crate) enum Listing {
    Tables,
    TablesAndViews,
}

/// One object as `SHOW TABLES` and `SHOW OBJECTS` describe it.
pub(crate) struct ShowObjectRow {
    name: String,
    database: String,
    schema: String,
    kind: String,
    comment: String,
    cluster_by: String,
    row_count: Option<i64>,
    bytes: Option<i64>,
    /// `DATA_RETENTION_TIME_IN_DAYS`, in days.
    retention: Option<i64>,
    created_micros: Option<i64>,
}
