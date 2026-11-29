//! Statement handlers for user-defined functions: create, drop, alter, show.

use super::*;

impl Engine {
    pub(crate) async fn execute_function_command(
        &self,
        session: &Session,
        command: function_parse::FunctionCommand,
        sql: &str,
    ) -> Result<QueryResult, EmulatorError> {
        match command {
            function_parse::FunctionCommand::Create => self.create_function(session, sql).await,
            function_parse::FunctionCommand::Drop => self.drop_function(session, sql).await,
            function_parse::FunctionCommand::Alter => self.alter_function(session, sql).await,
            function_parse::FunctionCommand::CommentOn => self.alter_function(session, sql).await,
            function_parse::FunctionCommand::Show | function_parse::FunctionCommand::ShowUser => {
                self.show_functions(session, sql).await
            }
            function_parse::FunctionCommand::Describe => self.describe_function(session, sql).await,
        }
    }

    async fn create_function(
        &self,
        session: &Session,
        sql: &str,
    ) -> Result<QueryResult, EmulatorError> {
        let parsed = function_parse::parse_create(sql)?;
        let (database, schema, _) = resolve_table_name(&parsed.name, session)?;
        self.require_namespace(&database, &schema).await?;
        let returns = match parsed.returns {
            function_parse::ParsedReturn::Scalar(data_type) => FunctionReturn::Scalar {
                data_type: data_type.sql_type(),
            },
            function_parse::ParsedReturn::Table(columns) => FunctionReturn::Table {
                columns: columns
                    .iter()
                    .map(|column| FunctionColumn {
                        name: column.name.clone(),
                        data_type: column.data_type.sql_type(),
                    })
                    .collect(),
            },
        };
        let definition = FunctionDefinition {
            // The storage key is lower-cased; the display name follows the
            // identifier rules, so `"MixedCase"` stays mixed case while an
            // unquoted `addone` folds to `ADDONE`.
            name: crate::model::ident::display_object_last(&parsed.name),
            arguments: parsed
                .arguments
                .iter()
                .map(|argument| FunctionArgument {
                    name: argument.name.clone(),
                    data_type: argument.data_type.sql_type(),
                    default: argument.default.clone(),
                })
                .collect(),
            returns,
            body: parsed.body,
            secure: parsed.secure,
            memoizable: parsed.memoizable,
            strict: parsed.strict,
            comment: parsed.comment,
            created_on: Some(chrono::Utc::now().timestamp_millis()),
            last_altered: Some(chrono::Utc::now().timestamp_millis()),
        };
        // A live account refuses a body whose type family does not match the
        // declaration (`090207`), and does it at CREATE.
        udf_rewrite::validate_return_type(session, &definition, &database, &schema).await?;
        let replaced = parsed.or_replace || parsed.or_alter;
        let created = if parsed.temporary {
            // `TEMP FUNCTION` is session-scoped: it lives in the session's
            // namespace beside the temporary tables, so it shadows a permanent
            // function of the same signature and disappears with the session.
            session
                .temp()
                .define_function(&database, &schema, definition.clone(), replaced)?
        } else {
            self.catalog
                .define_function(&database, &schema, definition.clone(), replaced)
                .await?
        };
        if !created {
            if parsed.if_not_exists {
                return Ok(QueryResult::status(
                    Uuid::new_v4().to_string(),
                    StatementKind::CreateFunction,
                    &format!(
                        "Function {} already exists, statement succeeded.",
                        definition.qualified_signature()
                    ),
                ));
            }
            // A live account: `Object 'SIG_NUM3' already exists.` with code
            // 002002 — the name, not the signature, and the object-exists code.
            return Err(EmulatorError::ObjectExists(definition.name.clone()));
        }
        Ok(QueryResult::status(
            Uuid::new_v4().to_string(),
            StatementKind::CreateFunction,
            &format!("Function {} successfully created.", definition.name),
        ))
    }

    async fn drop_function(
        &self,
        session: &Session,
        sql: &str,
    ) -> Result<QueryResult, EmulatorError> {
        let parsed = function_parse::parse_drop(sql)?;
        let (database, schema, name) = resolve_table_name(&parsed.name, session)?;
        let signature = crate::catalog::parsed_signature_key(&name, &parsed.arguments);
        // The session's namespace shadows the catalog, so it is dropped first.
        let removed = session.temp().drop_function(&database, &schema, &signature)
            || self
                .catalog
                .drop_function(&database, &schema, &name, &signature)
                .await;
        if !removed && !parsed.if_exists {
            let arguments = parsed
                .arguments
                .iter()
                .map(SnowflakeType::sql_type)
                .collect::<Vec<_>>()
                .join(", ");
            return Err(EmulatorError::ObjectNotFound(format!(
                "{}({arguments})",
                crate::model::ident::display_object_last(&parsed.name)
            )));
        }
        Ok(QueryResult::status(
            Uuid::new_v4().to_string(),
            StatementKind::DropFunction,
            "Statement executed successfully.",
        ))
    }

    /// `ALTER FUNCTION …` and `COMMENT ON FUNCTION … IS '…'`.
    async fn alter_function(
        &self,
        session: &Session,
        sql: &str,
    ) -> Result<QueryResult, EmulatorError> {
        let parsed = match function_parse::classify(sql) {
            Some(function_parse::FunctionCommand::CommentOn) => {
                function_parse::parse_comment_on(sql)?
            }
            _ => function_parse::parse_alter(sql)?,
        };
        let (database, schema, name) = resolve_table_name(&parsed.target.name, session)?;
        let signature = crate::catalog::parsed_signature_key(&name, &parsed.target.arguments);
        let outcome = match &parsed.alteration {
            function_parse::FunctionAlteration::Comment(comment) => {
                let comment = comment.clone();
                let change = |definition: &mut FunctionDefinition| {
                    definition.comment = Some(comment.clone());
                };
                if session
                    .temp()
                    .update_function(&database, &schema, &signature, change)
                {
                    true
                } else {
                    self.catalog
                        .update_function(&database, &schema, &name, &signature, change)
                        .await?
                }
            }
            function_parse::FunctionAlteration::Secure => {
                let change = |definition: &mut FunctionDefinition| {
                    definition.secure = true;
                };
                if session
                    .temp()
                    .update_function(&database, &schema, &signature, change)
                {
                    true
                } else {
                    self.catalog
                        .update_function(&database, &schema, &name, &signature, change)
                        .await?
                }
            }
            // `LOG_LEVEL`/`TRACE_LEVEL`/`MAX_BATCH_ROWS` steer the service's own
            // logging and batching; the emulator records nothing, but the
            // statement still has to name an existing overload.
            function_parse::FunctionAlteration::Ignored => {
                session
                    .temp()
                    .function_definition(&database, &schema, &signature)
                    .is_some()
                    || self
                        .catalog
                        .function_definition(&database, &schema, &signature)
                        .await
                        .is_some()
            }
            function_parse::FunctionAlteration::Rename(target) => {
                // The storage key is lower-cased; the display name follows the
                // identifier rules, so `RENAME TO g` shows as `G`.
                let _ = resolve_table_name(target, session)?;
                let new_name = crate::model::ident::display_object_last(target);
                let temporary = session
                    .temp()
                    .rename_function(&database, &schema, &signature, &new_name)?;
                if temporary {
                    true
                } else {
                    self.catalog
                        .rename_function(&database, &schema, &name, &signature, &new_name)
                        .await?
                }
            }
        };
        if !outcome {
            let arguments = parsed
                .target
                .arguments
                .iter()
                .map(SnowflakeType::sql_type)
                .collect::<Vec<_>>()
                .join(", ");
            return Err(EmulatorError::ObjectNotFound(format!(
                "{}({arguments})",
                crate::model::ident::display_object_last(&parsed.target.name)
            )));
        }
        Ok(QueryResult::status(
            Uuid::new_v4().to_string(),
            StatementKind::AlterFunction,
            "Statement executed successfully.",
        ))
    }

    /// `SHOW [USER] FUNCTIONS`: the user functions of the scope's schemas.
    ///
    /// `SHOW FUNCTIONS` lists the system functions too in Snowflake. The
    /// emulator has no authoritative list of the built-ins it answers, so both
    /// forms return the user functions with `is_builtin = 'N'`; the deviation is
    /// recorded in `docs/user-defined-functions.md`.
    async fn show_functions(
        &self,
        session: &Session,
        sql: &str,
    ) -> Result<QueryResult, EmulatorError> {
        let parsed = function_parse::parse_show(sql)?;
        let scope = match &parsed.scope {
            function_parse::FunctionScope::Schema { database, schema } => {
                let database = database.clone().unwrap_or_else(|| session.database.clone());
                let schema = schema.clone().unwrap_or_else(|| session.schema.clone());
                // A namespace the statement named but that does not exist is an
                // error in Snowflake, not an empty listing.
                if parsed.names_database() {
                    self.require_database(&database).await?;
                }
                if parsed.names_schema() {
                    self.require_schema(&database, &schema).await?;
                }
                vec![(database, schema)]
            }
            function_parse::FunctionScope::Database { database } => {
                let database = database.clone().unwrap_or_else(|| session.database.clone());
                if parsed.names_database() {
                    self.require_database(&database).await?;
                }
                self.catalog
                    .schema_names(&database)
                    .await
                    .into_iter()
                    .map(|schema| (database.clone(), schema))
                    .collect()
            }
            function_parse::FunctionScope::Account => {
                let mut scopes = Vec::new();
                for database in self.catalog.database_names().await {
                    for schema in self.catalog.schema_names(&database).await {
                        scopes.push((database.clone(), schema));
                    }
                }
                scopes
            }
        };
        let mut rows = Vec::new();
        for (database, schema) in scope {
            // A temporary function shadows a permanent one with the same
            // signature in this session, as a temporary table does.
            let mut definitions = session.temp().function_definitions(&database, &schema);
            for permanent in self.catalog.function_definitions(&database, &schema).await {
                if !definitions
                    .iter()
                    .any(|temporary| temporary.signature_key() == permanent.signature_key())
                {
                    definitions.push(permanent);
                }
            }
            definitions.sort_by_key(FunctionDefinition::call_signature);
            for definition in definitions {
                if let Some(pattern) = &parsed.like
                    && !select_rewrite::like_matches(
                        &pattern.to_uppercase(),
                        &definition.name.to_uppercase(),
                    )
                {
                    continue;
                }
                // `min_num_arguments`/`max_num_arguments` are both the declared
                // argument count on a live account, even when an argument has a
                // DEFAULT (`WITH_DEFAULT(NUMBER, DEFAULT NUMBER)` reports 2, 2).
                let arguments = definition.arguments.len().to_string();
                rows.push(vec![
                    format_created_on(definition.created_on, &session.timezone),
                    definition.name.clone(),
                    schema.to_uppercase(),
                    "N".to_string(),
                    "N".to_string(),
                    "N".to_string(),
                    arguments.clone(),
                    arguments,
                    definition.show_arguments(),
                    definition
                        .comment
                        .clone()
                        .unwrap_or_else(|| "user-defined function".to_string()),
                    database.to_uppercase(),
                    if definition.returns.is_table() {
                        "Y".to_string()
                    } else {
                        "N".to_string()
                    },
                    "N".to_string(),
                    if definition.secure {
                        "Y".to_string()
                    } else {
                        "N".to_string()
                    },
                    String::new(),
                    String::new(),
                    "N".to_string(),
                    "SQL".to_string(),
                    if definition.memoizable {
                        "Y".to_string()
                    } else {
                        "N".to_string()
                    },
                    "N".to_string(),
                    "N".to_string(),
                ]);
            }
        }
        Ok(string_result(
            StatementKind::ShowFunctions,
            &[
                "created_on",
                "name",
                "schema_name",
                "is_builtin",
                "is_aggregate",
                "is_ansi",
                "min_num_arguments",
                "max_num_arguments",
                "arguments",
                "description",
                "catalog_name",
                "is_table_function",
                "valid_for_clustering",
                "is_secure",
                "secrets",
                "external_access_integrations",
                "is_external_function",
                "language",
                "is_memoizable",
                "is_data_metric",
                // Live `SHOW USER FUNCTIONS` has a 21st column.
                "is_ai_function",
            ],
            rows,
        ))
    }

    async fn describe_function(
        &self,
        session: &Session,
        sql: &str,
    ) -> Result<QueryResult, EmulatorError> {
        let parsed = function_parse::parse_describe(sql)?;
        let (database, schema, name) = resolve_table_name(&parsed.name, session)?;
        let signature = crate::catalog::parsed_signature_key(&name, &parsed.arguments);
        let definition = match session
            .temp()
            .function_definition(&database, &schema, &signature)
        {
            Some(temporary) => Some(temporary),
            None => {
                self.catalog
                    .function_definition(&database, &schema, &signature)
                    .await
            }
        };
        let Some(definition) = definition else {
            let arguments = parsed
                .arguments
                .iter()
                .map(SnowflakeType::sql_type)
                .collect::<Vec<_>>()
                .join(", ");
            return Err(EmulatorError::ObjectNotFound(format!(
                "{}({arguments})",
                crate::model::ident::display_object_last(&parsed.name)
            )));
        };
        let rows = vec![
            vec!["signature".to_string(), definition.signature_display()],
            vec!["returns".to_string(), definition.returns.display()],
            vec!["language".to_string(), "SQL".to_string()],
            vec!["body".to_string(), definition.body.clone()],
        ];
        Ok(string_result(
            StatementKind::DescribeFunction,
            &["property", "value"],
            rows,
        ))
    }
}

/// The statement kind of a function command, for a describe-only request.
pub(crate) fn function_kind(command: function_parse::FunctionCommand) -> StatementKind {
    match command {
        function_parse::FunctionCommand::Create => StatementKind::CreateFunction,
        function_parse::FunctionCommand::Drop => StatementKind::DropFunction,
        function_parse::FunctionCommand::Show | function_parse::FunctionCommand::ShowUser => {
            StatementKind::ShowFunctions
        }
        function_parse::FunctionCommand::Describe => StatementKind::DescribeFunction,
        function_parse::FunctionCommand::Alter | function_parse::FunctionCommand::CommentOn => {
            StatementKind::AlterFunction
        }
    }
}
