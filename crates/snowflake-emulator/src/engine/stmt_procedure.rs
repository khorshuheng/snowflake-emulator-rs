//! Statement handlers for stored procedures: create, drop, show, describe, call.
//!
//! Subset scope: SQL-language procedures with single-statement bodies and
//! scalar returns. Snowflake Scripting (`BEGIN … END` blocks, variables,
//! loops, cursors, RESULTSETs, exceptions), OUT parameters, RETURNS TABLE,
//! and non-SQL languages are rejected by name.
//!
//! DDL handlers mirror [`super::stmt_function`]. CALL execution parses the
//! body as a single SQL statement, substitutes argument values using the same
//! [`super::udf_rewrite::substitute`] mechanism SQL UDFs use, and runs the
//! result through the engine.

use std::collections::HashMap;

use datafusion::sql::sqlparser::ast::{Expr, Statement};
use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
use datafusion::sql::sqlparser::parser::Parser;

use super::*;
use crate::catalog::ProcedureDefinition;

impl Engine {
    pub(crate) async fn execute_procedure_command(
        &self,
        session: &mut Session,
        command: procedure_parse::ProcedureCommand,
        sql: &str,
    ) -> Result<QueryResult, EmulatorError> {
        match command {
            procedure_parse::ProcedureCommand::Create => self.create_procedure(session, sql).await,
            procedure_parse::ProcedureCommand::Drop => self.drop_procedure(session, sql).await,
            procedure_parse::ProcedureCommand::Show
            | procedure_parse::ProcedureCommand::ShowUser => {
                self.show_procedures(session, sql).await
            }
            procedure_parse::ProcedureCommand::Describe => {
                self.describe_procedure(session, sql).await
            }
            procedure_parse::ProcedureCommand::Alter
            | procedure_parse::ProcedureCommand::CommentOn => Err(EmulatorError::Unsupported(
                "ALTER PROCEDURE and COMMENT ON PROCEDURE are not yet supported".to_string(),
            )),
        }
    }

    async fn create_procedure(
        &self,
        session: &mut Session,
        sql: &str,
    ) -> Result<QueryResult, EmulatorError> {
        let parsed = procedure_parse::parse_create(sql)?;
        // Subset: reject Snowflake Scripting blocks at CREATE time. The body
        // must be a single SQL statement.
        reject_scripting_block(&parsed.body)?;
        let (database, schema, _) = resolve_table_name(&parsed.name, session)?;
        self.require_namespace(&database, &schema).await?;
        let definition = procedure_parse::definition_from_parsed(&parsed);
        let replaced = parsed.or_replace || parsed.or_alter;
        let created = if parsed.temporary {
            session
                .temp()
                .define_procedure(&database, &schema, definition.clone(), replaced)?
        } else {
            self.catalog
                .define_procedure(&database, &schema, definition.clone(), replaced)
                .await?
        };
        if !created {
            if parsed.if_not_exists {
                return Ok(QueryResult::status(
                    Uuid::new_v4().to_string(),
                    StatementKind::CreateProcedure,
                    &format!("{} already exists, statement succeeded.", definition.name),
                ));
            }
            return Err(EmulatorError::ObjectExists(definition.name.clone()));
        }
        Ok(QueryResult::status(
            Uuid::new_v4().to_string(),
            StatementKind::CreateProcedure,
            &format!("Function {} successfully created.", definition.name),
        ))
    }

    async fn drop_procedure(
        &self,
        session: &mut Session,
        sql: &str,
    ) -> Result<QueryResult, EmulatorError> {
        let parsed = procedure_parse::parse_drop(sql)?;
        let (database, schema, name) = resolve_table_name(&parsed.name, session)?;
        let signature =
            crate::catalog::parsed_procedure_signature_key(&name, &parsed.arguments);
        let removed = session.temp().drop_procedure(&database, &schema, &signature)
            || self
                .catalog
                .drop_procedure(&database, &schema, &name, &signature)
                .await;
        let display = crate::model::ident::display_object_last(&parsed.name);
        if !removed {
            if parsed.if_exists {
                return Ok(QueryResult::status(
                    Uuid::new_v4().to_string(),
                    StatementKind::DropProcedure,
                    &format!("Drop statement executed successfully ({display} already dropped)."),
                ));
            }
            return Err(EmulatorError::ProcedureNotFound(format!(
                "{}.{}.{}",
                database.to_uppercase(),
                schema.to_uppercase(),
                display
            )));
        }
        Ok(QueryResult::status(
            Uuid::new_v4().to_string(),
            StatementKind::DropProcedure,
            &format!("{display} successfully dropped."),
        ))
    }

    async fn show_procedures(
        &self,
        session: &Session,
        sql: &str,
    ) -> Result<QueryResult, EmulatorError> {
        let parsed = procedure_parse::parse_show(sql)?;
        let scope = match &parsed.scope {
            function_parse::FunctionScope::Schema { database, schema } => {
                let database = database.clone().unwrap_or_else(|| session.database.clone());
                let schema = schema.clone().unwrap_or_else(|| session.schema.clone());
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
            let mut definitions = session.temp().procedure_definitions(&database, &schema);
            for permanent in self.catalog.procedure_definitions(&database, &schema).await {
                if !definitions
                    .iter()
                    .any(|temporary| temporary.signature_key() == permanent.signature_key())
                {
                    definitions.push(permanent);
                }
            }
            definitions.sort_by_key(ProcedureDefinition::call_signature);
            for definition in definitions {
                if let Some(pattern) = &parsed.like
                    && !select_rewrite::like_matches(
                        &pattern.to_uppercase(),
                        &definition.name.to_uppercase(),
                    )
                {
                    continue;
                }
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
                        .unwrap_or_else(|| "user-defined procedure".to_string()),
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
                ]);
            }
        }
        Ok(string_result(
            StatementKind::ShowProcedures,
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
            ],
            rows,
        ))
    }

    async fn describe_procedure(
        &self,
        session: &Session,
        sql: &str,
    ) -> Result<QueryResult, EmulatorError> {
        let parsed = procedure_parse::parse_describe(sql)?;
        let (database, schema, name) = resolve_table_name(&parsed.name, session)?;
        let signature =
            crate::catalog::parsed_procedure_signature_key(&name, &parsed.arguments);
        let definition = match session
            .temp()
            .procedure_definition(&database, &schema, &signature)
        {
            Some(temporary) => Some(temporary),
            None => {
                self.catalog
                    .procedure_definition(&database, &schema, &signature)
                    .await
            }
        };
        let Some(definition) = definition else {
            let display = crate::model::ident::display_object_last(&parsed.name);
            return Err(EmulatorError::ProcedureNotFound(format!(
                "{}.{}.{}",
                database.to_uppercase(),
                schema.to_uppercase(),
                display
            )));
        };
        let rows = vec![
            vec!["signature".to_string(), definition.signature_display()],
            vec!["returns".to_string(), definition.returns_display()],
            vec!["language".to_string(), "SQL".to_string()],
            vec!["execute as".to_string(), definition.execute_as.clone()],
            vec!["body".to_string(), definition.body.clone()],
        ];
        Ok(string_result(
            StatementKind::DescribeProcedure,
            &["property", "value"],
            rows,
        ))
    }

    /// Execute `CALL <name>(<args>)` for a single-statement SQL body.
    ///
    /// The body is parsed as one SQL statement, argument references are
    /// replaced with their literal values (the same substitution SQL UDFs
    /// use), and the result is executed through the engine. Snowflake
    /// Scripting blocks are rejected.
    pub(crate) async fn execute_procedure_call(
        &self,
        session: &mut Session,
        function: &datafusion::sql::sqlparser::ast::Function,
    ) -> Result<QueryResult, EmulatorError> {
        let name_parts = crate::model::ident::idents(&function.name)
            .into_iter()
            .map(|ident| ident.value.to_lowercase())
            .collect::<Vec<_>>();
        let display_name = crate::model::ident::display_object_last(&function.name);

        // Resolve the procedure name to (database, schema, name).
        let (database, schema, name) = match name_parts.as_slice() {
            [name] => (
                session.database.clone(),
                session.schema.clone(),
                name.clone(),
            ),
            [schema, name] => (session.database.clone(), schema.clone(), name.clone()),
            [database, schema, name] => (database.clone(), schema.clone(), name.clone()),
            _ => {
                return Err(EmulatorError::UnknownProcedure(display_name));
            }
        };

        // Look up the procedure definition (temp first, then permanent).
        let definitions = {
            let mut defs = session.temp().procedure_definitions(&database, &schema);
            for permanent in self.catalog.procedure_definitions(&database, &schema).await {
                if !defs
                    .iter()
                    .any(|t| t.signature_key() == permanent.signature_key())
                {
                    defs.push(permanent);
                }
            }
            defs
        };
        let definition = definitions
            .iter()
            .find(|d| d.name.eq_ignore_ascii_case(&name))
            .ok_or_else(|| EmulatorError::UnknownProcedure(display_name.clone()))?;

        // Subset: reject scripting blocks and table returns.
        reject_scripting_block(&definition.body)?;
        if definition.returns.is_table() {
            return Err(EmulatorError::Unsupported(
                "RETURNS TABLE procedures are not yet supported".to_string(),
            ));
        }

        // Parse argument expressions from the CALL.
        let call_args = function_arguments_to_exprs(&function.args)?;

        // Build bindings: argument name -> literal Expr.
        let mut bindings: HashMap<String, Expr> = HashMap::new();
        for (index, parameter) in definition.arguments.iter().enumerate() {
            let value_expr = if index < call_args.len() {
                call_args[index].clone()
            } else if let Some(default) = &parameter.default {
                parse_expression(default)?
            } else {
                return Err(EmulatorError::Sql(format!(
                    "missing argument {} for procedure {}",
                    parameter.name, display_name
                )));
            };
            bindings.insert(parameter.name.to_lowercase(), value_expr);
        }

        // Parse the body as a single SQL statement.
        let mut statements = Parser::parse_sql(&SnowflakeDialect {}, &definition.body)
            .map_err(|e| EmulatorError::Sql(format!("cannot parse procedure body: {e}")))?;
        if statements.len() != 1 {
            return Err(EmulatorError::Unsupported(
                "procedure body must be a single SQL statement".to_string(),
            ));
        }
        let mut statement = statements.remove(0);

        // Substitute argument references with their literal values.
        substitute_arguments(&mut statement, &bindings);

        // Render back to SQL and execute.
        let sql = statement.to_string();
        let result = self
            .run_internal_sql(
                session,
                ExecuteRequest {
                    sql: &sql,
                    bindings: None,
                    describe_only: false,
                    multi_statement_count: None,
                    timezone: None,
                },
            )
            .await?;

        Ok(result)
    }

    async fn run_internal_sql(
        &self,
        session: &mut Session,
        request: ExecuteRequest<'_>,
    ) -> Result<QueryResult, EmulatorError> {
        Box::pin(self.execute(session, request)).await
    }
}

/// Reject a procedure body that is a Snowflake Scripting block.
fn reject_scripting_block(body: &str) -> Result<(), EmulatorError> {
    let trimmed = body.trim_start();
    let upper = trimmed.to_uppercase();
    if upper.starts_with("BEGIN") || upper.starts_with("DECLARE") {
        return Err(EmulatorError::Unsupported(
            "Snowflake Scripting blocks (BEGIN … END, DECLARE) are not supported by this emulator; \
             use a single SQL statement as the body"
                .to_string(),
        ));
    }
    Ok(())
}

/// Convert CALL argument expressions to owned `Expr` values.
fn function_arguments_to_exprs(
    args: &datafusion::sql::sqlparser::ast::FunctionArguments,
) -> Result<Vec<Expr>, EmulatorError> {
    use datafusion::sql::sqlparser::ast::{FunctionArg, FunctionArgExpr};
    match args {
        datafusion::sql::sqlparser::ast::FunctionArguments::None => Ok(Vec::new()),
        datafusion::sql::sqlparser::ast::FunctionArguments::List(list) => {
            let mut result = Vec::new();
            for arg in &list.args {
                match arg {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => {
                        result.push(expr.clone());
                    }
                    FunctionArg::Named { arg, .. } => {
                        if let FunctionArgExpr::Expr(expr) = arg {
                            result.push(expr.clone());
                        } else {
                            return Err(EmulatorError::Sql(
                                "wildcard arguments are not supported in CALL".to_string(),
                            ));
                        }
                    }
                    _ => {
                        return Err(EmulatorError::Sql(
                            "unsupported argument form in CALL".to_string(),
                        ));
                    }
                }
            }
            Ok(result)
        }
        _ => Err(EmulatorError::Sql(
            "unsupported argument list in CALL".to_string(),
        )),
    }
}

/// Parse a SQL expression from text.
fn parse_expression(text: &str) -> Result<Expr, EmulatorError> {
    let sql = format!("SELECT {text}");
    let mut statements = Parser::parse_sql(&SnowflakeDialect {}, &sql)
        .map_err(|e| EmulatorError::Sql(format!("cannot parse expression '{text}': {e}")))?;
    if statements.len() != 1 {
        return Err(EmulatorError::Sql(format!(
            "expected a single expression, got '{text}'"
        )));
    }
    match statements.remove(0) {
        Statement::Query(query) => {
            if let datafusion::sql::sqlparser::ast::SetExpr::Select(select) = &*query.body {
                if select.projection.len() == 1 {
                    match &select.projection[0] {
                        datafusion::sql::sqlparser::ast::SelectItem::UnnamedExpr(expr) => {
                            return Ok(expr.clone());
                        }
                        _ => {}
                    }
                }
            }
            Err(EmulatorError::Sql(format!(
                "cannot extract expression from '{text}'"
            )))
        }
        _ => Err(EmulatorError::Sql(format!(
            "expected a SELECT expression, got '{text}'"
        ))),
    }
}

/// Substitute argument references in a statement AST with their bound values.
///
/// Uses the same visitor pattern as [`super::udf_rewrite::substitute`]: bare
/// identifiers matching an argument name are replaced; quoted identifiers and
/// column references are left alone.
fn substitute_arguments(statement: &mut Statement, bindings: &HashMap<String, Expr>) {
    use datafusion::sql::sqlparser::ast::VisitorMut;
    use std::ops::ControlFlow;

    struct Substituter<'a> {
        bindings: &'a HashMap<String, Expr>,
    }

    impl VisitorMut for Substituter<'_> {
        type Break = ();

        fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
            let name = match expr {
                Expr::Identifier(ident) if ident.quote_style.is_none() => {
                    Some(ident.value.to_lowercase())
                }
                Expr::CompoundIdentifier(parts)
                    if parts.len() == 1 && parts[0].quote_style.is_none() =>
                {
                    Some(parts[0].value.to_lowercase())
                }
                _ => None,
            };
            if let Some(name) = name
                && let Some(argument) = self.bindings.get(&name)
            {
                *expr = argument.clone();
            }
            ControlFlow::Continue(())
        }
    }

    let mut visitor = Substituter { bindings };
    let _ = statement.visit(&mut visitor);
}

pub(crate) fn procedure_kind(
    command: procedure_parse::ProcedureCommand,
) -> StatementKind {
    match command {
        procedure_parse::ProcedureCommand::Create => StatementKind::CreateProcedure,
        procedure_parse::ProcedureCommand::Drop => StatementKind::DropProcedure,
        procedure_parse::ProcedureCommand::Show
        | procedure_parse::ProcedureCommand::ShowUser => StatementKind::ShowProcedures,
        procedure_parse::ProcedureCommand::Describe => StatementKind::DescribeProcedure,
        procedure_parse::ProcedureCommand::Alter
        | procedure_parse::ProcedureCommand::CommentOn => StatementKind::AlterProcedure,
    }
}
