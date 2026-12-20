//! Statement handlers for stored procedures: create, drop, show, describe, call.
//!
//! Subset scope: SQL-language procedures with single-statement bodies and
//! scalar returns. Snowflake Scripting (`BEGIN … END` blocks, variables,
//! loops, cursors, RESULTSETs, exceptions), OUT parameters, RETURNS TABLE,
//! and non-SQL languages are rejected by name at CREATE time.
//!
//! DDL handlers mirror [`super::stmt_function`]. CALL execution parses the
//! body as a single SQL statement, substitutes argument values using the same
//! [`super::udf_rewrite::substitute`] mechanism SQL UDFs use, and executes
//! the result through [`Engine::execute_statement`] directly — not the public
//! [`Engine::execute`] entry point — so the body does not re-enter the full
//! request pipeline and double the stack depth.

use std::collections::HashMap;

use datafusion::sql::sqlparser::ast::{Expr, Statement};
use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
use datafusion::sql::sqlparser::parser::Parser;

use super::*;
use crate::catalog::ProcedureDefinition;

/// Maximum nesting depth for procedure CALL execution. A body that calls
/// another procedure increments the depth; exceeding this limit is an error
/// rather than a stack overflow.
const MAX_PROCEDURE_DEPTH: usize = 50;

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
        // Subset: reject OUT parameters at CREATE time.
        for argument in &parsed.arguments {
            if argument.mode == crate::catalog::ProcedureArgumentMode::Out {
                return Err(EmulatorError::Unsupported(
                    "OUT parameters are not supported by this emulator".to_string(),
                ));
            }
        }
        // Subset: reject RETURNS TABLE at CREATE time.
        if matches!(parsed.returns, function_parse::ParsedReturn::Table(_)) {
            return Err(EmulatorError::Unsupported(
                "RETURNS TABLE procedures are not supported by this emulator".to_string(),
            ));
        }
        // Subset: reject duplicate parameter names.
        {
            let mut seen = std::collections::HashSet::new();
            for argument in &parsed.arguments {
                let key = argument.name.to_lowercase();
                if !seen.insert(key) {
                    return Err(EmulatorError::Sql(format!(
                        "duplicate parameter name '{}' in CREATE PROCEDURE",
                        argument.name
                    )));
                }
            }
        }
        // P0: reject bodies that are themselves a CALL statement. This
        // prevents direct and mutual recursion through the procedure path.
        validate_body_statement(&parsed.body)?;
        let (database, schema, _) = resolve_table_name(&parsed.name, session)?;
        self.require_namespace(&database, &schema).await?;
        let definition = procedure_parse::definition_from_parsed(&parsed);
        // P2: validate the declared return type against the body, reusing the
        // UDF validator. The ProcedureDefinition is converted to a
        // FunctionDefinition for the call; fields the validator does not read
        // (execute_as, volatility) are dropped in the conversion.
        validate_procedure_return_type(session, &definition, &database, &schema).await?;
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
            &format!("Procedure {} successfully created.", definition.name),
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
            vec![
                "null handling".to_string(),
                if definition.strict {
                    "RETURNS NULL ON NULL INPUT".to_string()
                } else {
                    "CALLED ON NULL INPUT".to_string()
                },
            ],
            vec![
                "volatility".to_string(),
                definition.volatility.clone().unwrap_or_else(|| "VOLATILE".to_string()),
            ],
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
    /// use), and the result is executed through [`Engine::execute_statement`]
    /// directly — not the public [`Engine::execute`] entry point — so the
    /// body does not re-enter the full request pipeline.
    ///
    /// The body executes in the procedure's defining namespace: the session's
    /// current database and schema are saved, switched to the procedure's,
    /// and restored after execution.
    pub(crate) async fn execute_procedure_call(
        &self,
        session: &mut Session,
        function: &datafusion::sql::sqlparser::ast::Function,
        request: &ExecuteRequest<'_>,
        depth: usize,
    ) -> Result<QueryResult, EmulatorError> {
        if depth > MAX_PROCEDURE_DEPTH {
            return Err(EmulatorError::Unsupported(format!(
                "procedure CALL exceeded maximum nesting depth of {MAX_PROCEDURE_DEPTH}"
            )));
        }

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

        // Look up candidate definitions by name (temp first, then permanent).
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

        // Parse CALL arguments, preserving names for named-argument binding.
        let call_args = function_arguments_to_named_exprs(&function.args)?;

        // Reject mixing positional and named arguments.
        let has_positional = call_args.iter().any(|(name, _)| name.is_none());
        let has_named = call_args.iter().any(|(name, _)| name.is_some());
        if has_positional && has_named {
            return Err(EmulatorError::Sql(
                "cannot mix positional and named arguments in CALL".to_string(),
            ));
        }

        // Select the best overload: filter by name, then by argument count
        // compatibility, then by named-argument match.
        let definition = select_overload(&definitions, &name, &call_args, &display_name)?;

        // Build bindings: argument name -> literal Expr.
        let mut bindings: HashMap<String, Expr> = HashMap::new();
        let mut used_call_args = vec![false; call_args.len()];

        for (param_index, parameter) in definition.arguments.iter().enumerate() {
            let value_expr = if has_named {
                // Named binding: find the call arg with matching name.
                let param_name = parameter.name.to_lowercase();
                let match_index = call_args.iter().position(|(name, _)| {
                    name.as_ref().is_some_and(|n| n.to_lowercase() == param_name)
                });
                match match_index {
                    Some(idx) => {
                        used_call_args[idx] = true;
                        call_args[idx].1.clone()
                    }
                    None => match &parameter.default {
                        Some(default) => parse_expression(default)?,
                        None => {
                            return Err(EmulatorError::Sql(format!(
                                "missing argument {} for procedure {}",
                                parameter.name, display_name
                            )));
                        }
                    },
                }
            } else {
                // Positional binding.
                if param_index < call_args.len() {
                    used_call_args[param_index] = true;
                    call_args[param_index].1.clone()
                } else if let Some(default) = &parameter.default {
                    parse_expression(default)?
                } else {
                    return Err(EmulatorError::Sql(format!(
                        "missing argument {} for procedure {}",
                        parameter.name, display_name
                    )));
                }
            };
            bindings.insert(parameter.name.to_lowercase(), value_expr);
        }

        // Reject unused (extra) call arguments.
        if used_call_args.iter().any(|used| !used) {
            return Err(EmulatorError::Sql(format!(
                "too many arguments for procedure {}: expected {}, got {}",
                display_name,
                definition.arguments.len(),
                call_args.len()
            )));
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

        // P0: reject CALL bodies at execution time too (defense in depth).
        if matches!(statement, Statement::Call(_)) {
            return Err(EmulatorError::Unsupported(
                "procedure body cannot be a CALL statement".to_string(),
            ));
        }

        // Substitute argument references with their literal values.
        substitute_arguments(&mut statement, &bindings);

        // P1: pin the body to the procedure's namespace. CURRENT_DATABASE()/
        // CURRENT_SCHEMA() become literals, and unqualified table names are
        // qualified against the procedure's database and schema. This mirrors
        // the UDF body treatment (udf_rewrite::pin_current_namespace and
        // udf_rewrite::qualify_tables).
        udf_rewrite::pin_current_namespace(&mut statement, &database, &schema);
        udf_rewrite::qualify_tables(&mut statement, &database, &schema);

        // P0: execute through execute_statement directly, not the public
        // execute() entry point. This avoids re-entering the full request
        // pipeline and doubling the stack depth.
        let internal_request = ExecuteRequest {
            sql: &definition.body,
            bindings: request.bindings,
            describe_only: false,
            multi_statement_count: None,
            timezone: None,
        };
        let text = StatementText::default();
        let transient_schemas = std::collections::HashSet::new();
        Box::pin(self.execute_statement(
            session,
            &statement,
            &internal_request,
            &transient_schemas,
            &text,
        ))
        .await
    }
}

/// Reject a procedure body that is a Snowflake Scripting block.
fn reject_scripting_block(body: &str) -> Result<(), EmulatorError> {
    let trimmed = stage::strip_leading_comments(body).trim_start();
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

/// Validate that a procedure body is a safe single statement. Rejects:
/// - CALL statements (prevents direct and mutual recursion)
/// - Transaction control (BEGIN/COMMIT/ROLLBACK — would affect the caller's
///   transaction)
/// - DDL (CREATE/DROP/ALTER — would modify the catalog mid-CALL)
/// - Session control (USE/SET — would change the caller's session state)
fn validate_body_statement(body: &str) -> Result<(), EmulatorError> {
    let Ok(statements) = Parser::parse_sql(&SnowflakeDialect {}, body) else {
        // Unparseable bodies are rejected later at CALL time with a clearer
        // error; don't duplicate that check here.
        return Ok(());
    };
    if statements.len() != 1 {
        return Ok(());
    }
    match &statements[0] {
        Statement::Call(_) => Err(EmulatorError::Unsupported(
            "procedure body cannot be a CALL statement; nested procedure calls are not \
             supported by this emulator"
                .to_string(),
        )),
        Statement::StartTransaction { .. }
        | Statement::Commit { .. }
        | Statement::Rollback { .. } => Err(EmulatorError::Unsupported(
            "procedure body cannot contain transaction control statements; \
             they would affect the caller's transaction"
                .to_string(),
        )),
        Statement::CreateDatabase { .. }
        | Statement::CreateSchema { .. }
        | Statement::CreateTable(_) 
        | Statement::CreateView(_) 
        | Statement::CreateStage { .. }
        | Statement::CreateFunction(_) 
        | Statement::Drop { .. }
        | Statement::AlterTable(_) 
        | Statement::AlterIndex { .. }
        | Statement::Truncate(_) => Err(EmulatorError::Unsupported(
            "procedure body cannot contain DDL statements".to_string(),
        )),
        Statement::Use(_) | Statement::Set(_) => Err(EmulatorError::Unsupported(
            "procedure body cannot contain session control statements".to_string(),
        )),
        _ => Ok(()),
    }
}

/// Select the best overload from candidates by name and argument compatibility.
fn select_overload<'a>(
    definitions: &'a [ProcedureDefinition],
    name: &str,
    call_args: &[(Option<String>, Expr)],
    display_name: &str,
) -> Result<&'a ProcedureDefinition, EmulatorError> {
    // Filter by name.
    let candidates: Vec<&ProcedureDefinition> = definitions
        .iter()
        .filter(|d| d.name.eq_ignore_ascii_case(name))
        .collect();

    if candidates.is_empty() {
        return Err(EmulatorError::UnknownProcedure(display_name.to_string()));
    }

    if candidates.len() == 1 {
        return Ok(candidates[0]);
    }

    // Multiple overloads: select by argument count compatibility.
    let arg_count = call_args.len();
    let has_named = call_args.iter().any(|(n, _)| n.is_some());

    let matching: Vec<&&ProcedureDefinition> = candidates
        .iter()
        .filter(|d| {
            if has_named {
                // For named args, check that all named args match a parameter.
                call_args.iter().all(|(arg_name, _)| {
                    arg_name.as_ref().is_none_or(|n| {
                        d.arguments
                            .iter()
                            .any(|p| p.name.eq_ignore_ascii_case(n))
                    })
                })
            } else {
                // For positional args, check count compatibility.
                let required = d.arguments.iter().filter(|a| a.default.is_none()).count();
                arg_count >= required && arg_count <= d.arguments.len()
            }
        })
        .collect();

    match matching.len() {
        0 => Err(EmulatorError::Sql(format!(
            "no overload of procedure {} matches the provided arguments",
            display_name
        ))),
        1 => Ok(matching[0]),
        _ => Err(EmulatorError::ProcedureOverloadAmbiguous(display_name.to_string())),
    }
}

/// Convert CALL argument expressions to (name, Expr) pairs. Named arguments
/// keep their name; positional arguments have `None`.
fn function_arguments_to_named_exprs(
    args: &datafusion::sql::sqlparser::ast::FunctionArguments,
) -> Result<Vec<(Option<String>, Expr)>, EmulatorError> {
    use datafusion::sql::sqlparser::ast::{FunctionArg, FunctionArgExpr};
    match args {
        datafusion::sql::sqlparser::ast::FunctionArguments::None => Ok(Vec::new()),
        datafusion::sql::sqlparser::ast::FunctionArguments::List(list) => {
            let mut result = Vec::new();
            for arg in &list.args {
                match arg {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => {
                        result.push((None, expr.clone()));
                    }
                    FunctionArg::Named { name, arg, .. } => {
                        if let FunctionArgExpr::Expr(expr) = arg {
                            result.push((Some(name.value.clone()), expr.clone()));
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

/// Validate a procedure's declared return type against its body, reusing the
/// UDF validator. The ProcedureDefinition is converted to a FunctionDefinition
/// for the call; the validator only reads name, arguments, returns, body,
/// strict, and comment, so the procedure-only fields are dropped.
async fn validate_procedure_return_type(
    session: &Session,
    definition: &ProcedureDefinition,
    database: &str,
    schema: &str,
) -> Result<(), EmulatorError> {
    let function_definition = crate::catalog::FunctionDefinition {
        name: definition.name.clone(),
        arguments: definition
            .arguments
            .iter()
            .map(|argument| crate::catalog::FunctionArgument {
                name: argument.name.clone(),
                data_type: argument.data_type.clone(),
                default: argument.default.clone(),
            })
            .collect(),
        returns: definition.returns.clone(),
        body: definition.body.clone(),
        secure: definition.secure,
        memoizable: false,
        strict: definition.strict,
        comment: definition.comment.clone(),
        created_on: definition.created_on,
        last_altered: definition.last_altered,
    };
    udf_rewrite::validate_return_type(session, &function_definition, database, schema)
        .await
        .map_err(|error| match error {
            EmulatorError::FunctionReturnType { declared, actual } => {
                EmulatorError::ProcedureReturnType { declared, actual }
            }
            other => other,
        })
}
