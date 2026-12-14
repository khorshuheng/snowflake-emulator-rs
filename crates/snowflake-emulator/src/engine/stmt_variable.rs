//! Statement handlers for session parameters and SQL variables: ALTER SESSION, SET, UNSET, SHOW VARIABLES.

use super::*;

impl Engine {
    pub(crate) async fn execute_alter_session(
        &self,
        session: &mut Session,
        set: bool,
        options: &KeyValueOptions,
    ) -> Result<QueryResult, EmulatorError> {
        // Setting `AUTOCOMMIT` commits an open transaction first, whatever the
        // new value is and even when it is the value already in effect
        // (`sql-reference/transactions`). `UNSET` changes the value too, so it is
        // treated the same way; only `SET` is documented.
        if options
            .options
            .iter()
            .any(|option| option.option_name.eq_ignore_ascii_case("AUTOCOMMIT"))
        {
            session.commit_transaction().await?;
        }
        // Validate the whole list first, then apply it: `ALTER SESSION SET
        // TIMEZONE = 'UTC', AUTOCOMMIT = FALSE` must not change the timezone and
        // then fail. A parameter this emulator does not implement is an error
        // rather than a silent no-op — Snowflake rejects a name that is not a
        // parameter, and accepting `AUTOCOMMIT = FALSE` while doing nothing is
        // worse than saying so.
        let mut to_apply: Vec<(String, String)> = Vec::with_capacity(options.options.len());
        for option in &options.options {
            let name = option.option_name.to_uppercase();
            let known = if set {
                let value = session_option_value(option).ok_or_else(|| {
                    EmulatorError::Sql(format!(
                        "ALTER SESSION SET {} requires a value",
                        option.option_name
                    ))
                })?;
                session.validate_parameter(&name, &value)?
            } else {
                Session::knows_parameter(&name)
            };
            if !known {
                return Err(EmulatorError::Unsupported(format!(
                    "the session parameter {name} is not implemented"
                )));
            }
            if set {
                // `validate_parameter` only accepted a name that has a value.
                if let Some(value) = session_option_value(option) {
                    to_apply.push((name, value));
                }
            }
        }
        for (name, value) in &to_apply {
            if !session.apply_parameter(name, value)? {
                return Err(EmulatorError::Unsupported(format!(
                    "the session parameter {name} is not implemented"
                )));
            }
        }
        if !set {
            for option in &options.options {
                let name = option.option_name.to_uppercase();
                session.reset_parameter(&name)?;
            }
        }
        Ok(QueryResult::status(
            Uuid::new_v4().to_string(),
            StatementKind::Unknown,
            "Statement executed successfully.",
        ))
    }

    pub(crate) async fn execute_set(
        &self,
        session: &mut Session,
        set: &Set,
        request: &ExecuteRequest<'_>,
    ) -> Result<QueryResult, EmulatorError> {
        let status = || {
            QueryResult::status(
                Uuid::new_v4().to_string(),
                StatementKind::Unknown,
                "Statement executed successfully.",
            )
        };
        match set {
            Set::SingleAssignment {
                scope,
                hivevar,
                variable,
                values,
            } => {
                if scope.is_some() || *hivevar {
                    return Err(EmulatorError::Unsupported(format!(
                        "SET statement is not supported: {set}"
                    )));
                }
                // `SET <name>` with no value is the engine-internal form of
                // `UNSET <name>` — see [`variables::unset_statement`].
                if values.is_empty() {
                    self.unset_variables(session, std::slice::from_ref(variable))
                        .await?;
                    return Ok(status());
                }
                let [value] = values.as_slice() else {
                    // `SET a = 1, b = 2` parses as one assignment with two values.
                    // Snowflake documents only the parenthesised multi-assignment,
                    // so point at it rather than reporting a value-count rule.
                    return Err(EmulatorError::Sql(
                    "SET assigns one value per variable; use SET (a, b) = (1, 2) to assign several at once"
                        .to_string(),
                ));
                };
                self.assign_variables(
                    session,
                    request,
                    std::slice::from_ref(variable),
                    std::slice::from_ref(value),
                )
                .await?;
                Ok(status())
            }
            // `SET (min, max) = (40, 70)`
            // (<https://docs.snowflake.com/en/sql-reference/sql/set>).
            Set::ParenthesizedAssignments { variables, values } => {
                if variables.len() != values.len() {
                    return Err(EmulatorError::Sql(format!(
                        "SET defines {} variable(s) but {} value(s) were given",
                        variables.len(),
                        values.len()
                    )));
                }
                self.assign_variables(session, request, variables, values)
                    .await?;
                Ok(status())
            }
            // MySQL's comma-separated form; Snowflake documents the
            // parenthesised one, and both assign the same way.
            Set::MultipleAssignments { assignments } => {
                let mut variables = Vec::with_capacity(assignments.len());
                let mut values = Vec::with_capacity(assignments.len());
                for assignment in assignments {
                    if assignment.scope.is_some() {
                        return Err(EmulatorError::Unsupported(format!(
                            "SET statement is not supported: {set}"
                        )));
                    }
                    variables.push(assignment.name.clone());
                    values.push(assignment.value.clone());
                }
                self.assign_variables(session, request, &variables, &values)
                    .await?;
                Ok(status())
            }
            Set::SetTimeZone { value, .. } => {
                let value = session_value_from_expr(value).ok_or_else(|| {
                    EmulatorError::Sql("SET TIME ZONE expects a value".to_string())
                })?;
                session.set_timezone(&value)?;
                Ok(status())
            }
            _ => Err(EmulatorError::Unsupported(format!(
                "SET statement is not supported: {set}"
            ))),
        }
    }

    /// Drop the variables `UNSET <name> [, …]` names.
    ///
    /// `UNSET AUTOCOMMIT` changes the value too, so it commits an open
    /// transaction first, exactly as `SET AUTOCOMMIT` does.
    pub(crate) async fn unset_variables(
        &self,
        session: &mut Session,
        variables: &[ObjectName],
    ) -> Result<(), EmulatorError> {
        let mut names = Vec::with_capacity(variables.len());
        for variable in variables {
            names.push(session_variable_name(variable)?);
        }
        if names
            .iter()
            .any(|name| name.eq_ignore_ascii_case("AUTOCOMMIT"))
        {
            session.commit_transaction().await?;
        }
        for variable in variables {
            let name = session_variable_name(variable)?;
            // `UNSET` of a name that was never set is a no-op, like `DROP … IF
            // EXISTS`: the docs only say the variable is dropped.
            session.variables.remove(&name);
        }
        Ok(())
    }

    /// `SET <name> = <expr>` (single, parenthesised, or comma-separated).
    ///
    /// A single assignment whose name is a session parameter keeps the parameter
    /// meaning — `SET TIMEZONE = 'UTC'` is how Snowflake's own examples spell
    /// `ALTER SESSION SET TIMEZONE`, and the two share one implementation here.
    /// Every other name defines a SQL variable.
    pub(crate) async fn assign_variables(
        &self,
        session: &mut Session,
        request: &ExecuteRequest<'_>,
        variables: &[ObjectName],
        values: &[SqlExpr],
    ) -> Result<(), EmulatorError> {
        let mut names = Vec::with_capacity(variables.len());
        for variable in variables {
            names.push(session_variable_name(variable)?);
        }
        if let ([name], [value]) = (names.as_slice(), values)
            && let Some(raw) = session_value_from_expr(value)
        {
            // `sql-reference/transactions`: setting `AUTOCOMMIT` commits an open
            // transaction first, whatever the new value is.
            if name.eq_ignore_ascii_case("AUTOCOMMIT") {
                session.commit_transaction().await?;
            }
            if session.apply_parameter(name, &raw)? {
                return Ok(());
            }
        }
        // "The value of the variable named max is set based on the old value of
        // min": every right-hand side is evaluated before the first assignment.
        let evaluated = self.evaluate_variables(session, request, values).await?;
        let now = chrono::Utc::now().timestamp_millis();
        for (name, (literal, text, type_name)) in names.into_iter().zip(evaluated) {
            match session.variables.get_mut(&name) {
                Some(existing) => existing.set_value(literal, text, type_name, now),
                None => {
                    session.variables.insert(
                        name,
                        variables::Variable::new(literal, text, type_name, now),
                    );
                }
            }
        }
        Ok(())
    }

    /// Evaluate `SET` right-hand sides with one `SELECT`, so a variable takes
    /// the type its expression produces (docs, `sql-reference/sql/set`).
    pub(crate) async fn evaluate_variables(
        &self,
        session: &mut Session,
        request: &ExecuteRequest<'_>,
        values: &[SqlExpr],
    ) -> Result<Vec<(SqlExpr, String, String)>, EmulatorError> {
        let projection = values
            .iter()
            .cloned()
            .map(SelectItem::UnnamedExpr)
            .collect::<Vec<_>>();
        let query = variables::select_statement(projection);
        let result = self
            .execute_query(session, &query, StatementKind::Select, request)
            .await?;
        let batch = result
            .batches
            .first()
            .ok_or_else(|| EmulatorError::Sql("SET did not produce a value".to_string()))?;
        if batch.num_rows() != 1 {
            return Err(EmulatorError::Sql(format!(
                "SET expects a single value, got {} rows",
                batch.num_rows()
            )));
        }
        let mut evaluated = Vec::with_capacity(values.len());
        for (index, column) in result.columns.iter().enumerate() {
            let array = batch.column(index);
            // `SELECT NULL` plans to a `Null` column. Arrow's `is_null` reports
            // false for a `NullArray`, so the column type is what decides here.
            let null = matches!(array.data_type(), DataType::Null) || array.is_null(0);
            let (kind, text) = if null {
                (variables::LiteralKind::Null, String::new())
            } else {
                let kind = variables::literal_kind(&column.wire_type)?;
                let text = variables::value_text(array.as_ref(), 0, &kind)?;
                (kind, text)
            };
            variables::check_value_size(&kind, &text)?;
            let (literal, type_name) = variables::literal_for(&kind, &text)?;
            evaluated.push((literal, text, type_name));
        }
        Ok(evaluated)
    }

    /// `SHOW VARIABLES [ LIKE '<pattern>' ]` — the variables of this session,
    /// by name (<https://docs.snowflake.com/en/sql-reference/sql/show-variables>).
    pub(crate) async fn show_variables(
        &self,
        session: &Session,
        filter: Option<&datafusion::sql::sqlparser::ast::ShowStatementFilter>,
    ) -> Result<QueryResult, EmulatorError> {
        let pattern = match filter {
            None => None,
            Some(datafusion::sql::sqlparser::ast::ShowStatementFilter::Like(pattern)) => {
                Some(pattern.clone())
            }
            Some(other) => {
                return Err(EmulatorError::Unsupported(format!(
                    "SHOW VARIABLES {other} is not supported"
                )));
            }
        };
        let utc = chrono::DateTime::from_timestamp_millis;
        let mut rows = Vec::with_capacity(session.variables.len());
        for (name, variable) in &session.variables {
            // "The filter uses case-insensitive pattern matching" (docs).
            if let Some(pattern) = &pattern
                && !str_semantics::like_match(name, pattern, None, true)
            {
                continue;
            }
            let created = utc(variable.created_on)
                .map(|time| show_timestamp(time, &session.timezone))
                .unwrap_or_default();
            let updated = utc(variable.updated_on)
                .map(|time| show_timestamp(time, &session.timezone))
                .unwrap_or_default();
            let value = if variable.type_name() == "variant" {
                crate::model::json::display_text(variable.text())
            } else {
                variable.text().to_string()
            };
            rows.push(vec![
                session.session_id.to_string(),
                created,
                updated,
                name.clone(),
                value,
                variable.type_name().to_string(),
                String::new(),
            ]);
            // `SHOW` returns "a maximum of ten thousand records"
            // (`sql-reference/sql/show-variables`, usage notes).
            if rows.len() == SHOW_ROW_LIMIT {
                break;
            }
        }
        Ok(string_result(
            StatementKind::Show,
            &[
                "session_id",
                "created_on",
                "updated_on",
                "name",
                "value",
                "type",
                "comment",
            ],
            rows,
        ))
    }
}

fn session_option_value(option: &KeyValueOption) -> Option<String> {
    match &option.option_value {
        KeyValueOptionKind::Single(value) => Some(sql_value_string(&value.value)),
        _ => None,
    }
}

fn session_value_from_expr(expr: &SqlExpr) -> Option<String> {
    match expr {
        SqlExpr::Value(value) => Some(sql_value_string(&value.value)),
        SqlExpr::Identifier(identifier) => Some(identifier.value.clone()),
        _ => None,
    }
}

/// "The command returns a maximum of ten thousand records" — the limit every
/// `SHOW` shares (`sql-reference/sql/show-variables`, usage notes).
const SHOW_ROW_LIMIT: usize = 10_000;

/// The upper-cased name a `SET`/`UNSET` assignment targets.
///
/// An unqualified name is a session variable; a qualified one is a schema
/// variable, which this emulator does not have
/// (<https://docs.snowflake.com/en/sql-reference/session-variables>).
fn session_variable_name(variable: &ObjectName) -> Result<String, EmulatorError> {
    let parts = ast_helpers::object_name_parts(variable);
    if parts.len() != 1 {
        return Err(EmulatorError::Unsupported(format!(
            "schema variables (`{variable}`) are not implemented"
        )));
    }
    // `$<name>` cannot carry a quoted name (`$"Mixed Case"` is not a placeholder),
    // so accepting `SET "Mixed Case" = 1` would define a variable nothing can
    // read. A quoted name that is already upper case is reachable through
    // `$<name>` all the same — the placeholder folds its name — so only the
    // spellings that folding would lose are refused.
    if variable.0.iter().any(|part| {
        matches!(part, ObjectNamePart::Identifier(ident)
            if ident.quote_style.is_some() && ident.value != ident.value.to_uppercase())
    }) {
        return Err(EmulatorError::Unsupported(format!(
            "quoted session variable names are not implemented: `{variable}` could not be referenced"
        )));
    }
    let name = parts[0].to_uppercase();
    variables::check_variable_name(&name)?;
    Ok(name)
}
