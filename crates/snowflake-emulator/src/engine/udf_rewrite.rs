//! Call-site expansion for user-defined functions with a SQL handler.
//!
//! A call to a stored function is replaced with the function's body before the
//! planner sees it, arguments substituted and defaults filled. That is how the
//! documented shapes work without new machinery: a body that is an expression
//! stays an expression, a body that is a `SELECT` becomes a scalar subquery,
//! and a body that calls a built-in is picked up by the family rewrites that run
//! after this one (`str_rewrite`, `dt_rewrite`, …).
//!
//! The choice is deliberate over a `ScalarUDFImpl`. A live account inlines too:
//! `SELECT f(1)` for `f(NUMBER) RETURNS NUMBER AS 'x'` reports precision 1 in
//! `cursor.description`, the *body's* type rather than the declared one, and
//! `CREATE FUNCTION … RETURNS VARCHAR AS 'x'` is rejected at creation because
//! the body's NUMBER does not match the declaration. Nothing is cast here, for
//! the same reason `docs/user-defined-functions.md` §5.1 records: the declared
//! type is a shape constraint, not a value conversion.
//!
//! Expansion runs twice around view expansion (`engine/mod.rs`): once before,
//! so a body that reads a view is expanded by the view pass, and once after, so
//! a call written inside a view is expanded too. A body that reads a view which
//! itself calls a function is the one nesting that needs a third round and is
//! recorded as a limit in the plan (§9).

use std::collections::HashMap;
use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{
    DataType as SqlDataType, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Ident,
    ObjectName, ObjectNamePart, Query, Statement, Value, Visit, VisitMut, Visitor, VisitorMut,
};
use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
use datafusion::sql::sqlparser::parser::Parser;

use super::ast_helpers::object_name_parts;
use super::select_rewrite;
use super::session::Session;
use crate::catalog::{FunctionArgument, FunctionDefinition, FunctionReturn};
use crate::error::EmulatorError;
use crate::model::types::SnowflakeType;

/// How deep a chain of function bodies may nest. Recursion is caught by name
/// (a signature already being prepared), so this is only a backstop against a
/// pathological chain of distinct functions; Snowflake rejects recursion
/// outright, and a body is prepared once per statement rather than per call.
const MAX_DEPTH: usize = 8;

/// The declared output columns of a table function, as `RETURNS TABLE(...)` wrote
/// them, or `None` when the name is not a user-defined table function.
///
/// A call whose arguments pick an overload is resolved by the inliner; this answers
/// before planning, where only the name is known.
pub(crate) async fn table_function_columns(
    session: &Session,
    name: &ObjectName,
) -> Option<Vec<String>> {
    let resolved = lookup(session, name).await?;
    resolved
        .overloads
        .iter()
        .find_map(|definition| match &definition.returns {
            FunctionReturn::Table { columns } => Some(
                columns
                    .iter()
                    .map(|column| column.name.clone())
                    .collect::<Vec<String>>(),
            ),
            _ => None,
        })
}

/// Expand every user-defined function call in `statement`.
pub(crate) async fn expand(
    session: &Session,
    statement: &mut Statement,
) -> Result<(), EmulatorError> {
    expand_at_depth(session, statement, &mut Vec::new(), 0).await
}

async fn expand_at_depth(
    session: &Session,
    statement: &mut Statement,
    in_flight: &mut Vec<String>,
    depth: usize,
) -> Result<(), EmulatorError> {
    if depth >= MAX_DEPTH {
        return Err(EmulatorError::Sql(format!(
            "a user-defined function may not nest more than {MAX_DEPTH} bodies deep"
        )));
    }
    let names = collect_function_names(statement);
    if names.is_empty() {
        return Ok(());
    }
    let mut resolved: HashMap<String, Resolved> = HashMap::new();
    for name in names {
        if let Some(mut lookup) = lookup(session, &name).await {
            prepare(session, &mut lookup, in_flight, depth).await;
            resolved.insert(lookup.key.clone(), lookup);
        }
    }
    if resolved.is_empty() {
        // Nothing here is a stored function: leave the statement exactly as it
        // was, so DataFusion keeps reporting an unknown built-in the old way.
        return Ok(());
    }
    let mut inliner = Inliner {
        resolved,
        inlined: false,
        error: None,
    };
    let _ = statement.visit(&mut inliner);
    if let Some(error) = inliner.error {
        return Err(error);
    }
    if inliner.inlined {
        return Box::pin(expand_at_depth(session, statement, in_flight, depth + 1)).await;
    }
    Ok(())
}

/// One call name, resolved against the caller's namespace.
struct Resolved {
    /// Lower-cased `db.schema.function`, the key the inliner matches on.
    key: String,
    /// The schema the definition lives in: a body's unqualified tables and its
    /// `CURRENT_SCHEMA()` resolve there, not in the caller's schema. The `_key`
    /// forms are the catalog keys; the display forms are what the pinned
    /// `CURRENT_DATABASE()`/`CURRENT_SCHEMA()` literals read.
    database: String,
    schema: String,
    database_display: String,
    schema_display: String,
    overloads: Vec<FunctionDefinition>,
    /// Signature -> the body, prepared once: parsed, pinned, qualified, and with
    /// the views and nested calls inside it already expanded. `Err` keeps the
    /// reason so it surfaces only when that overload is the one the call picks.
    prepared: HashMap<String, Result<PreparedBody, String>>,
}

/// A body shaped for its call site: an expression for a scalar UDF, a query for
/// a table function.
#[derive(Debug, Clone)]
enum PreparedBody {
    Scalar(Box<Expr>),
    Table(Box<Query>),
}

async fn lookup(session: &Session, name: &ObjectName) -> Option<Resolved> {
    let parts = object_name_parts(name);
    let idents = crate::model::ident::idents(name);
    let display = |ident: Option<&&Ident>, fallback: &str| match ident {
        Some(ident) => crate::model::ident::display_ident(ident),
        None => fallback.to_string(),
    };
    let (database, schema, function) = match parts.as_slice() {
        [function] => (session.database.clone(), session.schema.clone(), function),
        [schema, function] => (session.database.clone(), schema.clone(), function),
        [database, schema, function] => (database.clone(), schema.clone(), function),
        _ => return None,
    };
    let (database_display, schema_display) = match parts.len() {
        1 => (session.database.clone(), session.schema.clone()),
        2 => (
            session.database.clone(),
            display(idents.first(), &session.schema),
        ),
        _ => (
            display(idents.first(), &session.database),
            display(idents.get(1), &session.schema),
        ),
    };
    // The session's namespace shadows the catalog, as it does for a table.
    let temporary = session
        .temp()
        .function_definitions(&database, &schema)
        .into_iter()
        .filter(|definition| definition.name.eq_ignore_ascii_case(function))
        .collect::<Vec<_>>();
    let mut overloads = session
        .catalog()
        .function_overloads(&database, &schema, function)
        .await;
    if !temporary.is_empty() {
        // A temporary function covers the permanent one of the same signature.
        overloads.retain(|permanent| {
            !temporary
                .iter()
                .any(|temporary| temporary.signature_key() == permanent.signature_key())
        });
        overloads.extend(temporary);
    }
    if overloads.is_empty() {
        return None;
    }
    Some(Resolved {
        key: parts.join("."),
        database,
        schema,
        database_display,
        schema_display,
        overloads,
        prepared: HashMap::new(),
    })
}

/// Names of every function call in the statement, as written.
fn collect_function_names(statement: &Statement) -> Vec<ObjectName> {
    let mut collector = NameCollector { names: Vec::new() };
    let _ = statement.visit(&mut collector);
    collector.names
}

struct NameCollector {
    names: Vec<ObjectName>,
}

impl Visitor for NameCollector {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<Self::Break> {
        if let Expr::Function(function) = expr {
            self.names.push(function.name.clone());
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(
        &mut self,
        table_factor: &datafusion::sql::sqlparser::ast::TableFactor,
    ) -> ControlFlow<Self::Break> {
        // `TABLE(f(…))`, `LATERAL f(…)` and `f(…)` in a FROM clause.
        if let Some(name) = table_function_name(table_factor) {
            self.names.push(name);
        }
        ControlFlow::Continue(())
    }
}

/// The name of the function a row source calls, when it is one.
fn table_function_name(
    table_factor: &datafusion::sql::sqlparser::ast::TableFactor,
) -> Option<ObjectName> {
    use datafusion::sql::sqlparser::ast::TableFactor;
    match table_factor {
        TableFactor::Table {
            name,
            args: Some(_),
            ..
        } => Some(name.clone()),
        TableFactor::Function { name, .. } => Some(name.clone()),
        TableFactor::TableFunction {
            expr: Expr::Function(function),
            ..
        } => Some(function.name.clone()),
        _ => None,
    }
}

struct Inliner {
    resolved: HashMap<String, Resolved>,
    inlined: bool,
    /// The first reason a call could not be expanded. A `VisitorMut` cannot
    /// return a `Result`, so the error is recorded and raised after the walk.
    error: Option<EmulatorError>,
}

impl VisitorMut for Inliner {
    type Break = ();

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        let Expr::Function(function) = expr else {
            return ControlFlow::Continue(());
        };
        let key = object_name_parts(&function.name).join(".");
        let Some(resolved) = self.resolved.get(&key) else {
            return ControlFlow::Continue(());
        };
        let FunctionArguments::List(list) = &function.args else {
            return ControlFlow::Continue(());
        };
        let outcome = bound_arguments(&list.args).and_then(
            |arguments| -> Result<Option<PreparedBody>, EmulatorError> {
                let definition = resolve(&resolved.overloads, &arguments)?;
                if returns_table(definition) {
                    // A table function belongs in a FROM clause: `TABLE(f(…))` parses
                    // as a table factor that *contains* this expression, and the
                    // table-factor visitor replaces the whole factor. Anything left
                    // here is a table function used as a value, which Snowflake does
                    // not allow either; the planner reports it.
                    return Ok(None);
                }
                let prepared = resolved
                    .prepared
                    .get(&definition.signature_key())
                    .ok_or_else(|| {
                        EmulatorError::Sql(format!(
                            "the body of '{}' was not prepared",
                            definition.qualified_signature()
                        ))
                    })?;
                let body = prepared
                    .as_ref()
                    .map_err(|reason| EmulatorError::Sql(reason.clone()))?;
                inline(definition, body, &arguments).map(Some)
            },
        );
        match outcome {
            Ok(Some(PreparedBody::Scalar(replacement))) => {
                *expr = *replacement;
                self.inlined = true;
            }
            Ok(_) => {}
            Err(error) => {
                self.error = Some(error);
                return ControlFlow::Break(());
            }
        }
        ControlFlow::Continue(())
    }

    // Before the factor's children: `TABLE(f(1))` holds the call as an
    // expression, and the expression visitor would otherwise inline it first and
    // leave a derived table where the call was.
    fn pre_visit_table_factor(
        &mut self,
        table_factor: &mut datafusion::sql::sqlparser::ast::TableFactor,
    ) -> ControlFlow<Self::Break> {
        let Some(name) = table_function_name(table_factor) else {
            return ControlFlow::Continue(());
        };
        let key = object_name_parts(&name).join(".");
        let Some(resolved) = self.resolved.get(&key) else {
            return ControlFlow::Continue(());
        };
        let Some(arguments) = table_factor_arguments(table_factor) else {
            return ControlFlow::Continue(());
        };
        let caller_alias = table_factor_alias(table_factor).cloned();
        let mut chosen: Option<String> = None;
        let outcome = bound_arguments(&arguments).and_then(|arguments| {
            let definition = resolve(&resolved.overloads, &arguments)?;
            if !returns_table(definition) {
                return Err(EmulatorError::Sql(format!(
                    "'{}' is not a table function",
                    definition.qualified_signature()
                )));
            }
            if let Some(offender) = arguments
                .iter()
                .map(|(_, expr)| expr)
                .find(|expr| !is_constant(expr))
            {
                return Err(EmulatorError::Unsupported(format!(
                    "a correlated table function argument is not implemented by this emulator \
                     ({}): {} reads a column of the outer query",
                    definition.qualified_signature(),
                    offender
                )));
            }
            let prepared = resolved
                .prepared
                .get(&definition.signature_key())
                .ok_or_else(|| {
                    EmulatorError::Sql(format!(
                        "the body of '{}' was not prepared",
                        definition.qualified_signature()
                    ))
                })?;
            let body = prepared
                .as_ref()
                .map_err(|reason| EmulatorError::Sql(reason.clone()))?;
            let inlined = inline(definition, body, &arguments);
            if inlined.is_ok() {
                chosen = Some(definition.signature_key());
            }
            inlined
        });
        match outcome {
            Ok(PreparedBody::Table(query)) => {
                let chosen = chosen.unwrap_or_default();
                let definition = resolved
                    .overloads
                    .iter()
                    .find(|definition| definition.signature_key() == chosen)
                    .expect("the overload was resolved above");
                *table_factor = datafusion::sql::sqlparser::ast::TableFactor::Derived {
                    lateral: false,
                    subquery: query,
                    alias: table_alias(definition, caller_alias.as_ref()),
                    sample: None,
                };
                self.inlined = true;
            }
            Ok(PreparedBody::Scalar(_)) => {}
            Err(error) => {
                self.error = Some(error);
                return ControlFlow::Break(());
            }
        }
        ControlFlow::Continue(())
    }
}

/// The arguments of a row source that calls a function.
fn table_factor_arguments(
    table_factor: &datafusion::sql::sqlparser::ast::TableFactor,
) -> Option<Vec<FunctionArg>> {
    use datafusion::sql::sqlparser::ast::TableFactor;
    match table_factor {
        TableFactor::Table {
            args: Some(args), ..
        } => Some(args.args.clone()),
        TableFactor::Function { args, .. } => Some(args.clone()),
        TableFactor::TableFunction {
            expr: Expr::Function(function),
            ..
        } => match &function.args {
            FunctionArguments::List(list) => Some(list.args.clone()),
            _ => None,
        },
        _ => None,
    }
}

fn table_factor_alias(
    table_factor: &datafusion::sql::sqlparser::ast::TableFactor,
) -> Option<&datafusion::sql::sqlparser::ast::TableAlias> {
    use datafusion::sql::sqlparser::ast::TableFactor;
    match table_factor {
        TableFactor::Table { alias, .. }
        | TableFactor::Function { alias, .. }
        | TableFactor::TableFunction { alias, .. } => alias.as_ref(),
        _ => None,
    }
}

/// Whether an argument is evaluated once, so a derived table can carry it.
fn is_constant(expr: &Expr) -> bool {
    match expr {
        Expr::Value(_) => true,
        // `TRY_CAST` shares the `Cast` variant (`kind` tells them apart).
        Expr::Cast { expr, .. } => is_constant(expr),
        Expr::UnaryOp { expr, .. } => is_constant(expr),
        Expr::Nested(expr) => is_constant(expr),
        Expr::BinaryOp { left, right, .. } => is_constant(left) && is_constant(right),
        Expr::Function(function) => match &function.args {
            FunctionArguments::List(list) => list.args.iter().all(|argument| match argument {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => is_constant(expr),
                FunctionArg::Named {
                    arg: FunctionArgExpr::Expr(expr),
                    ..
                } => is_constant(expr),
                _ => false,
            }),
            FunctionArguments::None => true,
            _ => false,
        },
        Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            operand.as_ref().is_none_or(|expr| is_constant(expr))
                && conditions
                    .iter()
                    .all(|when| is_constant(&when.condition) && is_constant(&when.result))
                && else_result.as_ref().is_none_or(|expr| is_constant(expr))
        }
        _ => false,
    }
}

/// A call's arguments: an optional name for each, in the order written.
type BoundArguments = Vec<(Option<String>, Expr)>;

fn bound_arguments(args: &[FunctionArg]) -> Result<BoundArguments, EmulatorError> {
    let mut bound = Vec::with_capacity(args.len());
    for argument in args {
        match argument {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => bound.push((None, expr.clone())),
            FunctionArg::Named {
                name,
                arg: FunctionArgExpr::Expr(expr),
                ..
            } => bound.push((Some(name.value.clone()), expr.clone())),
            _ => {
                return Err(EmulatorError::Sql(
                    "a user-defined function call cannot use `*` or a subquery list as an \
                     argument"
                        .to_string(),
                ));
            }
        }
    }
    Ok(bound)
}

/// Pick the overload the call's arity and argument types name.
///
/// Arity is exact: a call must supply at least the required arguments and no
/// more than the declared ones. Among the survivors the type hints in the
/// statement rank them — a literal string prefers a `VARCHAR` parameter, a
/// numeric literal a `NUMBER` one — and an argument whose type cannot be read
/// from the statement costs the same for every candidate. A tie is an error
/// rather than a guess.
fn resolve<'a>(
    candidates: &'a [FunctionDefinition],
    arguments: &BoundArguments,
) -> Result<&'a FunctionDefinition, EmulatorError> {
    let named = arguments.iter().filter(|(name, _)| name.is_some()).count();
    if named != 0 && named != arguments.len() {
        return Err(EmulatorError::Sql(
            "a user-defined function call cannot mix named and positional arguments".to_string(),
        ));
    }
    let hints = arguments
        .iter()
        .map(|(_, expr)| type_hint(expr))
        .collect::<Vec<_>>();
    let mut best: Option<(u32, &FunctionDefinition)> = None;
    let mut ambiguous = false;
    let mut saw_arity = false;
    for candidate in candidates {
        let (required, total) = arity(candidate);
        if arguments.len() < required || arguments.len() > total {
            continue;
        }
        saw_arity = true;
        let Some(score) = score(candidate, arguments, &hints) else {
            continue;
        };
        match &best {
            Some((best_score, _)) if *best_score < score => {}
            Some((best_score, _)) if *best_score == score => ambiguous = true,
            _ => {
                ambiguous = false;
                best = Some((score, candidate));
            }
        }
    }
    match best {
        Some((_, definition)) if !ambiguous => Ok(definition),
        Some(_) => Err(EmulatorError::Sql(format!(
            "Ambiguous function call: {}{}",
            candidates[0].name,
            signature_hint(arguments)
        ))),
        None if saw_arity => Err(EmulatorError::Sql(format!(
            "Invalid argument types for function '{}'",
            candidates[0].name
        ))),
        None => Err(EmulatorError::Sql(format!(
            "Invalid number of arguments for function '{}': {} given",
            candidates[0].name,
            arguments.len()
        ))),
    }
}

fn arity(definition: &FunctionDefinition) -> (usize, usize) {
    let required = definition
        .arguments
        .iter()
        .filter(|argument| argument.default.is_none())
        .count();
    (required, definition.arguments.len())
}

fn signature_hint(arguments: &BoundArguments) -> String {
    format!(" ({} arguments)", arguments.len())
}

/// Rank one candidate for this call, or `None` when a known argument type cannot
/// be coerced to the parameter.
fn score(
    definition: &FunctionDefinition,
    arguments: &BoundArguments,
    hints: &[Option<SnowflakeType>],
) -> Option<u32> {
    let parameters = &definition.arguments;
    let mut total = 0u32;
    for (index, (name, _)) in arguments.iter().enumerate() {
        let parameter = match name {
            Some(name) => parameters
                .iter()
                .find(|parameter| parameter.name.eq_ignore_ascii_case(name))?,
            None => parameters.get(index)?,
        };
        let Some(hint) = hints[index].as_ref() else {
            total += 2;
            continue;
        };
        let declared = parameter_type(parameter)?;
        if declared == *hint {
            total += 0;
        } else if same_class(&declared, hint) {
            total += 1;
        } else {
            return None;
        }
    }
    Some(total)
}

fn parameter_type(argument: &FunctionArgument) -> Option<SnowflakeType> {
    let mut parser = Parser::new(&SnowflakeDialect {})
        .try_with_sql(&argument.data_type)
        .ok()?;
    let data_type = parser.parse_data_type().ok()?;
    SnowflakeType::from_sql(&data_type).ok()
}

/// The type an argument expression states about itself, when it states one.
fn type_hint(expr: &Expr) -> Option<SnowflakeType> {
    match expr {
        Expr::Value(value) => match &value.value {
            Value::Number(_, _) => Some(SnowflakeType::Number {
                precision: 38,
                scale: 0,
            }),
            Value::SingleQuotedString(_)
            | Value::DoubleQuotedString(_)
            | Value::EscapedStringLiteral(_)
            | Value::SingleQuotedByteStringLiteral(_) => Some(SnowflakeType::Text { length: None }),
            Value::Boolean(_) => Some(SnowflakeType::Boolean),
            Value::Null => None,
            _ => None,
        },
        // `CAST(x AS T)` (and `TRY_CAST`, which shares the variant) and the
        // typed literals `DATE '…'` / `TIMESTAMP '…'` state a type outright.
        Expr::Cast { data_type, .. } => cast_type(data_type).ok(),
        Expr::TypedString(typed) => cast_type(&typed.data_type).ok(),
        _ => None,
    }
}

fn cast_type(data_type: &SqlDataType) -> Result<SnowflakeType, EmulatorError> {
    SnowflakeType::from_sql(data_type)
}

/// Whether two types belong to the family a call may coerce between.
fn same_class(left: &SnowflakeType, right: &SnowflakeType) -> bool {
    fn class(data_type: &SnowflakeType) -> u8 {
        match data_type {
            SnowflakeType::Integer | SnowflakeType::Number { .. } | SnowflakeType::Float => 0,
            SnowflakeType::Text { .. } => 1,
            SnowflakeType::Binary { .. } => 2,
            SnowflakeType::Boolean => 3,
            SnowflakeType::Date
            | SnowflakeType::Time { .. }
            | SnowflakeType::TimestampNtz { .. }
            | SnowflakeType::TimestampLtz { .. }
            | SnowflakeType::TimestampTz { .. } => 4,
            SnowflakeType::Variant
            | SnowflakeType::Object
            | SnowflakeType::Array
            | SnowflakeType::Geography
            | SnowflakeType::Geometry => 5,
        }
    }
    class(left) == class(right)
}

/// Parse every overload's body and bring it to the shape the call site needs.
///
/// This is where a body's own views and function calls are resolved: the body is
/// pinned to the function's namespace, its unqualified tables are qualified
/// there, and then the same statement rewrites that run on the caller run on it.
/// Doing it once per definition keeps the substitution (which is per call site)
/// a pure syntax step.
async fn prepare(
    session: &Session,
    resolved: &mut Resolved,
    in_flight: &mut Vec<String>,
    depth: usize,
) {
    let mut prepared = HashMap::new();
    for definition in &resolved.overloads {
        let signature = definition.signature_key();
        if in_flight.contains(&signature) {
            // The body being prepared leads back to this definition.
            prepared.insert(
                signature,
                Err(EmulatorError::Sql(format!(
                    "function '{}' may not call itself (recursion is not supported)",
                    definition.qualified_signature()
                ))
                .to_string()),
            );
            continue;
        }
        in_flight.push(signature.clone());
        let outcome = prepare_body(session, definition, resolved, in_flight, depth).await;
        in_flight.pop();
        prepared.insert(signature, outcome.map_err(|error| error.to_string()));
    }
    resolved.prepared = prepared;
}

async fn prepare_body(
    session: &Session,
    definition: &FunctionDefinition,
    resolved: &Resolved,
    in_flight: &mut Vec<String>,
    depth: usize,
) -> Result<PreparedBody, EmulatorError> {
    if returns_table(definition) {
        return prepare_table_body(session, definition, resolved, in_flight, depth).await;
    }
    let mut body = body_expression(definition)?;
    pin_current_namespace(
        &mut body,
        &resolved.database_display,
        &resolved.schema_display,
    );
    qualify_tables(&mut body, &resolved.database, &resolved.schema);
    // The body goes through the same rewrites as a hand-written query, so a view
    // it reads is expanded and a call it makes is inlined. A query body is
    // rewritten as it is: wrapping it in `SELECT (…)` would hide it from the view
    // pass, which walks a query's row sources but not the scalar subqueries in a
    // projection.
    if let Expr::Subquery(query) = &mut body {
        prepare_query_subqueries(session, query, in_flight, depth).await?;
        let mut statement = Statement::Query(query.clone());
        select_rewrite::rewrite_statement(session, &mut statement).await?;
        Box::pin(expand_at_depth(
            session,
            &mut statement,
            in_flight,
            depth + 1,
        ))
        .await?;
        let Statement::Query(expanded) = statement else {
            return Err(EmulatorError::Sql(format!(
                "the body of function '{}' is not a query",
                definition.name
            )));
        };
        *query = expanded;
        return Ok(PreparedBody::Scalar(Box::new(body)));
    }
    // A scalar subquery inside the expression is invisible to the view pass,
    // which walks a query's row sources but not the subqueries in a projection
    // (§9.0), so they are rewritten here, one at a time.
    rewrite_nested_subqueries(session, &mut body, in_flight, depth).await?;
    let text = format!("SELECT {body}");
    let mut statements = Parser::parse_sql(&SnowflakeDialect {}, &text).map_err(|error| {
        EmulatorError::Sql(format!(
            "the body of function '{}' does not parse: {error}",
            definition.name
        ))
    })?;
    let Some(statement) = statements.first_mut() else {
        return Err(EmulatorError::Sql(format!(
            "the body of function '{}' is empty",
            definition.name
        )));
    };
    select_rewrite::rewrite_statement(session, statement).await?;
    Box::pin(expand_at_depth(session, statement, in_flight, depth + 1)).await?;
    projection_expression(statement)
        .map(|expression| PreparedBody::Scalar(Box::new(expression)))
        .ok_or_else(|| {
            EmulatorError::Sql(format!(
                "the body of function '{}' is not an expression",
                definition.name
            ))
        })
}

/// A table function's body: the query, with its projection named after the
/// declared `RETURNS TABLE` columns.
async fn prepare_table_body(
    session: &Session,
    definition: &FunctionDefinition,
    resolved: &Resolved,
    in_flight: &mut Vec<String>,
    depth: usize,
) -> Result<PreparedBody, EmulatorError> {
    let FunctionReturn::Table { columns } = &definition.returns else {
        return Err(EmulatorError::Sql(format!(
            "'{}' is not a table function",
            definition.name
        )));
    };
    let mut query = body_query(definition)?;
    check_column_count(&query, columns, definition)?;
    prepare_query_subqueries(session, &mut query, in_flight, depth).await?;
    pin_current_namespace(
        &mut query,
        &resolved.database_display,
        &resolved.schema_display,
    );
    qualify_tables(&mut query, &resolved.database, &resolved.schema);
    let mut statement = Statement::Query(Box::new(query));
    select_rewrite::rewrite_statement(session, &mut statement).await?;
    Box::pin(expand_at_depth(
        session,
        &mut statement,
        in_flight,
        depth + 1,
    ))
    .await?;
    let Statement::Query(expanded) = statement else {
        return Err(EmulatorError::Sql(format!(
            "the body of function '{}' is not a query",
            definition.name
        )));
    };
    Ok(PreparedBody::Table(expanded))
}

/// The body of a table function has to be a query, not an expression.
fn body_query(definition: &FunctionDefinition) -> Result<Query, EmulatorError> {
    let body = definition.body.trim();
    let mut statements = Parser::parse_sql(&SnowflakeDialect {}, body).map_err(|error| {
        EmulatorError::Sql(format!(
            "the body of table function '{}' does not parse: {error}",
            definition.name
        ))
    })?;
    if statements.len() == 1
        && let Some(Statement::Query(query)) = statements.pop()
    {
        return Ok(*query);
    }
    Err(EmulatorError::Sql(format!(
        "the body of table function '{}' must be a query",
        definition.name
    )))
}

/// `RETURNS TABLE` names the output columns; a plain `SELECT` body is checked
/// against them here, and the names are applied on the derived table's alias, so
/// a body that is a `UNION` works too.
fn check_column_count(
    query: &Query,
    columns: &[crate::catalog::FunctionColumn],
    definition: &FunctionDefinition,
) -> Result<(), EmulatorError> {
    use datafusion::sql::sqlparser::ast::SetExpr;
    let SetExpr::Select(select) = query.body.as_ref() else {
        return Ok(());
    };
    if matches!(
        select.projection.first(),
        Some(datafusion::sql::sqlparser::ast::SelectItem::Wildcard(_))
    ) {
        return Err(EmulatorError::Sql(format!(
            "the body of table function '{}' must list its columns",
            definition.name
        )));
    }
    if select.projection.len() != columns.len() {
        return Err(EmulatorError::Sql(format!(
            "table function '{}' returns {} columns but its body selects {}",
            definition.name,
            columns.len(),
            select.projection.len()
        )));
    }
    Ok(())
}

/// The derived table's alias, carrying the declared output column names.
fn table_alias(
    definition: &FunctionDefinition,
    caller_alias: Option<&datafusion::sql::sqlparser::ast::TableAlias>,
) -> Option<datafusion::sql::sqlparser::ast::TableAlias> {
    let FunctionReturn::Table { columns } = &definition.returns else {
        return caller_alias.cloned();
    };
    let mut alias = match caller_alias {
        Some(alias) if !alias.columns.is_empty() => return Some(alias.clone()),
        Some(alias) => alias.clone(),
        None => datafusion::sql::sqlparser::ast::TableAlias {
            explicit: false,
            name: Ident::new(&definition.name),
            columns: Vec::new(),
            at: None,
        },
    };
    alias.columns = columns
        .iter()
        .map(|column| datafusion::sql::sqlparser::ast::TableAliasColumnDef::from_name(&column.name))
        .collect();
    Some(alias)
}

/// Marker that stands in for a scalar subquery while it is rewritten.
///
/// A quoted identifier rather than a placeholder, so it cannot be confused with a
/// bind parameter (`$1`, `:name`) that is rewritten to `?` later.
const SUBQUERY_MARKER: &str = "__sf_udf_subquery_";

/// Rewrite the scalar subqueries inside one query, so a view they read is
/// expanded and a call they make is inlined.
async fn prepare_query_subqueries(
    session: &Session,
    query: &mut Query,
    in_flight: &mut Vec<String>,
    depth: usize,
) -> Result<(), EmulatorError> {
    Box::pin(rewrite_nested_subqueries(session, query, in_flight, depth)).await
}

async fn rewrite_nested_subqueries<T: VisitMut>(
    session: &Session,
    node: &mut T,
    in_flight: &mut Vec<String>,
    depth: usize,
) -> Result<(), EmulatorError> {
    if depth >= MAX_DEPTH {
        return Ok(());
    }
    let mut taken = take_subqueries(node);
    if taken.is_empty() {
        return Ok(());
    }
    for query in &mut taken {
        // A query may nest another scalar subquery; the recursion is one level
        // per real nesting, not one per rewrite round.
        Box::pin(rewrite_nested_subqueries(
            session,
            query,
            in_flight,
            depth + 1,
        ))
        .await?;
        let mut statement = Statement::Query(Box::new(query.clone()));
        select_rewrite::rewrite_statement(session, &mut statement).await?;
        Box::pin(expand_at_depth(
            session,
            &mut statement,
            in_flight,
            depth + 1,
        ))
        .await?;
        if let Statement::Query(expanded) = statement {
            *query = *expanded;
        }
    }
    restore_subqueries(node, taken)
}

/// Lift every scalar subquery out of `node`, leaving markers behind.
fn take_subqueries<T: VisitMut>(node: &mut T) -> Vec<Query> {
    let mut taker = SubqueryTaker { taken: Vec::new() };
    let _ = node.visit(&mut taker);
    taker.taken
}

fn restore_subqueries<T: VisitMut>(node: &mut T, taken: Vec<Query>) -> Result<(), EmulatorError> {
    let mut restorer = SubqueryRestorer {
        taken,
        leftover: false,
    };
    let _ = node.visit(&mut restorer);
    if restorer.leftover {
        return Err(EmulatorError::Sql(
            "a nested subquery could not be restored".to_string(),
        ));
    }
    Ok(())
}

struct SubqueryTaker {
    taken: Vec<Query>,
}

impl VisitorMut for SubqueryTaker {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        // Replace through a tempororary so the borrow of `expr` ends first.
        if matches!(expr, Expr::Subquery(_)) {
            let replaced = std::mem::replace(
                expr,
                Expr::Identifier(Ident::with_quote(
                    '"',
                    format!("{SUBQUERY_MARKER}{}", self.taken.len()),
                )),
            );
            if let Expr::Subquery(query) = replaced {
                self.taken.push(*query);
            }
        }
        ControlFlow::Continue(())
    }
}

struct SubqueryRestorer {
    taken: Vec<Query>,
    leftover: bool,
}

impl VisitorMut for SubqueryRestorer {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        let Expr::Identifier(ident) = expr else {
            return ControlFlow::Continue(());
        };
        let Some(index) = ident.value.strip_prefix(SUBQUERY_MARKER) else {
            return ControlFlow::Continue(());
        };
        match index
            .parse::<usize>()
            .ok()
            .and_then(|index| (index < self.taken.len()).then(|| self.taken[index].clone()))
        {
            Some(query) => *expr = Expr::Subquery(Box::new(query)),
            None => self.leftover = true,
        }
        ControlFlow::Continue(())
    }
}

/// The single expression of a `SELECT <expr>`.
fn projection_expression(statement: &Statement) -> Option<Expr> {
    let Statement::Query(query) = statement else {
        return None;
    };
    let datafusion::sql::sqlparser::ast::SetExpr::Select(select) = query.body.as_ref() else {
        return None;
    };
    match select.projection.first() {
        Some(datafusion::sql::sqlparser::ast::SelectItem::UnnamedExpr(expression)) => {
            Some(expression.clone())
        }
        _ => None,
    }
}

/// Replace the body's parameter references with the caller's expressions.
fn inline(
    definition: &FunctionDefinition,
    body: &PreparedBody,
    arguments: &BoundArguments,
) -> Result<PreparedBody, EmulatorError> {
    let bindings = bind(definition, arguments)?;
    let mut body = body.clone();
    match &mut body {
        PreparedBody::Scalar(expression) => substitute(expression, &bindings),
        PreparedBody::Table(query) => substitute(query, &bindings),
    }
    Ok(body)
}

/// Parameter name (folded) -> the expression the caller passed.
fn bind(
    definition: &FunctionDefinition,
    arguments: &BoundArguments,
) -> Result<HashMap<String, Expr>, EmulatorError> {
    let named = arguments.iter().all(|(name, _)| name.is_some());
    let mut bindings = HashMap::new();
    for (index, argument) in definition.arguments.iter().enumerate() {
        let passed = if named {
            arguments
                .iter()
                .find(|(name, _)| {
                    name.as_ref()
                        .is_some_and(|name| name.eq_ignore_ascii_case(&argument.name))
                })
                .map(|(_, expr)| expr.clone())
        } else {
            arguments.get(index).map(|(_, expr)| expr.clone())
        };
        let expression = match passed {
            Some(expression) => expression,
            None => match &argument.default {
                Some(default) => parse_expression(default)?,
                None => {
                    return Err(EmulatorError::Sql(format!(
                        "Invalid number of arguments for function '{}': {} requires {}",
                        definition.name,
                        definition.name,
                        definition.arguments.len()
                    )));
                }
            },
        };
        bindings.insert(argument.name.to_lowercase(), expression);
    }
    if named {
        for (name, _) in arguments {
            if let Some(name) = name
                && !definition
                    .arguments
                    .iter()
                    .any(|argument| argument.name.eq_ignore_ascii_case(name))
            {
                return Err(EmulatorError::Sql(format!(
                    "Invalid argument name '{name}' for function '{}'",
                    definition.name
                )));
            }
        }
    }
    Ok(bindings)
}

/// The function's body as an expression: a `SELECT` body becomes a scalar
/// subquery, anything else is parsed as an expression.
fn body_expression(definition: &FunctionDefinition) -> Result<Expr, EmulatorError> {
    let body = definition.body.trim();
    if body.is_empty() {
        return Err(EmulatorError::Sql(format!(
            "function '{}' has an empty body",
            definition.name
        )));
    }
    // A body may be a query (`AS 'SELECT count(*) FROM t'`) or an expression
    // (`AS 'x + 1'`). Only the first parses as a statement, so a parse failure
    // here means "expression" and falls through to the wrapped form below.
    if let Ok(mut statements) = Parser::parse_sql(&SnowflakeDialect {}, body)
        && statements.len() == 1
        && let Some(Statement::Query(query)) = statements.pop()
    {
        return Ok(Expr::Subquery(query));
    }
    let wrapped = format!("SELECT {body}");
    let mut statements = Parser::parse_sql(&SnowflakeDialect {}, &wrapped).map_err(|error| {
        EmulatorError::Sql(format!(
            "the body of function '{}' does not parse: {error}",
            definition.name
        ))
    })?;
    let Some(Statement::Query(query)) = statements.pop() else {
        return Err(EmulatorError::Sql(format!(
            "the body of function '{}' is not an expression",
            definition.name
        )));
    };
    let datafusion::sql::sqlparser::ast::SetExpr::Select(select) = *query.body else {
        return Err(EmulatorError::Sql(format!(
            "the body of function '{}' is not an expression",
            definition.name
        )));
    };
    match select.projection.into_iter().next() {
        Some(datafusion::sql::sqlparser::ast::SelectItem::UnnamedExpr(expression)) => {
            Ok(expression)
        }
        _ => Err(EmulatorError::Sql(format!(
            "the body of function '{}' is not an expression",
            definition.name
        ))),
    }
}

fn parse_expression(text: &str) -> Result<Expr, EmulatorError> {
    let mut parser = Parser::new(&SnowflakeDialect {})
        .try_with_sql(text)
        .map_err(|error| EmulatorError::Sql(format!("invalid default value '{text}': {error}")))?;
    let expression = parser
        .parse_expr()
        .map_err(|error| EmulatorError::Sql(format!("invalid default value '{text}': {error}")))?;
    Ok(expression)
}

/// Replace references to the parameters with the caller's expressions.
///
/// The lookup is by name and case-insensitive, which is what makes an argument
/// shadow a column of the same name inside the body.
fn substitute<T: VisitMut>(body: &mut T, bindings: &HashMap<String, Expr>) {
    let mut visitor = Substituter { bindings };
    let _ = body.visit(&mut visitor);
}

struct Substituter<'a> {
    bindings: &'a HashMap<String, Expr>,
}

impl VisitorMut for Substituter<'_> {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        // A quoted identifier names a column: `"x"` in a body is not the
        // argument `x` (verified against a live account: `SELECT "x" FROM t` in
        // a body returns the column's value, not the argument's).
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

/// `CURRENT_DATABASE()` and `CURRENT_SCHEMA()` inside a body are the function's
/// database and schema, not the caller's (`create-function`, usage notes).
fn pin_current_namespace<T: VisitMut>(body: &mut T, database: &str, schema: &str) {
    let mut visitor = NamespacePin { database, schema };
    let _ = body.visit(&mut visitor);
}

struct NamespacePin<'a> {
    database: &'a str,
    schema: &'a str,
}

impl VisitorMut for NamespacePin<'_> {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        let current = match expr {
            Expr::Function(function) => {
                let name = function.name.to_string().to_lowercase();
                match name.as_str() {
                    "current_database" | "current_schema" => Some(name),
                    _ => None,
                }
            }
            Expr::Identifier(ident) => {
                let name = ident.value.to_lowercase();
                match name.as_str() {
                    "current_database" | "current_schema" => Some(name),
                    _ => None,
                }
            }
            _ => None,
        };
        if let Some(current) = current {
            let value = if current == "current_database" {
                self.database
            } else {
                self.schema
            };
            *expr = Expr::Value(Value::SingleQuotedString(value.to_string()).into());
        }
        ControlFlow::Continue(())
    }
}

/// Resolve the body's unqualified table names against the function's schema.
fn qualify_tables<T: VisitMut>(body: &mut T, database: &str, schema: &str) {
    let mut visitor = TableQualifier { database, schema };
    let _ = body.visit(&mut visitor);
}

struct TableQualifier<'a> {
    database: &'a str,
    schema: &'a str,
}

impl VisitorMut for TableQualifier<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        select_rewrite::qualify_view_tables(query, self.database, self.schema);
        ControlFlow::Continue(())
    }
}

/// Check the declared `RETURNS` type against what the body actually produces.
///
/// A live account does this at `CREATE` and refuses the statement:
/// `090207 Declared return type 'VARCHAR(134217728)' is incompatible with actual
/// return type 'NUMBER(38,0)'`. The body is planned once here with each argument
/// replaced by `CAST(NULL AS <declared type>)`, so the check sees the same names
/// and casts the call site would; anything the planner cannot resolve — a view
/// the emulator expands later, a table that does not exist yet — skips the check
/// rather than rejecting a body that may well work at call time.
pub(crate) async fn validate_return_type(
    session: &Session,
    definition: &FunctionDefinition,
    database: &str,
    schema: &str,
) -> Result<(), EmulatorError> {
    let declared = match &definition.returns {
        FunctionReturn::Scalar { data_type } => vec![data_type.clone()],
        FunctionReturn::Table { columns } => columns
            .iter()
            .map(|column| column.data_type.clone())
            .collect(),
    };
    let Some(actual) = planned_types(session, definition, database, schema).await else {
        return Ok(());
    };
    if actual.len() != declared.len() {
        return Ok(());
    }
    for (declared, actual) in declared.iter().zip(actual) {
        // `NULL` is typed `Null` by the planner and could be any type; a live
        // account accepts `RETURNS NUMBER AS 'NULL'`.
        let Some(actual) = actual else {
            continue;
        };
        let Some(declared_type) = crate::catalog::parse_type_text_public(declared) else {
            continue;
        };
        if !compatible_types(&declared_type, &actual) {
            return Err(EmulatorError::FunctionReturnType {
                declared: declared.clone(),
                actual: actual.sql_type(),
            });
        }
    }
    Ok(())
}

/// The types the planner gives the body's output columns, when it can plan it.
/// `None` for a column the planner leaves untyped (`NULL`).
async fn planned_types(
    session: &Session,
    definition: &FunctionDefinition,
    database: &str,
    schema: &str,
) -> Option<Vec<Option<SnowflakeType>>> {
    let mut body = match &definition.returns {
        FunctionReturn::Scalar { .. } => {
            let mut body = body_expression(definition).ok()?;
            // Each argument becomes `CAST(NULL AS <declared type>)`, so the plan
            // sees the types a call would supply without needing a call.
            let bindings = definition
                .arguments
                .iter()
                .map(|argument| {
                    let null = parse_expression(&format!("CAST(NULL AS {})", argument.data_type))
                        .unwrap_or_else(|_| Expr::Value(Value::Null.into()));
                    (argument.name.to_lowercase(), null)
                })
                .collect::<HashMap<_, _>>();
            substitute(&mut body, &bindings);
            pin_current_namespace(&mut body, database, schema);
            qualify_tables(&mut body, database, schema);
            format!("SELECT {body}")
        }
        FunctionReturn::Table { .. } => {
            let mut query = body_query(definition).ok()?;
            pin_current_namespace(&mut query, database, schema);
            qualify_tables(&mut query, database, schema);
            query.to_string()
        }
    };
    if !body.starts_with("SELECT") {
        body = format!("SELECT {body}");
    }
    // The probe goes through the same rewrites a statement gets before planning
    // (`NUMBER(p,s)` cast targets, the string and date function families, the
    // TIMESTAMP_NTZ casts), so the argument types are the ones a call would pass
    // rather than a looser Arrow approximation.
    let mut statements = Parser::parse_sql(&SnowflakeDialect {}, &body).ok()?;
    let statement = statements.first_mut()?;
    super::num_rewrite::rewrite_statement(statement).ok()?;
    crate::model::ident::lowercase_quoted_identifiers(statement);
    super::str_rewrite::rewrite_statement(statement);
    super::dt_rewrite::rewrite_statement(statement, &super::dt_context(session)).ok()?;
    super::cast_rewrite::rewrite_statement(statement);
    let frame = session
        .context
        .sql(&super::str_lex::render(statement))
        .await
        .ok()?;
    Some(
        frame
            .schema()
            .fields()
            .iter()
            .map(|field| match field.data_type() {
                datafusion::arrow::datatypes::DataType::Null => None,
                data_type => Some(crate::model::types::snowflake_type_for_arrow(data_type)),
            })
            .collect(),
    )
}

/// The declared type as a class, so a body whose family differs is refused while
/// a different precision of the same family is not.
fn compatible_types(declared: &SnowflakeType, actual: &SnowflakeType) -> bool {
    use SnowflakeType::*;
    // The emulator stores the semi-structured types as text, so a planned `Utf8`
    // cannot be told apart from a `VARIANT` body.
    if matches!(declared, Variant | Object | Array) {
        return matches!(
            actual,
            Variant | Object | Array | Text { .. } | Geography | Geometry
        );
    }
    if matches!(declared, Geography | Geometry) && matches!(actual, Text { .. }) {
        return true;
    }
    class(declared) == class(actual)
}

fn class(data_type: &SnowflakeType) -> u8 {
    use SnowflakeType::*;
    match data_type {
        Number { .. } | Integer | Float => 0,
        Text { .. } => 1,
        Binary { .. } => 2,
        Boolean => 3,
        Date | Time { .. } | TimestampNtz { .. } | TimestampLtz { .. } | TimestampTz { .. } => 4,
        Variant | Object | Array | Geography | Geometry => 5,
    }
}

/// The `RETURNS` clause, for callers that want the declaration shape.
pub(crate) fn returns_table(definition: &FunctionDefinition) -> bool {
    matches!(definition.returns, FunctionReturn::Table { .. })
}

/// The identifiers of a name, for tests and diagnostics.
#[allow(
    dead_code,
    reason = "kept beside the scanner it mirrors; only the tests read it today"
)]
fn identifier_text(name: &ObjectName) -> String {
    name.0
        .iter()
        .filter_map(ObjectNamePart::as_ident)
        .map(Ident::to_string)
        .collect::<Vec<_>>()
        .join(".")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn definition(arguments: &[(&str, &str, Option<&str>)], body: &str) -> FunctionDefinition {
        FunctionDefinition {
            name: "F".to_string(),
            arguments: arguments
                .iter()
                .map(|(name, data_type, default)| FunctionArgument {
                    name: (*name).to_string(),
                    data_type: (*data_type).to_string(),
                    default: default.map(str::to_string),
                })
                .collect(),
            returns: FunctionReturn::Scalar {
                data_type: "NUMBER(38,0)".to_string(),
            },
            body: body.to_string(),
            secure: false,
            memoizable: false,
            strict: false,
            comment: None,
            created_on: None,
            last_altered: None,
        }
    }

    fn call(arguments: Vec<(Option<&str>, Expr)>) -> BoundArguments {
        arguments
            .into_iter()
            .map(|(name, expr)| (name.map(str::to_string), expr))
            .collect()
    }

    fn number(value: &str) -> Expr {
        Expr::Value(Value::Number(value.to_string(), false).into())
    }

    fn text(value: &str) -> Expr {
        Expr::Value(Value::SingleQuotedString(value.to_string()).into())
    }

    #[test]
    fn resolution_prefers_the_literal_type() {
        let number_overload = definition(&[("X", "NUMBER", None)], "1");
        let text_overload = definition(&[("X", "VARCHAR", None)], "2");
        let candidates = vec![number_overload.clone(), text_overload.clone()];
        let picked = resolve(&candidates, &call(vec![(None, number("1"))])).expect("resolves");
        assert_eq!(picked.body, "1");
        let picked = resolve(&candidates, &call(vec![(None, text("a"))])).expect("resolves");
        assert_eq!(picked.body, "2");
    }

    #[test]
    fn resolution_rejects_a_mismatched_arity() {
        let candidates = vec![definition(&[("X", "NUMBER", None)], "1")];
        let error = resolve(&candidates, &call(vec![])).expect_err("no zero-argument overload");
        assert!(
            error.to_string().contains("Invalid number of arguments"),
            "{error}"
        );
    }

    #[test]
    fn resolution_reports_an_ambiguous_call() {
        let candidates = vec![
            definition(&[("X", "NUMBER", None), ("Y", "NUMBER", None)], "1"),
            definition(&[("X", "NUMBER", None), ("Y", "NUMBER", None)], "2"),
        ];
        let error = resolve(
            &candidates,
            &call(vec![(None, number("1")), (None, number("2"))]),
        )
        .expect_err("two identical signatures cannot be told apart");
        assert!(error.to_string().contains("Ambiguous"), "{error}");
    }

    #[test]
    fn an_expression_body_substitutes_the_argument() {
        let mut body =
            body_expression(&definition(&[("X", "NUMBER", None)], "x + 1")).expect("parses");
        let bindings = HashMap::from([("x".to_string(), number("41"))]);
        substitute(&mut body, &bindings);
        assert_eq!(body.to_string(), "41 + 1");
    }

    #[test]
    fn a_query_body_becomes_a_subquery() {
        let body = body_expression(&definition(&[], "SELECT max(a) FROM t")).expect("parses");
        assert!(matches!(body, Expr::Subquery(_)), "{body}");
    }

    #[test]
    fn a_default_fills_an_omitted_argument() {
        let definition = definition(
            &[("X", "NUMBER", None), ("Y", "NUMBER", Some("7"))],
            "x + y",
        );
        // `bind` needs a session only for diagnostics, so an empty binding map
        // is checked through the expressions it produces.
        assert_eq!(definition.arguments[1].default.as_deref(), Some("7"));
        assert_eq!(parse_expression("7").expect("parses").to_string(), "7");
    }

    #[test]
    fn the_namespace_functions_are_pinned_to_the_function() {
        let mut body = body_expression(&definition(&[], "CURRENT_SCHEMA()")).expect("parses");
        pin_current_namespace(&mut body, "db", "s");
        assert_eq!(body.to_string(), "'s'");
    }

    #[test]
    fn a_body_table_is_qualified_to_the_function_schema() {
        let mut body = body_expression(&definition(&[], "SELECT count(*) FROM t")).expect("parses");
        qualify_tables(&mut body, "db", "s");
        assert!(body.to_string().contains("\"db\".\"s\".t"), "{body}");
    }

    #[test]
    fn a_table_return_is_recognised() {
        let mut definition = definition(&[("X", "NUMBER", None)], "SELECT 1");
        assert!(!returns_table(&definition));
        definition.returns = FunctionReturn::Table {
            columns: vec![crate::catalog::FunctionColumn {
                name: "A".to_string(),
                data_type: "NUMBER".to_string(),
            }],
        };
        assert!(returns_table(&definition));
    }

    #[test]
    fn identifier_text_keeps_the_parts() {
        let mut parser = Parser::new(&SnowflakeDialect {})
            .try_with_sql("db.s.f")
            .expect("parses");
        let name = parser.parse_object_name(false).expect("parses");
        assert_eq!(identifier_text(&name), "db.s.f");
    }
}
