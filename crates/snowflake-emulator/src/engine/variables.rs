//! Session (SQL) variables: `SET`, `UNSET`, `SHOW VARIABLES`, `$name`
//! references, `IDENTIFIER()`/`TABLE()` name arguments, and `GETVARIABLE`.
//!
//! <https://docs.snowflake.com/en/sql-reference/session-variables>
//!
//! Three documented rules shape the implementation:
//!
//! - *"The data type of the variable is derived from the data type of the
//!   result of the evaluated expression"* (`sql-reference/sql/set`). A variable
//!   therefore keeps a **typed literal**, not text: `SELECT $v + 1` has to
//!   behave like `SELECT 2 + 1`, and `SHOW VARIABLES` reports the type.
//! - *"Variables are globally identified using case-insensitive names"*, while
//!   `GETVARIABLE`/`SESSION_CONTEXT` *"must pass the uppercase version"* and
//!   return NULL for any other spelling (`functions/getvariable`). So the map is
//!   keyed by the upper-cased name and `GETVARIABLE` looks its argument up
//!   verbatim — that is the documented NULL.
//! - A name in `SET`/`UNSET` is an identifier: `SET (min, max) = (40, 70)`
//!   defines `MIN`/`MAX`, and `$min` refers to the same variable.
//!
//! `SHOW PARAMETERS`, `SESSION_CONTEXT`, `SETVARIABLE`, and schema variables
//! (`SET <schema>.<name> = …`) are not implemented.

use std::collections::BTreeMap;
use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{
    Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Ident, ObjectName, ObjectNamePart,
    SelectItem, Set, ShowStatementFilter, Statement, Value as SqlValue, VisitMut, VisitorMut,
    visit_expressions_mut, visit_relations_mut,
};
use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
use datafusion::sql::sqlparser::parser::Parser;

use crate::error::EmulatorError;

/// One `SET` variable, keyed by its upper-cased name.
#[derive(Debug, Clone)]
pub struct Variable {
    /// The typed literal substituted wherever `$<name>` appears.
    literal: Expr,
    /// `SHOW VARIABLES.value`: the value as text.
    text: String,
    /// `SHOW VARIABLES.type`: Snowflake's wire type name (`fixed`, `text`, …).
    type_name: String,
    /// Milliseconds since the epoch, first definition and last update.
    pub created_on: i64,
    pub updated_on: i64,
}

impl Variable {
    pub fn new(literal: Expr, text: String, type_name: String, now: i64) -> Self {
        Self {
            literal,
            text,
            type_name,
            created_on: now,
            updated_on: now,
        }
    }

    /// `SHOW VARIABLES.value`.
    pub fn text(&self) -> &str {
        &self.text
    }

    /// `SHOW VARIABLES.type`.
    pub fn type_name(&self) -> &str {
        &self.type_name
    }

    /// Re-assign the variable, keeping the time it was first defined.
    pub fn set_value(&mut self, literal: Expr, text: String, type_name: String, now: i64) {
        self.literal = literal;
        self.text = text;
        self.type_name = type_name;
        self.updated_on = now;
    }
}

pub type Variables = BTreeMap<String, Variable>;

/// `SELECT <projection>` — the statement a `SET` right-hand side is evaluated
/// with, so a value expression gets the same rewrites and type rules as any
/// other `SELECT` (a `SET` value can be a query: `SET n = (SELECT COUNT(*) …)`).
pub fn select_statement(projection: Vec<SelectItem>) -> Statement {
    let mut select = crate::engine::select_rewrite::plain_select();
    select.projection = projection;
    Statement::Query(Box::new(datafusion::sql::sqlparser::ast::Query {
        with: None,
        body: Box::new(datafusion::sql::sqlparser::ast::SetExpr::Select(Box::new(
            select,
        ))),
        order_by: None,
        limit_clause: None,
        fetch: None,
        locks: Vec::new(),
        for_clause: None,
        settings: None,
        format_clause: None,
        pipe_operators: Vec::new(),
    }))
}

/// How a value of a given Snowflake wire type is spelled as a literal.
pub fn literal_kind(wire_type: &str) -> Result<LiteralKind, EmulatorError> {
    Ok(match wire_type {
        "fixed" => LiteralKind::Number { real: false },
        "real" => LiteralKind::Number { real: true },
        "text" => LiteralKind::Text,
        "boolean" => LiteralKind::Boolean,
        "date" => LiteralKind::Typed("DATE"),
        "time" => LiteralKind::Typed("TIME"),
        "timestamp_ntz" => LiteralKind::Typed("TIMESTAMP_NTZ"),
        "timestamp_ltz" => LiteralKind::Typed("TIMESTAMP_LTZ"),
        "timestamp_tz" => LiteralKind::Typed("TIMESTAMP_TZ"),
        "binary" => LiteralKind::Binary,
        // Semi-structured values are re-parsed from the JSON text the engine
        // holds them as; `ARRAY`/`OBJECT` are the same text wrapped differently
        // and are not implemented (`PARSE_JSON` is the documented constructor).
        "variant" => LiteralKind::Variant,
        other => {
            return Err(EmulatorError::Unsupported(format!(
                "a session variable of type {other} is not supported"
            )));
        }
    })
}

/// The value at `index` as text, in the canonical form its literal is parsed
/// from (an ISO date, an offset-bearing timestamp, a plain number, …).
pub fn value_text(
    array: &dyn datafusion::arrow::array::Array,
    index: usize,
    kind: &LiteralKind,
) -> Result<String, EmulatorError> {
    let scalar = datafusion::common::ScalarValue::try_from_array(array, index)?;
    if let Some(text) = canonical_temporal(&scalar, kind) {
        return Ok(text);
    }
    Ok(datafusion::arrow::util::display::array_value_to_string(
        array, index,
    )?)
}

/// A temporal value spelled so that `CAST('<text>' AS <type>)` gives the same
/// value back.
///
/// A `TIMESTAMP_LTZ`/`TIMESTAMP_TZ` value is an instant, so it is written with an
/// explicit `+0000` offset: without it the cast would read the text in whatever
/// the session timezone happens to be when the variable is *used*.
fn canonical_temporal(
    value: &datafusion::common::ScalarValue,
    kind: &LiteralKind,
) -> Option<String> {
    use datafusion::common::ScalarValue;
    let LiteralKind::Typed(keyword) = kind else {
        return None;
    };
    let offset = matches!(*keyword, "TIMESTAMP_LTZ" | "TIMESTAMP_TZ");
    match value {
        // The engine renders `TIMESTAMP_LTZ`/`TIMESTAMP_TZ` results as text with
        // the offset already in it.
        ScalarValue::Utf8(Some(text))
        | ScalarValue::LargeUtf8(Some(text))
        | ScalarValue::Utf8View(Some(text)) => Some(text.clone()),
        ScalarValue::Date32(Some(days)) => {
            chrono::NaiveDate::from_num_days_from_ce_opt(days + 719_163)
                .map(|date| date.format("%Y-%m-%d").to_string())
        }
        ScalarValue::Date64(Some(millis)) => chrono::DateTime::from_timestamp_millis(*millis)
            .map(|time| time.format("%Y-%m-%d").to_string()),
        ScalarValue::Time32Second(Some(seconds)) => {
            chrono::DateTime::from_timestamp(i64::from(*seconds), 0)
                .map(|time| time.format("%H:%M:%S").to_string())
        }
        ScalarValue::Time32Millisecond(Some(millis)) => {
            chrono::DateTime::from_timestamp_millis(i64::from(*millis))
                .map(|time| time.format("%H:%M:%S%.3f").to_string())
        }
        ScalarValue::Time64Microsecond(Some(micros)) => {
            chrono::DateTime::from_timestamp_micros(*micros)
                .map(|time| time.format("%H:%M:%S%.6f").to_string())
        }
        ScalarValue::Time64Nanosecond(Some(nanos)) => Some(
            chrono::DateTime::from_timestamp_nanos(*nanos)
                .format("%H:%M:%S%.9f")
                .to_string(),
        ),
        ScalarValue::TimestampSecond(Some(seconds), _) => {
            timestamp_text(*seconds, 0, offset, "%Y-%m-%d %H:%M:%S")
        }
        ScalarValue::TimestampMillisecond(Some(millis), _) => timestamp_text(
            millis.div_euclid(1_000),
            (millis.rem_euclid(1_000) * 1_000_000) as u32,
            offset,
            "%Y-%m-%d %H:%M:%S%.3f",
        ),
        ScalarValue::TimestampMicrosecond(Some(micros), _) => timestamp_text(
            micros.div_euclid(1_000_000),
            (micros.rem_euclid(1_000_000) * 1_000) as u32,
            offset,
            "%Y-%m-%d %H:%M:%S%.6f",
        ),
        ScalarValue::TimestampNanosecond(Some(nanos), _) => timestamp_text(
            nanos.div_euclid(1_000_000_000),
            nanos.rem_euclid(1_000_000_000) as u32,
            offset,
            "%Y-%m-%d %H:%M:%S%.9f",
        ),
        _ => None,
    }
}

fn timestamp_text(seconds: i64, nanos: u32, offset: bool, format: &str) -> Option<String> {
    let time = chrono::DateTime::from_timestamp(seconds, nanos)?;
    Some(if offset {
        format!("{} +0000", time.format(format))
    } else {
        time.format(format).to_string()
    })
}

/// `SHOW [SESSION] VARIABLES [ LIKE '<pattern>' ]` → the `LIKE` pattern.
///
/// `sqlparser` only has this statement for MySQL and the generic dialect, so a
/// Snowflake `SHOW VARIABLES` parses as a bare `SHOW VARIABLES` and loses the
/// filter. Returns `None` when the text is not a `SHOW VARIABLES`.
pub fn parse_show_variables(sql: &str) -> Result<Option<Option<String>>, EmulatorError> {
    let text = strip_comments(sql);
    let text = text.trim().trim_end_matches(';').trim();
    let Some(rest) = strip_keyword(text, "SHOW") else {
        return Ok(None);
    };
    let rest = strip_keyword(rest, "SESSION").unwrap_or(rest);
    let Some(rest) = strip_keyword(rest, "VARIABLES") else {
        return Ok(None);
    };
    if rest.is_empty() {
        return Ok(Some(None));
    }
    let Some(pattern) = strip_keyword(rest, "LIKE") else {
        // Not the documented shape; let the parser report it.
        return Ok(None);
    };
    let pattern = pattern.trim();
    let inner = pattern
        .strip_prefix('\'')
        .and_then(|pattern| pattern.strip_suffix('\''))
        .ok_or_else(|| {
            EmulatorError::Sql("SHOW VARIABLES LIKE expects a pattern in single quotes".to_string())
        })?;
    Ok(Some(Some(inner.replace("''", "'"))))
}

/// The statement [`parse_show_variables`] produces.
pub fn show_variables_statement(pattern: Option<String>) -> Statement {
    Statement::ShowVariables {
        filter: pattern.map(ShowStatementFilter::Like),
        global: false,
        session: true,
    }
}

/// `SET <name>` with no value is how an `UNSET` reaches [`crate::engine::Engine`]:
/// `sqlparser` has no `UNSET <variable>` grammar (Snowflake's `UNSET` drops a
/// session variable, Postgres' resets a parameter), so the statement text is
/// turned into this form before parsing.
pub fn unset_statement(name: &str) -> Statement {
    Statement::Set(Set::SingleAssignment {
        scope: None,
        hivevar: false,
        variable: ObjectName(unset_name_parts(name)),
        values: Vec::new(),
    })
}

/// Split an `UNSET` name into identifier parts.
///
/// Deliberately not [`identifier_parts`]: those idents are quoted because the
/// statement they end up in is re-serialised, while a variable name is resolved
/// from the AST and never from statement text. The dot still separates a
/// `<schema>.<name>` spelling, so it is rejected where a schema variable would be
/// assigned instead of becoming a variable whose name contains a dot — and a
/// quoted name stays quoted, so it is rejected as one.
fn unset_name_parts(name: &str) -> Vec<ObjectNamePart> {
    let mut parts = Vec::new();
    let mut current = String::new();
    let mut quoted = false;
    for character in name.chars() {
        match character {
            '"' => {
                quoted = !quoted;
                current.push(character);
            }
            '.' if !quoted => parts.push(std::mem::take(&mut current)),
            _ => current.push(character),
        }
    }
    parts.push(current);
    parts
        .into_iter()
        .map(|part| {
            let ident = match part
                .strip_prefix('"')
                .and_then(|part| part.strip_suffix('"'))
            {
                Some(inner) => Ident::with_quote('"', inner),
                None => Ident::new(part),
            };
            ObjectNamePart::Identifier(ident)
        })
        .collect()
}

/// Remove SQL comments from statement text, leaving quoted content alone.
///
/// `UNSET` and `SHOW VARIABLES` are recognised from the text (this dialect has no
/// grammar for either), so a client that prefixes a comment — `/* app */ SHOW
/// VARIABLES` — would otherwise fall through to the parser and fail.
pub(crate) fn strip_comments(sql: &str) -> String {
    let mut output = String::with_capacity(sql.len());
    let mut characters = sql.chars().peekable();
    let mut quoted = false;
    while let Some(character) = characters.next() {
        match character {
            // Single and double quotes are tracked with one flag: a doubled quote
            // closes and immediately reopens, which leaves the state correct.
            '\'' | '"' => {
                quoted = !quoted;
                output.push(character);
            }
            '-' if !quoted && characters.peek() == Some(&'-') => {
                for character in characters.by_ref() {
                    if character == '\n' {
                        output.push('\n');
                        break;
                    }
                }
            }
            '/' if !quoted && characters.peek() == Some(&'*') => {
                characters.next();
                while let Some(character) = characters.next() {
                    if character == '*' && characters.peek() == Some(&'/') {
                        characters.next();
                        break;
                    }
                }
                output.push(' ');
            }
            _ => output.push(character),
        }
    }
    output
}

/// `UNSET <name> [, <name> …]` → the names, or `None` when the text is not an
/// `UNSET`. Accepts the qualified spelling so that
/// `UNSET <schema>.<name>` can be rejected where it is used.
pub fn parse_unset(sql: &str) -> Result<Option<Vec<String>>, EmulatorError> {
    let text = strip_comments(sql);
    let text = text.trim().trim_end_matches(';').trim();
    let Some(rest) = strip_keyword(text, "UNSET") else {
        return Ok(None);
    };
    if rest.is_empty() {
        return Err(EmulatorError::Sql(
            "UNSET requires at least one variable name".to_string(),
        ));
    }
    let mut names = Vec::new();
    for part in split_identifiers(rest)? {
        names.push(part);
    }
    Ok(Some(names))
}

/// Case-insensitive keyword strip that leaves identifiers such as `UNSETTING`
/// alone.
///
/// Compares **bytes**, never a byte slice of the `&str`: statement text is
/// arbitrary UTF-8, so a multibyte character can straddle the keyword length
/// (`SHOé` splits at 4) and slicing there panics. A prefix that compares equal to
/// an ASCII keyword is ASCII by construction - a UTF-8 continuation byte is
/// always >= 0x80, never an ASCII letter - which is what makes the slice below a
/// char boundary.
pub(crate) fn strip_keyword<'a>(text: &'a str, keyword: &str) -> Option<&'a str> {
    debug_assert!(keyword.is_ascii(), "keyword must be ASCII: {keyword}");
    let head = text.as_bytes().get(..keyword.len())?;
    if !head.eq_ignore_ascii_case(keyword.as_bytes()) {
        return None;
    }
    let rest = &text[keyword.len()..];
    if rest.starts_with(|character: char| character.is_alphanumeric() || character == '_') {
        return None;
    }
    Some(rest.trim_start())
}

/// Split a comma-separated identifier list, keeping double-quoted names
/// together.
fn split_identifiers(text: &str) -> Result<Vec<String>, EmulatorError> {
    let mut names = Vec::new();
    let mut current = String::new();
    let mut quoted = false;
    for character in text.chars() {
        match character {
            '"' => {
                quoted = !quoted;
                current.push(character);
            }
            ',' if !quoted => {
                names.push(std::mem::take(&mut current));
            }
            _ => current.push(character),
        }
    }
    if quoted {
        return Err(EmulatorError::Parser(
            datafusion::sql::sqlparser::parser::ParserError::TokenizerError(
                "unterminated quoted identifier".to_string(),
            ),
        ));
    }
    names.push(current);
    names
        .into_iter()
        .map(|name| {
            let name = name.trim();
            if name.is_empty() || !is_identifier(name) {
                return Err(EmulatorError::Sql(format!(
                    "UNSET expects a comma-separated list of variable names, found '{name}'"
                )));
            }
            Ok(name.to_string())
        })
        .collect()
}

/// `name`, `"quoted name"`, or a `schema.name` spelling (rejected later, where
/// the assignment is made).
fn is_identifier(text: &str) -> bool {
    if let Some(inner) = text
        .strip_prefix('"')
        .and_then(|text| text.strip_suffix('"'))
    {
        return !inner.is_empty() && !inner.contains('"');
    }
    !text.is_empty()
        && text
            .chars()
            .all(|character| character.is_alphanumeric() || matches!(character, '_' | '$' | '.'))
}

/// The variable name a `$<name>` placeholder refers to.
///
/// `$1` is *not* a variable: `sqlparser` reads it as a placeholder and
/// `SELECT` reads it as the first column of the `FROM` clause
/// (<https://docs.snowflake.com/en/sql-reference/sql/select>), so only a
/// non-numeric name is a variable reference.
pub fn variable_name(placeholder: &str) -> Option<&str> {
    let name = placeholder.strip_prefix('$')?;
    if name.is_empty() || name.chars().all(|character| character.is_ascii_digit()) {
        return None;
    }
    Some(name)
}

/// Check a variable name against the two limits `sql-reference/sql/set` states.
pub fn check_variable_name(name: &str) -> Result<(), EmulatorError> {
    // "The identifier (that is, name) for a SQL variable is limited to 256
    // characters."
    if name.chars().count() > 256 {
        return Err(EmulatorError::Sql(format!(
            "Invalid variable name: '{name}' is longer than 256 characters"
        )));
    }
    // "Variable names such as CURRENT or PUBLIC are reserved for future use by
    // Snowflake and cannot be used."
    if matches!(name, "CURRENT" | "PUBLIC") {
        return Err(EmulatorError::Sql(format!(
            "Invalid variable name '{name}': reserved for future use by Snowflake"
        )));
    }
    Ok(())
}

/// The 16 KB limit on a string or binary variable value
/// (`sql-reference/sql/set`: "The size of string or binary variables is limited
/// to 16KB").
pub const MAX_VALUE_BYTES: usize = 16 * 1024;

/// Reject a value larger than the documented limit.
pub fn check_value_size(kind: &LiteralKind, text: &str) -> Result<(), EmulatorError> {
    if matches!(kind, LiteralKind::Text | LiteralKind::Binary) && text.len() > MAX_VALUE_BYTES {
        return Err(EmulatorError::Sql(format!(
            "Session variable value is too long: {} bytes, the limit is {MAX_VALUE_BYTES}",
            text.len()
        )));
    }
    Ok(())
}

/// Rewrite one parsed statement: resolve `IDENTIFIER()`/`TABLE()` name
/// arguments, replace `GETVARIABLE('NAME')` with its value, and substitute
/// every `$<name>` reference.
///
/// Runs after parsing, for every statement the engine executes: the text of a
/// variable is a value, so it must not be visible to the text-level rewrites
/// that run before parsing (a variable holding `--` would otherwise comment out
/// the rest of the query).
pub fn rewrite_statement(
    statement: &mut Statement,
    variables: &Variables,
) -> Result<(), EmulatorError> {
    // The references first: `$name` inside `IDENTIFIER($name)` or `TABLE($name)`
    // is an expression, so it becomes the value before the name is resolved.
    let outcome = visit_expressions_mut(statement, |expr| match substitute(expr, variables) {
        Ok(()) => ControlFlow::Continue(()),
        Err(error) => ControlFlow::Break(error),
    });
    match outcome {
        ControlFlow::Continue(()) => {}
        ControlFlow::Break(error) => return Err(error),
    }
    resolve_table_functions(statement)?;
    resolve_identifier_functions(statement, variables)
}

/// Replace one expression in place: a `$<name>` reference or a
/// `GETVARIABLE('NAME')` call.
fn substitute(expr: &mut Expr, variables: &Variables) -> Result<(), EmulatorError> {
    if let Some(replacement) = getvariable(expr, variables)? {
        *expr = replacement;
        return Ok(());
    }
    let Expr::Value(value) = expr else {
        return Ok(());
    };
    let SqlValue::Placeholder(placeholder) = &value.value else {
        return Ok(());
    };
    let Some(name) = variable_name(placeholder) else {
        return Ok(());
    };
    let Some(variable) = lookup(variables, name) else {
        return Err(undefined(name));
    };
    *expr = variable.literal.clone();
    Ok(())
}

/// `GETVARIABLE('<name>')` → the variable's text, or NULL.
///
/// The argument is matched verbatim (not upper-cased): the documented example
/// is `GETVARIABLE('var_artist_name')` returning NULL for a variable defined as
/// `var_artist_name` (`functions/getvariable`).
fn getvariable(expr: &Expr, variables: &Variables) -> Result<Option<Expr>, EmulatorError> {
    let Expr::Function(function) = expr else {
        return Ok(None);
    };
    let keyword = function
        .name
        .0
        .last()
        .and_then(|part| part.as_ident())
        .map(|ident| ident.value.to_uppercase());
    if keyword.as_deref() != Some("GETVARIABLE") {
        return Ok(None);
    }
    let FunctionArguments::List(list) = &function.args else {
        return Err(EmulatorError::Sql(
            "GETVARIABLE expects a single variable name".to_string(),
        ));
    };
    let [FunctionArg::Unnamed(FunctionArgExpr::Expr(argument))] = list.args.as_slice() else {
        return Err(EmulatorError::Sql(
            "GETVARIABLE expects a single variable name".to_string(),
        ));
    };
    let name = match argument {
        Expr::Value(value) => match &value.value {
            SqlValue::SingleQuotedString(name) => name.clone(),
            SqlValue::Placeholder(placeholder) => match variable_name(placeholder) {
                Some(name) => name.to_string(),
                None => return Ok(None),
            },
            _ => {
                return Err(EmulatorError::Sql(
                    "GETVARIABLE expects a string literal variable name".to_string(),
                ));
            }
        },
        _ => {
            return Err(EmulatorError::Sql(
                "GETVARIABLE expects a string literal variable name".to_string(),
            ));
        }
    };
    // A miss is NULL, not an error — `GETVARIABLE` is a lookup function.
    let value = variables
        .get(&name)
        .map(|variable| string_literal(variable.text()))
        .unwrap_or_else(null_literal);
    Ok(Some(value))
}

/// Rewrite `FROM TABLE('<name>')` into `FROM <name>`.
///
/// `TABLE(x)` is documented as a synonym for `IDENTIFIER(x)` in a `FROM`
/// clause (`sql-reference/identifier-literal`), but `sqlparser` keeps it as a
/// table function call rather than a name, so it cannot go through
/// [`resolve_identifier_functions`]. A `TABLE(…)` whose argument is not a name
/// is left alone: it may be a real table function.
fn resolve_table_functions(statement: &mut Statement) -> Result<(), EmulatorError> {
    struct TableFunctions {
        error: Option<EmulatorError>,
    }

    impl VisitorMut for TableFunctions {
        type Break = ();

        fn post_visit_table_factor(
            &mut self,
            factor: &mut datafusion::sql::sqlparser::ast::TableFactor,
        ) -> ControlFlow<()> {
            let datafusion::sql::sqlparser::ast::TableFactor::TableFunction { expr, alias } =
                factor
            else {
                return ControlFlow::Continue(());
            };
            let Expr::Value(value) = expr else {
                return ControlFlow::Continue(());
            };
            let SqlValue::SingleQuotedString(text) = &value.value else {
                return ControlFlow::Continue(());
            };
            let parts = match identifier_parts(text) {
                Ok(parts) => parts,
                Err(error) => {
                    self.error = Some(error);
                    return ControlFlow::Break(());
                }
            };
            *factor = datafusion::sql::sqlparser::ast::TableFactor::Table {
                name: ObjectName(parts),
                alias: alias.take(),
                args: None,
                with_hints: Vec::new(),
                version: None,
                with_ordinality: false,
                partitions: Vec::new(),
                json_path: None,
                sample: None,
                index_hints: Vec::new(),
            };
            ControlFlow::Continue(())
        }
    }

    let mut visitor = TableFunctions { error: None };
    let _ = statement.visit(&mut visitor);
    match visitor.error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

/// Resolve `IDENTIFIER(<literal>)` and `TABLE(<literal>)` wherever a name is
/// expected.
fn resolve_identifier_functions(
    statement: &mut Statement,
    variables: &Variables,
) -> Result<(), EmulatorError> {
    // Relation positions (a `FROM`, `INSERT INTO`, `CREATE`/`ALTER`/`DROP`/
    // `TRUNCATE` target, `DESCRIBE`, …) are visited by `sqlparser` itself.
    let outcome = visit_relations_mut(statement, |name| {
        match expand_object_name(name, variables) {
            Ok(()) => ControlFlow::Continue(()),
            Err(error) => ControlFlow::Break(error),
        }
    });
    if let ControlFlow::Break(error) = outcome {
        return Err(error);
    }
    // A few name positions are not tagged as relations in the AST.
    match statement {
        Statement::Drop { names, .. } => {
            for name in names {
                expand_object_name(name, variables)?;
            }
        }
        Statement::CreateDatabase { db_name, .. } => expand_object_name(db_name, variables)?,
        Statement::CreateSchema {
            schema_name:
                datafusion::sql::sqlparser::ast::SchemaName::Simple(name)
                | datafusion::sql::sqlparser::ast::SchemaName::NamedAuthorization(name, _),
            ..
        } => expand_object_name(name, variables)?,
        Statement::CreateView(view) => expand_object_name(&mut view.name, variables)?,
        Statement::CopyIntoSnowflake { into, from_obj, .. } => {
            expand_object_name(into, variables)?;
            if let Some(source) = from_obj {
                expand_object_name(source, variables)?;
            }
        }
        Statement::Use(
            datafusion::sql::sqlparser::ast::Use::Database(name)
            | datafusion::sql::sqlparser::ast::Use::Schema(name)
            | datafusion::sql::sqlparser::ast::Use::Catalog(name)
            | datafusion::sql::sqlparser::ast::Use::Object(name),
        ) => expand_object_name(name, variables)?,
        _ => {}
    }
    Ok(())
}

/// Turn `IDENTIFIER('db.schema.table')` parts into ordinary identifiers.
fn expand_object_name(name: &mut ObjectName, variables: &Variables) -> Result<(), EmulatorError> {
    if !name
        .0
        .iter()
        .any(|part| matches!(part, ObjectNamePart::Function(_)))
    {
        return Ok(());
    }
    let mut parts = Vec::with_capacity(name.0.len());
    for part in std::mem::take(&mut name.0) {
        match part {
            ObjectNamePart::Identifier(ident) => parts.push(ObjectNamePart::Identifier(ident)),
            ObjectNamePart::Function(function) => {
                let keyword = function.name.value.to_uppercase();
                // `TABLE(x)` is documented as a synonym for `IDENTIFIER(x)` in a
                // FROM clause (`sql-reference/identifier-literal`).
                if keyword != "IDENTIFIER" && keyword != "TABLE" {
                    return Err(EmulatorError::Unsupported(format!(
                        "{keyword}() as an object name is not supported"
                    )));
                }
                let text = identifier_argument(&function, variables)?;
                parts.extend(identifier_parts(&text)?);
            }
        }
    }
    name.0 = parts;
    Ok(())
}

/// The name a `IDENTIFIER(…)` call was given: a string literal or a variable.
fn identifier_argument(
    function: &datafusion::sql::sqlparser::ast::ObjectNamePartFunction,
    variables: &Variables,
) -> Result<String, EmulatorError> {
    let [FunctionArg::Unnamed(FunctionArgExpr::Expr(argument))] = function.args.as_slice() else {
        return Err(EmulatorError::Sql(format!(
            "{}() expects a single string literal or session variable",
            function.name.value.to_uppercase()
        )));
    };
    match argument {
        Expr::Value(value) => match &value.value {
            SqlValue::SingleQuotedString(text) => Ok(text.clone()),
            SqlValue::Placeholder(placeholder) => {
                let Some(name) = variable_name(placeholder) else {
                    return Err(EmulatorError::Unsupported(format!(
                        "{}() with a bind variable is not supported",
                        function.name.value.to_uppercase()
                    )));
                };
                let Some(variable) = lookup(variables, name) else {
                    return Err(undefined(name));
                };
                Ok(variable.text().to_string())
            }
            _ => Err(EmulatorError::Sql(format!(
                "{}() expects a string literal or session variable",
                function.name.value.to_uppercase()
            ))),
        },
        _ => Err(EmulatorError::Sql(format!(
            "{}() expects a string literal or session variable",
            function.name.value.to_uppercase()
        ))),
    }
}

/// Split `db."My Schema".table` into identifiers.
///
/// A double-quoted part keeps its case (`IDENTIFIER('"my_table"')` is the
/// documented way to name a case-sensitive object); an unquoted part is left as
/// it is, exactly like an unquoted identifier in the statement text.
fn identifier_parts(text: &str) -> Result<Vec<ObjectNamePart>, EmulatorError> {
    if text.is_empty() {
        return Err(EmulatorError::InvalidIdentifier(text.to_string()));
    }
    let mut parts = Vec::new();
    let mut current = String::new();
    let mut quoted = false;
    for character in text.chars() {
        match character {
            '"' => {
                quoted = !quoted;
                current.push(character);
            }
            '.' if !quoted => {
                parts.push(std::mem::take(&mut current));
            }
            _ => current.push(character),
        }
    }
    if quoted {
        return Err(EmulatorError::InvalidIdentifier(text.to_string()));
    }
    parts.push(current);
    parts
        .into_iter()
        .map(|part| {
            let part = part.trim();
            if part.is_empty() {
                return Err(EmulatorError::InvalidIdentifier(text.to_string()));
            }
            let ident = match part
                .strip_prefix('"')
                .and_then(|part| part.strip_suffix('"'))
            {
                Some(inner) => Ident::with_quote('"', inner.replace("\"\"", "\"")),
                // Quoted even when the text looks like a plain name. The value is
                // a *name*, not SQL: the statement is re-serialised before it is
                // planned (`Engine::execute_query`), so an unquoted identifier
                // carrying `--` or `;` becomes syntax — `DELETE FROM
                // IDENTIFIER('<table> --') WHERE …` drops the filter and empties
                // the table. Resolution is unchanged, because this engine treats a
                // quoted identifier like any other name.
                None => Ident::with_quote('"', part),
            };
            Ok(ObjectNamePart::Identifier(ident))
        })
        .collect()
}

/// The literal an evaluated variable value becomes, from the `SELECT <expr>`
/// result the engine produced.
///
/// The wire type decides how the value is substituted — the AST node used must
/// be the one `sqlparser` produces for that literal, so a value that is not a
/// plain number/string/boolean is turned into its SQL literal and parsed again.
pub fn literal_for(kind: &LiteralKind, text: &str) -> Result<(Expr, String), EmulatorError> {
    Ok(match kind {
        LiteralKind::Null => (null_literal(), "null".to_string()),
        LiteralKind::Number { real } => (
            Expr::Value(SqlValue::Number(text.to_string(), false).into()),
            if *real { "real" } else { "fixed" }.to_string(),
        ),
        LiteralKind::Text => (string_literal(text), "text".to_string()),
        LiteralKind::Boolean => {
            let value = text.eq_ignore_ascii_case("true");
            (
                Expr::Value(SqlValue::Boolean(value).into()),
                "boolean".to_string(),
            )
        }
        LiteralKind::Typed(keyword) => (
            // A typed literal (`TIMESTAMP_NTZ '…'`) is not in the dialect's
            // grammar; `CAST` reaches exactly the same conversion and is what the
            // emulator already supports for every temporal type.
            parse_literal(&format!(
                "CAST('{}' AS {keyword})",
                text.replace('\'', "''")
            ))?,
            keyword.to_lowercase(),
        ),
        LiteralKind::Binary => (
            parse_literal(&format!("TO_BINARY('{}', 'HEX')", text))?,
            "binary".to_string(),
        ),
        LiteralKind::Variant => (
            // Build the call directly: rendering the raw JSON into a SQL
            // string literal and reparsing it would decode the `\u0001` /
            // backslash escapes a second time. The internal canonicaliser keeps
            // the stored typed tags and escaped user strings intact.
            crate::engine::ast_helpers::function_expr("sf_json_canon", vec![string_literal(text)]),
            "variant".to_string(),
        ),
    })
}

/// How a value is spelled as a literal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LiteralKind {
    Null,
    Number {
        real: bool,
    },
    Text,
    Boolean,
    /// A `DATE '…'` / `TIME '…'` / `TIMESTAMP_NTZ '…'` literal.
    Typed(&'static str),
    Binary,
    /// A semi-structured value, rebuilt with `PARSE_JSON`.
    Variant,
}

/// Parse one literal expression, so the substituted AST is exactly what
/// `sqlparser` produces for that literal in a statement.
fn parse_literal(text: &str) -> Result<Expr, EmulatorError> {
    let statements = Parser::parse_sql(&SnowflakeDialect {}, &format!("SELECT {text}"))?;
    let [Statement::Query(query)] = statements.as_slice() else {
        return Err(EmulatorError::Sql(format!(
            "cannot build a variable value from {text}"
        )));
    };
    let datafusion::sql::sqlparser::ast::SetExpr::Select(select) = query.body.as_ref() else {
        return Err(EmulatorError::Sql(format!(
            "cannot build a variable value from {text}"
        )));
    };
    let [SelectItem::UnnamedExpr(expr)] = select.projection.as_slice() else {
        return Err(EmulatorError::Sql(format!(
            "cannot build a variable value from {text}"
        )));
    };
    Ok(expr.clone())
}

fn string_literal(value: &str) -> Expr {
    Expr::Value(SqlValue::SingleQuotedString(value.to_string()).into())
}

fn null_literal() -> Expr {
    Expr::Value(SqlValue::Null.into())
}

fn lookup<'a>(variables: &'a Variables, name: &str) -> Option<&'a Variable> {
    variables.get(&name.to_uppercase())
}

fn undefined(name: &str) -> EmulatorError {
    // The docs do not publish this message; the shape follows Snowflake's
    // "… does not exist" wording for objects.
    EmulatorError::Sql(format!("Session variable '${name}' does not exist."))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `strip_keyword` is reached with the whole statement text, so a multibyte
    /// character may sit at any offset - including the keyword's byte length.
    #[test]
    fn strip_keyword_never_slices_mid_character() {
        assert_eq!(strip_keyword("SHOé", "SHOW"), None);
        assert_eq!(strip_keyword("é", "SHOW"), None);
        assert_eq!(strip_keyword("SHOWé", "SHOW"), None);
        assert_eq!(strip_keyword("SHOW TABLES", "SHOW"), Some("TABLES"));
        assert_eq!(strip_keyword("show \u{feff}", "SHOW"), Some("\u{feff}"));
    }

    fn parse(sql: &str) -> Statement {
        let mut statements = Parser::parse_sql(&SnowflakeDialect {}, sql).expect("parses");
        assert_eq!(statements.len(), 1, "{sql}");
        statements.remove(0)
    }

    fn variable(kind: LiteralKind, text: &str) -> Variable {
        let (literal, type_name) = literal_for(&kind, text).expect("literal");
        Variable::new(literal, text.to_string(), type_name, 0)
    }

    fn variables(entries: &[(&str, LiteralKind, &str)]) -> Variables {
        entries
            .iter()
            .map(|(name, kind, text)| (name.to_uppercase(), variable(kind.clone(), text)))
            .collect()
    }

    #[test]
    fn a_reference_is_replaced_by_its_typed_value() {
        let mut statement = parse("SELECT $min + 1 FROM t");
        rewrite_statement(
            &mut statement,
            &variables(&[("min", LiteralKind::Number { real: false }, "40")]),
        )
        .expect("rewrites");
        assert_eq!(statement.to_string(), "SELECT 40 + 1 FROM t");
    }

    #[test]
    fn a_numeric_placeholder_is_a_column_position_not_a_variable() {
        let mut statement = parse("SELECT $1 FROM t");
        rewrite_statement(&mut statement, &Variables::new()).expect("rewrites");
        assert_eq!(statement.to_string(), "SELECT $1 FROM t");
    }

    #[test]
    fn an_undefined_variable_is_an_error() {
        let mut statement = parse("SELECT $missing FROM t");
        let error = rewrite_statement(&mut statement, &Variables::new()).expect_err("fails");
        assert_eq!(
            error.to_string(),
            "Session variable '$missing' does not exist."
        );
    }

    #[test]
    fn identifier_takes_a_literal_or_a_variable() {
        for sql in [
            "SELECT * FROM IDENTIFIER('table1')",
            "SELECT * FROM IDENTIFIER($name)",
            "SELECT * FROM TABLE($name)",
        ] {
            let mut statement = parse(sql);
            rewrite_statement(
                &mut statement,
                &variables(&[("name", LiteralKind::Text, "table1")]),
            )
            .expect(sql);
            // Every part is quoted: the text is a name, and the statement is
            // re-serialised before it is planned.
            assert_eq!(statement.to_string(), "SELECT * FROM \"table1\"", "{sql}");
        }
    }

    #[test]
    fn identifier_keeps_a_qualified_and_a_quoted_name() {
        let mut statement = parse("CREATE TABLE IDENTIFIER('db.schema.\"My Table\"') (i INT)");
        rewrite_statement(&mut statement, &Variables::new()).expect("rewrites");
        assert_eq!(
            statement.to_string(),
            "CREATE TABLE \"db\".\"schema\".\"My Table\" (i INT)"
        );
    }

    #[test]
    fn an_identifier_value_cannot_become_syntax() {
        // The unquoted form rendered `SELECT * FROM t --` and the comment ate the
        // rest of the statement, including a `WHERE` clause.
        for text in ["t --", "t; DROP TABLE x", "t) JOIN y"] {
            let mut statement = parse(&format!("SELECT * FROM IDENTIFIER('{text}')"));
            rewrite_statement(&mut statement, &Variables::new()).expect("rewrites");
            let rendered = statement.to_string();
            assert_eq!(rendered, format!("SELECT * FROM \"{text}\""));
        }
    }

    #[test]
    fn getvariable_is_case_sensitive_and_returns_null_on_a_miss() {
        let mut statement = parse("SELECT GETVARIABLE('VAR'), GETVARIABLE('var')");
        rewrite_statement(
            &mut statement,
            &variables(&[("var", LiteralKind::Text, "Jackson Browne")]),
        )
        .expect("rewrites");
        assert_eq!(statement.to_string(), "SELECT 'Jackson Browne', NULL");
    }

    #[test]
    fn getvariable_of_a_number_returns_its_text() {
        let mut statement = parse("SELECT GETVARIABLE('N')");
        rewrite_statement(
            &mut statement,
            &variables(&[("n", LiteralKind::Number { real: false }, "40")]),
        )
        .expect("rewrites");
        assert_eq!(statement.to_string(), "SELECT '40'");
    }

    #[test]
    fn unset_is_read_from_the_statement_text() {
        assert_eq!(
            parse_unset("UNSET a, B").expect("parses"),
            Some(vec!["a".to_string(), "B".to_string()])
        );
        assert_eq!(
            parse_unset("unset \"my var\";").expect("parses"),
            Some(vec!["\"my var\"".to_string()])
        );
        assert_eq!(parse_unset("SELECT 1").expect("parses"), None);
        assert_eq!(parse_unset("UNSETTING").expect("parses"), None);
        assert!(parse_unset("UNSET").is_err());
    }
}
