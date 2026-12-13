//! `GET_DDL`: the statement that recreates an object, answered as one value.
//!
//! `functions/get_ddl` returns a `VARCHAR` holding a `CREATE` statement, and this
//! module renders it from the catalog: an object altered, cloned or created by
//! `CTAS` reports the shape it has now, which is the point of the function.
//!
//! Every shape below is measured on a live account (`SNOWFLAKE_LEARNING_DB`, the
//! one database the `PUBLIC` role may create tables in — a personal database
//! answers `060119` and a shared one `001131`):
//!
//! The shape it answers, tabs and all (a plain comment, because the tab is the
//! character a live account prints):
//
// create or replace TABLE SMOKE (
// 	ID NUMBER(38,0) NOT NULL,
// 	NAME VARCHAR(10) DEFAULT 'x' COMMENT 'the name',
// 	primary key (ID)
// )COMMENT='demo table'
// ;
//
//! - `create or replace` is lower-case and the object type is upper-case for a
//!   table (`create or replace TRANSIENT TABLE`) but lower-case for a view
//!   (`create or replace secure view V(`).
//! - A column or constraint sits on its own tab-indented line, comma-separated,
//!   and the last one carries no comma; the closing `)` follows a newline.
//! - The `;` is on its own line after a table's properties, and after the body of
//!   a view.
//! - A table's `COMMENT` is glued to the `)` — `)COMMENT='demo table'` — where a
//!   column's is `COMMENT 'the name'`.
//! - A modifier order of `NOT NULL`, `COLLATE`, `autoincrement start … increment
//!   … noorder`, `DEFAULT`, `COMMENT`.
//! - `TABLE` and `VIEW` are interchangeable, `ICEBERG_TABLE` and `DYNAMIC_TABLE`
//!   answer the same DDL, and every other documented type answers the not-found
//!   error live gives for it ([`ObjectType`]).
//!
//! The value is a string literal by the time the planner sees it, because the
//! catalog read is async and a scalar UDF cannot make one. A projection that held
//! the call keeps the call's text as its output name, the way every other
//! rewrite that replaces an expression does.
//!
//! Where this differs from a live account, and the doc page with it:
//! `docs/metadata-functions.md`.

use std::any::Any;
use std::collections::HashMap;
use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{
    Expr, Function, ObjectName, Query, Statement, Value, Visit, VisitMut, Visitor, VisitorMut,
};
use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};

use super::Engine;
use super::ast_helpers::call_arguments;
use super::bool_semantics;
use super::query_names::ProjectionNamer;
use super::sql_text::quote_literal;
use crate::catalog::{
    ConstraintDefinition, ConstraintKind, SnowflakeTable, TableKind, TableProperties,
    ViewDefinition,
};
use crate::engine::session::Session;
use crate::error::EmulatorError;
use crate::model::ident;
use crate::model::types::DeclaredColumn;

/// One `GET_DDL` call found in a statement.
struct Call {
    /// The call's text, which is the key its replacement matches on.
    written: String,
    /// The object-type argument, as written.
    object_type: String,
    /// The object-name argument, as written.
    name: String,
    /// Whether the third argument asked for fully-qualified names.
    qualified: bool,
}

impl Engine {
    /// Answer every `GET_DDL(...)` call in `statement`, in place.
    ///
    /// Runs late enough that the statement is the one that will be planned —
    /// after the rewrites that expand views and user-defined functions, so a call
    /// written inside a body is seen here — and before the projection names are
    /// fixed, so the call's text is still what the user wrote.
    pub(crate) async fn rewrite_ddl_functions(
        &self,
        session: &Session,
        statement: &mut Statement,
    ) -> Result<(), EmulatorError> {
        // The walk is the only cost a statement without a call pays: it allocates
        // nothing, and the catalog is read only for a call it found.
        let mut collector = Collector::default();
        if let ControlFlow::Break(error) = Visit::visit(&*statement, &mut collector) {
            return Err(error);
        }
        if collector.0.is_empty() {
            return Ok(());
        }
        let mut answers = Vec::with_capacity(collector.0.len());
        for call in &collector.0 {
            answers.push((call.written.clone(), self.ddl_text(session, call).await?));
        }
        let mut rewriter = Substitute {
            answers,
            names: ProjectionNamer::default(),
        };
        let _ = statement.visit(&mut rewriter);
        Ok(())
    }

    /// The value one call answers.
    async fn ddl_text(&self, session: &Session, call: &Call) -> Result<String, EmulatorError> {
        let object_type = ObjectType::parse(&call.object_type)?;
        if !object_type.is_relation() {
            return Err(object_type.not_found(&call.name));
        }
        let name = object_name(&call.name)?;
        let (database, schema, resolved) = super::resolve_table_name(&name, session)?;
        let qualified = |last: &str| {
            let parts: Vec<&str> = if call.qualified {
                vec![&database, &schema, last]
            } else {
                vec![last]
            };
            parts
                .iter()
                .map(|part| sql_name(part))
                .collect::<Vec<_>>()
                .join(".")
        };
        if let Some(provider) = self
            .lookup_table_provider(session, &database, &schema, &resolved)
            .await
        {
            // The provider carries the declared shape, which is also the only
            // place a temporary table's is: it lives in the session's own catalog,
            // not in the one `CatalogStore::table_properties` reads.
            let Some(table) = (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
            else {
                return Err(EmulatorError::Unsupported(format!(
                    "'{resolved}' is not a table created by this emulator"
                )));
            };
            let display = table.properties().display(&resolved);
            return Ok(table_ddl(
                &qualified(&display),
                table.columns(),
                table.properties(),
            ));
        }
        if let Some(definition) = self
            .catalog
            .view_definition(&database, &schema, &resolved)
            .await
        {
            return Ok(view_ddl(&qualified(&definition.name), &definition));
        }
        Err(object_type.not_found(&call.name))
    }
}

#[derive(Default)]
struct Collector(Vec<Call>);

impl Visitor for Collector {
    type Break = EmulatorError;

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<Self::Break> {
        let Expr::Function(function) = expr else {
            return ControlFlow::Continue(());
        };
        if !is_get_ddl(function) {
            return ControlFlow::Continue(());
        }
        match self.0.iter().any(|call| call.written == expr.to_string()) {
            true => {}
            false => match call_of(expr, function) {
                Ok(Some(call)) => self.0.push(call),
                Ok(None) => {}
                Err(error) => return ControlFlow::Break(error),
            },
        }
        ControlFlow::Continue(())
    }
}

/// A call's arguments, or `None` when it is not the two-or-three plain positional
/// arguments this function takes — which the planner then refuses by name.
fn call_of(expr: &Expr, function: &Function) -> Result<Option<Call>, EmulatorError> {
    let Some(arguments) = call_arguments(function) else {
        return Ok(None);
    };
    if !(2..=3).contains(&arguments.len()) {
        return Ok(None);
    }
    let Some(object_type) = string_literal(&arguments[0]) else {
        return Err(constant_arguments_required());
    };
    let Some(name) = string_literal(&arguments[1]) else {
        return Err(constant_arguments_required());
    };
    let qualified = match arguments.get(2) {
        None => false,
        Some(argument) => match boolean_argument(argument) {
            Some(value) => value,
            None => return Err(constant_arguments_required()),
        },
    };
    Ok(Some(Call {
        written: expr.to_string(),
        object_type,
        name,
        qualified,
    }))
}

/// `Invalid value … for function '1', parameter EXPORT_DDL: constant arguments
/// expected` (`001046 (22023)`), which is what a live account answers for any
/// argument that is not a constant.
///
/// Only a *literal* is constant here: live also folds an expression of literals
/// (`GET_DDL(UPPER('table'), 't')`), which this reader does not.
fn constant_arguments_required() -> EmulatorError {
    EmulatorError::Compile {
        code: "001046",
        sql_state: "22023",
        message: "Invalid value for function '1', parameter EXPORT_DDL: \
                  constant arguments expected"
            .to_string(),
    }
}

fn string_literal(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Value(value) => match &value.value {
            Value::SingleQuotedString(text) | Value::EscapedStringLiteral(text) => {
                Some(text.clone())
            }
            _ => None,
        },
        _ => None,
    }
}

/// The `use_fully_qualified_names_for_recreated_objects` argument, which a live
/// account reads as a boolean: `TRUE`, `1` and `'yes'` all qualify the names.
fn boolean_argument(expr: &Expr) -> Option<bool> {
    match expr {
        Expr::Value(value) => match &value.value {
            Value::Boolean(value) => Some(*value),
            Value::Number(text, _) => text.parse::<u8>().ok().map(|number| number != 0),
            Value::SingleQuotedString(text) | Value::EscapedStringLiteral(text) => {
                bool_semantics::text(text)
            }
            _ => None,
        },
        _ => None,
    }
}

/// The object type a call names.
///
/// Live accepts `TABLE`, `VIEW`, `ICEBERG_TABLE` and `DYNAMIC_TABLE` for a base
/// table or a view alike, and answers every other documented type with the error
/// its own object would get — a label for most, a bare `Object` for the ones
/// addressed at account level, `002001` for a function or a procedure, and
/// `002030` for a name that is not a type at all.
enum ObjectType {
    /// `TABLE`, `VIEW`, `ICEBERG_TABLE`, `DYNAMIC_TABLE`, with the label live
    /// names the object under when it is not there.
    Relation(&'static str),
    /// A documented type this emulator stores nothing of.
    Absent(AbsentShape),
}

/// Which message live answers for an absent object, and under which code.
#[derive(Clone, Copy)]
enum AbsentShape {
    /// `002003 (02000)`: `<label> '<name>' does not exist or not authorized.`
    Labelled(&'static str),
    /// `002001 (02000)`: the same sentence under the word `Object`.
    Object,
    /// `002043 (02000)`: `Object does not exist, or operation cannot be
    /// performed.` — the account-level types, which name nothing.
    Unnamed,
    /// `000002 (0A000)`: a type Snowflake itself does not support.
    Fixed(&'static str),
}

/// The accepted spellings, with the label live answers for each absent object.
///
/// `_` and ` ` are interchangeable in a type name (`SEMANTIC_VIEW` and
/// `SEMANTIC VIEW` are both accepted), so the table is matched after folding the
/// separator out.
const ABSENT_TYPES: [(&str, AbsentShape); 23] = [
    ("CORTEX AGENT", AbsentShape::Labelled("Agent")),
    (
        "CORTEX SEARCH SERVICE",
        AbsentShape::Labelled("Cortex Search Service"),
    ),
    ("CONTACT", AbsentShape::Labelled("Contact")),
    ("DBT PROJECT", AbsentShape::Labelled("DBT PROJECT")),
    ("FILE FORMAT", AbsentShape::Labelled("File format")),
    ("MCP SERVER", AbsentShape::Labelled("Agent Server")),
    ("NOTEBOOK", AbsentShape::Labelled("Notebook")),
    ("ALERT", AbsentShape::Labelled("Alert")),
    ("POLICY", AbsentShape::Labelled("Policy")),
    ("TAG", AbsentShape::Labelled("Tag")),
    ("TASK", AbsentShape::Labelled("Task")),
    ("TYPE", AbsentShape::Labelled("Type")),
    ("SEQUENCE", AbsentShape::Labelled("Sequence")),
    ("STREAM", AbsentShape::Labelled("Stream")),
    ("PIPE", AbsentShape::Labelled("Pipe")),
    ("STAGE", AbsentShape::Labelled("Stage")),
    ("SEMANTIC VIEW", AbsentShape::Labelled("Semantic View")),
    (
        "DATA MOVEMENT RULE",
        AbsentShape::Labelled("Data Movement Rule"),
    ),
    // A function and a procedure are looked up under their signature.
    ("FUNCTION", AbsentShape::Object),
    ("PROCEDURE", AbsentShape::Object),
    // Account-level and schema-level objects: live names no type at all.
    ("DATABASE", AbsentShape::Unnamed),
    ("SCHEMA", AbsentShape::Unnamed),
    (
        "EVENT TABLE",
        AbsentShape::Fixed("Unsupported feature 'EVENT_TABLE'."),
    ),
];

impl ObjectType {
    fn parse(written: &str) -> Result<Self, EmulatorError> {
        let folded = written
            .trim()
            .replace('_', " ")
            .to_ascii_uppercase()
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        match folded.as_str() {
            "TABLE" => return Ok(Self::Relation("Table")),
            "VIEW" => return Ok(Self::Relation("View")),
            "ICEBERG TABLE" => return Ok(Self::Relation("Iceberg table")),
            "DYNAMIC TABLE" => return Ok(Self::Relation("Dynamic table")),
            _ => {}
        }
        // The account-level types beyond `DATABASE` and `SCHEMA` are answered the
        // same way, so they share the one shape.
        if matches!(
            folded.as_str(),
            "INTEGRATION" | "WAREHOUSE" | "FAILOVER GROUP" | "REPLICATION GROUP"
        ) {
            return Ok(Self::Absent(AbsentShape::Unnamed));
        }
        match ABSENT_TYPES.iter().find(|(name, _)| *name == folded) {
            Some((_, shape)) => Ok(Self::Absent(*shape)),
            None => Err(EmulatorError::Compile {
                code: "002030",
                sql_state: "42601",
                message: format!("Invalid object type: '{written}'"),
            }),
        }
    }

    fn is_relation(&self) -> bool {
        matches!(self, Self::Relation(_))
    }

    /// The error for an object of this type, named the way the call wrote it — an
    /// unquoted name folded, a quoted one kept.
    fn not_found(&self, name: &str) -> EmulatorError {
        let shown = object_name(name)
            .map(|name| ident::resolved_object_name(&name))
            .unwrap_or_else(|_| name.to_string());
        let shape = match self {
            Self::Absent(shape) => shape,
            Self::Relation(label) => &AbsentShape::Labelled(label),
        };
        let (code, sql_state, message) = match shape {
            AbsentShape::Labelled(label) => (
                "002003",
                "02000",
                format!("{label} '{shown}' does not exist or not authorized."),
            ),
            AbsentShape::Object => (
                "002001",
                "02000",
                format!("Object '{shown}' does not exist or not authorized."),
            ),
            AbsentShape::Unnamed => (
                "002043",
                "02000",
                "Object does not exist, or operation cannot be performed.".to_string(),
            ),
            AbsentShape::Fixed(message) => ("000002", "0A000", message.to_string()),
        };
        EmulatorError::Compile {
            code,
            sql_state,
            message,
        }
    }
}

/// The object-name argument as an identifier, resolved like a reference in a
/// statement would be.
fn object_name(written: &str) -> Result<ObjectName, EmulatorError> {
    let mut parser = Parser::new(&SnowflakeDialect {})
        .try_with_sql(written)
        .map_err(EmulatorError::Parser)?;
    let name = parser
        .parse_object_name(true)
        .map_err(EmulatorError::Parser)?;
    Ok(name)
}

/// A catalog name in generated SQL: bare when it is one Snowflake would fold to
/// itself (so an object created unquoted reads bare), quoted otherwise — the
/// quoting of `"Mixed"`, which a live account keeps.
fn sql_name(name: &str) -> String {
    if ident::is_bare_identifier(name) && name.to_uppercase() == name {
        name.to_string()
    } else {
        ident::quote(name).to_string()
    }
}

/// The `CREATE` statement for a table, from its declared shape.
fn table_ddl(name: &str, columns: &[DeclaredColumn], properties: &TableProperties) -> String {
    let mut sql = String::from("create or replace ");
    if properties.kind != TableKind::Permanent {
        sql.push_str(properties.kind.label());
        sql.push(' ');
    }
    sql.push_str("TABLE ");
    sql.push_str(name);
    if properties.cluster_by.is_empty() {
        sql.push_str(" (");
    } else {
        sql.push_str(" cluster by (");
        sql.push_str(&properties.cluster_by.join(", "));
        sql.push_str(")(");
    }
    let display: HashMap<&str, String> = columns
        .iter()
        .map(|column| (column.name.as_str(), sql_name(&column.display_name())))
        .collect();
    let constraints = printed_constraints(columns, properties);
    let mut lines: Vec<String> = columns.iter().map(column_ddl).collect();
    lines.extend(
        constraints
            .iter()
            .map(|constraint| constraint_ddl(constraint, &display)),
    );
    for (index, line) in lines.iter().enumerate() {
        sql.push_str("\n\t");
        sql.push_str(line);
        if index + 1 < lines.len() {
            sql.push(',');
        }
    }
    sql.push_str("\n)");
    if let Some(comment) = &properties.comment {
        sql.push_str("COMMENT=");
        sql.push_str(&quote_literal(comment));
        sql.push('\n');
    }
    sql.push(';');
    sql
}

/// The constraints a live account prints, in declaration order.
///
/// A `UNIQUE` whose column list is a primary key's is dropped, together with its
/// name: `CONSTRAINT U1 UNIQUE (x)` beside `CONSTRAINT P1 PRIMARY KEY (x)` prints
/// only the key [live]. The comparison is the list, not the set — `UNIQUE (y, x)`
/// beside `PRIMARY KEY (x, y)` keeps both lines — and a `UNIQUE` on a column a
/// composite key merely includes is kept.
fn printed_constraints(
    columns: &[DeclaredColumn],
    properties: &TableProperties,
) -> Vec<ConstraintDefinition> {
    let constraints = if properties.constraints.is_empty() {
        TableProperties::derived_constraints(columns)
    } else {
        properties.constraints.clone()
    };
    let keys: Vec<Vec<String>> = constraints
        .iter()
        .filter(|constraint| constraint.kind == ConstraintKind::PrimaryKey)
        .map(|constraint| constraint.columns.clone())
        .collect();
    constraints
        .into_iter()
        .filter(|constraint| {
            constraint.kind != ConstraintKind::Unique
                || !keys.iter().any(|key| *key == constraint.columns)
        })
        .collect()
}

/// One column line: its type, then every modifier in the order a live account
/// prints them.
fn column_ddl(column: &DeclaredColumn) -> String {
    let mut line = format!(
        "{} {}",
        sql_name(&column.display_name()),
        column.snowflake_type.sql_type()
    );
    if !column.nullable {
        line.push_str(" NOT NULL");
    }
    if let Some(collation) = &column.collation {
        // The collation is stored with the quotes the statement wrote.
        line.push_str(" COLLATE ");
        line.push_str(collation);
    }
    if let Some(identity) = &column.identity {
        line.push_str(&format!(
            " autoincrement start {} increment {}{}",
            identity.start,
            identity.step,
            if identity.order { " order" } else { " noorder" }
        ));
    }
    if let Some(default) = &column.default_sql {
        line.push_str(" DEFAULT ");
        line.push_str(default);
    }
    if let Some(comment) = &column.comment {
        line.push_str(" COMMENT ");
        line.push_str(&quote_literal(comment));
    }
    line
}

/// One constraint line. The columns are storage keys, so each is printed under
/// the spelling the catalog declares for it.
fn constraint_ddl(constraint: &ConstraintDefinition, display: &HashMap<&str, String>) -> String {
    let mut line = String::new();
    if let Some(name) = &constraint.name {
        line.push_str("constraint ");
        line.push_str(&sql_name(name));
        line.push(' ');
    }
    let columns = constraint
        .columns
        .iter()
        .map(|column| {
            display
                .get(column.as_str())
                .cloned()
                .unwrap_or_else(|| sql_name(column))
        })
        .collect::<Vec<_>>()
        .join(", ");
    match constraint.kind {
        ConstraintKind::PrimaryKey => {
            line.push_str(&format!("primary key ({columns})"));
        }
        ConstraintKind::Unique => {
            line.push_str(&format!("unique ({columns})"));
        }
        ConstraintKind::ForeignKey => {
            line.push_str(&format!(
                "foreign key ({columns}) references {}",
                constraint.references.as_deref().unwrap_or_default()
            ));
        }
        ConstraintKind::Check => {
            line.push_str(&format!(
                "check ({})",
                constraint.expression.as_deref().unwrap_or_default()
            ));
        }
    }
    line
}

/// The `CREATE` statement for a view: its column list, then the body as the user
/// wrote it. Live also generates the list and forces `OR REPLACE`; the body comes
/// from the statement `SHOW VIEWS` reports.
fn view_ddl(name: &str, definition: &ViewDefinition) -> String {
    let columns = definition
        .columns
        .iter()
        .enumerate()
        .map(|(index, column)| {
            let display = definition
                .column_display
                .get(index)
                .filter(|display| !display.is_empty())
                .cloned()
                .unwrap_or_else(|| crate::model::types::snowflake_name(column));
            sql_name(&display)
        })
        .collect::<Vec<_>>();
    let mut sql = String::from("create or replace ");
    if definition.secure {
        sql.push_str("secure ");
    }
    sql.push_str("view ");
    sql.push_str(name);
    sql.push('(');
    for (index, column) in columns.iter().enumerate() {
        sql.push_str("\n\t");
        sql.push_str(column);
        if index + 1 < columns.len() {
            sql.push(',');
        }
    }
    sql.push_str("\n) as ");
    sql.push_str(&view_body(definition));
    sql.push(';');
    sql
}

/// The view's body, taken from the statement as issued so its own spelling,
/// qualification and spacing survive: live reports `select  1  +  1` with the
/// spaces the user wrote [live], and re-rendering the parsed query would not.
///
/// The fallback is the planner's body, for a definition whose issued text is
/// missing or does not name an `AS`.
fn view_body(definition: &ViewDefinition) -> String {
    body_after_as(&definition.definition_text()).unwrap_or_else(|| definition.sql.clone())
}

/// The text after the first top-level `AS` of a `CREATE VIEW` statement.
///
/// `AS` inside the column list (`CREATE VIEW v (a, b) AS …`) sits in parentheses,
/// and the word inside a string literal or a quoted identifier is not a token of
/// its own, so the first `AS` at depth zero is the one that starts the body.
fn body_after_as(sql: &str) -> Option<String> {
    let tokens = Tokenizer::new(&SnowflakeDialect {}, sql)
        .tokenize_with_location()
        .ok()?;
    let line_starts = ident::line_starts(sql);
    let mut depth = 0usize;
    for (index, token) in tokens.iter().enumerate() {
        match &token.token {
            Token::LParen => depth += 1,
            Token::RParen => depth = depth.saturating_sub(1),
            Token::Word(word) if depth == 0 && word.value.eq_ignore_ascii_case("as") => {
                let body_token = tokens.get(index + 1)?;
                let start = ident::byte_offset(sql, &line_starts, body_token.span.start)?;
                let body = sql.get(start..)?.trim();
                let body = body.strip_suffix(';').unwrap_or(body);
                return Some(body.trim_end().to_string());
            }
            _ => {}
        }
    }
    None
}

/// Whether a call is `GET_DDL`, whatever its arguments look like.
fn is_get_ddl(function: &Function) -> bool {
    if function.over.is_some() || function.filter.is_some() || !function.within_group.is_empty() {
        return false;
    }
    function
        .name
        .0
        .last()
        .and_then(|part| part.as_ident())
        .map(|ident| ident.value.eq_ignore_ascii_case("get_ddl"))
        .unwrap_or(false)
}

/// Replaces each call with the value it answers.
struct Substitute {
    answers: Vec<(String, String)>,
    /// A projection this pass rewrote keeps the name the user wrote, which for
    /// this call is its own text.
    names: ProjectionNamer,
}

impl VisitorMut for Substitute {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        self.names.enter(&query.body);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        self.names.leave(query.body.as_mut());
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        if !matches!(expr, Expr::Function(_)) {
            return ControlFlow::Continue(());
        }
        let written = expr.to_string();
        if let Some((_, ddl)) = self.answers.iter().find(|(call, _)| *call == written) {
            *expr = Expr::Value(Value::SingleQuotedString(ddl.clone()).into());
        }
        ControlFlow::Continue(())
    }
}
