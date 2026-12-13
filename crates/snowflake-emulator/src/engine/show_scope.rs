//! The `[ IN … ] [ STARTS WITH … ] [ LIMIT n [ FROM '…' ] ]` clauses of the
//! `SHOW` family.
//!
//! `sqlparser` parses all of these into `ShowStatementOptions`, and dropping them
//! on the floor would answer `SHOW TABLES IN SCHEMA other` with the *session*
//! schema's rows and a success status, which a client cannot tell
//! apart from the right answer. The documented clause set differs per statement
//! (`sql-reference/sql/show-tables`, `show-schemas`, `show-databases`,
//! `show-columns`, `show-stages`), so each statement passes a [`Policy`] and
//! anything the policy does not list is an error naming the clause - never a
//! silent widening.
//!
//! A scope that does not exist is an error too. An *existing* but empty scope is
//! not: it answers the full header with zero rows, which is the distinction a
//! caller needs to tell "nothing here" from "wrong name".

use datafusion::sql::sqlparser::ast::{
    ShowStatementFilter, ShowStatementFilterPosition, ShowStatementInParentType,
    ShowStatementOptions,
};

use crate::engine::session::Session;
use crate::error::EmulatorError;

/// `SHOW` returns "a maximum of ten thousand records"
/// (`sql-reference/sql/show-variables`, usage notes); every statement in the
/// family shares the cap.
pub(crate) const ROW_LIMIT: usize = 10_000;

/// The namespace a statement lists.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Scope {
    /// `None` lists every database in the account.
    pub databases: Option<Vec<String>>,
    /// `None` lists every schema of each database.
    pub schema: Option<String>,
}

impl Scope {
    fn session(session: &Session) -> Self {
        Self {
            databases: Some(vec![session.database.clone()]),
            schema: Some(session.schema.clone()),
        }
    }
}

/// The `IN` parent types a statement documents.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Parent {
    Account,
    Database,
    Schema,
    Table,
    View,
}

/// The namespace a statement lists when it has no `IN` clause. `SHOW TABLES`
/// defaults to the session schema, `SHOW SCHEMAS` to every schema of the session
/// database (`sql-reference/sql/show-schemas`), and `SHOW DATABASES` to the whole
/// account.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DefaultScope {
    Session,
    Database,
    Account,
}

/// What `IN <name>`, with no object-type keyword in front of it, names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BareName {
    /// `IN <schema_name>`, documented for tables, views, objects and stages.
    Schema,
    /// `IN [ DATABASE ] <db_name>`: the `DATABASE` keyword is optional
    /// (`sql-reference/sql/show-schemas`), so a bare name is a database here.
    Database,
    /// The statement documents no bare form.
    None,
}

/// The documented clause set of one `SHOW` statement.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Policy {
    pub what: &'static str,
    pub default: DefaultScope,
    pub parents: &'static [Parent],
    pub bare_name: BareName,
    pub starts_with: bool,
    pub limit: bool,
    /// The `TERSE` column set this statement's handler can produce. `None` means
    /// `TERSE` is either undocumented or not implemented, and the clause is
    /// rejected by name.
    pub terse: Option<&'static [&'static str]>,
}

/// `SHOW TERSE {SCHEMAS,DATABASES}`: both pages document the same five columns.
/// `kind` is NULL for a schema — "not applicable", and `schema_name` is
/// "redundant with `name`" (`sql-reference/sql/show-schemas`) — while a database
/// fills `kind` in and leaves `database_name`/`schema_name` NULL.
pub(crate) const TERSE_NAMESPACE: &[&str] =
    &["created_on", "name", "kind", "database_name", "schema_name"];

pub(crate) const TABLES: Policy = Policy {
    what: "TABLES",
    default: DefaultScope::Session,
    parents: &[Parent::Account, Parent::Database, Parent::Schema],
    bare_name: BareName::Schema,
    starts_with: true,
    limit: true,
    terse: Some(TERSE_NAMESPACE),
};

pub(crate) const SCHEMAS: Policy = Policy {
    what: "SCHEMAS",
    default: DefaultScope::Database,
    parents: &[Parent::Account, Parent::Database],
    bare_name: BareName::Database,
    starts_with: true,
    limit: true,
    terse: Some(TERSE_NAMESPACE),
};

/// `SHOW DATABASES` lists the whole account; `IN ACCOUNT` is accepted (a live
/// account accepts it even though the page's syntax block omits `IN`), and any
/// other `IN` is refused — a live account answers `Cannot show objects of type
/// DATABASE in DATABASE` (2041).
pub(crate) const DATABASES: Policy = Policy {
    what: "DATABASES",
    default: DefaultScope::Account,
    parents: &[Parent::Account],
    bare_name: BareName::None,
    starts_with: true,
    limit: true,
    terse: Some(TERSE_NAMESPACE),
};

pub(crate) const VIEWS: Policy = Policy {
    what: "VIEWS",
    default: DefaultScope::Session,
    parents: &[Parent::Account, Parent::Database, Parent::Schema],
    bare_name: BareName::Schema,
    starts_with: true,
    limit: true,
    terse: Some(TERSE_NAMESPACE),
};

pub(crate) const OBJECTS: Policy = Policy {
    what: "OBJECTS",
    default: DefaultScope::Session,
    parents: &[Parent::Account, Parent::Database, Parent::Schema],
    bare_name: BareName::Schema,
    starts_with: true,
    limit: true,
    terse: Some(TERSE_NAMESPACE),
};

pub(crate) const COLUMNS: Policy = Policy {
    what: "COLUMNS",
    default: DefaultScope::Session,
    parents: &[
        Parent::Account,
        Parent::Database,
        Parent::Schema,
        Parent::Table,
        Parent::View,
    ],
    bare_name: BareName::None,
    starts_with: false,
    limit: false,
    terse: None,
};

/// `SHOW [TERSE] …`: a `TERSE` request for a statement whose handler has no
/// `TERSE` shape is rejected by name, because answering the full shape instead is
/// the silent divergence this module exists to remove.
pub(crate) fn reject_output_flags(
    policy: &Policy,
    terse: bool,
    extended: bool,
    full: bool,
    external: bool,
) -> Result<(), EmulatorError> {
    let what = policy.what;
    if terse && policy.terse.is_none() {
        return Err(EmulatorError::Unsupported(format!(
            "SHOW TERSE {what} is not implemented: the emulator answers only the full {what} shape"
        )));
    }
    if extended {
        return Err(EmulatorError::Unsupported(format!(
            "SHOW EXTENDED {what} is not supported"
        )));
    }
    if full {
        return Err(EmulatorError::Unsupported(format!(
            "SHOW FULL {what} is not supported"
        )));
    }
    if external {
        return Err(EmulatorError::Unsupported(format!(
            "SHOW EXTERNAL {what} is not supported"
        )));
    }
    Ok(())
}

/// `SHOW [TERSE] … [ HISTORY ]`: nothing dropped is retained (there is no
/// `UNDROP`), so `HISTORY` adds no rows and is accepted. `SCHEMAS` and
/// `DATABASES` also gain a `dropped_on` column under `HISTORY`, so those two pass
/// the flag to their handler instead of calling this.
pub(crate) fn reject_history(history: bool) -> Result<(), EmulatorError> {
    let _ = history;
    Ok(())
}

/// The `LIKE '<pattern>'` of a statement, and the (optional) prefix and cursor.
pub(crate) struct Filters {
    pub like: Option<String>,
    pub starts_with: Option<String>,
    pub limit: Option<usize>,
    pub from: Option<String>,
}

/// Parse the clauses a [`Policy`] allows. A clause the statement does not
/// document, or a `LIKE`-shaped filter this emulator does not implement, is an
/// error naming it.
pub(crate) fn filters(
    policy: &Policy,
    options: &ShowStatementOptions,
) -> Result<Filters, EmulatorError> {
    let what = policy.what;
    if options.starts_with.is_some() && !policy.starts_with {
        return Err(EmulatorError::Unsupported(format!(
            "SHOW {what} STARTS WITH is not documented"
        )));
    }
    if options.limit.is_some() && !policy.limit {
        return Err(EmulatorError::Unsupported(format!(
            "SHOW {what} LIMIT is not documented"
        )));
    }
    if options.limit_from.is_some() && !policy.limit {
        return Err(EmulatorError::Unsupported(format!(
            "SHOW {what} LIMIT … FROM is not documented"
        )));
    }
    let like = match &options.filter_position {
        None => None,
        Some(
            ShowStatementFilterPosition::Infix(filter)
            | ShowStatementFilterPosition::Suffix(filter),
        ) => match filter {
            ShowStatementFilter::Like(pattern) => Some(pattern.clone()),
            other => {
                return Err(EmulatorError::Unsupported(format!(
                    "SHOW {what} {other} is not implemented"
                )));
            }
        },
    };
    let limit = match &options.limit {
        None => None,
        Some(expr) => Some(literal_usize(expr).ok_or_else(|| {
            EmulatorError::Sql(format!("SHOW {what} LIMIT expects a non-negative integer"))
        })?),
    };
    Ok(Filters {
        like,
        starts_with: match &options.starts_with {
            None => None,
            Some(value) => Some(string_literal(value, what, "STARTS WITH")?),
        },
        limit,
        from: match &options.limit_from {
            None => None,
            Some(value) => Some(string_literal(value, what, "LIMIT … FROM")?),
        },
    })
}

fn string_literal(
    value: &datafusion::sql::sqlparser::ast::ValueWithSpan,
    what: &'static str,
    clause: &'static str,
) -> Result<String, EmulatorError> {
    match &value.value {
        datafusion::sql::sqlparser::ast::Value::SingleQuotedString(text) => Ok(text.clone()),
        _ => Err(EmulatorError::Sql(format!(
            "SHOW {what} {clause} expects a string in single quotes"
        ))),
    }
}

fn literal_usize(expr: &datafusion::sql::sqlparser::ast::Expr) -> Option<usize> {
    use datafusion::sql::sqlparser::ast::{Expr, Value};
    match expr {
        Expr::Value(value) => match &value.value {
            Value::Number(number, _) => number.parse::<usize>().ok(),
            _ => None,
        },
        Expr::UnaryOp {
            op: datafusion::sql::sqlparser::ast::UnaryOperator::Minus,
            ..
        } => None,
        _ => None,
    }
}

/// `STARTS WITH '<prefix>'`: a case-**sensitive** prefix on the object name
/// (`sql-reference/sql/show-tables`).
pub(crate) fn keeps_prefix(prefix: Option<&str>, name: &str) -> bool {
    prefix.is_none_or(|prefix| name.starts_with(prefix))
}

/// Apply `LIMIT n [ FROM '<cursor>' ]` to rows already ordered lexicographically
/// by (database, schema, name).
///
/// `FROM` is a case-sensitive cursor: it keeps the rows whose object name is
/// lexicographically greater than the string, which is also why
/// `STARTS WITH 'A' … FROM 'B'` returns nothing
/// (`sql-reference/sql/show-tables`, `LIMIT`). A row whose name cell is NULL
/// never matches: it has no name to compare, and no `SHOW` statement emits one.
pub(crate) fn apply_limit(
    rows: &mut Vec<Vec<Option<String>>>,
    name_index: usize,
    from: Option<&str>,
    limit: Option<usize>,
) {
    if let Some(cursor) = from {
        rows.retain(|row| row[name_index].as_deref().is_some_and(|name| name > cursor));
    }
    cap(rows, limit);
}

fn cap<T>(rows: &mut Vec<Vec<T>>, limit: Option<usize>) {
    if let Some(limit) = limit {
        rows.truncate(limit);
    }
    rows.truncate(ROW_LIMIT);
}

/// Parse the `IN …` clause into a scope, validating that the namespace exists.
pub(crate) async fn resolve(
    engine: &super::Engine,
    session: &Session,
    options: &ShowStatementOptions,
    policy: &Policy,
) -> Result<Scope, EmulatorError> {
    let what = policy.what;
    let Some(show_in) = &options.show_in else {
        return Ok(match policy.default {
            DefaultScope::Session => Scope::session(session),
            DefaultScope::Database => Scope {
                databases: Some(vec![session.database.clone()]),
                schema: None,
            },
            DefaultScope::Account => Scope {
                databases: None,
                schema: None,
            },
        });
    };
    let parent = match show_in.parent_type {
        Some(ShowStatementInParentType::Account) => Parent::Account,
        Some(ShowStatementInParentType::Database) => Parent::Database,
        Some(ShowStatementInParentType::Schema) => Parent::Schema,
        Some(ShowStatementInParentType::Table) => Parent::Table,
        Some(ShowStatementInParentType::View) => Parent::View,
        // `IN <name>`: the keyword in front of the name is optional, and what the
        // name denotes differs per statement.
        None => match policy.bare_name {
            BareName::Schema => Parent::Schema,
            BareName::Database => Parent::Database,
            BareName::None => {
                return Err(EmulatorError::Unsupported(format!(
                    "SHOW {what} IN <name> is not documented"
                )));
            }
        },
    };
    if !policy.parents.contains(&parent) {
        return Err(EmulatorError::Unsupported(format!(
            "SHOW {what} IN {} is not documented",
            parent_keyword(parent)
        )));
    }
    let name = show_in.parent_name.as_ref();
    match parent {
        Parent::Account => Ok(Scope {
            databases: None,
            schema: None,
        }),
        Parent::Database => {
            let database = match name {
                Some(name) => crate::engine::ast_helpers::last_ident_key(name),
                None => session.database.clone(),
            };
            engine.require_show_database(&database).await?;
            Ok(Scope {
                databases: Some(vec![database]),
                schema: None,
            })
        }
        Parent::Schema => {
            let (database, schema) = match name {
                Some(name) => super::resolve_schema_name(name, session)?,
                None => (session.database.clone(), session.schema.clone()),
            };
            engine.require_show_database(&database).await?;
            engine.require_show_schema(&database, &schema).await?;
            Ok(Scope {
                databases: Some(vec![database]),
                schema: Some(schema),
            })
        }
        Parent::Table | Parent::View => unreachable!("only COLUMNS documents TABLE/VIEW"),
    }
}

fn parent_keyword(parent: Parent) -> &'static str {
    match parent {
        Parent::Account => "ACCOUNT",
        Parent::Database => "DATABASE",
        Parent::Schema => "SCHEMA",
        Parent::Table => "TABLE",
        Parent::View => "VIEW",
    }
}

impl super::Engine {
    /// A namespace a `SHOW` listing names must exist.
    ///
    /// Every listing answers the payload-free `002043 (02000) Object does not
    /// exist, or operation cannot be performed.` for a scope it cannot resolve,
    /// where a named object in a statement answers `002003` with its kind.
    pub(crate) async fn require_show_database(&self, database: &str) -> Result<(), EmulatorError> {
        if self
            .catalog
            .database_names()
            .await
            .iter()
            .any(|name| name.eq_ignore_ascii_case(database))
        {
            return Ok(());
        }
        Err(EmulatorError::ObjectMissing)
    }

    /// [`Self::require_show_database`] for a schema.
    pub(crate) async fn require_show_schema(
        &self,
        database: &str,
        schema: &str,
    ) -> Result<(), EmulatorError> {
        if self
            .catalog
            .schema_names(database)
            .await
            .iter()
            .any(|name| name.eq_ignore_ascii_case(schema))
        {
            return Ok(());
        }
        Err(EmulatorError::ObjectMissing)
    }

    /// `SHOW COLUMNS` names the database it could not resolve.
    ///
    /// Measured on a live account: `SHOW COLUMNS IN DATABASE nosuch` and
    /// `SHOW COLUMNS IN SCHEMA nosuch.x` answer `002003 (02000) Database 'NOSUCH'
    /// does not exist or not authorized.`, while every other listing answers the
    /// payload-free `002043`.
    pub(crate) async fn require_describable_database(
        &self,
        database: &str,
    ) -> Result<(), EmulatorError> {
        if self
            .catalog
            .database_names()
            .await
            .iter()
            .any(|name| name.eq_ignore_ascii_case(database))
        {
            return Ok(());
        }
        Err(EmulatorError::DatabaseNotFound(database.to_uppercase()))
    }

    /// [`Self::require_describable_database`] for a schema, which live names
    /// `DATABASE.SCHEMA`.
    pub(crate) async fn require_describable_schema(
        &self,
        database: &str,
        schema: &str,
    ) -> Result<(), EmulatorError> {
        if self
            .catalog
            .schema_names(database)
            .await
            .iter()
            .any(|name| name.eq_ignore_ascii_case(schema))
        {
            return Ok(());
        }
        Err(EmulatorError::SchemaNotFound(format!(
            "{}.{}",
            database.to_uppercase(),
            schema.to_uppercase()
        )))
    }

    /// The databases a scope covers, in catalog order.
    pub(crate) async fn scoped_databases(&self, scope: &Scope) -> Vec<String> {
        match &scope.databases {
            Some(databases) => databases.clone(),
            None => self.catalog.database_names().await,
        }
    }

    /// The schemas of `database` a scope covers.
    pub(crate) async fn scoped_schemas(&self, scope: &Scope, database: &str) -> Vec<String> {
        match &scope.schema {
            Some(schema) => vec![schema.clone()],
            None => self.catalog.schema_names(database).await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::sql::sqlparser::ast::Statement;
    use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
    use datafusion::sql::sqlparser::parser::Parser;

    fn tables_options(sql: &str) -> ShowStatementOptions {
        let mut statements = Parser::parse_sql(&SnowflakeDialect {}, sql).expect("parses");
        match statements.remove(0) {
            Statement::ShowTables { show_options, .. } => show_options,
            other => panic!("expected SHOW TABLES, got {other:?}"),
        }
    }

    /// The pagination clauses must survive the parser: the engine can only honour
    /// what it is handed.
    #[test]
    fn pagination_clauses_parse_into_the_options() {
        let options =
            tables_options("SHOW TABLES LIKE 'A%' IN SCHEMA s STARTS WITH 'B' LIMIT 5 FROM 'C'");
        assert!(options.starts_with.is_some(), "STARTS WITH");
        assert!(options.limit.is_some(), "LIMIT");
        assert!(options.limit_from.is_some(), "LIMIT … FROM");
        assert!(options.show_in.is_some(), "IN");
    }

    #[test]
    fn prefixes_are_case_sensitive() {
        assert!(keeps_prefix(Some("SHOW"), "SHOW_A"));
        assert!(!keeps_prefix(Some("show"), "SHOW_A"));
        assert!(keeps_prefix(None, "anything"));
    }
}
