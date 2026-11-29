//! Exact object-name resolution.
//!
//! An unquoted identifier reaches the catalog upper-cased and a quoted one as
//! written, and a reference then matches a stored name **exactly**: `SELECT * FROM
//! mixed` does not find a table created as `"MiXeD"` (`sql-reference/
//! identifiers-syntax`).
//!
//! The storage key is the lower-cased name, so two spellings of one name always
//! reach one directory. That makes the rule cheap here: a reference is resolved
//! the way it always was, and the *spelling* it used is then compared with the
//! name the object was created under. The pass therefore only ever rejects a
//! statement; it never rewrites one, which is what makes it safe to run on every
//! statement before the rewrites do.
//!
//! What is checked is the object a statement names:
//!
//! - a table or view — every relation in a query, and every DDL/DML target,
//! - the database and schema parts of a qualified name.
//!
//! What is *not* checked: a column (the planner keeps column names folded, which
//! is the documented remaining gap — a quoted column is indistinguishable from an
//! unquoted one once it reaches the plan), a temporary table (its store keys by
//! the same folded name and holds no recorded spelling), and an object kind the
//! emulator keeps outside the table catalog (a sequence, a stage, a file format).
//!
//! Live evidence for the messages, measured on connection `sf-live`:
//!
//! ```text
//! SELECT * FROM "USER$solemnpriest".INFORMATION_SCHEMA."Tables"
//!   002003 (42S02): SQL compilation error: Object '"USER$solemnpriest".INFORMATION_SCHEMA."Tables"' does not exist or not authorized.
//! SELECT * FROM "Snowflake".INFORMATION_SCHEMA.tables
//!   002003 (02000): SQL compilation error: Database '"Snowflake"' does not exist or not authorized.
//! SELECT * FROM SNOWFLAKE_LEARNING_DB.PUBLIC.t
//!   002003 (02000): SQL compilation error: Schema 'SNOWFLAKE_LEARNING_DB.PUBLIC' does not exist or not authorized.
//! ```
//!
//! The database's stored name is `USER$solemnpriest` — `SHOW DATABASES` lists it
//! that way, the quoted spelling resolves, and both the unquoted `USER$SOLEMNPRIEST`
//! and the quoted upper-case one are the errors above. So a wrong spelling is
//! reported under the kind it was written against, as written, quotes included.

use datafusion::sql::sqlparser::ast::{
    FromTable, Ident, ObjectName, ObjectNamePart, ObjectType, SchemaName, Statement, TableFactor,
    TableObject, Use, Visit, Visitor,
};
use std::collections::HashSet;
use std::ops::ControlFlow;

use crate::catalog::CatalogStore;
use crate::engine::session::Session;
use crate::error::EmulatorError;
use crate::model::ident::{display_ident, key_ident};

/// The kind of object a reference names, which decides what it is compared with.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Kind {
    /// A table or a view: both live in a schema and are looked up the same way.
    Relation,
    Schema,
    Database,
}

/// One reference, as written.
#[derive(Debug)]
struct Reference {
    kind: Kind,
    parts: Vec<Ident>,
}

/// The objects a statement *creates*, which have no stored spelling to match:
/// `CREATE SCHEMA "Mixed"` is how that spelling comes to exist.
fn creation_targets(statement: &Statement) -> Vec<Reference> {
    let mut created = Vec::new();
    match statement {
        Statement::CreateTable(create) => {
            created.push(Reference::new(Kind::Relation, &create.name));
        }
        Statement::CreateView(create) => {
            created.push(Reference::new(Kind::Relation, &create.name));
        }
        Statement::CreateSchema {
            schema_name: SchemaName::Simple(name),
            ..
        } => {
            created.push(Reference::new(Kind::Schema, name));
        }
        Statement::CreateDatabase { db_name, .. } => {
            created.push(Reference::new(Kind::Database, db_name));
        }
        _ => {}
    }
    created
}

impl Reference {
    fn new(kind: Kind, name: &ObjectName) -> Self {
        Self {
            kind,
            parts: name
                .0
                .iter()
                .filter_map(ObjectNamePart::as_ident)
                .cloned()
                .collect(),
        }
    }

    /// The storage keys of the parts.
    fn keys(&self) -> Vec<String> {
        self.parts.iter().map(key_ident).collect()
    }

    /// The spelling the part at `index` asks for: upper-cased when it was
    /// unquoted, verbatim when it was quoted.
    fn display(&self, index: usize) -> Option<String> {
        self.parts.get(index).map(display_ident)
    }

    /// The name written out the way Snowflake quotes it back: every part as
    /// written, a quoted part inside double quotes with any internal quote
    /// doubled.
    fn written_upto(&self, count: usize) -> String {
        self.parts
            .iter()
            .take(count)
            .map(|ident| match ident.quote_style {
                Some(quote) => format!(
                    "{quote}{}{quote}",
                    ident.value.replace(quote, &format!("{quote}{quote}"))
                ),
                None => ident.value.clone(),
            })
            .collect::<Vec<_>>()
            .join(".")
    }
}

/// Every object a statement names, with the duplicates the visitor and the
/// explicit match below report twice removed.
fn references(statement: &Statement) -> Vec<Reference> {
    let mut collected = Vec::new();
    let mut relations = RelationNames::default();
    let _ = statement.visit(&mut relations);
    for name in relations.0 {
        collected.push(Reference::new(Kind::Relation, &name));
    }
    match statement {
        // The names `sqlparser` does not mark as a relation visit, so the
        // visitor above cannot see them.
        Statement::CreateView(create) => {
            collected.push(Reference::new(Kind::Relation, &create.name));
        }
        Statement::Drop {
            object_type, names, ..
        } => {
            let kind = match object_type {
                ObjectType::Table | ObjectType::View | ObjectType::MaterializedView => {
                    Some(Kind::Relation)
                }
                ObjectType::Schema => Some(Kind::Schema),
                ObjectType::Database => Some(Kind::Database),
                _ => None,
            };
            if let Some(kind) = kind {
                for name in names {
                    collected.push(Reference::new(kind, name));
                }
            }
        }
        Statement::CreateSchema {
            schema_name: SchemaName::Simple(name),
            ..
        } => {
            collected.push(Reference::new(Kind::Schema, name));
        }
        Statement::CreateDatabase { db_name, .. } => {
            collected.push(Reference::new(Kind::Database, db_name));
        }
        Statement::CopyIntoSnowflake {
            kind: datafusion::sql::sqlparser::ast::CopyIntoSnowflakeKind::Table,
            into,
            ..
        } => {
            collected.push(Reference::new(Kind::Relation, into));
        }
        Statement::Truncate(truncate) => {
            for table in &truncate.table_names {
                collected.push(Reference::new(Kind::Relation, &table.name));
            }
        }
        // An `INSERT`'s target is a `TableObject`, which the visitor does not
        // reach as a relation.
        Statement::Insert(insert) => {
            if let TableObject::TableName(name) = &insert.table {
                collected.push(Reference::new(Kind::Relation, name));
            }
        }
        // A `DELETE`'s `FROM` holds table factors the visitor does reach; the
        // ones carrying a join are re-read here so a qualified name is checked
        // the same way a bare one is.
        Statement::Delete(delete) => {
            let tables = match &delete.from {
                FromTable::WithFromKeyword(tables) | FromTable::WithoutKeyword(tables) => tables,
            };
            for table in tables {
                if let TableFactor::Table { name, .. } = &table.relation {
                    collected.push(Reference::new(Kind::Relation, name));
                }
            }
        }
        _ => {}
    }
    collected
}

/// Relations reached through `visit_relation`: every `TableFactor::Table` in a
/// query, plus the annotated `CREATE TABLE`/`ALTER TABLE` names.
#[derive(Default)]
struct RelationNames(Vec<ObjectName>);

impl Visitor for RelationNames {
    type Break = ();

    fn pre_visit_relation(&mut self, relation: &ObjectName) -> ControlFlow<()> {
        self.0.push(relation.clone());
        ControlFlow::Continue(())
    }
}

/// The names a `WITH` clause declares anywhere in the statement.
///
/// A CTE reference is not an object reference, and the visitor above cannot tell
/// them apart. Collecting every CTE name in the statement rather than tracking
/// scope can only *skip* a check (a base table shadowed by a CTE of the same name
/// is not validated), never reject a valid statement.
#[derive(Default)]
struct CteNames(HashSet<String>);

impl Visitor for CteNames {
    type Break = ();

    fn pre_visit_query(
        &mut self,
        query: &datafusion::sql::sqlparser::ast::Query,
    ) -> ControlFlow<()> {
        if let Some(with) = &query.with {
            for cte in &with.cte_tables {
                self.0.insert(key_ident(&cte.alias.name));
            }
        }
        ControlFlow::Continue(())
    }
}

/// Reject a statement that names an existing object by a spelling it was not
/// created under.
///
/// Runs before the rewrites, on the statement as parsed: a rewrite may quote or
/// rename what the user wrote, and the rule is about the user's spelling.
pub(crate) async fn validate(
    session: &Session,
    statement: &Statement,
) -> Result<(), EmulatorError> {
    if let Statement::Use(use_statement) = statement {
        return validate_use(session, use_statement).await;
    }
    let mut ctes = CteNames::default();
    let _ = statement.visit(&mut ctes);
    let created: HashSet<(Kind, Vec<String>)> = creation_targets(statement)
        .iter()
        .map(|reference| (reference.kind, reference.keys()))
        .collect();
    let mut checked: HashSet<(Kind, Vec<String>)> = HashSet::new();
    for reference in references(statement) {
        let keys = reference.keys();
        // A one-part relation name bound by a `WITH` is the CTE, not an object.
        if reference.kind == Kind::Relation && keys.len() == 1 && ctes.0.contains(&keys[0]) {
            continue;
        }
        if !checked.insert((reference.kind, keys.clone())) {
            continue;
        }
        // A name the statement creates has no stored spelling to match: the
        // creation is how that spelling comes to exist. Its namespace parts are
        // still checked, because those have to resolve.
        let creates = created.contains(&(reference.kind, keys.clone()));
        check(session, &reference, &keys, creates).await?;
    }
    Ok(())
}

/// `USE DATABASE`/`USE SCHEMA` resolves the same way, but Snowflake reports a
/// payload-free `002043` when the spelling does not resolve rather than naming
/// the object, so the two are checked here rather than through [`check`].
async fn validate_use(session: &Session, use_statement: &Use) -> Result<(), EmulatorError> {
    let catalog = session.catalog();
    match use_statement {
        Use::Database(name) => {
            let reference = Reference::new(Kind::Database, name);
            let keys = reference.keys();
            let Some(key) = keys.first() else {
                return Ok(());
            };
            if reference.display(0).as_deref() != Some(&catalog.database_display(key).await) {
                return Err(EmulatorError::ObjectMissing);
            }
        }
        Use::Schema(name) => {
            let reference = Reference::new(Kind::Schema, name);
            let keys = reference.keys();
            let (database, index) = match keys.len() {
                1 => (session.database.as_str(), 0),
                2 => (keys[0].as_str(), 1),
                _ => return Ok(()),
            };
            if keys.len() == 2
                && reference.display(0).as_deref()
                    != Some(&catalog.database_display(database).await)
            {
                return Err(EmulatorError::ObjectMissing);
            }
            if reference.display(index).as_deref()
                != Some(&catalog.schema_display(database, &keys[index]).await)
            {
                return Err(EmulatorError::ObjectMissing);
            }
        }
        _ => {}
    }
    Ok(())
}

/// A namespace part is also a directory name, and the traversal guard runs on
/// it elsewhere; this pass stays out of that error's way.
fn is_path_component(key: &str) -> bool {
    crate::catalog::validate_path_identifier("object", key).is_ok()
}

async fn check(
    session: &Session,
    reference: &Reference,
    keys: &[String],
    creates: bool,
) -> Result<(), EmulatorError> {
    let catalog = session.catalog();
    match reference.kind {
        Kind::Relation => check_relation(catalog, session, reference, keys, creates).await,
        Kind::Schema => {
            if creates {
                return Ok(());
            }
            let (database, index) = match keys.len() {
                1 => (session.database.clone(), 0),
                2 => (keys[0].clone(), 1),
                _ => return Ok(()),
            };
            if keys.len() == 2 {
                check_database(catalog, reference, keys, 0).await?;
            }
            check_schema(catalog, reference, &database, keys, index).await
        }
        Kind::Database if creates => Ok(()),
        Kind::Database => check_database(catalog, reference, keys, 0).await,
    }
}

/// A database part: a database that exists under another spelling is a different
/// database, and Snowflake reports it as one.
async fn check_database(
    catalog: &CatalogStore,
    reference: &Reference,
    keys: &[String],
    index: usize,
) -> Result<(), EmulatorError> {
    let Some(key) = keys.get(index) else {
        return Ok(());
    };
    // A part the storage path rejects is that statement's own error to report.
    if !is_path_component(key) {
        return Ok(());
    }
    let stored = catalog.database_display(key).await;
    match reference.display(index) {
        Some(written) if written != stored => Err(EmulatorError::DatabaseNotFound(written)),
        _ => Ok(()),
    }
}

/// A schema part, reported with the database part as written when it has one.
async fn check_schema(
    catalog: &CatalogStore,
    reference: &Reference,
    database: &str,
    keys: &[String],
    index: usize,
) -> Result<(), EmulatorError> {
    let Some(key) = keys.get(index) else {
        return Ok(());
    };
    if !is_path_component(key) {
        return Ok(());
    }
    let stored = catalog.schema_display(database, key).await;
    match reference.display(index) {
        Some(written) if written != stored => Err(EmulatorError::SchemaNotFound(
            reference.written_upto(index + 1),
        )),
        _ => Ok(()),
    }
}

async fn check_relation(
    catalog: &CatalogStore,
    session: &Session,
    reference: &Reference,
    keys: &[String],
    creates: bool,
) -> Result<(), EmulatorError> {
    let (database, schema, table) = match (reference.parts.len(), keys) {
        (1, keys) => (
            session.database.clone(),
            session.schema.clone(),
            keys[0].clone(),
        ),
        (2, keys) => (session.database.clone(), keys[0].clone(), keys[1].clone()),
        (3, keys) => (keys[0].clone(), keys[1].clone(), keys[2].clone()),
        _ => return Ok(()),
    };
    // The namespace parts are checked only when the statement wrote them: the
    // session's current database and schema are not a spelling the user chose.
    if reference.parts.len() == 3 {
        check_database(catalog, reference, keys, 0).await?;
    }
    if reference.parts.len() >= 2 {
        check_schema(
            catalog,
            reference,
            &database,
            keys,
            reference.parts.len() - 2,
        )
        .await?;
    }
    if creates {
        return Ok(());
    }
    let Some(stored) = catalog.relation_display(&database, &schema, &table).await else {
        // Nothing is stored under that key, so this is the ordinary not-found
        // path's statement to fail, not this pass's.
        return Ok(());
    };
    match reference.display(reference.parts.len() - 1) {
        Some(written) if written != stored => Err(EmulatorError::ObjectNotFound(
            reference.written_upto(reference.parts.len()),
        )),
        _ => Ok(()),
    }
}
