//! Exact object-name resolution.
//!
//! An unquoted identifier reaches the catalog upper-cased and a quoted one as
//! written, and a reference then matches a stored name **exactly**: `SELECT * FROM
//! mixed` does not find a table created as `"MiXeD"` (`sql-reference/
//! identifiers-syntax`).
//!
//! Two spellings of one name are two objects, so the storage key cannot be the
//! lower-cased name for both: the first object keeps that key and a second one is
//! stored under a key derived from its own spelling (`catalog::collision_key`).
//! That makes the rule cheap here: a reference is resolved to the key its spelling
//! reaches, and the spelling is then compared with the name the object was created
//! under.
//!
//! The pass rejects a statement whose spelling reaches nothing, and it *rewrites*
//! one whose spelling reaches a collision key — the planner folds a relation name
//! to the lower-cased key, which is the other object, so the relation and any
//! qualifier written with that spelling are pointed at the resolved key
//! ([`rewrite_colliding_relations`]). A spelling a `WITH` clause or a table alias
//! declares is left to that binding. The rewrite only ever fires for a collision
//! key, so an ordinary statement is planned exactly as written.
//!
//! What is checked is the object a statement names:
//!
//! - a table or view — every relation in a query, and every DDL/DML target,
//! - the database and schema parts of a qualified name.
//!
//! What is *not* checked, each because the object's stored spelling is not
//! recorded where this pass could read it:
//!
//! - a column — the planner keeps column names folded, which is the documented
//!   remaining gap: a quoted column is indistinguishable from an unquoted one once
//!   it reaches the plan;
//! - a temporary table — its store keys by the same folded name and records no
//!   spelling, and it shadows a permanent table of that key, so the check steps
//!   aside rather than refusing a valid statement;
//! - a built-in `INFORMATION_SCHEMA` relation — registered by the planner with no
//!   sidecar, so `"INFORMATION_SCHEMA"."Tables"` still resolves;
//! - the namespace a `SHOW … IN` clause names, whose parts this pass cannot tell
//!   apart from a `schema.table` reference;
//! - an object kind the emulator keeps outside the table catalog (a sequence, a
//!   stage, a file format, a function).
//!
//! Measured on connection `sf-live`, in a scratch schema that the account can
//! write to — object-level casing *is* probeable there, which the earlier notes on
//! this goal had taken as impossible:
//!
//! ```text
//! CREATE TABLE …."MiXeD" (i INT)                              ok
//! SELECT * FROM ….MIXED / …mixed         002003 (42S02) Object 'DB.S.MIXED' does not exist or not authorized.
//! CREATE TABLE ….MIXED (j INT)                                ok — the two coexist
//! SELECT * FROM …."plain_tbl"            002003 (42S02) Object 'DB.S."plain_tbl"' does not exist or not authorized.
//! SELECT * FROM ….mixedview              002003 (42S02) Object 'DB.S.MIXEDVIEW' does not exist or not authorized.
//! DROP VIEW ….MIXEDVIEW                  002003 (42S02) View 'DB.S.MIXEDVIEW' does not exist or not authorized.
//! INSERT INTO ….mixxd VALUES (1)         002003 (42S02) Table 'DB.S.MIXXD' does not exist or not authorized.
//! TRUNCATE TABLE ….mixxd                 002003 (42S02) Table 'DB.S.MIXXD' does not exist or not authorized.
//! ALTER TABLE ….mixxd ADD COLUMN j INT   002003 (42S02) Table 'DB.S.MIXXD' does not exist or not authorized.
//! UPDATE/DELETE/MERGE onto a missing name 002003 (42S02) Object 'DB.S.NO_SUCH' does not exist or not authorized.
//! SELECT * FROM DB.NO_SUCH_SCHEMA.t      002003 (02000) Schema 'DB.NO_SUCH_SCHEMA' does not exist or not authorized.
//! SELECT * FROM "Snowflake".INFORMATION_SCHEMA.tables
//!                                        002003 (02000) Database '"Snowflake"' does not exist or not authorized.
//! USE DATABASE "Snowflake"               002043 (02000) Object does not exist, or operation cannot be performed.
//! ```
//!
//! Three things follow, and all three are implemented here:
//!
//! - the name is echoed as the statement *resolved* it: an unquoted part folded to
//!   upper case, a quoted part as written inside its quotes, the parts that were
//!   written joined by dots;
//! - the label is the statement's, not the object's: `Table` for a write target,
//!   `View` for `DROP VIEW`, `Object` for a projection;
//! - a namespace part is reported under its own kind, with sqlstate `02000`, and
//!   `USE` reports a payload-free `002043` instead.
//!
//! What a live account does and this emulator still does not: a *schema* or a
//! *database* whose name differs only by case from another cannot exist here (its
//! directory is the folded key and nothing is derived from the spelling).
//!
//! A column carries its spelling the same way ([`resolve_column_spellings`]): the
//! planner names a column by its key, which is the lower-cased spelling or
//! [`crate::catalog::collision_key`] when two spellings of one table fold onto the
//! same key, and a reference is resolved to that key by the spelling it wrote. A
//! spelling that folds onto a known column without matching it is `000904 invalid
//! identifier`, which is what a live account answers for `SELECT "i" FROM t` when
//! `t` has a column `i` — and `CREATE TABLE t (a INT, "a" INT)` is two columns
//! there, `A` and `a`, while `(a INT, "A" INT)` is one name twice.
//!
//! Two limits of the collision scheme worth knowing: resolving a name probes the
//! sidecars on disk (a few reads per resolved reference — a stale or missing one
//! makes the name fall back to the folded key, which is the *other* object), and
//! allocation is a read-then-create, so two sessions creating both spellings at
//! the same instant can choose one key.

use std::any::Any;

use datafusion::sql::sqlparser::ast::{
    AlterTableOperation, CreateTableLikeKind, Expr, FromTable, FunctionArg, FunctionArgExpr,
    FunctionArguments, Ident, JsonPathElem, ObjectName, ObjectNamePart, ObjectType, Query,
    SchemaName, Select, SelectItem, SetExpr, Statement, TableFactor, TableObject, Use, Visit,
    VisitMut, Visitor, VisitorMut,
};
use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
use datafusion::sql::sqlparser::parser::Parser;
use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;

use crate::catalog::{CatalogStore, SnowflakeTable};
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

/// What a not-found answer calls the object, which a live account varies by the
/// statement that asked: `INSERT INTO t` says `Table 'T'`, `DROP VIEW v` says
/// `View 'V'`, and a projection, `UPDATE`, `DELETE` or `MERGE` says `Object 'T'`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Label {
    Object,
    Table,
    View,
}

/// One reference, as written.
#[derive(Debug)]
struct Reference {
    kind: Kind,
    parts: Vec<Ident>,
    label: Label,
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
            label: Label::Object,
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

    /// The first `count` parts rendered the way Snowflake echoes them back, which
    /// is [`crate::model::ident::resolved_object_name`] over that prefix.
    fn written_upto(&self, count: usize) -> String {
        crate::model::ident::resolved_object_name(&ObjectName(
            self.parts
                .iter()
                .take(count)
                .cloned()
                .map(ObjectNamePart::Identifier)
                .collect(),
        ))
    }
}

/// The label a statement's own target carries, and the label its query relations
/// carry.
///
/// Measured on a live account with a missing table, one statement shape per
/// line: `SELECT`/`UPDATE`/`DELETE`/`MERGE` and a `CREATE VIEW` or `CREATE TABLE
/// … AS` source say `Object '…'`; `INSERT INTO`, `TRUNCATE`, `DROP TABLE`,
/// `ALTER TABLE` and `SHOW COLUMNS` say `Table '…'`; `DROP VIEW` says `View '…'`.
fn target_label(statement: &Statement) -> Option<Label> {
    match statement {
        // `DESCRIBE TABLE` (and the `DESCRIBE VIEW` text rewrite, which parses
        // the same way) answers `Table '…'` on a live account.
        Statement::ExplainTable { .. } => Some(Label::Table),
        Statement::Insert(_)
        | Statement::Truncate(_)
        | Statement::AlterTable(_)
        | Statement::CopyIntoSnowflake { .. } => Some(Label::Table),
        Statement::Drop { object_type, .. } => match object_type {
            ObjectType::Table => Some(Label::Table),
            ObjectType::View | ObjectType::MaterializedView => Some(Label::View),
            _ => None,
        },
        _ => None,
    }
}

/// Every object a statement names, with the duplicates the visitor and the
/// explicit match below report twice removed.
fn references(statement: &Statement) -> Vec<Reference> {
    let mut collected = Vec::new();
    let mut relations = RelationNames::default();
    let _ = statement.visit(&mut relations);
    for name in relations.relations {
        collected.push(Reference::new(Kind::Relation, &name));
    }
    match statement {
        // A `CLONE` or `LIKE` source is not a relation visit in `sqlparser`, and
        // the swap target of an `ALTER TABLE` is not either; all three are
        // resolved by storage key like any other reference.
        Statement::CreateTable(create) => {
            if let Some(source) = &create.clone {
                collected.push(Reference::new(Kind::Relation, source));
            }
            if let Some(like) = &create.like {
                let source = match like {
                    CreateTableLikeKind::Plain(like) | CreateTableLikeKind::Parenthesized(like) => {
                        &like.name
                    }
                };
                collected.push(Reference::new(Kind::Relation, source));
            }
        }
        Statement::AlterTable(alter) => {
            for operation in &alter.operations {
                if let AlterTableOperation::SwapWith { table_name } = operation {
                    collected.push(Reference::new(Kind::Relation, table_name));
                }
            }
        }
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
    // A target the statement writes to is labelled the way that statement labels
    // it; every other relation is a projection's, and reports `Object`.
    let label = target_label(statement);
    if let Some(label) = label {
        let targets = target_keys(statement);
        for reference in collected.iter_mut() {
            if reference.kind == Kind::Relation
                && (targets.contains(&reference.keys())
                    || matches!(statement, Statement::ExplainTable { .. }))
            {
                reference.label = label;
            }
        }
    }
    collected
}

/// The relation keys a statement names as a *target* rather than as a source.
fn target_keys(statement: &Statement) -> HashSet<Vec<String>> {
    let mut targets = HashSet::new();
    let mut add = |name: &ObjectName| {
        targets.insert(Reference::new(Kind::Relation, name).keys());
    };
    match statement {
        Statement::Insert(insert) => {
            if let TableObject::TableName(name) = &insert.table {
                add(name);
            }
        }
        Statement::Truncate(truncate) => {
            for table in &truncate.table_names {
                add(&table.name);
            }
        }
        Statement::AlterTable(alter) => add(&alter.name),
        Statement::Drop { names, .. } => {
            for name in names {
                add(name);
            }
        }
        Statement::CopyIntoSnowflake {
            kind: datafusion::sql::sqlparser::ast::CopyIntoSnowflakeKind::Table,
            into,
            ..
        } => add(into),
        _ => {}
    }
    targets
}

/// Relations reached through `visit_relation`, with the names a `WITH` clause in
/// scope declares excluded.
///
/// A CTE reference is not an object reference, and `visit_relation` cannot tell
/// them apart. The scope has to be tracked rather than collected statement-wide:
/// a `WITH` declared in a subquery says nothing about the name the same statement
/// writes to, or about a sibling subquery's — `INSERT INTO MIXED WITH mixed AS
/// (SELECT 1) SELECT * FROM mixed` must still check its target.
///
/// A `SHOW … IN` clause is skipped as a whole: its parent name is a namespace or
/// an object depending on `parent_type`, and reading a two-part `IN SCHEMA db.s`
/// as `schema.table` would refuse a valid statement. `SHOW` therefore does not
/// validate the namespace it names.
#[derive(Default)]
struct RelationNames {
    relations: Vec<ObjectName>,
    /// The CTE names declared by each enclosing query, innermost last.
    scopes: Vec<HashSet<String>>,
    in_show: bool,
}

impl Visitor for RelationNames {
    type Break = ();

    fn pre_visit_statement(&mut self, statement: &Statement) -> ControlFlow<()> {
        self.in_show = matches!(
            statement,
            Statement::ShowColumns { .. }
                | Statement::ShowTables { .. }
                | Statement::ShowViews { .. }
                | Statement::ShowCreate { .. }
                | Statement::ShowFunctions { .. }
                | Statement::ShowSchemas { .. }
                | Statement::ShowDatabases { .. }
        );
        ControlFlow::Continue(())
    }

    fn pre_visit_query(
        &mut self,
        query: &datafusion::sql::sqlparser::ast::Query,
    ) -> ControlFlow<()> {
        let declared = query
            .with
            .as_ref()
            .map(|with| {
                with.cte_tables
                    .iter()
                    .map(|cte| key_ident(&cte.alias.name))
                    .collect::<HashSet<_>>()
            })
            .unwrap_or_default();
        self.scopes.push(declared);
        ControlFlow::Continue(())
    }

    fn post_visit_query(
        &mut self,
        _query: &datafusion::sql::sqlparser::ast::Query,
    ) -> ControlFlow<()> {
        self.scopes.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_relation(&mut self, relation: &ObjectName) -> ControlFlow<()> {
        if self.in_show {
            return ControlFlow::Continue(());
        }
        let reference = Reference::new(Kind::Relation, relation);
        let keys = reference.keys();
        if keys.len() == 1 && self.scopes.iter().any(|scope| scope.contains(&keys[0])) {
            return ControlFlow::Continue(());
        }
        self.relations.push(relation.clone());
        ControlFlow::Continue(())
    }
}

/// Point every relation of a statement at the storage key its spelling resolves
/// to, when that key is not the folded name.
///
/// Two objects whose names fold onto one key both exist, and the planner folds an
/// unquoted relation name to the folded key, which is the *first* of the two. A
/// statement that spells the second one has to name its key instead, so that is
/// rewritten here — and so is every qualifier written with that spelling, because
/// the plan matches a qualifier against the relation's name.
///
/// Nothing is rewritten in the ordinary case: a key that *is* the folded name needs
/// no help, which keeps the plan byte-identical for every existing statement.
///
/// A spelling a `WITH` clause or a table alias declares is left alone: that name
/// reaches the CTE or the alias, not an object, so rewriting it would resolve the
/// statement against the wrong rows.
pub(crate) fn rewrite_colliding_relations(session: &Session, statement: &mut Statement) {
    let mut spellings = RelationSpellings {
        session,
        names: Vec::new(),
        scopes: Vec::new(),
        shadows: HashSet::new(),
    };
    let _ = Visit::visit(&*statement, &mut spellings);
    let mut rewritten = HashMap::new();
    for (database, schema, display) in spellings.names {
        if rewritten.contains_key(&display) || spellings.shadows.contains(&display) {
            continue;
        }
        let key = session
            .catalog()
            .resolve_storage_key(&database, &schema, &display);
        if key != crate::catalog::normalize(&display) {
            rewritten.insert(display, key);
        }
    }
    if rewritten.is_empty() {
        return;
    }
    let _ = VisitMut::visit(statement, &mut CollidingNames { rewritten });
}

/// Every relation a statement names as a table factor, with the namespace it
/// resolves in, plus an `INSERT`'s target.
struct RelationSpellings<'a> {
    session: &'a Session,
    names: Vec<(String, String, String)>,
    /// The CTE names declared by each enclosing query, innermost last.
    scopes: Vec<HashSet<String>>,
    /// Every spelling a `WITH` clause or a table alias declares.
    shadows: HashSet<String>,
}

impl RelationSpellings<'_> {
    fn record(&mut self, name: &ObjectName) {
        let parts = super::ast_helpers::object_name_parts(name);
        let (database, schema) = match parts.len() {
            0 | 1 => (self.session.database.clone(), self.session.schema.clone()),
            2 => (self.session.database.clone(), parts[0].clone()),
            _ => (parts[0].clone(), parts[1].clone()),
        };
        self.names.push((
            database,
            schema,
            crate::model::ident::display_object_last(name),
        ));
    }
}

impl Visitor for RelationSpellings<'_> {
    type Break = ();

    fn pre_visit_query(
        &mut self,
        query: &datafusion::sql::sqlparser::ast::Query,
    ) -> ControlFlow<()> {
        let declared = query
            .with
            .as_ref()
            .map(|with| {
                with.cte_tables
                    .iter()
                    .map(|cte| {
                        let display = display_ident(&cte.alias.name);
                        self.shadows.insert(display);
                        key_ident(&cte.alias.name)
                    })
                    .collect::<HashSet<_>>()
            })
            .unwrap_or_default();
        self.scopes.push(declared);
        ControlFlow::Continue(())
    }

    fn post_visit_query(
        &mut self,
        _query: &datafusion::sql::sqlparser::ast::Query,
    ) -> ControlFlow<()> {
        self.scopes.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<()> {
        if let Some(alias) = table_alias(factor) {
            self.shadows.insert(display_ident(&alias.name));
            for column in &alias.columns {
                self.shadows.insert(display_ident(&column.name));
            }
        }
        if let TableFactor::Table { name, .. } = factor {
            // A one-part name bound by an enclosing `WITH` is the CTE, not a table.
            let parts = super::ast_helpers::object_name_parts(name);
            if parts.len() == 1 && self.scopes.iter().any(|scope| scope.contains(&parts[0])) {
                return ControlFlow::Continue(());
            }
            self.record(name);
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_statement(&mut self, statement: &Statement) -> ControlFlow<()> {
        if let Statement::Insert(insert) = statement
            && let TableObject::TableName(name) = &insert.table
        {
            self.record(name);
        }
        ControlFlow::Continue(())
    }
}

/// The alias a table factor declares, whatever shape the factor has.
fn table_alias(factor: &TableFactor) -> Option<&datafusion::sql::sqlparser::ast::TableAlias> {
    match factor {
        TableFactor::Table { alias, .. }
        | TableFactor::Derived { alias, .. }
        | TableFactor::TableFunction { alias, .. }
        | TableFactor::Function { alias, .. }
        | TableFactor::UNNEST { alias, .. }
        | TableFactor::JsonTable { alias, .. }
        | TableFactor::OpenJsonTable { alias, .. }
        | TableFactor::NestedJoin { alias, .. }
        | TableFactor::Pivot { alias, .. }
        | TableFactor::MatchRecognize { alias, .. }
        | TableFactor::Unpivot { alias, .. }
        | TableFactor::XmlTable { alias, .. }
        | TableFactor::SemanticView { alias, .. } => alias.as_ref(),
    }
}

/// Rewrites the relations and qualifiers whose spelling resolves to a collision
/// key.
struct CollidingNames {
    rewritten: HashMap<String, String>,
}

impl CollidingNames {
    /// The key a written name stands for, when its spelling was rewritten.
    fn key_for(&self, parts: &[Ident]) -> Option<String> {
        parts
            .first()
            .and_then(|first| self.rewritten.get(&display_ident(first)).cloned())
    }

    fn parts_of(name: &ObjectName) -> Vec<Ident> {
        name.0
            .iter()
            .filter_map(ObjectNamePart::as_ident)
            .cloned()
            .collect()
    }

    /// Point an object name's last part at the key its spelling resolves to.
    ///
    /// The *last* part names the object, so a qualified reference
    /// (`PUBLIC.MIXED`, `DB.PUBLIC.MIXED`) is rewritten like a bare one; matching
    /// on the first part would leave it folded, which is the other object's key.
    fn rewrite_object(&self, name: &mut ObjectName) {
        let parts = Self::parts_of(name);
        let Some(last) = parts.last() else {
            return;
        };
        let Some(key) = self.rewritten.get(&display_ident(last)).cloned() else {
            return;
        };
        if let Some(ObjectNamePart::Identifier(last)) = name.0.last_mut() {
            *last = crate::model::ident::quote(&key);
        }
    }

    fn rewrite_first(&self, parts: &mut [Ident]) {
        let Some(key) = self.key_for(parts) else {
            return;
        };
        if let Some(first) = parts.first_mut() {
            *first = crate::model::ident::quote(&key);
        }
    }
}

impl VisitorMut for CollidingNames {
    type Break = ();

    fn pre_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<()> {
        // Only the last part names the object; a qualifier stays as written.
        if let TableFactor::Table { name, .. } = factor {
            self.rewrite_object(name);
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_statement(&mut self, statement: &mut Statement) -> ControlFlow<()> {
        if let Statement::Insert(insert) = statement
            && let TableObject::TableName(name) = &mut insert.table
        {
            self.rewrite_object(name);
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if let Expr::CompoundIdentifier(parts) = expr {
            self.rewrite_first(parts);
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
    let created: HashSet<(Kind, Vec<String>)> = creation_targets(statement)
        .iter()
        .map(|reference| (reference.kind, reference.keys()))
        .collect();
    let mut checked: HashSet<(Kind, Vec<String>, String)> = HashSet::new();
    for reference in references(statement) {
        let keys = reference.keys();
        // The dedup key carries the spelling too: `SELECT * FROM "MiXeD", MIXED`
        // names one object twice, and the second spelling has to be refused.
        if !checked.insert((
            reference.kind,
            keys.clone(),
            reference.written_upto(keys.len()),
        )) {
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
            let (database, index) = match keys.len() {
                1 => (session.database.clone(), 0),
                2 => (keys[0].clone(), 1),
                _ => return Ok(()),
            };
            // The database part has to resolve even when the schema itself is
            // being created: `CREATE SCHEMA MIXED.s` is a different database.
            if keys.len() == 2 {
                check_database(catalog, reference, keys, 0).await?;
            }
            if creates {
                return Ok(());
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
        Some(written) if written != stored => Err(EmulatorError::DatabaseNotFound(
            reference.written_upto(index + 1),
        )),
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
    // A temporary table shadows a permanent one of the same key, and its store
    // records no spelling to compare against — the session's own namespace, not
    // the catalog, decides which object the name reaches.
    if session
        .temp()
        .table_provider(&database, &schema, &table)
        .await
        .is_some()
    {
        return Ok(());
    }
    let Some(written) = reference.display(reference.parts.len() - 1) else {
        return Ok(());
    };
    // The spelling decides which object the reference reaches: two objects whose
    // names fold to one key are told apart by the recorded name, so the stored
    // spelling is looked up for *this* spelling rather than for the folded key.
    let Some((_key, stored)) = catalog.stored_display_for(&database, &schema, &written) else {
        // Nothing is stored under that key, so this is the ordinary not-found
        // path's statement to fail, not this pass's.
        return Ok(());
    };
    if written != stored {
        let name = reference.written_upto(reference.parts.len());
        return Err(match reference.label {
            Label::Object => EmulatorError::ObjectNotFound(name),
            Label::Table => EmulatorError::TableNotFound(name),
            Label::View => EmulatorError::ViewNotFound(name),
        });
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Column spellings
// ---------------------------------------------------------------------------

/// A column of one row source, in both spellings a statement needs: the one it
/// was created under, and the key the plan names it by.
#[derive(Debug, Clone)]
struct ColumnSpelling {
    display: String,
    key: String,
}

impl ColumnSpelling {
    fn of(column: &crate::model::types::DeclaredColumn) -> Self {
        Self {
            display: column.display_name(),
            key: column.name.clone(),
        }
    }
}

/// One row source a column reference can bind to.
#[derive(Debug, Clone)]
struct SourceSpellings {
    /// Key of the name that qualifies the source: its alias, or the relation's
    /// own key.
    qualifier: String,
    columns: Vec<ColumnSpelling>,
}

/// What one query level offers a reference.
#[derive(Debug, Clone, Default)]
struct LevelSpellings {
    sources: Vec<SourceSpellings>,
    /// Output names the level itself declares (`SELECT 1 AS x`), which an
    /// `ORDER BY` may name instead of a column of a source.
    outputs: Vec<ColumnSpelling>,
    /// `true` when every source's declared columns were read, so a spelling that
    /// reaches none of them is a refusal rather than something only the planner
    /// can decide.
    complete: bool,
}

/// The CTE names visible in a query, each with the output columns its body
/// produces. `None` marks a CTE whose body could not be read here: it still
/// shadows a table of the same name, but a level reading from it decides nothing.
type CteScope = HashMap<String, Option<Vec<ColumnSpelling>>>;

/// A spelling in the form Snowflake stores it: an unquoted identifier folds to
/// upper case, a quoted one keeps its characters.
fn written_spelling(ident: &Ident) -> String {
    match ident.quote_style {
        Some(_) => ident.value.clone(),
        None => ident.value.to_uppercase(),
    }
}

/// A spelling echoed the way Snowflake quotes it back: an unquoted part folded to
/// upper case, a quoted one inside its quotes.
fn echoed(part: &Ident) -> String {
    match part.quote_style {
        Some(_) => format!("\"{}\"", part.value.replace('"', "\"\"")),
        None => part.value.to_uppercase(),
    }
}

pub(crate) fn invalid_identifier(parts: &[Ident]) -> EmulatorError {
    EmulatorError::Compile {
        code: "000904",
        sql_state: "42000",
        message: format!(
            "invalid identifier '{}'",
            parts.iter().map(echoed).collect::<Vec<_>>().join(".")
        ),
    }
}

/// Words that reach this pass as identifiers but stand for a keyword, a
/// date part or a bare context function, which a later rewrite or the planner
/// owns rather than a column.
pub(crate) fn is_rewritten_keyword(ident: &Ident) -> bool {
    if ident.quote_style.is_some() {
        return false;
    }
    let upper = ident.value.to_ascii_uppercase();
    matches!(
        upper.as_str(),
        "ALL"
            | "DEFAULT"
            | "LEVEL"
            | "ROWNUM"
            | "CURRENT_USER"
            | "CURRENT_DATE"
            | "CURRENT_TIME"
            | "CURRENT_TIMESTAMP"
            | "LOCALTIME"
            | "LOCALTIMESTAMP"
    )
}

fn last_ident(name: &ObjectName) -> Option<&Ident> {
    match name.0.last() {
        Some(ObjectNamePart::Identifier(ident)) => Some(ident),
        _ => None,
    }
}

/// Output columns a `WITH` or derived-table column list declares.
fn column_list_spellings(
    columns: &[datafusion::sql::sqlparser::ast::TableAliasColumnDef],
) -> Vec<ColumnSpelling> {
    let spellings = columns
        .iter()
        .map(|column| display_ident(&column.name))
        .collect::<HashSet<String>>();
    let mut taken = HashSet::new();
    columns
        .iter()
        .map(|column| {
            let display = display_ident(&column.name);
            let key = crate::catalog::column_key(&display, &taken, &spellings);
            taken.insert(key.clone());
            ColumnSpelling { display, key }
        })
        .collect()
}

fn is_plain_wildcard(options: &datafusion::sql::sqlparser::ast::WildcardAdditionalOptions) -> bool {
    options.opt_ilike.is_none()
        && options.opt_exclude.is_none()
        && options.opt_except.is_none()
        && options.opt_replace.is_none()
        && options.opt_rename.is_none()
        && options.opt_alias.is_none()
}

fn apply_alias_columns(
    columns: Vec<ColumnSpelling>,
    alias: Option<&datafusion::sql::sqlparser::ast::TableAlias>,
) -> Vec<ColumnSpelling> {
    match alias {
        Some(alias) if !alias.columns.is_empty() => column_list_spellings(&alias.columns),
        _ => columns,
    }
}

/// The declared columns of every relation a statement names, keyed by the storage
/// key the reference resolves to, plus the output columns of a user table
/// function it reads under `fn:<name>`.
///
/// Read-only on purpose: `Session::table_provider` creates the database and
/// schema it is asked for, and a statement that names a namespace the session
/// does not have must fail in the create path, not be handed one here. A
/// temporary table shadows a permanent one, so it is read first. A view's columns
/// come from its definition (the visible spelling from `column_display`, the plan
/// key from `columns`); a sidecar without a column list parses its body.
async fn columns_by_key(
    session: &Session,
    statement: &Statement,
) -> HashMap<String, Vec<ColumnSpelling>> {
    let mut names = RelationNames::default();
    let _ = Visit::visit(statement, &mut names);
    for target in super::statement_targets(statement) {
        names.relations.push(target);
    }
    let mut functions = TableFunctionNames::default();
    let _ = Visit::visit(statement, &mut functions);
    let mut queue: Vec<ObjectName> = names.relations;
    queue.extend(functions.names.clone());
    let mut spellings: HashMap<String, Vec<ColumnSpelling>> = HashMap::new();
    let mut seen: HashSet<String> = HashSet::new();
    let mut pending_views: Vec<(String, Option<Vec<String>>, Box<Query>)> = Vec::new();
    let mut index = 0usize;
    while index < queue.len() {
        let name = queue[index].clone();
        index += 1;
        let Ok((database, schema, key)) = super::resolve_table_name(&name, session) else {
            continue;
        };
        let map_key = format!("{database}.{schema}.{key}");
        if !seen.insert(map_key.clone()) {
            continue;
        }
        let columns = match temp_columns(session, &database, &schema, &key).await {
            Some(columns) => Some(columns.iter().map(ColumnSpelling::of).collect()),
            None => crate::catalog::read_table_sidecar(
                &session.catalog().table_path(&database, &schema, &key),
            )
            .map(|(columns, _)| columns.iter().map(ColumnSpelling::of).collect()),
        };
        if let Some(columns) = columns {
            spellings.insert(map_key, columns);
            continue;
        }
        let Some(definition) = session
            .catalog()
            .view_definition(&database, &schema, &key)
            .await
        else {
            continue;
        };
        let complete_display = definition.columns.is_empty()
            || (definition.column_display.len() >= definition.columns.len()
                && definition
                    .column_display
                    .iter()
                    .take(definition.columns.len())
                    .all(|display| !display.is_empty()));
        if !definition.columns.is_empty() && complete_display {
            let columns = definition
                .columns
                .iter()
                .enumerate()
                .map(|(position, column)| {
                    let display = definition
                        .column_display
                        .get(position)
                        .filter(|display| !display.is_empty())
                        .cloned()
                        .unwrap_or_else(|| crate::model::types::snowflake_name(column));
                    ColumnSpelling {
                        display,
                        key: column.to_lowercase(),
                    }
                })
                .collect();
            spellings.insert(map_key, columns);
            continue;
        }
        let Ok(statements) = Parser::parse_sql(&SnowflakeDialect {}, &definition.sql) else {
            if !definition.columns.is_empty() {
                let columns = definition
                    .columns
                    .iter()
                    .enumerate()
                    .map(|(position, column)| ColumnSpelling {
                        display: definition
                            .column_display
                            .get(position)
                            .filter(|display| !display.is_empty())
                            .cloned()
                            .unwrap_or_else(|| crate::model::types::snowflake_name(column)),
                        key: column.to_lowercase(),
                    })
                    .collect();
                spellings.insert(map_key, columns);
            }
            continue;
        };
        let Some(Statement::Query(query)) = statements.into_iter().next() else {
            continue;
        };
        // The view's body may name tables the current statement does not, so
        // their columns have to be read before its output names can be computed.
        let mut inner = RelationNames::default();
        let _ = Visit::visit(&Statement::Query(query.clone()), &mut inner);
        for relation in inner.relations {
            queue.push(relation);
        }
        let base = (!definition.columns.is_empty()).then(|| definition.columns.clone());
        pending_views.push((map_key, base, query));
    }
    // A table function's declared output columns are read from the catalog the
    // same way; a built-in row source (`FLATTEN`, …) is known without a lookup.
    let mut seen_functions = HashSet::new();
    for name in &functions.names {
        let Some(last) = last_ident(name) else {
            continue;
        };
        let key = key_ident(last);
        if !seen_functions.insert(key.clone()) {
            continue;
        }
        if super::flatten_rewrite::row_source_outputs(&key).is_some() {
            continue;
        }
        if let Some(columns) = super::udf_rewrite::table_function_columns(session, name).await {
            spellings.insert(
                format!("fn:{key}"),
                columns
                    .into_iter()
                    .map(|column| ColumnSpelling {
                        display: crate::model::types::snowflake_name(&column),
                        key: column.to_lowercase(),
                    })
                    .collect(),
            );
        }
    }
    for (map_key, base, query) in pending_views {
        let computed = fallback_view_columns(session, &spellings, &query);
        match base {
            Some(base) => {
                let columns = base
                    .iter()
                    .enumerate()
                    .map(|(position, column)| ColumnSpelling {
                        display: computed
                            .as_ref()
                            .and_then(|computed| computed.get(position))
                            .map(|computed| computed.display.clone())
                            .filter(|display| !display.is_empty())
                            .unwrap_or_else(|| crate::model::types::snowflake_name(column)),
                        key: column.to_lowercase(),
                    })
                    .collect();
                spellings.insert(map_key, columns);
            }
            None => {
                if let Some(columns) = computed {
                    spellings.insert(map_key, columns);
                }
            }
        }
    }
    spellings
}

/// Output columns of a view whose sidecar recorded no column list.
fn fallback_view_columns(
    session: &Session,
    spellings: &HashMap<String, Vec<ColumnSpelling>>,
    query: &Query,
) -> Option<Vec<ColumnSpelling>> {
    let index = SpellingIndex { session, spellings };
    index.query_outputs(query, &CteScope::new())
}

/// Table functions a statement reads, collected before the synchronous resolver
/// needs their declared columns.
#[derive(Default)]
struct TableFunctionNames {
    names: Vec<ObjectName>,
}

impl Visitor for TableFunctionNames {
    type Break = ();

    fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<()> {
        match factor {
            TableFactor::Function { name, .. } => self.names.push(name.clone()),
            TableFactor::TableFunction {
                expr: Expr::Function(function),
                ..
            } => self.names.push(function.name.clone()),
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

/// Declared columns of a temporary table of this session, if one shadows the name.
async fn temp_columns(
    session: &Session,
    database: &str,
    schema: &str,
    key: &str,
) -> Option<Vec<crate::model::types::DeclaredColumn>> {
    let provider = session.temp().table_provider(database, schema, key).await?;
    let table = (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()?;
    Some(table.columns().to_vec())
}

/// The columns a statement names, read once into a map the synchronous resolver
/// can consult. `query_outputs` computes the output columns of a query body from
/// that map without touching the catalog again.
struct SpellingIndex<'a> {
    session: &'a Session,
    spellings: &'a HashMap<String, Vec<ColumnSpelling>>,
}

impl SpellingIndex<'_> {
    fn relation_columns(&self, name: &ObjectName) -> Option<Vec<ColumnSpelling>> {
        let (database, schema, key) = super::resolve_table_name(name, self.session).ok()?;
        self.spellings
            .get(&format!("{database}.{schema}.{key}"))
            .cloned()
    }

    fn function_columns(&self, name: &ObjectName) -> Option<Vec<ColumnSpelling>> {
        let last = last_ident(name)?;
        let key = key_ident(last);
        if let Some(outputs) = super::flatten_rewrite::row_source_outputs(&key) {
            return Some(
                outputs
                    .iter()
                    .map(|output| ColumnSpelling {
                        display: crate::model::types::snowflake_name(output),
                        key: output.to_string(),
                    })
                    .collect(),
            );
        }
        self.spellings.get(&format!("fn:{key}")).cloned()
    }

    fn factor_sources(
        &self,
        factor: &TableFactor,
        ctes: &CteScope,
    ) -> Option<Vec<SourceSpellings>> {
        match factor {
            TableFactor::Table {
                name,
                args,
                alias,
                version,
                partitions,
                sample,
                json_path,
                ..
            } => {
                // Time Travel, a sample or a JSON path can read a schema or row
                // shape other than the current table's, so this level declines
                // and leaves the reference to the planner.
                if args.is_some()
                    || version.is_some()
                    || !partitions.is_empty()
                    || sample.is_some()
                    || json_path.is_some()
                {
                    return None;
                }
                let last = last_ident(name)?;
                let key = key_ident(last);
                let columns = match ctes.get(&key) {
                    Some(Some(columns)) => columns.clone(),
                    Some(None) => return None,
                    None => self.relation_columns(name)?,
                };
                let columns = apply_alias_columns(columns, alias.as_ref());
                let qualifier = alias
                    .as_ref()
                    .map(|alias| key_ident(&alias.name))
                    .unwrap_or(key);
                Some(vec![SourceSpellings { qualifier, columns }])
            }
            TableFactor::Derived {
                subquery, alias, ..
            } => {
                let columns = self.query_outputs(subquery, ctes)?;
                let columns = apply_alias_columns(columns, alias.as_ref());
                let qualifier = alias
                    .as_ref()
                    .map(|alias| key_ident(&alias.name))
                    .unwrap_or_default();
                Some(vec![SourceSpellings { qualifier, columns }])
            }
            TableFactor::NestedJoin {
                table_with_joins,
                alias,
            } => {
                let mut sources = self.factor_sources(&table_with_joins.relation, ctes)?;
                for join in &table_with_joins.joins {
                    sources.extend(self.factor_sources(&join.relation, ctes)?);
                }
                if let Some(alias) = alias {
                    let columns = sources
                        .into_iter()
                        .flat_map(|source| source.columns)
                        .collect();
                    Some(vec![SourceSpellings {
                        qualifier: key_ident(&alias.name),
                        columns,
                    }])
                } else {
                    Some(sources)
                }
            }
            TableFactor::Function { name, alias, .. } => {
                let columns = self.function_columns(name)?;
                let columns = apply_alias_columns(columns, alias.as_ref());
                let qualifier = alias
                    .as_ref()
                    .map(|alias| key_ident(&alias.name))
                    .unwrap_or(key_ident(last_ident(name)?));
                Some(vec![SourceSpellings { qualifier, columns }])
            }
            TableFactor::TableFunction { expr, alias } => {
                let Expr::Function(function) = expr else {
                    return None;
                };
                let columns = self.function_columns(&function.name)?;
                let columns = apply_alias_columns(columns, alias.as_ref());
                let qualifier = alias
                    .as_ref()
                    .map(|alias| key_ident(&alias.name))
                    .unwrap_or(key_ident(last_ident(&function.name)?));
                Some(vec![SourceSpellings { qualifier, columns }])
            }
            _ => None,
        }
    }

    fn sources_of_from(
        &self,
        from: &[datafusion::sql::sqlparser::ast::TableWithJoins],
        ctes: &CteScope,
    ) -> (Vec<SourceSpellings>, bool) {
        let mut sources = Vec::new();
        let mut complete = true;
        for element in from {
            match self.factor_sources(&element.relation, ctes) {
                Some(mut found) => sources.append(&mut found),
                None => complete = false,
            }
            for join in &element.joins {
                match self.factor_sources(&join.relation, ctes) {
                    Some(mut found) => sources.append(&mut found),
                    None => complete = false,
                }
            }
        }
        (sources, complete)
    }

    fn query_outputs(&self, query: &Query, ctes: &CteScope) -> Option<Vec<ColumnSpelling>> {
        let mut scope = ctes.clone();
        if let Some(with) = &query.with {
            for cte in &with.cte_tables {
                let name = key_ident(&cte.alias.name);
                let columns = if !cte.alias.columns.is_empty() {
                    Some(column_list_spellings(&cte.alias.columns))
                } else {
                    self.query_outputs(&cte.query, &scope)
                };
                scope.insert(name, columns);
            }
        }
        self.body_outputs(&query.body, &scope)
    }

    fn body_outputs(&self, body: &SetExpr, ctes: &CteScope) -> Option<Vec<ColumnSpelling>> {
        match body {
            SetExpr::Select(select) => self.select_outputs(select, ctes),
            SetExpr::SetOperation { left, .. } => self.body_outputs(left, ctes),
            SetExpr::Query(query) => self.query_outputs(query, ctes),
            SetExpr::Values(values) => {
                let width = values.rows.first()?.content.len();
                Some(
                    (1..=width)
                        .map(|position| ColumnSpelling {
                            display: format!("COLUMN{position}"),
                            key: format!("column{position}"),
                        })
                        .collect(),
                )
            }
            _ => None,
        }
    }

    fn select_outputs(&self, select: &Select, ctes: &CteScope) -> Option<Vec<ColumnSpelling>> {
        let (sources, complete) = self.sources_of_from(&select.from, ctes);
        if !complete {
            return None;
        }
        let mut columns = Vec::new();
        for item in &select.projection {
            match item {
                SelectItem::Wildcard(options) if is_plain_wildcard(options) => {
                    for source in &sources {
                        columns.extend(source.columns.clone());
                    }
                }
                SelectItem::QualifiedWildcard(kind, options) if is_plain_wildcard(options) => {
                    let datafusion::sql::sqlparser::ast::SelectItemQualifiedWildcardKind::ObjectName(name) =
                        kind
                    else {
                        return None;
                    };
                    let qualifier = last_ident(name).map(key_ident)?;
                    let source = sources
                        .iter()
                        .find(|source| source.qualifier == qualifier)?;
                    columns.extend(source.columns.clone());
                }
                SelectItem::ExprWithAlias { alias, .. } => columns.push(ColumnSpelling {
                    display: display_ident(alias),
                    key: key_ident(alias),
                }),
                SelectItem::ExprWithAliases { aliases, .. } => {
                    for alias in aliases {
                        columns.push(ColumnSpelling {
                            display: display_ident(alias),
                            key: key_ident(alias),
                        });
                    }
                }
                SelectItem::UnnamedExpr(expr) => {
                    columns.push(expression_spelling(expr, &sources));
                }
                _ => return None,
            }
        }
        Some(columns)
    }
}

/// The output spelling of one unnamed projection expression.
fn expression_spelling(expr: &Expr, sources: &[SourceSpellings]) -> ColumnSpelling {
    match expr {
        Expr::Identifier(ident) => bare_spelling(None, ident, sources),
        Expr::CompoundIdentifier(parts) if parts.len() >= 2 => {
            let last = parts.len() - 1;
            bare_spelling(Some(&key_ident(&parts[last - 1])), &parts[last], sources)
        }
        _ => {
            let display = super::query_names::expression_text(expr);
            ColumnSpelling {
                key: display.to_lowercase(),
                display,
            }
        }
    }
}

fn bare_spelling(
    qualifier: Option<&str>,
    ident: &Ident,
    sources: &[SourceSpellings],
) -> ColumnSpelling {
    let written = written_spelling(ident);
    let mut candidates = sources.iter().filter(|source| match qualifier {
        Some(qualifier) => source.qualifier == qualifier,
        None => true,
    });
    if let Some(column) = candidates.find_map(|source| {
        source
            .columns
            .iter()
            .find(|column| column.display == written)
            .cloned()
    }) {
        return column;
    }
    ColumnSpelling {
        display: written,
        key: key_ident(ident),
    }
}

/// Resolve every column reference a statement writes to the key its spelling
/// names, and refuse one that spells an existing column another way.
///
/// A reference carries the spelling the column was created under: an unquoted
/// identifier folds to upper case and a quoted one is exact, so `SELECT "i" FROM
/// t` is `000904 invalid identifier '"i"'` when `t` has a column `i`
/// (`sql-reference/identifiers-syntax`; measured on a live account). What a
/// reference resolves to is the column's *key* — the folded spelling, which is the
/// planner's own column name, or [`crate::catalog::collision_key`] when two
/// spellings of one table fold onto the same key.
///
/// A level whose sources were not all read (a table function with no declared
/// columns, an unknown view body) decides nothing and its references stay as
/// written for the planner. A complete level refuses a reference that reaches
/// nothing, as does the near miss — a spelling that folds onto a known column's
/// display without matching it — and one that names a known relation's missing
/// column.
pub(crate) async fn resolve_column_spellings(
    session: &Session,
    statement: &mut Statement,
) -> Result<(), EmulatorError> {
    // Reading a relation's columns is async and the visitor that rewrites the
    // references is not, so every relation is read here and the rewrite looks a
    // spelling up by key.
    let spellings = columns_by_key(session, statement).await;
    let index = SpellingIndex {
        session,
        spellings: &spellings,
    };
    let mut resolver = ColumnResolver {
        index,
        ctes: Vec::new(),
        frames: Vec::new(),
        skip_exprs: HashSet::new(),
        error: None,
    };
    let _ = VisitMut::visit(statement, &mut resolver);
    match resolver.error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

struct ColumnResolver<'a> {
    index: SpellingIndex<'a>,
    /// The CTE names each enclosing query declares, innermost last.
    ctes: Vec<CteScope>,
    /// The levels a reference can bind to, outermost first.
    frames: Vec<LevelSpellings>,
    /// Expressions whose identifier is a keyword, a date part or a quoted JSON
    /// path key rather than a column reference.
    skip_exprs: HashSet<usize>,
    error: Option<EmulatorError>,
}

impl ColumnResolver<'_> {
    /// Columns of a relation the statement names, when they are known: a table
    /// this emulator created, whether permanent, temporary, or staged by the open
    /// transaction, or a view with a recorded column list.
    fn relation_columns(&self, name: &ObjectName) -> Option<Vec<ColumnSpelling>> {
        self.index.relation_columns(name)
    }

    fn is_cte(&self, name: &ObjectName) -> bool {
        let Some(ident) = last_ident(name) else {
            return false;
        };
        let key = key_ident(ident);
        self.ctes.iter().any(|scope| scope.contains_key(&key))
    }

    fn merged_ctes(&self) -> CteScope {
        let mut merged = CteScope::new();
        for frame in &self.ctes {
            for (name, columns) in frame {
                merged.insert(name.clone(), columns.clone());
            }
        }
        merged
    }

    /// The source one name declares, or `None` when its columns are not known.
    fn source_for_name(
        &self,
        name: &ObjectName,
        alias: Option<&datafusion::sql::sqlparser::ast::TableAlias>,
    ) -> Option<SourceSpellings> {
        if self.is_cte(name) {
            return None;
        }
        let columns = self.relation_columns(name)?;
        let qualifier = match alias {
            Some(alias) => key_ident(&alias.name),
            None => key_ident(last_ident(name)?),
        };
        Some(SourceSpellings { qualifier, columns })
    }

    fn select_level(&self, select: &Select, scope: &CteScope) -> LevelSpellings {
        let (sources, complete) = self.index.sources_of_from(&select.from, scope);
        let mut outputs = Vec::new();
        for item in &select.projection {
            match item {
                SelectItem::ExprWithAlias { alias, .. } => outputs.push(ColumnSpelling {
                    display: display_ident(alias),
                    key: key_ident(alias),
                }),
                SelectItem::ExprWithAliases { aliases, .. } => {
                    for alias in aliases {
                        outputs.push(ColumnSpelling {
                            display: display_ident(alias),
                            key: key_ident(alias),
                        });
                    }
                }
                _ => {}
            }
        }
        LevelSpellings {
            sources,
            outputs,
            complete,
        }
    }

    /// Rewrite one column reference to the key its spelling names, or refuse it.
    fn resolve(&mut self, expr: &mut Expr) {
        if self.error.is_some() {
            return;
        }
        let (qualifier, index, parts) = match expr {
            Expr::Identifier(ident) => (None, 0, std::slice::from_mut(ident)),
            Expr::CompoundIdentifier(parts) if parts.len() >= 2 => {
                let last = parts.len() - 1;
                let qualifier = key_ident(&parts[last - 1]);
                (Some(qualifier), last, parts.as_mut_slice())
            }
            _ => return,
        };
        // A key this pass produced is internal, not a spelling.
        if parts[index].value.contains('~') {
            return;
        }
        let written = written_spelling(&parts[index]);
        let folded = written.to_uppercase();
        let key = parts[index].value.to_lowercase();
        let mut saw_complete_unqualified = false;
        let mut saw_incomplete = false;
        for frame in self.frames.iter().rev() {
            let mut exact: Option<&ColumnSpelling> = if qualifier.is_none() {
                frame
                    .outputs
                    .iter()
                    .find(|column| column.display == written)
            } else {
                None
            };
            let mut near = qualifier.is_none()
                && frame.outputs.iter().any(|column| {
                    column.display != written && column.display.to_uppercase() == folded
                });
            let mut matched = qualifier.is_none();
            for source in &frame.sources {
                if let Some(qualifier) = &qualifier {
                    if &source.qualifier != qualifier {
                        continue;
                    }
                    matched = true;
                }
                if exact.is_none() {
                    exact = source
                        .columns
                        .iter()
                        .find(|column| column.display == written);
                }
                if !near {
                    near = source.columns.iter().any(|column| {
                        column.display != written && column.display.to_uppercase() == folded
                    });
                }
            }
            if !matched {
                continue;
            }
            if let Some(column) = exact {
                if column.key != key {
                    parts[index] = crate::model::ident::quote(&column.key);
                }
                return;
            }
            if !frame.complete {
                // This level's own sources were not all readable, so the column
                // may be one of theirs: an enclosing complete level, or the
                // planner if there is none, decides.
                saw_incomplete = true;
                continue;
            }
            if parts[index].value.starts_with('$') {
                return;
            }
            if near {
                self.error = Some(invalid_identifier(&parts[..=index]));
                return;
            }
            // A bare context function, `DEFAULT`, `ORDER BY ALL`, a `LEVEL`
            // pseudo-column or a `$1` virtual column is not a column reference;
            // a later rewrite or the planner owns it. Exact and near matches
            // above still win (a column named `"day"` or `"level"`).
            if qualifier.is_none() && is_rewritten_keyword(&parts[index]) {
                return;
            }
            if qualifier.is_some() {
                // The qualifier named a source of this complete level, so the
                // column cannot come from any enclosing level either.
                self.error = Some(invalid_identifier(&parts[..=index]));
                return;
            }
            // An unqualified reference may still bind to a correlated column of
            // an enclosing query; remember that this level knew all its names.
            if !saw_incomplete {
                saw_complete_unqualified = true;
            }
        }
        if saw_complete_unqualified {
            self.error = Some(invalid_identifier(&parts[..=index]));
        }
    }

    /// Resolve a name that stands for a column without being an expression: an
    /// `INSERT`'s column list, an `UPDATE`/`MERGE` assignment target, or a
    /// `MERGE` insert columns list.
    fn resolve_target_names(&mut self, target: &ObjectName, names: &mut [ObjectName]) {
        if self.error.is_some() {
            return;
        }
        let Some(columns) = self.relation_columns(target) else {
            return;
        };
        for name in names.iter_mut() {
            let Some(ObjectNamePart::Identifier(ident)) = name.0.last_mut() else {
                continue;
            };
            if ident.value.contains('~') {
                continue;
            }
            let written = written_spelling(ident);
            let folded = written.to_uppercase();
            if let Some(column) = columns.iter().find(|column| column.display == written) {
                // The planner matches a write target against the storage key
                // verbatim — it does not fold an unquoted assignment target the
                // way it folds a reference — so the target carries the key even
                // when the spelled name already folds onto it: `UPDATE t SET C
                // = 1` on the column `c` names `"c"`.
                *ident = crate::model::ident::quote(&column.key);
                continue;
            }
            if columns
                .iter()
                .any(|column| column.display != written && column.display.to_uppercase() == folded)
            {
                self.error = Some(invalid_identifier(std::slice::from_ref(ident)));
                return;
            }
        }
    }

    fn sources_of_tables(
        &self,
        tables: &[datafusion::sql::sqlparser::ast::TableWithJoins],
        scope: &CteScope,
    ) -> (Vec<SourceSpellings>, bool) {
        self.index.sources_of_from(tables, scope)
    }
}

impl ColumnResolver<'_> {
    /// A date part written bare inside a date function (`DATEADD(day, …)`,
    /// `DATE_PART(year FROM …)`) is a keyword, not a column reference. Mark the
    /// part argument position only, so a column named `day` elsewhere still
    /// resolves and is refused as a near miss.
    fn mark_date_part_arguments(&mut self, expr: &Expr) {
        let Expr::Function(function) = expr else {
            return;
        };
        let name = function.name.to_string().to_ascii_uppercase();
        let position = match name.as_str() {
            "DATEADD" | "TIMEADD" | "TIMESTAMPADD" | "DATEDIFF" | "TIMEDIFF" | "TIMESTAMPDIFF"
            | "DATE_TRUNC" | "DATE_PART" | "EXTRACT" => 0,
            "TRUNC" | "TRUNCATE" | "LAST_DAY" => 1,
            _ => return,
        };
        let FunctionArguments::List(list) = &function.args else {
            return;
        };
        let Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(argument))) = list.args.get(position)
        else {
            return;
        };
        if let Expr::Identifier(ident) = argument
            && ident.quote_style.is_none()
            && super::dt_semantics::Part::parse(&ident.value).is_some()
        {
            self.skip_exprs.insert(argument as *const Expr as usize);
        }
    }
}

impl VisitorMut for ColumnResolver<'_> {
    type Break = ();

    fn pre_visit_statement(&mut self, statement: &mut Statement) -> ControlFlow<()> {
        // A write target is a row source like any other, and the statement's own
        // expressions (`SET`, `WHERE`) resolve against it. `MERGE`'s `ON` and
        // `WHEN` clauses name the target and the source together.
        let scope = self.merged_ctes();
        let frame = match statement {
            Statement::Insert(insert) => {
                let TableObject::TableName(target) = &insert.table else {
                    self.frames.push(LevelSpellings::default());
                    return ControlFlow::Continue(());
                };
                let target = target.clone();
                self.resolve_target_names(&target, &mut insert.columns);
                match self.source_for_name(&target, None) {
                    Some(source) => LevelSpellings {
                        sources: vec![source],
                        outputs: Vec::new(),
                        complete: true,
                    },
                    None => LevelSpellings::default(),
                }
            }
            Statement::Update(update) => {
                let (mut sources, mut complete) =
                    match self.index.factor_sources(&update.table.relation, &scope) {
                        Some(found) => (found, true),
                        None => (Vec::new(), false),
                    };
                if let Some(from) = &update.from {
                    let tables = match from {
                        datafusion::sql::sqlparser::ast::UpdateTableFromKind::BeforeSet(tables)
                        | datafusion::sql::sqlparser::ast::UpdateTableFromKind::AfterSet(tables) => {
                            tables
                        }
                    };
                    let (mut more, all) = self.sources_of_tables(tables, &scope);
                    sources.append(&mut more);
                    complete &= all;
                }
                let target = match &update.table.relation {
                    TableFactor::Table { name, .. } => Some(name.clone()),
                    _ => None,
                };
                if let Some(target) = target {
                    for assignment in &mut update.assignments {
                        match &mut assignment.target {
                            datafusion::sql::sqlparser::ast::AssignmentTarget::ColumnName(name) => {
                                self.resolve_target_names(&target, std::slice::from_mut(name))
                            }
                            datafusion::sql::sqlparser::ast::AssignmentTarget::Tuple(names) => {
                                self.resolve_target_names(&target, names);
                            }
                        }
                    }
                }
                LevelSpellings {
                    sources,
                    outputs: Vec::new(),
                    complete,
                }
            }
            Statement::Delete(delete) => {
                let tables = match &delete.from {
                    FromTable::WithFromKeyword(tables) | FromTable::WithoutKeyword(tables) => {
                        tables
                    }
                };
                let (sources, mut complete) = self.sources_of_tables(tables, &scope);
                // `USING` and a multi-table target add sources this level does
                // not list, so it decides nothing.
                if delete.using.is_some() || !delete.tables.is_empty() {
                    complete = false;
                }
                LevelSpellings {
                    sources,
                    outputs: Vec::new(),
                    complete,
                }
            }
            Statement::Merge(merge) => {
                let (mut sources, mut complete) =
                    match self.index.factor_sources(&merge.table, &scope) {
                        Some(found) => (found, true),
                        None => (Vec::new(), false),
                    };
                match self.index.factor_sources(&merge.source, &scope) {
                    Some(mut found) => sources.append(&mut found),
                    None => complete = false,
                }
                let target = match &merge.table {
                    TableFactor::Table { name, .. } => Some(name.clone()),
                    _ => None,
                };
                if let Some(target) = target {
                    for clause in &mut merge.clauses {
                        match &mut clause.action {
                            datafusion::sql::sqlparser::ast::MergeAction::Update(update) => {
                                for assignment in &mut update.assignments {
                                    match &mut assignment.target {
                                        datafusion::sql::sqlparser::ast::AssignmentTarget::ColumnName(name) => {
                                            self.resolve_target_names(
                                                &target,
                                                std::slice::from_mut(name),
                                            )
                                        }
                                        datafusion::sql::sqlparser::ast::AssignmentTarget::Tuple(
                                            names,
                                        ) => self.resolve_target_names(&target, names),
                                    }
                                }
                            }
                            datafusion::sql::sqlparser::ast::MergeAction::Insert(insert) => {
                                self.resolve_target_names(&target, &mut insert.columns);
                            }
                            _ => {}
                        }
                    }
                }
                LevelSpellings {
                    sources,
                    outputs: Vec::new(),
                    complete,
                }
            }
            _ => LevelSpellings::default(),
        };
        self.frames.push(frame);
        ControlFlow::Continue(())
    }

    fn post_visit_statement(&mut self, _statement: &mut Statement) -> ControlFlow<()> {
        self.frames.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<()> {
        // Every `SELECT` branch of a set operation has its own sources; the
        // query-level frame above it only answers the query's `ORDER BY`.
        let scope = self.merged_ctes();
        let frame = self.select_level(select, &scope);
        self.frames.push(frame);
        ControlFlow::Continue(())
    }

    fn post_visit_select(&mut self, _select: &mut Select) -> ControlFlow<()> {
        self.frames.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
        let mut scope = self.merged_ctes();
        let mut declared: CteScope = CteScope::new();
        if let Some(with) = &query.with {
            for cte in &with.cte_tables {
                let name = key_ident(&cte.alias.name);
                let columns = if !cte.alias.columns.is_empty() {
                    Some(column_list_spellings(&cte.alias.columns))
                } else {
                    self.index.query_outputs(&cte.query, &scope)
                };
                scope.insert(name.clone(), columns.clone());
                declared.insert(name, columns);
            }
        }
        self.ctes.push(declared);
        // A set operation's branches each have their own sources; the names it
        // outputs come from the leftmost one, which is the branch a reference in
        // the query's `ORDER BY` sees.
        let mut body = query.body.as_ref();
        while let SetExpr::SetOperation { left, .. } = body {
            body = left.as_ref();
        }
        let frame = match body {
            SetExpr::Select(select) => self.select_level(select, &scope),
            SetExpr::Values(values) => {
                let width = values
                    .rows
                    .first()
                    .map(|row| row.content.len())
                    .unwrap_or(0);
                LevelSpellings {
                    sources: Vec::new(),
                    outputs: (1..=width)
                        .map(|position| ColumnSpelling {
                            display: format!("COLUMN{position}"),
                            key: format!("column{position}"),
                        })
                        .collect(),
                    complete: true,
                }
            }
            _ => LevelSpellings::default(),
        };
        self.frames.push(frame);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &mut Query) -> ControlFlow<()> {
        self.frames.pop();
        self.ctes.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        self.mark_date_part_arguments(expr);
        if let Expr::JsonAccess { path, .. } = expr {
            for element in &path.path {
                if let JsonPathElem::Bracket { key } | JsonPathElem::ColonBracket { key } = element
                    && let Expr::Identifier(ident) = key
                    && ident.quote_style.is_some()
                {
                    // A quoted bracket key is an object field name, not a
                    // column; an unquoted one stays a column reference.
                    self.skip_exprs.insert(key as *const Expr as usize);
                }
            }
        }
        if !self.skip_exprs.contains(&(expr as *const Expr as usize)) {
            self.resolve(expr);
        }
        if self.error.is_some() {
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }
}
