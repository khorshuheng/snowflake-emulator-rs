//! Table-lock acquisition for one statement.
//!
//! Two kinds of lock, and the order between them is the deadlock argument:
//! statement-scoped read/write locks on the tables and namespaces a statement
//! touches (taken in sorted order), and a transaction's claim on every table it
//! rewrites rows in. The claim is taken first, so a wait never spans both classes
//! and the wait-for graph behind the claims sees every wait.
//!
//! A write that only appends rows inside a transaction claims nothing: it lands
//! in the session's staged copy, so it cannot conflict with another session, and
//! the transaction's commit merges its rows into whatever version the table
//! reached. An append made outside a transaction writes into the table itself and
//! keeps the claim.

use super::*;

/// Read/write guards held for one statement. Dropping the value releases them.
#[allow(
    dead_code,
    reason = "the guards exist for their Drop impl; neither variant nor field is ever read"
)]
pub(crate) enum TableLocks {
    None,
    Held {
        read: Vec<tokio::sync::OwnedRwLockReadGuard<()>>,
        write: Vec<tokio::sync::OwnedRwLockWriteGuard<()>>,
        /// Claims on the tables this statement writes. A transaction already
        /// holds them for its whole life; a statement outside one holds them
        /// until it finishes. Kept only so they are released on drop.
        _holds: Vec<crate::catalog::TxnHold>,
    },
}

/// Lock keys a statement needs: table keys plus the schema/database scope keys
/// that keep a namespace drop from racing the statement.
#[derive(Default)]
struct LockPlan {
    keys: std::collections::BTreeSet<String>,
    write: std::collections::HashSet<String>,
    /// Tables the statement writes, which need the exclusive claim as well as
    /// the statement-scoped write lock.
    holds: Vec<crate::catalog::TableKey>,
}

impl LockPlan {
    fn read(&mut self, key: String) {
        self.keys.insert(key);
    }

    fn write(&mut self, key: String) {
        self.keys.insert(key.clone());
        self.write.insert(key);
    }

    fn hold(&mut self, key: crate::catalog::TableKey) {
        self.holds.push(key);
    }
}

/// Resolved relations of a statement and the table keys that need the write
/// side; everything else is a read lock.
struct StatementTables {
    tables: Vec<(String, String, String)>,
    write: std::collections::HashSet<String>,
}

impl Engine {
    /// Take the table/namespace locks one statement needs.
    ///
    /// A schema rewrite (`ALTER TABLE`, `CREATE OR ALTER`, a replacing create,
    /// truncate, drop, rename or swap) takes the write side; ordinary DML and
    /// reads take the read side. Every table statement also takes a read lock
    /// on its schema and database, so `DROP SCHEMA`/`DROP DATABASE` (write
    /// locks) cannot remove the tables under it. Keys are acquired in sorted
    /// order, so two statements cannot deadlock.
    pub(crate) async fn lock_statement(
        &self,
        session: &Session,
        statement: &Statement,
        force_write: bool,
    ) -> Result<TableLocks, EmulatorError> {
        if internal_execution() {
            return Ok(TableLocks::None);
        }
        let mut plan = self.lock_plan(session, statement, force_write).await;
        // A statement that rewrites rows claims each target table for itself, on
        // top of the statement-scoped locks the plan above lists: those are about
        // schema rewrites, while a row write must also wait for another
        // transaction's claim. A write inside a transaction that only appends rows
        // claims nothing: it lands in the session's staged copy, so it never
        // touches the table another session reads, and the transaction's commit
        // merges the rows into whatever version the table reached. An append made
        // outside a transaction is written into the table itself, so it keeps the
        // claim: it waits for a transaction whose commit would replace the table
        // it is appending to.
        for (database, schema, table, appends) in self
            .write_targets(session, std::slice::from_ref(statement))
            .await
        {
            if appends && session.in_transaction() {
                continue;
            }
            plan.hold(session.claim_key(&database, &schema, &table).await);
        }
        if plan.keys.is_empty() && plan.holds.is_empty() {
            return Ok(TableLocks::None);
        }
        // The claims come first. A statement blocks on another transaction's
        // claim before it takes any statement-scoped lock, so a wait never spans
        // both classes and the wait-for graph behind the claims sees every one.
        plan.holds.sort();
        plan.holds.dedup();
        let registry = self.catalog.txn_registry();
        let owner = session
            .transaction()
            .map(|transaction| transaction.id)
            .unwrap_or_else(|| registry.next_statement_owner());
        let mut holds = Vec::with_capacity(plan.holds.len());
        for key in plan.holds {
            holds.push(
                registry
                    .hold(
                        owner,
                        key,
                        std::time::Duration::from_secs(session.lock_timeout),
                    )
                    .await?,
            );
        }
        let mut read = Vec::new();
        let mut write = Vec::new();
        // `LOCK_TIMEOUT` applies "separately to each lock attempt"
        // (`sql-reference/parameters#LOCK_TIMEOUT`), so every acquisition gets its
        // own deadline rather than sharing the claims' budget.
        let attempt = std::time::Duration::from_secs(session.lock_timeout);
        for key in plan.keys {
            let lock = self.catalog.named_lock(key.clone());
            if plan.write.contains(&key) {
                write.push(bounded_lock(attempt, &key, lock.write_owned()).await?);
            } else {
                read.push(bounded_lock(attempt, &key, lock.read_owned()).await?);
            }
        }
        Ok(TableLocks::Held {
            read,
            write,
            _holds: holds,
        })
    }

    async fn lock_plan(
        &self,
        session: &Session,
        statement: &Statement,
        force_write: bool,
    ) -> LockPlan {
        let mut plan = LockPlan::default();
        let StatementTables { tables, write } =
            self.statement_tables(session, statement, force_write).await;
        for (database, schema, table) in tables {
            plan.read(format!("d:{database}"));
            plan.read(format!("s:{database}.{schema}"));
            let key = format!("t:{database}.{schema}.{table}");
            if write.contains(&key) {
                plan.write(key);
                // A schema rewrite waits for a transaction's claim like any other
                // writer, instead of letting the transaction's commit fail later.
                plan.hold(crate::catalog::table_key(&database, &schema, &table));
            } else {
                plan.read(key);
            }
        }
        match statement {
            Statement::Drop {
                object_type: ObjectType::Schema,
                names,
                ..
            } => {
                for name in names {
                    if let Ok((database, schema)) = resolve_schema_name(name, session) {
                        let database = database.to_lowercase();
                        let schema = schema.to_lowercase();
                        plan.read(format!("d:{database}"));
                        plan.write(format!("s:{database}.{schema}"));
                    }
                }
            }
            Statement::Drop {
                object_type: ObjectType::Database,
                names,
                ..
            } => {
                for name in names {
                    plan.write(format!(
                        "d:{}",
                        ast_helpers::last_ident_key(name).to_lowercase()
                    ));
                }
            }
            Statement::CreateSchema { schema_name, .. } => {
                let name = match schema_name {
                    SchemaName::Simple(name) | SchemaName::NamedAuthorization(name, _) => {
                        Some(name)
                    }
                    SchemaName::UnnamedAuthorization(_) => None,
                };
                if let Some(name) = name
                    && let Ok((database, schema)) = resolve_schema_name(name, session)
                {
                    let database = database.to_lowercase();
                    let schema = schema.to_lowercase();
                    plan.read(format!("d:{database}"));
                    plan.read(format!("s:{database}.{schema}"));
                }
            }
            Statement::CreateDatabase { db_name, .. } => {
                plan.read(format!(
                    "d:{}",
                    ast_helpers::last_ident_key(db_name).to_lowercase()
                ));
            }
            _ => {}
        }
        plan
    }

    /// Tables a statement touches, split into write targets and read sources,
    /// with views expanded to their base tables so a read through a view is
    /// locked against a base-table rebuild.
    async fn statement_tables(
        &self,
        session: &Session,
        statement: &Statement,
        force_write: bool,
    ) -> StatementTables {
        use datafusion::sql::sqlparser::ast::{
            CopyIntoSnowflakeKind, RenameTableNameKind, TableObject,
        };

        let mut targets = Vec::new();
        let mut sources = Vec::new();
        let mut write_targets = force_write;
        let visit = |sources: &mut Vec<ObjectName>| {
            let _ = datafusion::sql::sqlparser::ast::visit_relations(statement, |name| {
                sources.push(name.clone());
                std::ops::ControlFlow::<()>::Continue(())
            });
        };
        match statement {
            Statement::AlterTable(alter) => {
                targets.push(alter.name.clone());
                for operation in &alter.operations {
                    match operation {
                        AlterTableOperation::SwapWith { table_name } => {
                            targets.push(table_name.clone());
                        }
                        AlterTableOperation::RenameTable { table_name } => match table_name {
                            RenameTableNameKind::To(name) | RenameTableNameKind::As(name) => {
                                targets.push(name.clone());
                            }
                        },
                        _ => {}
                    }
                }
                write_targets = true;
            }
            Statement::Drop {
                names: dropped,
                object_type: ObjectType::Table | ObjectType::View,
                ..
            } => {
                targets.extend(dropped.iter().cloned());
                write_targets = true;
            }
            Statement::Truncate(truncate) => {
                targets.extend(
                    truncate
                        .table_names
                        .iter()
                        .map(|target| target.name.clone()),
                );
                write_targets = true;
            }
            Statement::CreateTable(create) => {
                targets.push(create.name.clone());
                write_targets = force_write || create.or_replace;
                if let Some(clone) = &create.clone {
                    sources.push(clone.clone());
                }
                if let Some(like) = &create.like {
                    let like = match like {
                        CreateTableLikeKind::Plain(like)
                        | CreateTableLikeKind::Parenthesized(like) => like,
                    };
                    sources.push(like.name.clone());
                }
                visit(&mut sources);
            }
            Statement::CreateView(create) => {
                targets.push(create.name.clone());
                write_targets = force_write || create.or_replace;
                visit(&mut sources);
            }
            Statement::CopyIntoSnowflake {
                kind,
                into,
                from_obj,
                ..
            } => {
                if matches!(kind, CopyIntoSnowflakeKind::Table) {
                    targets.push(into.clone());
                }
                if let Some(from) = from_obj {
                    sources.push(from.clone());
                }
                visit(&mut sources);
            }
            Statement::Insert(insert) => {
                if let TableObject::TableName(name) = &insert.table {
                    targets.push(name.clone());
                }
                visit(&mut sources);
            }
            Statement::Merge(merge) => {
                if let TableFactor::Table { name, .. } = &merge.table {
                    targets.push(name.clone());
                }
                write_targets = true;
                visit(&mut sources);
            }
            _ => visit(&mut sources),
        }
        let resolve = |names: Vec<ObjectName>| {
            names
                .into_iter()
                .filter_map(|name| resolve_table_name(&name, session).ok())
                .map(|(database, schema, table)| {
                    (
                        database.to_lowercase(),
                        schema.to_lowercase(),
                        table.to_lowercase(),
                    )
                })
                .collect::<Vec<_>>()
        };
        let targets = resolve(targets);
        let mut sources = resolve(sources);
        self.expand_views(&mut sources).await;
        let write = if write_targets {
            targets
                .iter()
                .map(|(database, schema, table)| format!("t:{database}.{schema}.{table}"))
                .collect::<std::collections::HashSet<_>>()
        } else {
            std::collections::HashSet::new()
        };
        let mut tables = targets;
        tables.append(&mut sources);
        tables.sort();
        tables.dedup();
        StatementTables { tables, write }
    }

    /// Add the base tables of every view in `tables` (recursively).
    async fn expand_views(&self, tables: &mut Vec<(String, String, String)>) {
        use datafusion::sql::sqlparser::ast::ObjectNamePart;

        let mut visited = std::collections::HashSet::new();
        let mut index = 0;
        while index < tables.len() && tables.len() < 64 {
            let (database, schema, table) = tables[index].clone();
            index += 1;
            let key = format!("{database}.{schema}.{table}");
            if !visited.insert(key) {
                continue;
            }
            let Some(view) = self
                .catalog
                .view_definition(&database, &schema, &table)
                .await
            else {
                continue;
            };
            let Ok(statements) = Parser::parse_sql(&SnowflakeDialect {}, &view.sql) else {
                continue;
            };
            for statement in &statements {
                let _ = datafusion::sql::sqlparser::ast::visit_relations(statement, |name| {
                    let parts = name
                        .0
                        .iter()
                        .filter_map(ObjectNamePart::as_ident)
                        .collect::<Vec<_>>();
                    let resolved = match parts.as_slice() {
                        [table] => {
                            Some((database.clone(), schema.clone(), table.value.to_lowercase()))
                        }
                        [schema, table] => Some((
                            database.clone(),
                            schema.value.to_lowercase(),
                            table.value.to_lowercase(),
                        )),
                        [database, schema, table] => Some((
                            database.value.to_lowercase(),
                            schema.value.to_lowercase(),
                            table.value.to_lowercase(),
                        )),
                        _ => None,
                    };
                    if let Some(resolved) = resolved
                        && tables.len() < 64
                        && !tables.contains(&resolved)
                    {
                        tables.push(resolved);
                    }
                    std::ops::ControlFlow::<()>::Continue(())
                });
            }
        }
    }
}

/// The tables a statement writes to.
/// Await one statement-scoped lock, bounded by `LOCK_TIMEOUT`.
///
/// A timeout the clock cannot represent means no deadline rather than a panic in
/// the instant arithmetic (the parameter is documented as "0 to any integer, no
/// limit").
async fn bounded_lock<Guard>(
    timeout: std::time::Duration,
    key: &str,
    attempt: impl std::future::Future<Output = Guard>,
) -> Result<Guard, EmulatorError> {
    match tokio::time::Instant::now().checked_add(timeout) {
        Some(deadline) => tokio::time::timeout_at(deadline, attempt)
            .await
            .map_err(|_| {
                EmulatorError::Sql(format!(
                    "Lock timeout on {key} after {} seconds",
                    timeout.as_secs()
                ))
            }),
        None => Ok(attempt.await),
    }
}
