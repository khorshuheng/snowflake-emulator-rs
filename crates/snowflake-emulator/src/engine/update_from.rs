//! `UPDATE <target> … FROM <additional_tables>`.
//!
//! DataFusion rejects `UPDATE … FROM` outright, and the Delta `update` builder
//! evaluates each assignment as an expression over the target row alone — a join
//! or a correlated subquery is not available to it. The emulator therefore
//! computes the join itself and applies one update per matched target row.
//!
//! Snowflake semantics this reproduces:
//!
//! * a target row joins against every row of the `FROM` relations; a row that
//!   matches more than once is a *multi-joined row* and is updated with one of
//!   the joined rows, non-deterministically;
//! * `number of rows updated` counts target rows with at least one match;
//! * `ERROR_ON_NONDETERMINISTIC_UPDATE = TRUE` turns a multi-joined row into an
//!   error instead of an update.
//!
//! Cost: one Delta commit per distinct matched row. The alternative — rewriting
//! the whole table — would make `CHANGES` report every row and lose the hidden
//! `TIMESTAMP_TZ` offsets, so the slow-but-faithful path wins.

use std::collections::HashMap;

use datafusion::arrow::array::{Array, ArrayRef};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::{Expr as LogicalExpr, col, lit};
use datafusion::sql::sqlparser::ast::{
    AssignmentTarget, ObjectName, TableFactor, TableWithJoins, Update, UpdateTableFromKind,
};

use crate::catalog::SnowflakeTable;
use crate::engine::session::Session;
use crate::engine::{Engine, ExecuteRequest, resolve_table_name};
use crate::error::EmulatorError;

/// The update to apply to one target row.
pub struct RowUpdate {
    /// `IS NOT DISTINCT FROM` on every visible column of the current row.
    pub filter: LogicalExpr,
    /// One literal per column the statement assigns.
    pub assignments: Vec<(String, LogicalExpr)>,
    /// How many joined rows matched this target row.
    pub matches: u64,
    /// The current row, for the duplicate-DML error.
    pub values: Vec<String>,
}

/// One group of joined rows, i.e. one target row.
struct Group {
    matches: u64,
    current: Vec<ScalarValue>,
    assigned: Vec<ScalarValue>,
}

/// Build one [`RowUpdate`] per distinct matched target row, plus the number of
/// multi-joined rows.
pub async fn rows_to_update(
    engine: &Engine,
    session: &mut Session,
    request: &ExecuteRequest<'_>,
    update: &Update,
) -> Result<(Vec<RowUpdate>, u64), EmulatorError> {
    let TableFactor::Table { name, alias, .. } = &update.table.relation else {
        return Err(EmulatorError::Unsupported(
            "UPDATE … FROM requires a plain target table".to_string(),
        ));
    };
    if !update.table.joins.is_empty() {
        return Err(EmulatorError::Unsupported(
            "UPDATE with a join in the target clause is not supported".to_string(),
        ));
    }
    let Some(from) = &update.from else {
        return Err(EmulatorError::Sql(
            "UPDATE … FROM has no FROM clause".to_string(),
        ));
    };
    let from_tables = match from {
        UpdateTableFromKind::BeforeSet(tables) | UpdateTableFromKind::AfterSet(tables) => tables,
    };
    let target_reference = alias
        .as_ref()
        .map(|alias| alias.name.value.clone())
        .unwrap_or_else(|| object_name_last(name));
    // A self-join would shadow the target reference inside the generated query.
    let mut relations = Vec::new();
    for relation in from_tables {
        collect_relations(relation, &mut relations);
    }
    if relations
        .iter()
        .any(|relation| relation.eq_ignore_ascii_case(&target_reference))
    {
        return Err(EmulatorError::Unsupported(
            "UPDATE … FROM that repeats the target table is not supported".to_string(),
        ));
    }

    let (database, schema, table) = resolve_table_name(name, session)?;
    let Some(provider) = engine
        .lookup_table_provider(session, &database, &schema, &table)
        .await
    else {
        return Err(EmulatorError::ObjectNotFound(format!(
            "{database}.{schema}.{table}"
        )));
    };
    let Some(provider_table) =
        (provider.as_ref() as &dyn std::any::Any).downcast_ref::<SnowflakeTable>()
    else {
        return Err(EmulatorError::Unsupported(
            "UPDATE … FROM on a non-Delta table".to_string(),
        ));
    };
    let columns = provider_table
        .columns()
        .iter()
        .map(|column| column.name.clone())
        .collect::<Vec<_>>();
    let assigned = update
        .assignments
        .iter()
        .filter_map(|assignment| {
            let AssignmentTarget::ColumnName(target) = &assignment.target else {
                return None;
            };
            let name = object_name_last(target);
            columns
                .iter()
                .find(|column| column.eq_ignore_ascii_case(&name))
                .cloned()
        })
        .collect::<Vec<_>>();

    let target_from = match alias {
        Some(alias) => format!("{name} AS {}", alias.name),
        None => name.to_string(),
    };
    let condition = update
        .selection
        .as_ref()
        .map(|selection| selection.to_string())
        .unwrap_or_else(|| "TRUE".to_string());
    let old_columns = columns
        .iter()
        .map(|column| {
            format!(
                "{}.{}",
                crate::model::ident::quote(&target_reference),
                crate::model::ident::quote(column)
            )
        })
        .collect::<Vec<_>>();
    let new_values = update
        .assignments
        .iter()
        .map(|assignment| assignment.value.to_string())
        .collect::<Vec<_>>();
    let projection = old_columns
        .iter()
        .cloned()
        .chain(new_values.iter().cloned())
        .collect::<Vec<_>>()
        .join(", ");
    let from_sql = from_tables
        .iter()
        .map(|relation| relation.to_string())
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!("SELECT {projection} FROM {target_from}, {from_sql} WHERE ({condition})");
    let (_, batches, _) = engine.execute_query_data(session, &sql, request).await?;

    // Group the joined rows by the target row they matched. The display value is
    // only the grouping key; the typed scalar is what the filter compares.
    let mut groups: HashMap<Vec<String>, Group> = HashMap::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            let key = (0..columns.len())
                .map(|index| display(batch.column(index), row))
                .collect::<Vec<_>>();
            let entry = groups.entry(key).or_insert_with(|| Group {
                matches: 0,
                current: (0..columns.len())
                    .map(|index| scalar(batch.column(index), row))
                    .collect(),
                assigned: (columns.len()..batch.num_columns())
                    .map(|index| scalar(batch.column(index), row))
                    .collect(),
            });
            entry.matches += 1;
        }
    }

    let mut updates = Vec::with_capacity(groups.len());
    let mut multi_joined = 0u64;
    for (values, group) in groups {
        if group.matches > 1 {
            multi_joined += 1;
        }
        // A `NULL` current value needs `IS NULL`; equality covers the rest. A
        // NaN would not compare equal to itself, which `IS NOT DISTINCT FROM`
        // would, but that only affects the row filter of a float column.
        let mut filter = lit(true);
        for (column, value) in columns.iter().zip(group.current.iter()) {
            let matches = if value.is_null() {
                col(column.as_str()).is_null()
            } else {
                col(column.as_str()).eq(LogicalExpr::Literal(value.clone(), None))
            };
            filter = filter.and(matches);
        }
        let assignments = assigned
            .iter()
            .enumerate()
            .map(|(index, column)| {
                (
                    column.clone(),
                    LogicalExpr::Literal(
                        group
                            .assigned
                            .get(index)
                            .cloned()
                            .unwrap_or(ScalarValue::Null),
                        None,
                    ),
                )
            })
            .collect::<Vec<_>>();
        updates.push(RowUpdate {
            filter,
            assignments,
            matches: group.matches,
            values,
        });
    }
    Ok((updates, multi_joined))
}

fn scalar(array: &ArrayRef, row: usize) -> ScalarValue {
    ScalarValue::try_from_array(array, row).unwrap_or(ScalarValue::Null)
}

fn display(array: &ArrayRef, row: usize) -> String {
    if array.is_null(row) {
        return "<null>".to_string();
    }
    datafusion::arrow::util::display::array_value_to_string(array, row).unwrap_or_default()
}

fn object_name_last(name: &ObjectName) -> String {
    name.0
        .iter()
        .filter_map(|part| part.as_ident().map(|ident| ident.value.clone()))
        .next_back()
        .unwrap_or_default()
}

/// Every relation name a `FROM` clause refers to, so a self-join is detected.
fn collect_relations(from: &TableWithJoins, out: &mut Vec<String>) {
    collect_factor(&from.relation, out);
    for join in &from.joins {
        collect_factor(&join.relation, out);
    }
}

fn collect_factor(factor: &TableFactor, out: &mut Vec<String>) {
    match factor {
        TableFactor::Table { name, alias, .. } => out.push(
            alias
                .as_ref()
                .map(|alias| alias.name.value.clone())
                .unwrap_or_else(|| object_name_last(name)),
        ),
        TableFactor::Derived {
            alias: Some(alias), ..
        } => out.push(alias.name.value.clone()),
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => collect_relations(table_with_joins, out),
        _ => {}
    }
}

/// Snowflake reports a multi-joined row as a duplicate DML row when
/// `ERROR_ON_NONDETERMINISTIC_UPDATE` is set.
pub fn duplicate_row_error(values: &[String]) -> EmulatorError {
    EmulatorError::Sql(format!(
        "Duplicate DML row [{}] detected while updating a multi-joined row; \
         ERROR_ON_NONDETERMINISTIC_UPDATE is set",
        values.join(", ")
    ))
}
