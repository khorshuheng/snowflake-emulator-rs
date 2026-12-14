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
//! Every value is cast to its column's storage type, and every `NOT NULL`
//! assignment is checked, *before* the first write, so a statement that would be
//! rejected leaves the table untouched. The residual window is a writer/IO
//! failure in the middle of the per-row commits, which the emulator has no
//! transaction to roll back.
//!
//! Cost: one Delta commit per distinct matched row. The alternative — rewriting
//! the whole table — would make `CHANGES` report every row and lose the hidden
//! `TIMESTAMP_TZ` offsets, so the slow-but-faithful path wins.

use super::ast_helpers::last_ident_value;
use super::str_lex;
use std::collections::{HashMap, HashSet};

use datafusion::arrow::array::{Array, ArrayRef};
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::row::{Row, RowConverter, SortField};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::{Expr as LogicalExpr, lit};
use datafusion::sql::sqlparser::ast::{
    AssignmentTarget, Expr, TableFactor, TableWithJoins, Update, UpdateTableFromKind,
};

use crate::catalog::SnowflakeTable;
use crate::engine::session::Session;
use crate::engine::{Engine, ExecuteRequest, resolve_table_name};
use crate::error::EmulatorError;
use crate::model::types::{HIDDEN_OFFSET_PREFIX, is_hidden_column};

/// One matched target row: how to find it, and the value each assigned column
/// takes for it.
pub struct RowMatch {
    /// Equality on every identity column of the current row.
    pub filter: LogicalExpr,
    /// One value per entry of the target list `rows_to_update` returned.
    pub values: Vec<ScalarValue>,
    /// How many joined rows matched this target row.
    pub matches: u64,
    /// The current row, for the duplicate-DML error.
    pub values_text: Vec<String>,
}

/// One `SET` target, with everything needed to cast and validate its value.
pub struct Target {
    /// Column name the write addresses (a visible column or a hidden one).
    pub name: String,
    /// Arrow type the storage expects.
    storage_type: DataType,
    /// Declared `NOT NULL`.
    nullable: bool,
}

/// One group of joined rows, i.e. one target row.
struct Group {
    matches: u64,
    first: usize,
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
) -> Result<(Vec<Target>, Vec<RowMatch>, u64), EmulatorError> {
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
    // A plain `UPDATE … SET c = (correlated subquery)` comes through here too:
    // the Delta update builder evaluates an assignment over the target row alone,
    // so a subquery that reads the target is the same problem as a join, and the
    // same row-at-a-time path answers it. With no `FROM` the joined relation is
    // the target alone.
    let from_tables: &[TableWithJoins] = match &update.from {
        Some(UpdateTableFromKind::BeforeSet(tables))
        | Some(UpdateTableFromKind::AfterSet(tables)) => tables,
        None => &[],
    };
    let target_reference = alias
        .as_ref()
        .map(|alias| alias.name.value.clone())
        .unwrap_or_else(|| last_ident_value(name));
    // The generated query names the target relation with the statement's own
    // spelling, so the qualifier beside the old values has to carry the same
    // quoting: an unquoted `TGT` folds to `tgt` in the relation but a quoted
    // `"TGT"` would not, and `quote(&target_reference)` lost that distinction.
    let target_qualifier = match alias {
        Some(alias) => alias.name.to_string(),
        None => crate::model::ident::idents(name)
            .last()
            .map(|ident| ident.to_string())
            .unwrap_or_default(),
    };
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
    let declared = provider_table.columns().to_vec();
    let columns = declared
        .iter()
        .map(|column| column.name.clone())
        .collect::<Vec<_>>();
    // The `TIMESTAMP_TZ` offsets a tz assignment writes alongside its instant.
    let tz_columns = declared
        .iter()
        .filter(|column| {
            matches!(
                column.snowflake_type,
                crate::model::types::SnowflakeType::TimestampTz { .. }
            )
        })
        .cloned()
        .collect::<Vec<_>>();
    let source_tz = relation_tz_columns(engine, session, from_tables).await;

    let mut targets: Vec<Target> = Vec::new();
    let mut projections: Vec<String> = Vec::new();
    // The result layer strips every column whose name looks hidden, so a hidden
    // offset is projected under a name of its own.
    let mut offset_projection = Vec::new();
    // The instant expression of every `TIMESTAMP_TZ` column assignment, so the
    // hidden offset that follows it can be taken from the same row.
    let mut tz_instants: HashMap<String, Expr> = HashMap::new();
    for assignment in &update.assignments {
        let AssignmentTarget::ColumnName(target_name) = &assignment.target else {
            continue;
        };
        let name = last_ident_value(target_name);
        if let Some(column) = declared
            .iter()
            .find(|column| column.name.eq_ignore_ascii_case(&name))
        {
            if tz_columns
                .iter()
                .any(|tz| tz.name.eq_ignore_ascii_case(&column.name))
            {
                tz_instants.insert(column.name.clone(), assignment.value.clone());
            }
            targets.push(Target {
                name: column.name.clone(),
                storage_type: column.snowflake_type.storage_arrow_type(),
                nullable: column.nullable,
            });
            projections.push(str_lex::render(&mut assignment.value.clone()));
            offset_projection.push(false);
            continue;
        }
        let Some(column) = tz_columns
            .iter()
            .find(|column| column.hidden_offset_name().eq_ignore_ascii_case(&name))
        else {
            continue;
        };
        let offset_type = column
            .storage_fields()
            .get(1)
            .map(|field| field.data_type().clone())
            .unwrap_or(DataType::Int32);
        // `rewrite_update_tz` leaves the target's own offset column in place when
        // it could not derive the offset; that value belongs to the old row.
        let keeps_old_offset = matches!(&assignment.value, Expr::Identifier(identifier)
            if identifier.value.eq_ignore_ascii_case(&column.hidden_offset_name()));
        let sql = if keeps_old_offset {
            offset_for_joined_instant(
                &column.name,
                tz_instants.get(&column.name),
                &declared,
                &tz_columns,
                &target_reference,
                &source_tz,
            )?
        } else {
            str_lex::render(&mut assignment.value.clone())
        };
        targets.push(Target {
            name: column.hidden_offset_name(),
            storage_type: offset_type,
            nullable: false,
        });
        projections.push(sql);
        offset_projection.push(true);
    }

    let target_from = match alias {
        Some(alias) => format!("{name} AS {}", alias.name),
        None => name.to_string(),
    };
    let condition = update
        .selection
        .clone()
        .map(|mut selection| str_lex::render(&mut selection))
        .unwrap_or_else(|| "TRUE".to_string());
    let mut identity_columns = columns.clone();
    identity_columns.extend(tz_columns.iter().map(|column| column.hidden_offset_name()));
    let old_columns = identity_columns
        .iter()
        .enumerate()
        .map(|(index, column)| {
            let qualified = format!("{target_qualifier}.{}", crate::model::ident::quote(column));
            // The result layer strips a column whose name looks hidden; the
            // offset is only needed to tell two rows apart, so it is read under
            // a name of its own.
            if is_hidden_column(column) {
                format!(
                    "{qualified} AS {}",
                    crate::model::ident::quote(&format!("dml_ident_{index}"))
                )
            } else {
                qualified
            }
        })
        .collect::<Vec<_>>();
    let projection = old_columns
        .iter()
        .cloned()
        .chain(projections.iter().enumerate().map(|(index, sql)| {
            if offset_projection.get(index).copied().unwrap_or(false) {
                format!(
                    "{sql} AS {}",
                    crate::model::ident::quote(&format!("dml_offset_{index}"))
                )
            } else {
                sql.clone()
            }
        }))
        .collect::<Vec<_>>()
        .join(", ");
    let from_sql = from_tables
        .iter()
        .cloned()
        .map(|mut relation| str_lex::render(&mut relation))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!("SELECT {projection} FROM {target_from}, {from_sql} WHERE ({condition})");
    let (_, batches, _) = engine
        .execute_query_data(session, &sql, request, &Default::default())
        .await?;

    // Group the joined rows by the target row they matched. The key is the
    // Arrow row encoding, which is typed: a display string would merge distinct
    // values that print the same (`NULL` and the text `<null>`, for example).
    let groups = group_rows(&batches, identity_columns.len(), columns.len())?;
    // How many physical target rows share each identity. Identical rows cannot
    // be told apart by their values, so a joined group of `matches` pairs covers
    // `matches / copies` source rows per target row.
    let multiplicity = identity_multiplicity(
        engine,
        session,
        request,
        &target_from,
        &identity_columns,
        &target_qualifier,
    )
    .await?;

    let mut updates = Vec::with_capacity(groups.len());
    let mut multi_joined = 0u64;
    for (group, key, key_bytes) in groups {
        let copies = multiplicity.get(&key_bytes).copied().unwrap_or(1).max(1) as u64;
        if group.matches / copies > 1 {
            multi_joined += copies;
        }
        let mut filter = lit(true);
        // A `NULL` current value needs `IS NULL`; equality covers the rest.
        for (column, value) in identity_columns.iter().zip(group.current.iter()) {
            let column =
                LogicalExpr::Column(datafusion::common::Column::new_unqualified(column.clone()));
            let matches = if value.is_null() {
                column.is_null()
            } else {
                column.eq(LogicalExpr::Literal(value.clone(), None))
            };
            filter = filter.and(matches);
        }
        let mut values = Vec::with_capacity(targets.len());
        for (index, target) in targets.iter().enumerate() {
            let value = group
                .assigned
                .get(index)
                .cloned()
                .unwrap_or(ScalarValue::Null);
            if value.is_null() && !target.nullable {
                return Err(EmulatorError::Sql(format!(
                    "NULL result in a non-nullable column '{}'",
                    target.name
                )));
            }
            // Casting here reports a bad value before the write instead of
            // failing the CASE expression half-way through the statement.
            let value = value.cast_to(&target.storage_type).map_err(|error| {
                EmulatorError::Sql(format!(
                    "cannot assign the computed value to column '{}': {error}",
                    target.name
                ))
            })?;
            values.push(value);
        }
        updates.push(RowMatch {
            filter,
            values,
            matches: group.matches,
            values_text: key,
        });
    }
    Ok((targets, updates, multi_joined))
}

/// How many physical target rows there are for each identity value.
///
/// Two target rows whose stored values are all equal cannot be told apart in the
/// join, so the number of source rows per *target* row is the joined matches
/// divided by this multiplicity.
async fn identity_multiplicity(
    engine: &Engine,
    session: &mut Session,
    request: &ExecuteRequest<'_>,
    target_from: &str,
    identity_columns: &[String],
    target_qualifier: &str,
) -> Result<HashMap<Vec<u8>, i64>, EmulatorError> {
    let key = identity_columns
        .iter()
        .map(|column| format!("{target_qualifier}.{}", crate::model::ident::quote(column)))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!("SELECT {key}, COUNT(*) AS sf_copies FROM {target_from} GROUP BY {key}");
    let (_, batches, _) = engine
        .execute_query_data(session, &sql, request, &Default::default())
        .await?;
    // `group_rows` needs a key plus one extra column; the extra column is the
    // count, which lands in `Group::assigned`.
    let groups = group_rows(&batches, identity_columns.len(), 0)?;
    let mut counts = HashMap::with_capacity(groups.len());
    for (group, _, key) in groups {
        let copies = group
            .assigned
            .first()
            .and_then(|value| match value {
                ScalarValue::Int64(Some(copies)) => Some(*copies),
                _ => None,
            })
            .unwrap_or(1);
        counts.insert(key, copies);
    }
    Ok(counts)
}

/// Group the joined rows by the target row they matched, returning the first
/// joined row of every group plus the row's display values for error messages.
/// One grouped target row: its values, the display values for messages, and the
/// encoded identity it was grouped by.
type GroupedRow = (Group, Vec<String>, Vec<u8>);

fn group_rows(
    batches: &[datafusion::arrow::array::RecordBatch],
    key_count: usize,
    visible_count: usize,
) -> Result<Vec<GroupedRow>, EmulatorError> {
    let Some(schema) = batches.first().map(|batch| batch.schema()) else {
        return Ok(Vec::new());
    };
    let merged = concat_batches(&schema, batches)?;
    if merged.num_rows() == 0 {
        return Ok(Vec::new());
    }
    let key_columns = (0..key_count)
        .map(|index| merged.column(index).clone())
        .collect::<Vec<ArrayRef>>();
    let fields = key_columns
        .iter()
        .map(|column| SortField::new(column.data_type().clone()))
        .collect::<Vec<_>>();
    let converter = RowConverter::new(fields)?;
    let rows = converter.convert_columns(&key_columns)?;
    let mut groups: HashMap<Row<'_>, Group> = HashMap::new();
    let mut order: Vec<Row<'_>> = Vec::new();
    for row in 0..merged.num_rows() {
        let key = rows.row(row);
        match groups.entry(key) {
            std::collections::hash_map::Entry::Occupied(mut entry) => {
                entry.get_mut().matches += 1;
            }
            std::collections::hash_map::Entry::Vacant(entry) => {
                order.push(key);
                entry.insert(Group {
                    matches: 1,
                    first: row,
                    current: (0..key_count)
                        .map(|index| scalar(merged.column(index), row))
                        .collect(),
                    assigned: (key_count..merged.num_columns())
                        .map(|index| scalar(merged.column(index), row))
                        .collect(),
                });
            }
        }
    }
    Ok(order
        .into_iter()
        .map(|key| {
            let group = groups.remove(&key).expect("the key was inserted");
            // The duplicate-row message reports the target row's visible values.
            let values = (0..visible_count)
                .map(|index| display(merged.column(index), group.first))
                .collect();
            (group, values, key.as_ref().to_vec())
        })
        .collect())
}

/// The SQL that reads the offset matching the instant a `TIMESTAMP_TZ`
/// assignment produced.
///
/// `instant` is the assignment that produced the new instant; both a joined tz
/// column and a target tz column carry their offset in a hidden column, so the
/// offset can be read from the row the instant came from.
fn offset_for_joined_instant(
    column: &str,
    instant: Option<&Expr>,
    declared: &[crate::model::types::DeclaredColumn],
    tz_columns: &[crate::model::types::DeclaredColumn],
    target_reference: &str,
    source_tz: &HashMap<String, HashSet<String>>,
) -> Result<String, EmulatorError> {
    let hidden = |qualifier: &str, name: &str| {
        // This path builds SQL after the engine's lowercase pass, so an
        // unquoted alias or a quoted column spelling arrives with its written
        // case; the schema's qualifier and hidden key are their storage form.
        format!(
            "{}.{}",
            crate::model::ident::quote(&qualifier.to_lowercase()),
            crate::model::ident::quote(&format!("{HIDDEN_OFFSET_PREFIX}{}", name.to_lowercase()))
        )
    };
    match instant {
        // `<relation>.<tz column>`: the offset is that row's hidden column.
        Some(Expr::CompoundIdentifier(parts)) if parts.len() == 2 => {
            let qualifier = &parts[0].value;
            let name = &parts[1].value;
            if qualifier.eq_ignore_ascii_case(target_reference)
                && tz_columns
                    .iter()
                    .any(|tz| tz.name.eq_ignore_ascii_case(name))
            {
                return Ok(hidden(target_reference, name));
            }
            let known = source_tz
                .get(&relation_key(source_tz, qualifier))
                .is_some_and(|columns| {
                    columns
                        .iter()
                        .any(|column| column.eq_ignore_ascii_case(name))
                });
            if known {
                return Ok(hidden(qualifier, name));
            }
            Err(unsupported_tz(column))
        }
        // An unqualified column of the target table.
        Some(Expr::Identifier(identifier))
            if declared
                .iter()
                .any(|declared| declared.name.eq_ignore_ascii_case(&identifier.value))
                && tz_columns
                    .iter()
                    .any(|tz| tz.name.eq_ignore_ascii_case(&identifier.value)) =>
        {
            Ok(hidden(target_reference, &identifier.value))
        }
        _ => Err(unsupported_tz(column)),
    }
}

/// Case-insensitive lookup of a relation reference in the tz column map.
fn relation_key(source_tz: &HashMap<String, HashSet<String>>, reference: &str) -> String {
    source_tz
        .keys()
        .find(|key| key.eq_ignore_ascii_case(reference))
        .cloned()
        .unwrap_or_else(|| reference.to_string())
}

fn unsupported_tz(column: &str) -> EmulatorError {
    EmulatorError::Unsupported(format!(
        "assigning TIMESTAMP_TZ column '{column}' in UPDATE … FROM needs an instant with a \
         known offset: use a TIMESTAMP_TZ column of the target or of a table in FROM, or an \
         offset-bearing literal"
    ))
}

fn scalar(array: &ArrayRef, row: usize) -> ScalarValue {
    ScalarValue::try_from_array(array, row).unwrap_or(ScalarValue::Null)
}

fn display(array: &ArrayRef, row: usize) -> String {
    if array.is_null(row) {
        return "NULL".to_string();
    }
    datafusion::arrow::util::display::array_value_to_string(array, row).unwrap_or_default()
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
                .unwrap_or_else(|| last_ident_value(name)),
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

/// Which `TIMESTAMP_TZ` columns each plain-table `FROM` relation has, keyed by
/// the name the query uses for the relation.
async fn relation_tz_columns(
    engine: &Engine,
    session: &Session,
    from_tables: &[TableWithJoins],
) -> HashMap<String, HashSet<String>> {
    let mut out = HashMap::new();
    for relation in from_tables {
        let mut factors = vec![&relation.relation];
        factors.extend(relation.joins.iter().map(|join| &join.relation));
        for factor in factors {
            let TableFactor::Table { name, alias, .. } = factor else {
                continue;
            };
            let reference = alias
                .as_ref()
                .map(|alias| alias.name.value.clone())
                .unwrap_or_else(|| last_ident_value(name));
            let Ok((database, schema, table)) = resolve_table_name(name, session) else {
                continue;
            };
            let Some(provider) = engine
                .lookup_table_provider(session, &database, &schema, &table)
                .await
            else {
                continue;
            };
            let Some(provider_table) =
                (provider.as_ref() as &dyn std::any::Any).downcast_ref::<SnowflakeTable>()
            else {
                continue;
            };
            out.insert(reference, tz_column_names(provider_table));
        }
    }
    out
}

fn tz_column_names(table: &SnowflakeTable) -> HashSet<String> {
    table
        .columns()
        .iter()
        .filter(|column| {
            matches!(
                column.snowflake_type,
                crate::model::types::SnowflakeType::TimestampTz { .. }
            )
        })
        .map(|column| column.name.clone())
        .collect()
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
