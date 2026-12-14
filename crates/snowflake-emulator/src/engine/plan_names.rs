//! Follow a field a plan rewrite renamed.
//!
//! A plan node above a rewrite refers to its input's outputs by name, and a
//! rebuilt node recomputes those names from the expressions it now holds:
//! `ORDER BY CASE WHEN b THEN 1 ELSE 2.5 END` inside `ROW_NUMBER() OVER (…)`
//! names the window column after the `CASE`'s formatted text, which the added
//! conversions change. The reference is matched positionally, so the rename
//! follows the field and not the name; two candidates that disagree leave the
//! reference alone and the plan reports its own unresolved column.

use datafusion::common::{Column, DFSchema, TableReference};

/// A child output whose name a rewrite changed: the qualifier and name it was
/// referenced by, and the name its field carries now.
pub(crate) struct Renamed {
    qualifier: Option<TableReference>,
    before: String,
    after: String,
}

/// Pair every field of a rewritten child with the name it had before.
pub(crate) fn renamed_fields(
    before: &[(Option<TableReference>, String)],
    after: &DFSchema,
) -> Vec<Renamed> {
    before
        .iter()
        .zip(after.iter())
        .filter(|((_, name), (_, field))| name != field.name())
        .map(|((qualifier, name), (_, field))| Renamed {
            qualifier: qualifier.clone(),
            before: name.clone(),
            after: field.name().clone(),
        })
        .collect()
}

/// The name a column reference has to use now, if a rewritten child renamed it.
pub(crate) fn renamed_column(column: &Column, renamed: &[Renamed]) -> Option<String> {
    let mut candidates = renamed.iter().filter(|renamed| {
        renamed.before == column.name
            && match &column.relation {
                Some(relation) => renamed.qualifier.as_ref() == Some(relation),
                None => true,
            }
    });
    let first = candidates.next()?;
    if candidates.any(|other| other.after != first.after) {
        return None;
    }
    Some(first.after.clone())
}
