//! `HLL(*)`, `HLL_ACCUMULATE(*)`, `MINHASH(k, *)`, `HASH_AGG(*)` and
//! `APPROXIMATE_SIMILARITY(*)`.
//!
//! Those pages document a wildcard argument ("Hash all columns in the input
//! rows", `functions/minhash`), which sqlparser parses as
//! `FunctionArgExpr::Wildcard` and which the planner cannot turn into columns on
//! its own. The expansion needs the row source's column list, which
//! [`super::select_rewrite`] resolves with [`from_columns`]; this pass therefore
//! runs from there, right after the `SELECT *` expansion, and only for the
//! functions whose pages document the wildcard.
//!
//! A wildcard argument is replaced with one argument per visible column, in the
//! order `SELECT *` would produce. `ILIKE`/`EXCLUDE` filtering is not applied:
//! those options are not part of the documented aggregate syntax.

use datafusion::sql::sqlparser::ast::{
    DuplicateTreatment, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, SelectItem,
    TableWithJoins,
};

use crate::error::EmulatorError;

use super::select_rewrite::{
    Scope, from_columns, visit_current_query_expressions, visit_current_query_expressions_mut,
};

/// The aggregates whose pages document a `*` argument.
const WILDCARD_FUNCTIONS: &[&str] = &[
    "HLL",
    "HLL_ACCUMULATE",
    "MINHASH",
    "APPROXIMATE_SIMILARITY",
    "APPROXIMATE_JACCARD_INDEX",
    "HASH_AGG",
];

pub async fn expand_aggregate_wildcards(
    session: &crate::engine::session::Session,
    from: &[TableWithJoins],
    projection: &mut [SelectItem],
    scope: &Scope,
) -> Result<(), EmulatorError> {
    if !projection.iter().any(|item| match item {
        SelectItem::UnnamedExpr(expression)
        | SelectItem::ExprWithAlias {
            expr: expression, ..
        } => has_wildcard_argument(expression),
        _ => false,
    }) {
        return Ok(());
    }
    let relations = from_columns(session, from, scope).await;
    let Some(relations) = relations else {
        return Err(EmulatorError::Unsupported(
            "a wildcard aggregate argument needs the row source's column list, \
             which cannot be resolved for this FROM clause"
                .to_string(),
        ));
    };
    let columns: Vec<String> = relations
        .iter()
        .flat_map(|relation| {
            relation
                .columns
                .iter()
                .map(move |column| match &relation.qualifier {
                    Some(qualifier) => format!("{qualifier}.{column}"),
                    None => column.clone(),
                })
        })
        .collect();
    if columns.is_empty() {
        return Err(EmulatorError::Unsupported(
            "a wildcard aggregate argument needs the row source's column list, \
             which cannot be resolved for this FROM clause"
                .to_string(),
        ));
    }
    for item in projection.iter_mut() {
        let expression = match item {
            SelectItem::UnnamedExpr(expression) => expression,
            SelectItem::ExprWithAlias { expr, .. } => expr,
            _ => continue,
        };
        expand(expression, &columns);
    }
    Ok(())
}

fn has_wildcard_argument(expression: &Expr) -> bool {
    let mut found = false;
    visit_current_query_expressions(expression, |expression| {
        if let Expr::Function(function) = expression
            && WILDCARD_FUNCTIONS.contains(&function_name(function).as_str())
            && let FunctionArguments::List(list) = &function.args
            && list
                .args
                .iter()
                .any(|argument| matches!(argument, FunctionArg::Unnamed(FunctionArgExpr::Wildcard)))
        {
            found = true;
            return std::ops::ControlFlow::Break(());
        }
        std::ops::ControlFlow::Continue(())
    });
    found
}

/// The upper-cased last part of a function name.
fn function_name(function: &datafusion::sql::sqlparser::ast::Function) -> String {
    function
        .name
        .0
        .last()
        .and_then(|part| part.as_ident())
        .map(|ident| ident.value.to_ascii_uppercase())
        .unwrap_or_default()
}

fn expand(expression: &mut Expr, columns: &[String]) {
    visit_current_query_expressions_mut(expression, |expression| -> std::ops::ControlFlow<()> {
        let Expr::Function(function) = expression else {
            return std::ops::ControlFlow::Continue(());
        };
        if !WILDCARD_FUNCTIONS.contains(&function_name(function).as_str()) {
            return std::ops::ControlFlow::Continue(());
        }
        let FunctionArguments::List(list) = &mut function.args else {
            return std::ops::ControlFlow::Continue(());
        };
        let mut expanded = Vec::with_capacity(list.args.len());
        for argument in std::mem::take(&mut list.args) {
            match argument {
                FunctionArg::Unnamed(FunctionArgExpr::Wildcard) => {
                    // Multiple columns make this a multi-argument aggregate, so a
                    // leading `DISTINCT` is meaningless and is dropped.
                    expanded.extend(columns.iter().map(|column| {
                        FunctionArg::Unnamed(FunctionArgExpr::Expr(column_expression(column)))
                    }));
                }
                other => expanded.push(other),
            }
        }
        if expanded.len() > 1 && !columns.is_empty() {
            list.duplicate_treatment = None::<DuplicateTreatment>;
        }
        list.args = expanded;
        std::ops::ControlFlow::Continue(())
    });
}

/// `col` or `qualifier.col` as an expression, without needing the quoted-ident
/// machinery: the parts come from the catalog and are already lower-case.
fn column_expression(column: &str) -> Expr {
    use datafusion::sql::sqlparser::ast::Ident;
    let parts: Vec<Ident> = column.split('.').map(Ident::new).collect();
    if parts.len() == 1 {
        Expr::Identifier(parts.into_iter().next().expect("one part"))
    } else {
        Expr::CompoundIdentifier(parts)
    }
}
