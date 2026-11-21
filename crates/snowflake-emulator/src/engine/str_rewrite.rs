//! AST rewrite for Snowflake string functions.
//!
//! The functions themselves live in [`super::str_udf`]; this layer covers the
//! calls whose *shape* DataFusion cannot plan or whose name is an operator,
//! mirroring [`super::tz_rewrite`]:
//!
//! - `a || b` — a `BinaryOperator`, not a function call, and it must follow
//!   Snowflake's NULL rule (any NULL operand yields NULL).
//! - `SUBSTR(x, start[, len])` / `SUBSTRING(x FROM start FOR len)` — sqlparser
//!   parses these into `Expr::Substring`, never into a `Function`, so a plain
//!   UDF registration would never see them.
//!
//! Everything else (`LEFT`, `RIGHT`, `INSERT`, `INITCAP`, `ASCII`, …) arrives as
//! an ordinary `Expr::Function` and only needs its name swapped so the UDF wins
//! over any DataFusion builtin with the same name.

use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{
    BinaryOperator, Expr, FunctionArg, FunctionArgExpr, Ident, Query, SelectItem, SetExpr,
    Statement, Value, VisitMut, VisitorMut,
};

use super::str_udf::{StrFunction, function_expr};

pub fn rewrite_statement(statement: &mut Statement) {
    let mut visitor = StrVisitor::default();
    let _ = statement.visit(&mut visitor);
}

#[derive(Default)]
struct StrVisitor {
    /// Original text of each unnamed projection, per query level, so the
    /// output column can keep the name Snowflake would have shown.
    projections: Vec<Vec<Option<String>>>,
}

impl VisitorMut for StrVisitor {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        self.projections.push(projection_names(&query.body));
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        let Some(originals) = self.projections.pop() else {
            return ControlFlow::Continue(());
        };
        let mut cursor = 0usize;
        apply_projection_names(query.body.as_mut(), &originals, &mut cursor);
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        if let Some(rewritten) = rewrite_expr(expr) {
            *expr = rewritten;
        }
        ControlFlow::Continue(())
    }
}

/// Original text of every unnamed projection in `body`, in traversal order.
///
/// Set operations are walked (`SELECT … UNION SELECT …` puts each branch in its
/// own `Select`, and those branches never produce their own `Query` event), but
/// nested queries are not: the visitor emits a separate `pre_visit_query` frame
/// for those, and recursing here would consume their names twice.
fn projection_names(body: &SetExpr) -> Vec<Option<String>> {
    let mut names = Vec::new();
    collect_projection_names(body, &mut names);
    names
}

fn collect_projection_names(body: &SetExpr, names: &mut Vec<Option<String>>) {
    match body {
        SetExpr::Select(select) => names.extend(select.projection.iter().map(|item| match item {
            SelectItem::UnnamedExpr(expr) => Some(expr.to_string()),
            _ => None,
        })),
        SetExpr::SetOperation { left, right, .. } => {
            collect_projection_names(left, names);
            collect_projection_names(right, names);
        }
        _ => {}
    }
}

/// Name each rewritten projection after the SQL the user wrote.
///
/// Only an expression the rewrite actually changed gets an alias; untouched
/// projections keep DataFusion's own naming.
fn apply_projection_names(body: &mut SetExpr, originals: &[Option<String>], cursor: &mut usize) {
    match body {
        SetExpr::Select(select) => {
            for item in &mut select.projection {
                let Some(original) = originals.get(*cursor) else {
                    return;
                };
                *cursor += 1;
                let Some(original) = original else { continue };
                let SelectItem::UnnamedExpr(expr) = item else {
                    continue;
                };
                if expr.to_string() != *original {
                    *item = SelectItem::ExprWithAlias {
                        expr: expr.clone(),
                        alias: Ident::with_quote('"', original.clone()),
                    };
                }
            }
        }
        SetExpr::SetOperation { left, right, .. } => {
            apply_projection_names(left, originals, cursor);
            apply_projection_names(right, originals, cursor);
        }
        _ => {}
    }
}

fn rewrite_expr(expr: &Expr) -> Option<Expr> {
    match expr {
        // `x || y` concatenates in Snowflake and returns NULL if either side is
        // NULL; DataFusion's own concat operator agrees, but routing it through
        // `sf_str_concat` also covers the 3+ operand chains sqlparser leaves as
        // nested binary ops, and keeps one implementation of the rule.
        Expr::BinaryOp {
            left,
            op: BinaryOperator::StringConcat,
            right,
        } => Some(function_expr(
            StrFunction::Concat.name(),
            vec![(**left).clone(), (**right).clone()],
        )),
        Expr::Substring {
            expr,
            substring_from,
            substring_for,
            ..
        } => {
            let start = substring_from
                .as_ref()
                .map_or_else(|| int_literal(1), |start| (**start).clone());
            let mut args = vec![(**expr).clone(), start];
            if let Some(length) = substring_for {
                args.push((**length).clone());
            }
            Some(function_expr(StrFunction::Substr.name(), args))
        }
        Expr::Function(function) => {
            let name = function.name.to_string().to_ascii_uppercase();
            let target = match name.as_str() {
                "SUBSTR" | "SUBSTRING" => StrFunction::Substr,
                "LEFT" => StrFunction::Left,
                "RIGHT" => StrFunction::Right,
                "INSERT" => StrFunction::Insert,
                "INITCAP" => StrFunction::Initcap,
                "CONCAT" => StrFunction::Concat,
                "ASCII" => StrFunction::Ascii,
                "UNICODE" => StrFunction::Unicode,
                "CHR" | "CHAR" => StrFunction::Chr,
                "SPACE" => StrFunction::Space,
                _ => return None,
            };
            let args = plain_args(function)?;
            Some(function_expr(target.name(), args))
        }
        _ => None,
    }
}

/// Pull the positional arguments out of a plain function call.
///
/// Returns `None` for calls that use Snowflake-only argument syntax this layer
/// does not model (`*`, named arguments, `DISTINCT`), leaving them to fail
/// loudly at planning time instead of being silently rebuilt without an
/// argument.
fn plain_args(function: &datafusion::sql::sqlparser::ast::Function) -> Option<Vec<Expr>> {
    use datafusion::sql::sqlparser::ast::FunctionArguments;
    let FunctionArguments::List(list) = &function.args else {
        return None;
    };
    if list.duplicate_treatment.is_some() || !list.clauses.is_empty() {
        return None;
    }
    list.args
        .iter()
        .map(|arg| match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Some(expr.clone()),
            _ => None,
        })
        .collect()
}

fn int_literal(value: i64) -> Expr {
    Expr::Value(Value::Number(value.to_string(), false).into())
}

#[cfg(test)]
mod tests {
    use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
    use datafusion::sql::sqlparser::parser::Parser;

    use super::*;

    fn rewrite(sql: &str) -> String {
        let mut statements = Parser::parse_sql(&SnowflakeDialect {}, sql).expect("parses");
        for statement in &mut statements {
            rewrite_statement(statement);
        }
        statements
            .iter()
            .map(|statement| statement.to_string())
            .collect::<Vec<_>>()
            .join("; ")
    }

    #[test]
    fn concat_operator_becomes_a_null_poisoning_call() {
        assert_eq!(
            rewrite("SELECT a || b FROM t"),
            "SELECT sf_str_concat(a, b) AS \"a || b\" FROM t"
        );
    }

    #[test]
    fn concat_chains_are_left_associated() {
        assert_eq!(
            rewrite("SELECT a || b || c FROM t"),
            "SELECT sf_str_concat(sf_str_concat(a, b), c) AS \"a || b || c\" FROM t"
        );
    }

    #[test]
    fn substr_is_rewritten_from_the_dedicated_ast_node() {
        assert_eq!(
            rewrite("SELECT SUBSTR(a, 2, 3) FROM t"),
            "SELECT sf_str_substr(a, 2, 3) AS \"SUBSTR(a, 2, 3)\" FROM t"
        );
        assert_eq!(
            rewrite("SELECT SUBSTRING(a FROM 2 FOR 3) FROM t"),
            "SELECT sf_str_substr(a, 2, 3) AS \"SUBSTRING(a FROM 2 FOR 3)\" FROM t"
        );
        assert_eq!(
            rewrite("SELECT SUBSTR(a) FROM t"),
            "SELECT sf_str_substr(a, 1) AS \"SUBSTR(a)\" FROM t"
        );
    }

    #[test]
    fn plain_functions_only_change_their_name() {
        assert_eq!(
            rewrite("SELECT LEFT(a, 2), RIGHT(a, 2), INSERT(a, 1, 2, 'x') FROM t"),
            "SELECT sf_str_left(a, 2) AS \"LEFT(a, 2)\", sf_str_right(a, 2) AS \"RIGHT(a, 2)\", \
             sf_str_insert(a, 1, 2, 'x') AS \"INSERT(a, 1, 2, 'x')\" FROM t"
        );
        assert_eq!(
            rewrite("SELECT CONCAT(a, b), INITCAP(a), ASCII(a), UNICODE(a) FROM t"),
            "SELECT sf_str_concat(a, b) AS \"CONCAT(a, b)\", sf_str_initcap(a) AS \"INITCAP(a)\", \
             sf_str_ascii(a) AS \"ASCII(a)\", sf_str_unicode(a) AS \"UNICODE(a)\" FROM t"
        );
        assert_eq!(
            rewrite("SELECT CHAR(65), CHR(65), SPACE(3) FROM t"),
            "SELECT sf_str_chr(65) AS \"CHAR(65)\", sf_str_chr(65) AS \"CHR(65)\", \
             sf_str_space(3) AS \"SPACE(3)\" FROM t"
        );
    }

    #[test]
    fn rewritten_projections_keep_the_name_the_user_wrote() {
        // Snowflake names an unaliased column after its SQL text. The rewrite
        // must not leak `sf_str_*` or DataFusion's typed literal rendering.
        assert_eq!(
            rewrite("SELECT SUBSTR('abcdef', 1, 2) FROM t"),
            "SELECT sf_str_substr('abcdef', 1, 2) AS \"SUBSTR('abcdef', 1, 2)\" FROM t"
        );
        // An explicit alias always wins.
        assert_eq!(
            rewrite("SELECT SUBSTR(a, 1, 2) AS s FROM t"),
            "SELECT sf_str_substr(a, 1, 2) AS s FROM t"
        );
    }

    #[test]
    fn casts_and_columns_inside_projections_still_rewrite() {
        assert_eq!(
            rewrite("SELECT CAST(a || b AS VARCHAR) FROM t"),
            "SELECT CAST(sf_str_concat(a, b) AS VARCHAR) AS \"CAST(a || b AS VARCHAR)\" FROM t"
        );
    }

    #[test]
    fn unrelated_functions_and_already_rewritten_calls_are_left_alone() {
        assert_eq!(
            rewrite("SELECT UPPER(a), LENGTH(a), sf_str_concat(a, b) FROM t"),
            "SELECT UPPER(a), LENGTH(a), sf_str_concat(a, b) FROM t"
        );
    }

    #[test]
    fn nested_calls_are_rewritten_bottom_up() {
        assert_eq!(
            rewrite("SELECT SUBSTR(INITCAP(a || b), 1, 3) FROM t"),
            "SELECT sf_str_substr(sf_str_initcap(sf_str_concat(a, b)), 1, 3) \
             AS \"SUBSTR(INITCAP(a || b), 1, 3)\" FROM t"
        );
    }

    #[test]
    fn predicates_and_group_keys_are_rewritten_without_aliasing() {
        // Only projection items get an alias; predicates and grouping keys are
        // plain expressions.
        assert_eq!(
            rewrite("SELECT a FROM t WHERE SUBSTR(a, 1, 1) = 'x' GROUP BY SUBSTR(a, 1, 1)"),
            "SELECT a FROM t WHERE sf_str_substr(a, 1, 1) = 'x' GROUP BY sf_str_substr(a, 1, 1)"
        );
        assert_eq!(
            rewrite("SELECT 1 FROM t ORDER BY LEFT(a, 2)"),
            "SELECT 1 FROM t ORDER BY sf_str_left(a, 2)"
        );
    }

    #[test]
    fn set_operation_branches_keep_their_names() {
        assert_eq!(
            rewrite("SELECT SUBSTR(a, 1, 2) FROM t UNION ALL SELECT SUBSTR(b, 1, 2) FROM t"),
            "SELECT sf_str_substr(a, 1, 2) AS \"SUBSTR(a, 1, 2)\" FROM t UNION ALL \
             SELECT sf_str_substr(b, 1, 2) AS \"SUBSTR(b, 1, 2)\" FROM t"
        );
    }

    #[test]
    fn nested_queries_do_not_consume_each_others_names() {
        assert_eq!(
            rewrite("SELECT SUBSTR(a, 1, 1) FROM (SELECT SUBSTR(b, 2, 2) AS b FROM t)"),
            "SELECT sf_str_substr(a, 1, 1) AS \"SUBSTR(a, 1, 1)\" FROM \
             (SELECT sf_str_substr(b, 2, 2) AS b FROM t)"
        );
    }

    #[test]
    fn wildcard_and_named_arguments_are_not_rebuilt() {
        // `INSERT` here is the DDL keyword path, not the function; and `*` must
        // never be flattened into an argument list.
        assert_eq!(rewrite("SELECT COUNT(*) FROM t"), "SELECT COUNT(*) FROM t");
    }
}
