//! The context functions Snowflake accepts without parentheses.
//!
//! Six of them may be written either way: `CURRENT_DATE`, `CURRENT_TIME`,
//! `CURRENT_TIMESTAMP`, `CURRENT_USER`, `LOCALTIME` and `LOCALTIMESTAMP`. Every
//! other context function needs the parentheses — `SELECT CURRENT_ROLE` is
//! `invalid identifier 'CURRENT_ROLE'`, the same error any other unknown column
//! gets — so this pass does not invent a bare form for `CURRENT_ROLE`,
//! `GETDATE`, `CURRENT_DATABASE` or the rest.
//!
//! `sqlparser` already reads five of the six as a niladic call, because they are
//! ANSI reserved words: the planner answers `CURRENT_DATE`, `CURRENT_TIME` and
//! `CURRENT_TIMESTAMP`, and bare `LOCALTIMESTAMP` is a call with no argument list,
//! which [`super::dt_rewrite`] rewrites like the parenthesised one. `CURRENT_USER`
//! is the one that arrives as `Expr::Identifier` and would be planned as a column
//! of that name, so this pass gives the word the call it already stands for; the
//! text rewrite that answers `CURRENT_USER()` takes it from there. `LOCALTIME` is
//! Snowflake's alias for `CURRENT_TIME`, which has no rewrite of its own
//! (`DataFusion` answers it), so it is renamed here.
//!
//! An **unquoted**, **unqualified** identifier only. `"CURRENT_USER"` is a
//! column of that name and `t.CURRENT_USER` is a qualified one; Snowflake keeps
//! the quoting as the way to say "the column", and bare wins over a quoted
//! column of the same name — `SELECT CURRENT_DATE FROM (SELECT 1 AS
//! "CURRENT_DATE")` returns the date.
//!
//! Runs beside [`super::dt_rewrite`] wherever a statement's expressions are
//! normalised for planning. It is idempotent, and deliberately not applied where
//! a *definition* is normalised rather than a statement: a `CREATE FUNCTION`
//! body or a `CHECK` expression keeps its text and is rewritten again when the
//! stored statement runs.

use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{
    Expr, Function, Ident, ObjectName, ObjectNamePart, Query, Statement, VisitMut, VisitorMut,
};

use super::ast_helpers;
use super::query_names::ProjectionNamer;

/// Each bare name that reaches the planner as an identifier, and the call it
/// stands for.
const BARE_NAMES: [(&str, &str); 2] = [
    ("CURRENT_USER", "CURRENT_USER"),
    ("LOCALTIME", "CURRENT_TIME"),
];

/// Give the bare context functions their parentheses.
pub(crate) fn rewrite_statement(statement: &mut Statement) {
    let _ = statement.visit(&mut BareContextVisitor::default());
}

#[derive(Default)]
struct BareContextVisitor {
    /// A rewritten projection keeps the name the user wrote: `SELECT CURRENT_USER`
    /// reports `CURRENT_USER`, not the call it was turned into.
    names: ProjectionNamer,
}

impl VisitorMut for BareContextVisitor {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        self.names.enter(&query.body);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        self.names.leave(query.body.as_mut());
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        match expr {
            Expr::Identifier(ident) if ident.quote_style.is_none() => {
                if let Some((_, call)) = BARE_NAMES
                    .iter()
                    .find(|(bare, _)| ident.value.eq_ignore_ascii_case(bare))
                {
                    *expr = ast_helpers::function_expr(call, Vec::new());
                }
            }
            Expr::Function(function) => rename_alias(function),
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

/// `LOCALTIME(…)` is `CURRENT_TIME(…)`.
fn rename_alias(function: &mut Function) {
    // A quoted name is a name like any other: `"LOCALTIME"()` asks for a function
    // of that spelling, not for the alias.
    let Some(ObjectNamePart::Identifier(ident)) = function.name.0.last() else {
        return;
    };
    if ident.quote_style.is_some() || !ident.value.eq_ignore_ascii_case("LOCALTIME") {
        return;
    }
    function.name = ObjectName::from(vec![Ident::new("CURRENT_TIME")]);
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
    use datafusion::sql::sqlparser::parser::Parser;

    /// The rewritten statement, for a test that only cares about the expression.
    fn rewritten(sql: &str) -> String {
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
    fn bare_names_become_calls() {
        assert_eq!(
            rewritten("SELECT CURRENT_USER, LOCALTIME"),
            "SELECT CURRENT_USER() AS \"CURRENT_USER\", CURRENT_TIME AS \"LOCALTIME\""
        );
        // Case does not matter, and the call keeps the canonical spelling.
        assert_eq!(
            rewritten("SELECT current_user"),
            "SELECT CURRENT_USER() AS \"current_user\""
        );
    }

    #[test]
    fn localtime_is_the_current_time_alias() {
        // Bare `LOCALTIME` arrives as a call with no argument list, so the rename
        // keeps that shape; the parentheses the user wrote are kept as they are.
        assert_eq!(
            rewritten("SELECT LOCALTIME"),
            "SELECT CURRENT_TIME AS \"LOCALTIME\""
        );
        assert_eq!(
            rewritten("SELECT localtime()"),
            "SELECT CURRENT_TIME() AS \"localtime()\""
        );
        assert_eq!(
            rewritten("SELECT LOCALTIME(3)"),
            "SELECT CURRENT_TIME(3) AS \"LOCALTIME(3)\""
        );
    }

    #[test]
    fn localtimestamp_is_left_to_the_date_time_rewrite() {
        // `sqlparser` reads it as a call without an argument list; the rewrite
        // that answers `LOCALTIMESTAMP()` is the one that has to see it.
        assert_eq!(rewritten("SELECT LOCALTIMESTAMP"), "SELECT LOCALTIMESTAMP");
    }

    #[test]
    fn quoted_and_qualified_names_stay_columns() {
        assert_eq!(
            rewritten("SELECT \"CURRENT_USER\""),
            "SELECT \"CURRENT_USER\""
        );
        assert_eq!(rewritten("SELECT t.CURRENT_USER"), "SELECT t.CURRENT_USER");
        // A quoted *function* name is a name, not the `LOCALTIME` alias.
        assert_eq!(
            rewritten("SELECT \"LOCALTIME\"()"),
            "SELECT \"LOCALTIME\"()"
        );
    }

    #[test]
    fn other_context_functions_keep_needing_parentheses() {
        // `CURRENT_ROLE` is a column reference in Snowflake too.
        assert_eq!(rewritten("SELECT CURRENT_ROLE"), "SELECT CURRENT_ROLE");
        assert_eq!(rewritten("SELECT CURRENT_ROLE()"), "SELECT CURRENT_ROLE()");
    }
}
