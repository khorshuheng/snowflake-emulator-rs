//! Small constructors and accessors for `sqlparser` nodes that more than one
//! rewrite needs.
//!
//! The rewrites turn one function call into another, and each of them needs to
//! build the same `Expr::Function` node — name, arguments wrapped as unnamed
//! `FunctionArg`s, no filter, no window. Three copies of that construction had
//! been written (one per UDF family), so a change to how arguments are wrapped
//! had to be made three times and was easy to miss in one.

use datafusion::sql::sqlparser::ast::{
    Expr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList, FunctionArguments, Ident,
    ObjectName, TableFactor,
};

use crate::model::ident;

/// `name(args)` as a plain, unfiltered function call.
pub(crate) fn function_expr(name: &str, args: Vec<Expr>) -> Expr {
    Expr::Function(Function {
        name: ObjectName::from(vec![Ident::new(name)]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: args
                .into_iter()
                .map(|expr| FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)))
                .collect(),
            clauses: Vec::new(),
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: Vec::new(),
    })
}

/// The positional argument expressions of a call, **including** calls that carry
/// `DISTINCT` or `ORDER BY` inside the argument list.
///
/// [`function_expr`] rebuilds a call and so cannot use this: dropping the
/// duplicate treatment would change the query. Checks that only *inspect* the
/// arguments (`SUM(DISTINCT TRUE)` is still `001044`) need to see them anyway.
pub(crate) fn call_arguments(function: &Function) -> Option<Vec<Expr>> {
    let FunctionArguments::List(list) = &function.args else {
        return None;
    };
    list.args
        .iter()
        .map(|arg| match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Some(expr.clone()),
            _ => None,
        })
        .collect()
}

/// Every identifier part of a name, resolved — the storage key of each part.
///
/// Objects are stored under the spelling they resolve under (`ident::key_ident`),
/// so a name that has to match something in the catalog resolves here: an
/// unquoted `MixedCase` part becomes `MIXEDCASE` and a `"MixedCase"` part stays.
pub(crate) fn object_name_parts(name: &ObjectName) -> Vec<String> {
    ident::idents(name)
        .into_iter()
        .map(ident::key_ident)
        .collect()
}

/// The name as written, dot-joined, which is what belongs in generated SQL and
/// in messages (`@stage/path` fragments keep their case).
pub(crate) fn object_name_text(name: &ObjectName) -> String {
    ident::idents(name)
        .into_iter()
        .map(|identifier| identifier.value.clone())
        .collect::<Vec<_>>()
        .join(".")
}

/// Last identifier part as written.
pub(crate) fn last_ident_value(name: &ObjectName) -> String {
    ident::idents(name)
        .last()
        .map(|identifier| identifier.value.clone())
        .unwrap_or_default()
}

/// Last identifier part, folded to its storage key.
pub(crate) fn last_ident_key(name: &ObjectName) -> String {
    last_ident_value(name).to_lowercase()
}

/// Last part of a function's name as written (`STRTOK_SPLIT_TO_TABLE` in
/// `db.STRTOK_SPLIT_TO_TABLE`).
pub(crate) fn function_name_last(function: &Function) -> String {
    last_ident_value(&function.name)
}

/// The name a row source is known by: its alias, or for a plain table its last
/// identifier part.
///
/// `None` means the factor carries no name at all — a subquery or a table
/// function without an alias — which is a property the callers test, not an
/// error. `FLATTEN` and `SELECT` had one copy each and only one of them handled
/// `TableFunction`, so a table function with an alias was reported as "needs an
/// alias" in the reshaping paths while `FLATTEN` accepted it.
pub(crate) fn factor_alias(factor: &TableFactor) -> Option<String> {
    match factor {
        TableFactor::Table { name, alias, .. } => Some(match alias {
            Some(alias) => alias.name.value.clone(),
            None => last_ident_key(name),
        }),
        TableFactor::Derived { alias, .. } | TableFactor::TableFunction { alias, .. } => {
            alias.as_ref().map(|alias| alias.name.value.clone())
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::function_expr;
    use datafusion::sql::sqlparser::ast::{Expr, Value};

    fn literal(text: &str) -> Expr {
        Expr::Value(Value::SingleQuotedString(text.to_string()).into())
    }

    /// The `TableFactor` of the first `FROM` item.
    fn factor_of(sql: &str) -> datafusion::sql::sqlparser::ast::TableFactor {
        use datafusion::sql::sqlparser::ast::{SetExpr, Statement};
        use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
        use datafusion::sql::sqlparser::parser::Parser;

        let statements = Parser::parse_sql(&SnowflakeDialect {}, sql).expect("parses");
        let Statement::Query(query) = statements.into_iter().next().expect("one statement") else {
            panic!("not a query");
        };
        let SetExpr::Select(select) = *query.body else {
            panic!("not a select");
        };
        let mut from = select.from;
        from.remove(0).relation
    }

    /// The `ObjectName` of the first `FROM` table.
    fn name_of(sql: &str) -> datafusion::sql::sqlparser::ast::ObjectName {
        use datafusion::sql::sqlparser::ast::TableFactor;

        let TableFactor::Table { name, .. } = factor_of(sql) else {
            panic!("not a table");
        };
        name
    }

    #[test]
    fn a_call_carries_its_name_and_unwrapped_arguments() {
        let call = function_expr("sf_test", vec![literal("a"), literal("b")]);
        assert_eq!(call.to_string(), "sf_test('a', 'b')");
    }

    #[test]
    fn a_call_without_arguments_still_renders_parentheses() {
        let call = function_expr("row_number", Vec::new());
        assert_eq!(call.to_string(), "row_number()");
    }

    #[test]
    fn a_name_is_read_as_written_or_as_its_storage_key() {
        let mixed = name_of("SELECT 1 FROM Mixed.Case");
        // The storage key is lower case for every part, so a lookup built from
        // a generated reference matches the object that was created.
        assert_eq!(super::object_name_parts(&mixed), vec!["mixed", "case"]);
        // The text keeps the case, because it is what goes back into SQL.
        assert_eq!(super::object_name_text(&mixed), "Mixed.Case");
        assert_eq!(super::last_ident_value(&mixed), "Case");
        assert_eq!(super::last_ident_key(&mixed), "case");

        // A quoted name is one part and keeps its dots; the key still folds.
        let quoted = name_of(r#"SELECT 1 FROM "Quoted.Name""#);
        assert_eq!(super::object_name_text(&quoted), "Quoted.Name");
        assert_eq!(super::last_ident_key(&quoted), "quoted.name");
    }

    #[test]
    fn a_function_is_named_by_its_last_part() {
        use datafusion::sql::sqlparser::ast::{Expr as SqlExpr, SelectItem, SetExpr, Statement};
        use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
        use datafusion::sql::sqlparser::parser::Parser;

        let statements =
            Parser::parse_sql(&SnowflakeDialect {}, "SELECT db.Strtok_Split_To_Table(x)")
                .expect("parses");
        let Statement::Query(query) = statements.into_iter().next().expect("one") else {
            panic!("not a query");
        };
        let SetExpr::Select(select) = *query.body else {
            panic!("not a select");
        };
        let SelectItem::UnnamedExpr(SqlExpr::Function(function)) = select
            .projection
            .into_iter()
            .next()
            .expect("one projection")
        else {
            panic!("not a function");
        };
        assert_eq!(
            super::function_name_last(&function),
            "Strtok_Split_To_Table"
        );
    }

    #[test]
    fn a_table_is_named_by_its_alias_or_its_last_part() {
        let unaliased = factor_of("SELECT 1 FROM db.schema.items");
        assert_eq!(super::factor_alias(&unaliased).as_deref(), Some("items"));

        let aliased = factor_of("SELECT 1 FROM db.items AS i");
        assert_eq!(super::factor_alias(&aliased).as_deref(), Some("i"));
    }

    #[test]
    fn a_table_function_with_an_alias_has_a_name() {
        // `TABLE(FLATTEN(...)) f`: the copy in the select rewrites said `None`
        // here, so an aliased table function was refused with "needs an alias".
        let factor = factor_of("SELECT 1 FROM TABLE(FLATTEN(INPUT => a)) f");
        assert_eq!(super::factor_alias(&factor).as_deref(), Some("f"));
    }

    #[test]
    fn a_subquery_without_an_alias_has_no_name() {
        let factor = factor_of("SELECT 1 FROM (SELECT 1)");
        assert_eq!(super::factor_alias(&factor), None);
    }
}
