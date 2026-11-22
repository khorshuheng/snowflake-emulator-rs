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
    ObjectName,
};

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

#[cfg(test)]
mod tests {
    use super::function_expr;
    use datafusion::sql::sqlparser::ast::{Expr, Value};

    fn literal(text: &str) -> Expr {
        Expr::Value(Value::SingleQuotedString(text.to_string()).into())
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
}
