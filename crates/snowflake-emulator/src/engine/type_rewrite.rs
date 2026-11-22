//! `SYSTEM$TYPEOF(expr)`.
//!
//! Snowflake's `SYSTEM$TYPEOF` returns the *declared* type of its argument as
//! text (`NUMBER(10,2)[SB1]`, `VARCHAR(5)[LOB]`, `FLOAT[DOUBLE]`). The type is a
//! property of the plan, not of the value, so the answer is resolved in two
//! steps:
//!
//! 1. [`rewrite_statement`] renames the call to `sf_system_typeof`, which gives
//!    the planner a function it can bind.
//! 2. After planning, the engine replaces each call with a string literal taken
//!    from the engine's own declared-type resolution ([`super::Engine::declared_expression`]),
//!    so a `VARCHAR(5)` column reports its length rather than the default.
//!
//! The registered UDF stays as a fallback for the placements the plan pass does
//! not reach: it answers from the runtime Arrow type, which is exact for
//! `NUMBER(p,s)`, `FLOAT`, `DATE` and the semi-structured types and approximate
//! for a text column's declared length.

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, StringArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::Result as DfResult;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::scalar::ScalarValue;
use datafusion::sql::sqlparser::ast::{
    Expr as SqlExpr, FunctionArg, FunctionArgExpr, FunctionArguments, Statement, VisitMut,
    VisitorMut,
};
use std::ops::ControlFlow;

use crate::model::types::snowflake_type_for_arrow;

use super::ast_helpers::function_expr;

/// The UDF name the AST rewrite installs.
pub(crate) const FUNCTION: &str = "sf_system_typeof";

/// Snowflake spells the function `SYSTEM$TYPEOF`.
const SNOWFLAKE_NAME: &str = "system$typeof";

/// What `SYSTEM$TYPEOF` reports for a value whose Arrow type is the only thing
/// known about it.
pub(crate) fn typeof_arrow_type(data_type: &DataType) -> String {
    // `functions/system_typeof`: a bare NULL literal is `NULL[LOB]`. An Arrow
    // `Null` type has no Snowflake counterpart, so it must not fall through to
    // the text default.
    if matches!(data_type, DataType::Null) {
        return "NULL[LOB]".to_string();
    }
    snowflake_type_for_arrow(data_type).system_typeof()
}

pub fn rewrite_statement(statement: &mut Statement) {
    let _ = statement.visit(&mut TypeofVisitor);
}

struct TypeofVisitor;

impl VisitorMut for TypeofVisitor {
    type Break = ();

    fn post_visit_expr(&mut self, expr: &mut SqlExpr) -> ControlFlow<Self::Break> {
        if let Some(rewritten) = rewrite_expr(expr) {
            *expr = rewritten;
        }
        ControlFlow::Continue(())
    }
}

fn rewrite_expr(expr: &SqlExpr) -> Option<SqlExpr> {
    let SqlExpr::Function(function) = expr else {
        return None;
    };
    let name = function.name.to_string();
    if !name.eq_ignore_ascii_case(SNOWFLAKE_NAME) && !name.eq_ignore_ascii_case(FUNCTION) {
        return None;
    }
    let FunctionArguments::List(arguments) = &function.args else {
        return None;
    };
    // A single positional argument is the documented form. Anything else is left
    // for the planner to reject with the usual arity message.
    let [FunctionArg::Unnamed(FunctionArgExpr::Expr(argument))] = arguments.args.as_slice() else {
        return None;
    };
    Some(function_expr(FUNCTION, vec![argument.clone()]))
}

/// The fallback implementation: report the runtime Arrow type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct SystemTypeofUdf;

impl SystemTypeofUdf {
    pub(crate) fn udf() -> ScalarUDF {
        ScalarUDF::new_from_impl(Self)
    }
}

impl ScalarUDFImpl for SystemTypeofUdf {
    fn name(&self) -> &str {
        FUNCTION
    }

    fn signature(&self) -> &Signature {
        static SIGNATURE: std::sync::LazyLock<Signature> =
            std::sync::LazyLock::new(|| Signature::any(1, Volatility::Immutable));
        &SIGNATURE
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let argument = args.args.first().ok_or_else(|| {
            DataFusionError::Plan("SYSTEM$TYPEOF expects exactly one argument".to_string())
        })?;
        let text = typeof_arrow_type(&argument.data_type());
        Ok(match argument {
            ColumnarValue::Array(array) => {
                let values = vec![Some(text); array.len()];
                ColumnarValue::Array(Arc::new(StringArray::from(values)) as ArrayRef)
            }
            ColumnarValue::Scalar(_) => ColumnarValue::Scalar(ScalarValue::Utf8(Some(text))),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
    use datafusion::sql::sqlparser::parser::Parser;

    fn rewritten(sql: &str) -> String {
        let mut statements = Parser::parse_sql(&SnowflakeDialect {}, sql).unwrap();
        rewrite_statement(&mut statements[0]);
        statements[0].to_string()
    }

    #[test]
    fn system_typeof_is_renamed_for_the_planner() {
        assert_eq!(
            rewritten("SELECT SYSTEM$TYPEOF(x) FROM t"),
            "SELECT sf_system_typeof(x) FROM t"
        );
        assert_eq!(
            rewritten("SELECT system$typeof(1)"),
            "SELECT sf_system_typeof(1)"
        );
    }

    #[test]
    fn other_functions_are_left_alone() {
        assert_eq!(
            rewritten("SELECT TYPEOF(x) FROM t"),
            "SELECT TYPEOF(x) FROM t"
        );
    }

    #[test]
    fn arrow_types_report_the_storage_annotation() {
        assert_eq!(typeof_arrow_type(&DataType::Float64), "FLOAT[DOUBLE]");
        // SB follows the digits the precision allows: the page's examples are
        // `NUMBER(1,0)[SB1]`, `NUMBER(5,0)[SB2]` and `NUMBER(11,0)[SB8]`, so a
        // 10-digit precision is `SB4`, not `SB1`.
        assert_eq!(
            typeof_arrow_type(&DataType::Decimal128(10, 2)),
            "NUMBER(10,2)[SB4]"
        );
        assert_eq!(
            typeof_arrow_type(&DataType::Timestamp(
                datafusion::arrow::datatypes::TimeUnit::Nanosecond,
                None
            )),
            "TIMESTAMP_NTZ(9)[SB16]"
        );
    }
}
