//! Numeric syntax the SQL planner cannot handle, fixed up in the AST.
//!
//! Two rewrites, both context-free so they can run once on the parsed statement
//! rather than at each execution entry point:
//!
//! * `::NUMBER(p,s)` / `CAST(x AS NUMBER(p,s))` — the Snowflake dialect yields
//!   `DataType::Custom("NUMBER", [p, s])`, which `datafusion-sql` refuses to
//!   plan ("Unsupported SQL type NUMBER(3, 2)"). Translate it to
//!   `DataType::Numeric`, the form DataFusion understands.
//! * exponent literals — `1e3` reaches the planner as a decimal with precision 1
//!   and scale −3, which is not representable and evaluates to the wrong value.
//!   Snowflake normalises the literal to positional `NUMBER`
//!   (`SYSTEM$TYPEOF(1e10)` is `NUMBER(11,0)`), so write it out positionally
//!   before planning.
//!
//! Anything else numeric (operator result types, `CEIL`/`FLOOR` scale, ROUND's
//! third argument) needs the catalog or reaches the function registry, so it
//! belongs to `num_udf`/`num_semantics` instead. See `docs/number-functions.md`.

use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{
    DataType, ExactNumberInfo, Expr, Statement, Value, VisitMut, VisitorMut,
};

use crate::engine::num_semantics::{self, PositionalNumber};
use crate::error::EmulatorError;

/// Apply every context-free numeric rewrite to `statement`.
///
/// Fails when a numeric literal cannot be represented as `NUMBER(38,37)`, which
/// is the one case Snowflake rejects with `100046 (22003)`.
pub(crate) fn rewrite_statement(statement: &mut Statement) -> Result<(), EmulatorError> {
    match statement.visit(&mut NumVisitor) {
        ControlFlow::Continue(()) => Ok(()),
        ControlFlow::Break(literal) => Err(EmulatorError::NumberOutOfRange(literal)),
    }
}

struct NumVisitor;

impl VisitorMut for NumVisitor {
    type Break = String;

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        match expr {
            Expr::Cast { data_type, .. } => normalize_numeric_type(data_type),
            Expr::Value(value) => {
                let Value::Number(text, _) = &mut value.value else {
                    return ControlFlow::Continue(());
                };
                match num_semantics::positional_number(text) {
                    PositionalNumber::Value(positional) => *text = positional,
                    PositionalNumber::TooLarge => return ControlFlow::Break(text.clone()),
                    PositionalNumber::NotExponent => {
                        if num_semantics::literal_precision_scale(text).is_none() {
                            return ControlFlow::Break(text.clone());
                        }
                    }
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

/// `NUMBER` / `DECIMAL` / `NUMERIC` / `DEC` are parsed as custom types; the SQL
/// planner only maps `Decimal`/`Numeric`/`Dec`, so translate in place.
///
/// The result is a `DataType::Numeric`, which `json_rewrite` also understands
/// (`json_rewrite::numeric_type_parts`), so the two rewrites are order
/// independent.
fn normalize_numeric_type(data_type: &mut DataType) {
    match data_type {
        DataType::Custom(name, arguments) => {
            let canonical = name.to_string().to_uppercase();
            if !matches!(
                canonical.as_str(),
                "NUMBER" | "DECIMAL" | "NUMERIC" | "DEC"
            ) {
                return;
            }
            if arguments.len() > 2 {
                return;
            }
            let numbers = arguments
                .iter()
                .map(|argument| argument.parse::<u64>())
                .collect::<Result<Vec<_>, _>>();
            let Ok(numbers) = numbers else {
                return;
            };
            let info = match numbers.as_slice() {
                [] => ExactNumberInfo::None,
                [precision] => ExactNumberInfo::Precision(*precision),
                [precision, scale] => ExactNumberInfo::PrecisionAndScale(*precision, *scale as i64),
                _ => return,
            };
            *data_type = DataType::Numeric(default_scale_zero(info));
        }
        // `DECIMAL`/`NUMERIC`/`DEC` already parse into these variants, so they
        // bypassed the `Custom` path above and kept DataFusion's default
        // `(38, 10)` for a bare `DECIMAL`. Snowflake treats all four spellings
        // as NUMBER, whose default scale is 0.
        DataType::Decimal(info) | DataType::Numeric(info) | DataType::Dec(info) => {
            *info = default_scale_zero(*info);
            *data_type = DataType::Numeric(*info);
        }
        _ => {}
    }
}

/// Snowflake's `NUMBER` defaults: no precision argument means 38, no scale
/// argument means 0. DataFusion's own default scale is 10.
fn default_scale_zero(info: ExactNumberInfo) -> ExactNumberInfo {
    let max_precision = crate::model::types::MAX_PRECISION as u64;
    match info {
        ExactNumberInfo::None => ExactNumberInfo::PrecisionAndScale(max_precision, 0),
        ExactNumberInfo::Precision(precision) => {
            ExactNumberInfo::PrecisionAndScale(precision, 0)
        }
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
    use datafusion::sql::sqlparser::parser::Parser;

    fn try_rewrite(sql: &str) -> Result<String, EmulatorError> {
        let mut statement = Parser::parse_sql(&SnowflakeDialect {}, sql)
            .expect("parse")
            .remove(0);
        rewrite_statement(&mut statement)?;
        Ok(statement.to_string())
    }

    fn rewrite(sql: &str) -> String {
        try_rewrite(sql).expect("rewrite")
    }

    fn projection_data_type(sql: &str) -> DataType {
        let mut statement = Parser::parse_sql(&SnowflakeDialect {}, sql)
            .expect("parse")
            .remove(0);
        rewrite_statement(&mut statement).expect("rewrite");
        let Statement::Query(query) = statement else {
            panic!("expected a query");
        };
        let datafusion::sql::sqlparser::ast::SetExpr::Select(select) = *query.body else {
            panic!("expected a select");
        };
        let item = select.projection.first().expect("projection");
        let datafusion::sql::sqlparser::ast::SelectItem::UnnamedExpr(Expr::Cast {
            data_type, ..
        }) = item
        else {
            panic!("expected an unaliased cast, got {item:?}");
        };
        data_type.clone()
    }

    #[test]
    fn number_cast_becomes_numeric() {
        assert_eq!(
            projection_data_type("SELECT 1::NUMBER(3,2)"),
            DataType::Numeric(ExactNumberInfo::PrecisionAndScale(3, 2))
        );
        assert_eq!(
            projection_data_type("SELECT CAST(1 AS NUMBER(3,2))"),
            DataType::Numeric(ExactNumberInfo::PrecisionAndScale(3, 2))
        );
    }

    #[test]
    fn bare_number_cast_becomes_numeric_without_arguments() {
        // Bare `NUMBER` is NUMBER(38,0); DataFusion's default would be (38,10).
        assert_eq!(
            projection_data_type("SELECT 1::NUMBER"),
            DataType::Numeric(ExactNumberInfo::PrecisionAndScale(38, 0))
        );
        // `DECIMAL` bypasses the `Custom` path but must still get Snowflake's
        // scale-0 default rather than DataFusion's `(38, 10)`.
        assert_eq!(
            projection_data_type("SELECT 1::DECIMAL"),
            DataType::Numeric(ExactNumberInfo::PrecisionAndScale(38, 0))
        );
        assert_eq!(
            projection_data_type("SELECT 1::DECIMAL(10)"),
            DataType::Numeric(ExactNumberInfo::PrecisionAndScale(10, 0))
        );
        assert_eq!(
            projection_data_type("SELECT 1::NUMERIC(5,2)"),
            DataType::Numeric(ExactNumberInfo::PrecisionAndScale(5, 2))
        );
    }

    #[test]
    fn non_numeric_custom_types_are_left_alone() {
        assert_eq!(rewrite("SELECT 1::GEOGRAPHY"), "SELECT 1::GEOGRAPHY");
    }

    #[test]
    fn exponent_literals_are_written_positionally() {
        assert_eq!(rewrite("SELECT 1e3"), "SELECT 1000");
        assert_eq!(rewrite("SELECT 1E2"), "SELECT 100");
        assert_eq!(rewrite("SELECT 1.5e3"), "SELECT 1500");
        assert_eq!(rewrite("SELECT 1.35e-10"), "SELECT 0.000000000135");
        assert_eq!(rewrite("SELECT -1.5e0"), "SELECT -1.5");
    }

    #[test]
    fn literals_beyond_number_38_report_a_range_error() {
        // 1e40 needs 41 digits and 1e308 needs 309, which no NUMBER can hold.
        for sql in ["SELECT 1e40", "SELECT 1e308", "SELECT 1e-39"] {
            let error = try_rewrite(sql).expect_err("out of range");
            assert_eq!(error.code(), "100046");
            assert_eq!(error.sql_state(), "22003");
        }
        // A plain 39-digit integer is out of range too.
        assert!(try_rewrite("SELECT 1234567890123456789012345678901234567890").is_err());
    }

    #[test]
    fn ordinary_literals_are_untouched() {
        assert_eq!(rewrite("SELECT 1, 1.5, 0.001"), "SELECT 1, 1.5, 0.001");
    }

    #[test]
    fn casts_inside_expressions_and_predicates_are_rewritten() {
        assert_eq!(
            rewrite("SELECT 1 + 2::NUMBER(5,2) FROM t WHERE t.a > 0::NUMBER(38,0)"),
            "SELECT 1 + 2::NUMERIC(5,2) FROM t WHERE t.a > 0::NUMERIC(38,0)"
        );
    }
}
