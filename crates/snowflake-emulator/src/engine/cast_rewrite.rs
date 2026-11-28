//! Casts to Snowflake-only type names.
//!
//! sqlparser keeps types it does not know as `DataType::Custom`, and DataFusion's
//! planner then rejects them (`Unsupported SQL type NUMBER(5, 2)`). Snowflake's
//! own names are mapped here onto the Arrow types the planner understands, after
//! `json_rewrite`/`tz_rewrite` have already handled the `VARIANT` and
//! `TIMESTAMP_TZ` cases that need more than a type substitution.
//!
//! `NUMBER`/`NUMERIC`/`DECIMAL` become `DECIMAL(p, s)` — Snowflake's `NUMBER` is
//! `NUMBER(38, 0)` when bare, and a scale of 0 when only the precision is given.

use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{
    CastKind, CharacterLength, DataType, ExactNumberInfo, Expr, Statement, Value as SqlValue,
    VisitMut, VisitorMut,
};

use super::ast_helpers;

pub fn rewrite_statement(statement: &mut Statement) {
    let _ = statement.visit(&mut CastVisitor);
}

struct CastVisitor;

impl VisitorMut for CastVisitor {
    type Break = ();

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        if let Some(rewritten) = rewrite_expr(expr) {
            *expr = rewritten;
        }
        ControlFlow::Continue(())
    }
}

fn rewrite_expr(expr: &Expr) -> Option<Expr> {
    match expr {
        // `CAST(x AS NUMBER(p, s))` / `x::NUMBER` / `CAST(x AS STRING)` …
        // `CAST(x AS VARCHAR(n))` enforces the length, like a write into a
        // `VARCHAR(n)` column: live Snowflake reports
        // `100078 (22000) String 'abcdef' is too long and would be truncated`
        // rather than returning the full value. The guard keeps the declared
        // length, so `DESCRIBE`/CTAS still see `VARCHAR(n)`.
        Expr::Cast {
            expr: inner,
            data_type: DataType::Varchar(Some(CharacterLength::IntegerLength { length, .. })),
            ..
        } => Some(ast_helpers::function_expr(
            "sf_str_check_length",
            vec![
                Expr::Cast {
                    expr: inner.clone(),
                    data_type: DataType::Text,
                    format: None,
                    kind: CastKind::Cast,
                    array: false,
                },
                Expr::Value(SqlValue::Number(length.to_string(), false).into()),
            ],
        )),
        Expr::Cast {
            kind,
            expr: inner,
            data_type,
            format,
            array,
        } => {
            let target = planable_type(data_type)?;
            Some(Expr::Cast {
                kind: kind.clone(),
                expr: inner.clone(),
                data_type: target,
                format: format.clone(),
                array: *array,
            })
        }
        // `TO_NUMBER(x[, p[, s]])` and its aliases are casts in disguise.
        Expr::Function(function) => {
            let name = function.name.to_string().to_ascii_uppercase();
            if !matches!(name.as_str(), "TO_NUMBER" | "TO_DECIMAL" | "TO_NUMERIC") {
                return None;
            }
            let args = plain_args(function)?;
            let (inner, precision, scale) = match args.as_slice() {
                [inner] => (inner.clone(), 38, 0),
                [inner, precision] => (inner.clone(), literal_u64(precision)?, 0),
                [inner, precision, scale] => {
                    (inner.clone(), literal_u64(precision)?, literal_i64(scale)?)
                }
                _ => return None,
            };
            Some(Expr::Cast {
                kind: datafusion::sql::sqlparser::ast::CastKind::Cast,
                expr: Box::new(inner),
                data_type: DataType::Decimal(ExactNumberInfo::PrecisionAndScale(precision, scale)),
                format: None,
                array: false,
            })
        }
        _ => None,
    }
}

/// The DataFusion-planable replacement for a Snowflake-only type name.
/// The planable type a Snowflake-only cast target stands for, or `None` for a
/// type this pass does not know.
pub(super) fn planable_type(data_type: &DataType) -> Option<DataType> {
    let DataType::Custom(name, arguments) = data_type else {
        return None;
    };
    let type_name = name.0.last().and_then(|part| part.as_ident())?;
    let type_name = type_name.value.to_ascii_uppercase();
    Some(match type_name.as_str() {
        // `NUMBER`, `NUMERIC` and `DECIMAL` all mean the same decimal type.
        "NUMBER" | "NUMERIC" | "DECIMAL" | "DEC" => {
            let (precision, scale) = number_arguments(arguments)?;
            DataType::Decimal(ExactNumberInfo::PrecisionAndScale(precision, scale))
        }
        // Snowflake's integer family is `NUMBER(38, 0)`; Arrow integers keep the
        // wire type honest and are what comparisons and arithmetic expect.
        "INT" | "INTEGER" | "BIGINT" | "SMALLINT" | "TINYINT" | "BYTEINT" => DataType::BigInt(None),
        "FLOAT" | "FLOAT4" | "FLOAT8" | "DOUBLE" | "DOUBLE PRECISION" | "REAL" => {
            DataType::Double(ExactNumberInfo::None)
        }
        "STRING" | "TEXT" | "VARCHAR" | "VARCHAR2" | "NVARCHAR" | "NVARCHAR2" | "CHARACTER"
        | "CHAR" => string_type(arguments),
        "BOOLEAN" | "BOOL" => DataType::Boolean,
        "DATE" => DataType::Date,
        "TIME" => DataType::Time(None, datafusion::sql::sqlparser::ast::TimezoneInfo::None),
        "TIMESTAMP" | "DATETIME" => {
            DataType::Timestamp(None, datafusion::sql::sqlparser::ast::TimezoneInfo::None)
        }
        _ => return None,
    })
}

/// `VARCHAR(n)` keeps its length; `TEXT`/`STRING` do not carry one.
fn string_type(arguments: &[String]) -> DataType {
    match arguments.first().and_then(|argument| argument.parse().ok()) {
        // `VARCHAR` without a length is Snowflake's 16 MB default, which the
        // emulator reports as a plain string type.
        Some(length) => DataType::Varchar(Some(
            datafusion::sql::sqlparser::ast::CharacterLength::IntegerLength { length, unit: None },
        )),
        None => DataType::Text,
    }
}

/// `(precision, scale)` for `NUMBER`, with Snowflake's defaults.
fn number_arguments(arguments: &[String]) -> Option<(u64, i64)> {
    match arguments {
        [] => Some((38, 0)),
        [precision] => Some((precision.parse().ok()?, 0)),
        [precision, scale, ..] => Some((precision.parse().ok()?, scale.parse().ok()?)),
    }
}

fn literal_u64(expr: &Expr) -> Option<u64> {
    match expr {
        Expr::Value(value) => match &value.value {
            datafusion::sql::sqlparser::ast::Value::Number(text, _) => text.parse().ok(),
            _ => None,
        },
        _ => None,
    }
}

fn literal_i64(expr: &Expr) -> Option<i64> {
    match expr {
        Expr::Value(value) => match &value.value {
            datafusion::sql::sqlparser::ast::Value::Number(text, _) => text.parse().ok(),
            _ => None,
        },
        _ => None,
    }
}

/// Positional arguments of a plain function call.
fn plain_args(function: &datafusion::sql::sqlparser::ast::Function) -> Option<Vec<Expr>> {
    use datafusion::sql::sqlparser::ast::{FunctionArg, FunctionArgExpr, FunctionArguments};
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
        statements[0].to_string()
    }

    #[test]
    fn number_becomes_decimal_with_snowflake_defaults() {
        assert_eq!(
            rewrite("SELECT CAST(a AS NUMBER(5, 2)) FROM t"),
            "SELECT CAST(a AS DECIMAL(5,2)) FROM t"
        );
        // A `::` cast keeps its rendering; only the type name changes.
        assert_eq!(
            rewrite("SELECT a::NUMBER(38) FROM t"),
            "SELECT a::DECIMAL(38,0) FROM t"
        );
        assert_eq!(
            rewrite("SELECT CAST(a AS NUMBER) FROM t"),
            "SELECT CAST(a AS DECIMAL(38,0)) FROM t"
        );
    }

    #[test]
    fn names_the_parser_leaves_as_custom_are_mapped() {
        // Only these reach the planner as `DataType::Custom`; everything else
        // (`STRING`, `INT`, `DOUBLE`, `NUMERIC`, `DATETIME`, …) is already a
        // known type and is left alone.
        assert_eq!(
            rewrite("SELECT CAST(a AS BYTEINT) FROM t"),
            "SELECT CAST(a AS BIGINT) FROM t"
        );
        assert_eq!(
            rewrite("SELECT CAST(a AS VARCHAR2(10)) FROM t"),
            "SELECT CAST(a AS VARCHAR(10)) FROM t"
        );
        assert_eq!(
            rewrite("SELECT CAST(a AS NVARCHAR2(5)) FROM t"),
            "SELECT CAST(a AS VARCHAR(5)) FROM t"
        );
    }

    #[test]
    fn types_the_parser_already_knows_are_not_touched() {
        for sql in [
            "SELECT CAST(a AS INT) FROM t",
            "SELECT CAST(a AS NUMERIC(10,3)) FROM t",
            "SELECT CAST(a AS STRING) FROM t",
        ] {
            assert_eq!(rewrite(sql), sql);
        }
    }

    #[test]
    fn to_number_is_a_cast() {
        assert_eq!(
            rewrite("SELECT TO_NUMBER(a) FROM t"),
            "SELECT CAST(a AS DECIMAL(38,0)) FROM t"
        );
        assert_eq!(
            rewrite("SELECT TO_DECIMAL(a, 6, 2) FROM t"),
            "SELECT CAST(a AS DECIMAL(6,2)) FROM t"
        );
    }

    #[test]
    fn types_datafusion_knows_are_left_alone() {
        for sql in [
            "SELECT CAST(a AS VARCHAR) FROM t",
            "SELECT CAST(a AS DECIMAL(5,2)) FROM t",
            "SELECT CAST(a AS BIGINT) FROM t",
        ] {
            let rewritten = rewrite(sql);
            assert!(
                !rewritten.to_ascii_lowercase().contains("number"),
                "{rewritten}"
            );
        }
    }
}
