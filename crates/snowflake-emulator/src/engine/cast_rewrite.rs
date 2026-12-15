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
    BinaryLength, CastKind, CharacterLength, DataType, ExactNumberInfo, Expr, FunctionArg,
    FunctionArgExpr, FunctionArguments, LimitClause, Query, Statement, UnaryOperator,
    Value as SqlValue, VisitMut, VisitorMut,
};

use super::ast_helpers;
use crate::error::EmulatorError;
use crate::model::types::{MAX_PRECISION, parse_temporal_precision, validate_text_length};

pub fn validate_statement(statement: &mut Statement) -> Result<(), EmulatorError> {
    let mut validator = CastTargetValidator { error: None };
    let _ = statement.visit(&mut validator);
    match validator.error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

pub fn rewrite_statement(statement: &mut Statement) -> Result<(), EmulatorError> {
    validate_statement(statement)?;
    let _ = statement.visit(&mut IntegerCastLiteralFolder);
    let _ = statement.visit(&mut CastVisitor);
    Ok(())
}

/// Positions the planner requires a native integer for: `LIMIT`/`OFFSET` and
/// the integer arguments of window functions. An integer-alias cast on a
/// numeric constant is folded back to that integer literal here, while a cast
/// in a value expression keeps its `NUMBER(38,0)` type.
struct IntegerCastLiteralFolder;

impl VisitorMut for IntegerCastLiteralFolder {
    type Break = ();

    fn post_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        if let Some(clause) = &mut query.limit_clause {
            match clause {
                LimitClause::LimitOffset { limit, offset, .. } => {
                    if let Some(limit) = limit {
                        fold_integer_alias_cast_literal(limit);
                    }
                    if let Some(offset) = offset {
                        fold_integer_alias_cast_literal(&mut offset.value);
                    }
                }
                LimitClause::OffsetCommaLimit { offset, limit } => {
                    fold_integer_alias_cast_literal(offset);
                    fold_integer_alias_cast_literal(limit);
                }
            }
        }
        if let Some(fetch) = &mut query.fetch
            && let Some(quantity) = &mut fetch.quantity
        {
            fold_integer_alias_cast_literal(quantity);
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        if let Expr::Function(function) = expr {
            let name = function.name.to_string().to_ascii_uppercase();
            let index = match name.as_str() {
                "LAG" | "LEAD" | "NTH_VALUE" => 1,
                "NTILE" => 0,
                _ => return ControlFlow::Continue(()),
            };
            if let FunctionArguments::List(list) = &mut function.args
                && let Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(argument))) =
                    list.args.get_mut(index)
            {
                fold_integer_alias_cast_literal(argument);
            }
        }
        ControlFlow::Continue(())
    }
}

fn fold_integer_alias_cast_literal(expr: &mut Expr) {
    let Expr::Cast {
        data_type,
        expr: inner,
        ..
    } = expr
    else {
        return;
    };
    if !is_integer_cast(data_type) {
        return;
    }
    let Some((negative, text)) = literal_number(inner) else {
        return;
    };
    let signed = if negative {
        format!("-{text}")
    } else {
        text.to_string()
    };
    let Some(value) = super::json_udf::parse_decimal(&signed, 0, MAX_PRECISION) else {
        return;
    };
    let Ok(value) = i64::try_from(value) else {
        return;
    };
    *expr = integer_literal(value);
}

fn literal_number(expr: &Expr) -> Option<(bool, &str)> {
    match expr {
        Expr::Value(value) => match &value.value {
            SqlValue::Number(text, _) => Some((false, text.as_str())),
            _ => None,
        },
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => {
            let (negative, text) = literal_number(expr)?;
            Some((!negative, text))
        }
        Expr::UnaryOp {
            op: UnaryOperator::Plus,
            expr,
        } => literal_number(expr),
        Expr::Nested(expr) => literal_number(expr),
        _ => None,
    }
}

fn integer_literal(value: i64) -> Expr {
    let number = Expr::Value(SqlValue::Number(value.unsigned_abs().to_string(), false).into());
    if value < 0 {
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr: Box::new(number),
        }
    } else {
        number
    }
}

/// Validate the parameter bounds of cast targets before any layer rewrites the
/// cast into a function call. `VARCHAR(0)` and lengths past the 128 MB maximum
/// are compile-time errors even when the source is an untyped NULL.
struct CastTargetValidator {
    error: Option<EmulatorError>,
}

impl VisitorMut for CastTargetValidator {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        if self.error.is_some() {
            return ControlFlow::Break(());
        }
        if let Expr::Cast { data_type, .. } = expr {
            if let Some(Some(length)) = text_cast_length(data_type)
                && let Err(error) = validate_text_length(Some(length))
            {
                self.error = Some(error);
                return ControlFlow::Break(());
            }
            if let Some((precision, label)) = temporal_cast_spec(data_type)
                && let Err(error) = parse_temporal_precision(precision, label)
            {
                self.error = Some(error);
                return ControlFlow::Break(());
            }
        }
        ControlFlow::Continue(())
    }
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
        // A cast to text renders a FLOAT with Snowflake's double format (`1e16`
        // is `1e+16`, `1e10` is `10000000000`), which Arrow's own cast does not;
        // `sf_str_cast_text` keeps Arrow's conversion for every other type.
        // `CAST(x AS VARCHAR(n))` additionally enforces the length, like a write
        // into a `VARCHAR(n)` column: live reports `100078 (22000) String
        // 'abcdef' is too long and would be truncated` rather than returning the
        // full value, and the guard keeps the declared length so `DESCRIBE`/CTAS
        // still see `VARCHAR(n)`.
        Expr::Cast {
            kind,
            expr: inner,
            data_type,
            ..
        } if text_cast_length(data_type).is_some() => {
            let text = ast_helpers::function_expr("sf_str_cast_text", vec![(**inner).clone()]);
            match text_cast_length(data_type) {
                Some(Some(length)) => {
                    let guard = if matches!(
                        kind,
                        datafusion::sql::sqlparser::ast::CastKind::TryCast
                            | datafusion::sql::sqlparser::ast::CastKind::SafeCast
                    ) {
                        "sf_str_try_check_length"
                    } else {
                        "sf_str_check_length"
                    };
                    Some(ast_helpers::function_expr(
                        guard,
                        vec![
                            text,
                            Expr::Value(SqlValue::Number(length.to_string(), false).into()),
                        ],
                    ))
                }
                _ => Some(text),
            }
        }
        // Geospatial types have no Arrow cast target and the docs do not allow
        // a VARCHAR/VARIANT source through CAST; an untyped NULL still needs a
        // typed NULL of that type, which the internal null constructors carry.
        Expr::Cast {
            expr: inner,
            data_type,
            ..
        } if is_null_literal(inner) && geo_null_function(data_type).is_some() => Some(
            ast_helpers::function_expr(geo_null_function(data_type)?, vec![(**inner).clone()]),
        ),
        // `CAST(x AS BINARY[ (n) ])` / `x::BINARY` is the documented binary
        // input conversion (default format HEX), which lives behind
        // `TO_BINARY`; DataFusion cannot plan the SQL type `BINARY` at all.
        // A length target is guarded like a `BINARY(n)` column write, and the
        // guard keeps the declared length so metadata still says `BINARY(n)`.
        // `TRY_CAST` to BINARY is tracked separately and left untouched here.
        Expr::Cast {
            kind: CastKind::Cast | CastKind::DoubleColon,
            expr: inner,
            data_type,
            ..
        } if binary_cast_length(data_type).is_some() => {
            let conversion =
                ast_helpers::function_expr("sf_str_to_binary", vec![(**inner).clone()]);
            match binary_cast_length(data_type) {
                Some(Some(length)) => Some(ast_helpers::function_expr(
                    "sf_str_check_binary_length",
                    vec![
                        conversion,
                        Expr::Value(SqlValue::Number(length.to_string(), false).into()),
                    ],
                )),
                _ => Some(conversion),
            }
        }
        // Snowflake's integer family is `NUMBER(38,0)`, so a cast to any of its
        // aliases is a 38-digit fixed-point conversion: Arrow's native integer
        // casts truncate a fraction and stop at 8/16/32/64-bit bounds.
        Expr::Cast {
            kind,
            expr: inner,
            data_type,
            format,
            array,
        } if is_integer_cast(data_type) => Some(Expr::Cast {
            kind: kind.clone(),
            expr: inner.clone(),
            data_type: DataType::Decimal(ExactNumberInfo::PrecisionAndScale(
                u64::from(MAX_PRECISION),
                0,
            )),
            format: format.clone(),
            array: *array,
        }),
        // Snowflake's FLOAT is IEEE 754 double precision, whatever the spelling
        // (`FLOAT`, `FLOAT4`, `FLOAT8`, `REAL`, `DOUBLE PRECISION`); DataFusion
        // plans a bare `FLOAT` keyword as `Float32`, which loses digits
        // (`123456789.5::FLOAT`).
        Expr::Cast {
            kind,
            expr: inner,
            data_type,
            format,
            array,
        } if is_float_cast(data_type) => Some(Expr::Cast {
            kind: kind.clone(),
            expr: inner.clone(),
            data_type: DataType::Double(ExactNumberInfo::None),
            format: format.clone(),
            array: *array,
        }),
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

fn is_null_literal(expr: &Expr) -> bool {
    match expr {
        Expr::Value(value) => matches!(value.value, SqlValue::Null),
        Expr::Nested(inner) => is_null_literal(inner),
        _ => false,
    }
}

fn geo_null_function(data_type: &DataType) -> Option<&'static str> {
    let DataType::Custom(name, arguments) = data_type else {
        return None;
    };
    if !arguments.is_empty() {
        return None;
    }
    match name.to_string().to_ascii_uppercase().as_str() {
        "GEOGRAPHY" => Some("sf_geography_null"),
        "GEOMETRY" => Some("sf_geometry_null"),
        _ => None,
    }
}

/// The precision and label of a temporal cast target, for the same bounds check
/// `SnowflakeType::from_sql` applies to a column declaration.
fn temporal_cast_spec(data_type: &DataType) -> Option<(Option<u64>, &'static str)> {
    match data_type {
        DataType::TimestampNtz(precision) => Some((*precision, "TIMESTAMP_NTZ")),
        DataType::Datetime(precision) => Some((*precision, "DATETIME")),
        DataType::Timestamp(precision, _) => Some((*precision, "TIMESTAMP")),
        DataType::Time(precision, datafusion::sql::sqlparser::ast::TimezoneInfo::None) => {
            Some((*precision, "TIME"))
        }
        DataType::Custom(name, arguments) => {
            let label = match name.to_string().to_ascii_uppercase().as_str() {
                "TIMESTAMP_LTZ" => "TIMESTAMP_LTZ",
                "TIMESTAMP_NTZ" => "TIMESTAMP_NTZ",
                "TIMESTAMP_TZ" => "TIMESTAMP_TZ",
                _ => return None,
            };
            let precision = arguments.first().and_then(|value| value.parse().ok());
            Some((precision, label))
        }
        _ => None,
    }
}

/// The declared length of a `BINARY`/`VARBINARY` cast target, or `None` when the
/// type is not a binary target.
fn binary_cast_length(data_type: &DataType) -> Option<Option<u64>> {
    match data_type {
        DataType::Binary(length) => Some(*length),
        DataType::Varbinary(None) => Some(None),
        DataType::Varbinary(Some(BinaryLength::Max)) => Some(None),
        DataType::Varbinary(Some(BinaryLength::IntegerLength { length })) => Some(Some(*length)),
        DataType::Custom(name, arguments) if is_binary_name(name) => {
            Some(arguments.first().and_then(|argument| argument.parse().ok()))
        }
        _ => None,
    }
}

/// A cast target in Snowflake's integer family (`NUMBER(38,0)`).
fn is_integer_cast(data_type: &DataType) -> bool {
    match data_type {
        DataType::TinyInt(_)
        | DataType::SmallInt(_)
        | DataType::MediumInt(_)
        | DataType::Int(_)
        | DataType::Integer(_)
        | DataType::BigInt(_) => true,
        DataType::Custom(name, _) => {
            name.0
                .last()
                .and_then(|part| part.as_ident())
                .is_some_and(|ident| {
                    matches!(
                        ident.value.to_ascii_uppercase().as_str(),
                        "INT" | "INTEGER" | "BIGINT" | "SMALLINT" | "TINYINT" | "BYTEINT"
                    )
                })
        }
        _ => false,
    }
}

/// A cast target Snowflake types as FLOAT (64-bit).
fn is_float_cast(data_type: &DataType) -> bool {
    match data_type {
        DataType::Float(_)
        | DataType::Real
        | DataType::Double(_)
        | DataType::DoublePrecision
        | DataType::Float4
        | DataType::Float8 => true,
        DataType::Custom(name, _) => {
            name.0
                .last()
                .and_then(|part| part.as_ident())
                .is_some_and(|ident| {
                    matches!(
                        ident.value.to_ascii_uppercase().as_str(),
                        "FLOAT" | "FLOAT4" | "FLOAT8" | "DOUBLE" | "REAL"
                    )
                })
        }
        _ => false,
    }
}

/// A cast target that produces text, with its declared length when it has one.
///
/// `DataType::Varchar(None)` and friends never reach `planable_type` (they are
/// not `Custom` names), so they are recognised here.
fn text_cast_length(data_type: &DataType) -> Option<Option<u64>> {
    match data_type {
        DataType::Varchar(Some(CharacterLength::IntegerLength { length, .. }))
        | DataType::Char(Some(CharacterLength::IntegerLength { length, .. }))
        | DataType::Character(Some(CharacterLength::IntegerLength { length, .. }))
        | DataType::CharVarying(Some(CharacterLength::IntegerLength { length, .. }))
        | DataType::CharacterVarying(Some(CharacterLength::IntegerLength { length, .. }))
        | DataType::Nvarchar(Some(CharacterLength::IntegerLength { length, .. })) => {
            Some(Some(*length))
        }
        DataType::String(Some(length)) => Some(Some(*length)),
        // `CHAR` is synonymous with `VARCHAR` except that a missing length is
        // `CHAR(1)` (`sql-reference/data-types-text`); `NCHAR` is its twin.
        DataType::Char(None) | DataType::Character(None) => Some(Some(1)),
        DataType::Varchar(None)
        | DataType::CharVarying(None)
        | DataType::CharacterVarying(None)
        | DataType::Nvarchar(None)
        | DataType::String(None)
        | DataType::Text
        | DataType::Clob(None) => Some(None),
        DataType::Custom(name, arguments) => custom_text_length(name, arguments),
        _ => None,
    }
}

/// The length of a text synonym the parser leaves as `DataType::Custom`
/// (`VARCHAR2`, `NVARCHAR2`, `TEXT(n)`, `NCHAR`), with `CHAR`/`NCHAR`'s
/// one-character default and no default for the `VARCHAR` family.
fn custom_text_length(
    name: &datafusion::sql::sqlparser::ast::ObjectName,
    arguments: &[String],
) -> Option<Option<u64>> {
    let type_name = name.0.last().and_then(|part| part.as_ident())?;
    let length = arguments.first().and_then(|argument| argument.parse().ok());
    match type_name.value.to_ascii_uppercase().as_str() {
        "CHAR" | "CHARACTER" | "NCHAR" => Some(Some(length.unwrap_or(1))),
        "VARCHAR" | "VARCHAR2" | "NVARCHAR" | "NVARCHAR2" | "STRING" | "TEXT" => Some(length),
        _ => None,
    }
}

/// The DataFusion-planable replacement for a Snowflake-only type name.
fn planable_type(data_type: &DataType) -> Option<DataType> {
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
        "FLOAT" | "FLOAT4" | "FLOAT8" | "DOUBLE" | "DOUBLE PRECISION" | "REAL" => {
            DataType::Double(ExactNumberInfo::None)
        }
        "STRING" | "TEXT" | "VARCHAR" | "VARCHAR2" | "NVARCHAR" | "NVARCHAR2" | "NCHAR VARYING" => {
            string_type(arguments)
        }
        "CHAR" | "CHARACTER" | "NCHAR" => char_type(arguments),
        "BOOLEAN" | "BOOL" => DataType::Boolean,
        "DATE" => DataType::Date,
        "TIME" => DataType::Time(None, datafusion::sql::sqlparser::ast::TimezoneInfo::None),
        "TIMESTAMP" | "DATETIME" => {
            DataType::Timestamp(None, datafusion::sql::sqlparser::ast::TimezoneInfo::None)
        }
        _ => return None,
    })
}

/// `VARCHAR(n)` keeps its length; a bare synonym maps to text without one.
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

/// `CHAR`/`CHARACTER` without a length is `CHAR(1)` (`sql-reference/data-types-text`).
fn char_type(arguments: &[String]) -> DataType {
    let length = arguments
        .first()
        .and_then(|argument| argument.parse().ok())
        .unwrap_or(1);
    DataType::Varchar(Some(
        datafusion::sql::sqlparser::ast::CharacterLength::IntegerLength { length, unit: None },
    ))
}

fn is_binary_name(name: &datafusion::sql::sqlparser::ast::ObjectName) -> bool {
    name.0
        .last()
        .and_then(|part| part.as_ident())
        .is_some_and(|ident| {
            matches!(
                ident.value.to_ascii_uppercase().as_str(),
                "BINARY" | "VARBINARY"
            )
        })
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
            rewrite_statement(statement).expect("rewrites");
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
        // (`STRING`, `DOUBLE`, `NUMERIC`, `DATETIME`, …) is already a known type
        // and is left to its own mapping.
        assert_eq!(
            rewrite("SELECT CAST(a AS BYTEINT) FROM t"),
            "SELECT CAST(a AS DECIMAL(38,0)) FROM t"
        );
        assert_eq!(
            rewrite("SELECT CAST(a AS VARCHAR2(10)) FROM t"),
            "SELECT sf_str_check_length(sf_str_cast_text(a), 10) FROM t"
        );
        assert_eq!(
            rewrite("SELECT CAST(a AS NVARCHAR2(5)) FROM t"),
            "SELECT sf_str_check_length(sf_str_cast_text(a), 5) FROM t"
        );
        assert_eq!(
            rewrite("SELECT CAST(a AS NCHAR(3)) FROM t"),
            "SELECT sf_str_check_length(sf_str_cast_text(a), 3) FROM t"
        );
        assert_eq!(
            rewrite("SELECT CAST(a AS NCHAR) FROM t"),
            "SELECT sf_str_check_length(sf_str_cast_text(a), 1) FROM t"
        );
    }

    #[test]
    fn integer_alias_casts_are_number_38_0() {
        for alias in ["INT", "INTEGER", "BIGINT", "SMALLINT", "TINYINT", "BYTEINT"] {
            assert_eq!(
                rewrite(&format!("SELECT CAST(a AS {alias}) FROM t")),
                "SELECT CAST(a AS DECIMAL(38,0)) FROM t",
                "{alias}"
            );
        }
    }

    #[test]
    fn types_the_parser_already_knows_are_not_touched() {
        for sql in ["SELECT CAST(a AS NUMERIC(10,3)) FROM t"] {
            assert_eq!(rewrite(sql), sql);
        }
        // Text is the one type that is rewritten: a FLOAT has to render with
        // Snowflake's double format, so the cast goes through the text UDF.
        assert_eq!(
            rewrite("SELECT CAST(a AS STRING) FROM t"),
            "SELECT sf_str_cast_text(a) FROM t"
        );
        assert_eq!(
            rewrite("SELECT CAST(a AS VARCHAR(5)) FROM t"),
            "SELECT sf_str_check_length(sf_str_cast_text(a), 5) FROM t"
        );
        assert_eq!(
            rewrite("SELECT CAST(a AS STRING(3)) FROM t"),
            "SELECT sf_str_check_length(sf_str_cast_text(a), 3) FROM t"
        );
        assert_eq!(
            rewrite("SELECT CAST(a AS TEXT(3)) FROM t"),
            "SELECT sf_str_check_length(sf_str_cast_text(a), 3) FROM t"
        );
    }

    #[test]
    fn null_geospatial_casts_use_the_typed_null_constructors() {
        assert_eq!(
            rewrite("SELECT CAST(NULL AS GEOGRAPHY) FROM t"),
            "SELECT sf_geography_null(NULL) FROM t"
        );
        assert_eq!(
            rewrite("SELECT CAST(NULL AS GEOMETRY) FROM t"),
            "SELECT sf_geometry_null(NULL) FROM t"
        );
        assert_eq!(
            rewrite("SELECT CAST(NULL::VARCHAR AS GEOGRAPHY) FROM t"),
            "SELECT CAST(sf_str_cast_text(NULL) AS GEOGRAPHY) FROM t"
        );
    }

    #[test]
    fn binary_casts_route_through_the_binary_function() {
        assert_eq!(
            rewrite("SELECT CAST(a AS BINARY) FROM t"),
            "SELECT sf_str_to_binary(a) FROM t"
        );
        assert_eq!(
            rewrite("SELECT a::VARBINARY FROM t"),
            "SELECT sf_str_to_binary(a) FROM t"
        );
        assert_eq!(
            rewrite("SELECT CAST(a AS BINARY(4)) FROM t"),
            "SELECT sf_str_check_binary_length(sf_str_to_binary(a), 4) FROM t"
        );
        assert_eq!(
            rewrite("SELECT CAST(NULL AS BINARY(2)) FROM t"),
            "SELECT sf_str_check_binary_length(sf_str_to_binary(NULL), 2) FROM t"
        );
        // TRY_CAST is the other task's path; do not silently claim it here.
        assert_eq!(
            rewrite("SELECT TRY_CAST(a AS BINARY) FROM t"),
            "SELECT TRY_CAST(a AS BINARY) FROM t"
        );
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
        ] {
            let rewritten = rewrite(sql);
            assert!(
                !rewritten.to_ascii_lowercase().contains("number"),
                "{rewritten}"
            );
        }
    }
}
