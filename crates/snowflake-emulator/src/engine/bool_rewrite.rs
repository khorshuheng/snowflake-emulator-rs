//! The BOOLEAN parts of a statement that need more than a function rename.
//!
//! Three rules live here, all from `sql-reference/data-types-logical` unless
//! noted otherwise:
//!
//! 1. **Missing functions.** `BOOLAND`, `BOOLOR`, `BOOLXOR` and `BOOLNOT` are
//!    renamed onto [`super::bool_udf`] so DataFusion's unrelated `bool_and`
//!    aggregate is never reached.
//! 2. **Implicit conversion into BOOLEAN.** Snowflake converts text
//!    (`'true'`/`'false'`) and numbers (zero/non-zero) to BOOLEAN where an
//!    operand has to be a predicate: an operand of `AND`/`OR`/`NOT`, and the
//!    non-BOOLEAN side of a comparison whose other side is BOOLEAN.
//!    `SELECT 2 AND 0.3`, `SELECT NOT -0.4` and `SELECT 0.4 OR 0.3` are the
//!    examples on `functions/booland`, `functions/boolnot` and
//!    `functions/boolor`, and they only make sense with this conversion.
//! 3. **Conversion out of BOOLEAN.** `CAST(x AS BOOLEAN)` becomes `TO_BOOLEAN`
//!    (the conversion page says a cast "calls the appropriate conversion
//!    function", and only `TO_BOOLEAN` knows the accept list and the `NaN`
//!    rule), a numeric cast of a BOOLEAN goes through `1`/`0`
//!    (`data-type-conversion`: BOOLEAN → NUMBER is castable), and a BOOLEAN in
//!    a `||` chain is converted to text only when it is a literal or a column:
//!
//!    > A computed BOOLEAN expression, such as a comparison like `(0 = 1)`,
//!    > isn't implicitly converted when you use it directly with the
//!    > concatenation operator (`||`), so the query returns an error.
//!    > — `data-types-logical`
//!
//! The rewrites need to know which expressions are already BOOLEAN, and the AST
//! does not carry types. [`BoolContext`] supplies the declared type of every
//! column the statement mentions (one catalog read, shared with the
//! semi-structured rewrite); everything else is decided syntactically. When a
//! type is unknown the expression is left alone, so the planner reports its own
//! error instead of this layer guessing.
//!
//! Not covered: `WHERE`/`HAVING`/`ON` conditions and `CASE WHEN` conditions.
//! DataFusion already coerces the `CASE` form, and the pages document the
//! conversion in operand position, not as a general "any predicate may be a
//! number". See `docs/logical-types.md`.

use std::collections::HashMap;
use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{
    BinaryOperator, DataType as SqlDataType, ExactNumberInfo, Expr, ObjectName, Query, Statement,
    UnaryOperator, Value, VisitMut, VisitorMut,
};

use super::ast_helpers::function_expr;
use super::bool_udf::BoolFunction;
use super::query_names::{apply_projection_names, projection_names};
use super::str_convert::ConvertFunction;
use crate::error::EmulatorError;
use crate::model::types::SnowflakeType;

/// The declared type of every column the statement mentions.
///
/// A name that two relations declare with different types is dropped: the
/// rewrite then treats it as unknown instead of picking one of them.
#[derive(Debug, Default)]
pub(crate) struct BoolContext {
    columns: HashMap<String, Option<SnowflakeType>>,
}

impl BoolContext {
    pub(crate) fn new(columns: impl IntoIterator<Item = (String, SnowflakeType)>) -> Self {
        let mut declared: HashMap<String, Option<SnowflakeType>> = HashMap::new();
        for (name, data_type) in columns {
            declared
                .entry(name.to_lowercase())
                .and_modify(|existing| {
                    if existing.as_ref() != Some(&data_type) {
                        *existing = None;
                    }
                })
                .or_insert(Some(data_type));
        }
        Self { columns: declared }
    }

    fn column_type(&self, name: &str) -> Option<&SnowflakeType> {
        self.columns.get(&name.to_lowercase())?.as_ref()
    }
}

pub(crate) fn rewrite_statement(
    statement: &mut Statement,
    context: &BoolContext,
) -> Result<(), EmulatorError> {
    let mut visitor = BoolVisitor {
        context,
        projections: Vec::new(),
        error: None,
    };
    let _ = statement.visit(&mut visitor);
    match visitor.error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

struct BoolVisitor<'a> {
    context: &'a BoolContext,
    /// Original text of each unnamed projection, per query level, so a renamed
    /// projection keeps the name Snowflake would have shown.
    projections: Vec<Vec<Option<String>>>,
    /// `VisitorMut` cannot carry a `Result`; the first error stops the rewrite.
    error: Option<EmulatorError>,
}

impl VisitorMut for BoolVisitor<'_> {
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

    /// Children are rewritten first, so a nested coercion is visible to the
    /// parent (`(TRUE = 1) AND x` sees a BOOLEAN comparison).
    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        if self.error.is_some() {
            return ControlFlow::Continue(());
        }
        if let Some(rewritten) = self.rewrite(expr) {
            *expr = rewritten;
        }
        ControlFlow::Continue(())
    }
}

impl BoolVisitor<'_> {
    fn rewrite(&mut self, expr: &Expr) -> Option<Expr> {
        match expr {
            Expr::Function(function) => self.function(function),
            Expr::BinaryOp { left, op, right } => match op {
                BinaryOperator::And | BinaryOperator::Or => Some(Expr::BinaryOp {
                    left: Box::new(self.coerce_operand(left)),
                    op: op.clone(),
                    right: Box::new(self.coerce_operand(right)),
                }),
                BinaryOperator::StringConcat => self.concat(left, right),
                op if is_comparison(op) => {
                    let (left, right) = self.coerce_comparison(left, right)?;
                    Some(Expr::BinaryOp {
                        left,
                        op: op.clone(),
                        right,
                    })
                }
                _ => None,
            },
            Expr::UnaryOp {
                op: UnaryOperator::Not,
                expr: operand,
            } => Some(Expr::UnaryOp {
                op: UnaryOperator::Not,
                expr: Box::new(self.coerce_operand(operand)),
            }),
            Expr::IsDistinctFrom(left, right) => {
                let (left, right) = self.coerce_comparison(left, right)?;
                Some(Expr::IsDistinctFrom(left, right))
            }
            Expr::IsNotDistinctFrom(left, right) => {
                let (left, right) = self.coerce_comparison(left, right)?;
                Some(Expr::IsNotDistinctFrom(left, right))
            }
            Expr::Cast {
                kind,
                expr: inner,
                data_type,
                ..
            } => self.cast(kind, inner, data_type),
            _ => None,
        }
    }

    fn function(&mut self, function: &datafusion::sql::sqlparser::ast::Function) -> Option<Expr> {
        let name = last_name(&function.name)?;
        if let Some(target) = BoolFunction::from_sql_name(&name) {
            let args = plain_args(function)?;
            return Some(function_expr(target.name(), args));
        }
        // `TO_NUMBER(TRUE)` reaches the numeric-cast rule with its argument
        // still spelled as a function call, because `cast_rewrite` (which turns
        // these into casts) runs after this layer.
        if matches!(name.as_str(), "TO_NUMBER" | "TO_DECIMAL" | "TO_NUMERIC") {
            let args = plain_args(function)?;
            let inner = args.first()?;
            if !self.is_boolean(inner) {
                return None;
            }
            let target = to_number_target(&args);
            return Some(self.boolean_to_number(&target, inner));
        }
        None
    }

    fn cast(
        &mut self,
        kind: &datafusion::sql::sqlparser::ast::CastKind,
        inner: &Expr,
        data_type: &SqlDataType,
    ) -> Option<Expr> {
        use datafusion::sql::sqlparser::ast::CastKind;
        if is_boolean_type(data_type) {
            let target = match kind {
                CastKind::TryCast | CastKind::SafeCast => ConvertFunction::TryToBoolean,
                CastKind::Cast | CastKind::DoubleColon => ConvertFunction::ToBoolean,
            };
            return Some(function_expr(target.name(), vec![inner.clone()]));
        }
        if !self.is_boolean(inner) {
            return None;
        }
        let target = numeric_cast_data_type(data_type)?;
        Some(self.boolean_to_number(&target, inner))
    }

    /// `CAST(TRUE AS NUMBER(p, s))` — the BOOLEAN becomes `1`/`0` and the
    /// numeric cast runs as usual.
    fn boolean_to_number(&self, target: &SqlDataType, inner: &Expr) -> Expr {
        Expr::Cast {
            kind: datafusion::sql::sqlparser::ast::CastKind::Cast,
            expr: Box::new(function_expr(
                BoolFunction::ToInteger.name(),
                vec![inner.clone()],
            )),
            data_type: target.clone(),
            format: None,
            array: false,
        }
    }

    /// `x || y` where one side is a BOOLEAN.
    fn concat(&mut self, left: &Expr, right: &Expr) -> Option<Expr> {
        let left_boolean = self.is_boolean(left);
        let right_boolean = self.is_boolean(right);
        if !left_boolean && !right_boolean {
            return None;
        }
        // Only a literal or a column may be converted implicitly.
        if (left_boolean && !implicitly_textual(left))
            || (right_boolean && !implicitly_textual(right))
        {
            self.error = Some(EmulatorError::InvalidArgumentTypes {
                function: "||".to_string(),
                types: format!("({}, {})", self.type_name(left), self.type_name(right)),
            });
            return None;
        }
        Some(Expr::BinaryOp {
            left: Box::new(self.as_text_if_boolean(left)),
            op: BinaryOperator::StringConcat,
            right: Box::new(self.as_text_if_boolean(right)),
        })
    }

    /// Convert the non-BOOLEAN side of a comparison when the other side is
    /// BOOLEAN (`TRUE = 1`).
    fn coerce_comparison(&self, left: &Expr, right: &Expr) -> Option<(Box<Expr>, Box<Expr>)> {
        match (self.is_boolean(left), self.is_boolean(right)) {
            (true, false) if self.is_coercible(right) => {
                Some((Box::new(left.clone()), Box::new(self.coerce(right))))
            }
            (false, true) if self.is_coercible(left) => {
                Some((Box::new(self.coerce(left)), Box::new(right.clone())))
            }
            _ => None,
        }
    }

    /// Convert an operand of `AND`/`OR`/`NOT` that is text or numeric.
    fn coerce_operand(&self, operand: &Expr) -> Expr {
        if self.is_boolean(operand) || !self.is_coercible(operand) {
            return operand.clone();
        }
        self.coerce(operand)
    }

    fn coerce(&self, operand: &Expr) -> Expr {
        function_expr(BoolFunction::Coerce.name(), vec![operand.clone()])
    }

    fn as_text_if_boolean(&self, operand: &Expr) -> Expr {
        if self.is_boolean(operand) {
            function_expr(BoolFunction::Text.name(), vec![operand.clone()])
        } else {
            operand.clone()
        }
    }

    /// Is this expression BOOLEAN by construction or by declaration?
    fn is_boolean(&self, expr: &Expr) -> bool {
        match expr {
            Expr::Value(value) => matches!(value.value, Value::Boolean(_)),
            Expr::Nested(inner) => self.is_boolean(inner),
            Expr::Identifier(ident) => self.is_boolean_column(&ident.value),
            Expr::CompoundIdentifier(parts) => parts
                .last()
                .is_some_and(|ident| self.is_boolean_column(&ident.value)),
            Expr::BinaryOp { op, .. } => matches!(
                op,
                BinaryOperator::And
                    | BinaryOperator::Or
                    | BinaryOperator::Eq
                    | BinaryOperator::NotEq
                    | BinaryOperator::Lt
                    | BinaryOperator::LtEq
                    | BinaryOperator::Gt
                    | BinaryOperator::GtEq
            ),
            Expr::UnaryOp {
                op: UnaryOperator::Not,
                ..
            } => true,
            Expr::IsNull(_)
            | Expr::IsNotNull(_)
            | Expr::IsTrue(_)
            | Expr::IsNotTrue(_)
            | Expr::IsFalse(_)
            | Expr::IsNotFalse(_)
            | Expr::IsUnknown(_)
            | Expr::IsNotUnknown(_)
            | Expr::IsDistinctFrom(_, _)
            | Expr::IsNotDistinctFrom(_, _)
            | Expr::Between { .. }
            | Expr::InList { .. }
            | Expr::InSubquery { .. }
            | Expr::InUnnest { .. }
            | Expr::Exists { .. }
            | Expr::Like { .. }
            | Expr::ILike { .. }
            | Expr::RLike { .. }
            | Expr::SimilarTo { .. } => true,
            Expr::Cast { data_type, .. } => is_boolean_type(data_type),
            Expr::Function(function) => {
                last_name(&function.name).is_some_and(|name| boolean_function(&name))
            }
            _ => false,
        }
    }

    fn is_boolean_column(&self, name: &str) -> bool {
        matches!(self.context.column_type(name), Some(SnowflakeType::Boolean))
    }

    /// Is this expression text or a number, i.e. convertible to BOOLEAN?
    fn is_coercible(&self, expr: &Expr) -> bool {
        self.is_text(expr) || self.is_numeric(expr)
    }

    fn is_text(&self, expr: &Expr) -> bool {
        match expr {
            Expr::Value(value) => matches!(
                value.value,
                Value::SingleQuotedString(_)
                    | Value::EscapedStringLiteral(_)
                    | Value::NationalStringLiteral(_)
                    | Value::HexStringLiteral(_)
                    | Value::TripleSingleQuotedString(_)
                    | Value::TripleDoubleQuotedString(_)
                    | Value::DollarQuotedString(_)
            ),
            Expr::Nested(inner) => self.is_text(inner),
            Expr::Identifier(ident) => self.is_text_column(&ident.value),
            Expr::CompoundIdentifier(parts) => parts
                .last()
                .is_some_and(|ident| self.is_text_column(&ident.value)),
            Expr::Cast { data_type, .. } => is_text_type(data_type),
            _ => false,
        }
    }

    fn is_text_column(&self, name: &str) -> bool {
        matches!(
            self.context.column_type(name),
            Some(SnowflakeType::Text { .. })
        )
    }

    fn is_numeric(&self, expr: &Expr) -> bool {
        match expr {
            Expr::Value(value) => matches!(value.value, Value::Number(_, _)),
            Expr::Nested(inner) => self.is_numeric(inner),
            Expr::Identifier(ident) => self.is_numeric_column(&ident.value),
            Expr::CompoundIdentifier(parts) => parts
                .last()
                .is_some_and(|ident| self.is_numeric_column(&ident.value)),
            Expr::Cast { data_type, .. } => is_numeric_type(data_type),
            Expr::BinaryOp { op, .. } => matches!(
                op,
                BinaryOperator::Plus
                    | BinaryOperator::Minus
                    | BinaryOperator::Multiply
                    | BinaryOperator::Divide
                    | BinaryOperator::Modulo
            ),
            Expr::UnaryOp {
                op: UnaryOperator::Plus | UnaryOperator::Minus,
                ..
            } => true,
            _ => false,
        }
    }

    fn is_numeric_column(&self, name: &str) -> bool {
        self.context
            .column_type(name)
            .is_some_and(is_numeric_snowflake_type)
    }

    /// A short type name for the `Invalid argument types` compile error.
    fn type_name(&self, expr: &Expr) -> String {
        if self.is_boolean(expr) {
            return "BOOLEAN".to_string();
        }
        let column_type = match expr {
            Expr::Identifier(ident) => self.context.column_type(&ident.value),
            Expr::CompoundIdentifier(parts) => parts
                .last()
                .and_then(|ident| self.context.column_type(&ident.value)),
            _ => None,
        };
        if let Some(data_type) = column_type {
            return type_label(data_type).to_string();
        }
        if self.is_text(expr) {
            return "VARCHAR".to_string();
        }
        if self.is_numeric(expr) {
            return "NUMBER".to_string();
        }
        "UNKNOWN".to_string()
    }
}

fn is_comparison(op: &BinaryOperator) -> bool {
    matches!(
        op,
        BinaryOperator::Eq
            | BinaryOperator::NotEq
            | BinaryOperator::Lt
            | BinaryOperator::LtEq
            | BinaryOperator::Gt
            | BinaryOperator::GtEq
    )
}

fn type_label(data_type: &SnowflakeType) -> &'static str {
    match data_type {
        SnowflakeType::Integer | SnowflakeType::Number { .. } | SnowflakeType::Float => "NUMBER",
        SnowflakeType::Text { .. } => "VARCHAR",
        SnowflakeType::Boolean => "BOOLEAN",
        SnowflakeType::Binary { .. } => "BINARY",
        SnowflakeType::Date => "DATE",
        SnowflakeType::Time { .. } => "TIME",
        SnowflakeType::TimestampNtz { .. } => "TIMESTAMP_NTZ",
        SnowflakeType::TimestampLtz { .. } => "TIMESTAMP_LTZ",
        SnowflakeType::TimestampTz { .. } => "TIMESTAMP_TZ",
        SnowflakeType::Variant => "VARIANT",
        SnowflakeType::Object => "OBJECT",
        SnowflakeType::Array => "ARRAY",
        SnowflakeType::Geography => "GEOGRAPHY",
        SnowflakeType::Geometry => "GEOMETRY",
    }
}

fn is_numeric_snowflake_type(data_type: &SnowflakeType) -> bool {
    matches!(
        data_type,
        SnowflakeType::Integer | SnowflakeType::Number { .. } | SnowflakeType::Float
    )
}

/// Only a BOOLEAN literal or a BOOLEAN column is implicitly convertible to text
/// inside `||` (`data-types-logical`); a computed BOOLEAN is an error.
fn implicitly_textual(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::Value(value) if matches!(value.value, Value::Boolean(_))
    ) || matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_))
}

fn last_name(name: &ObjectName) -> Option<String> {
    name.0
        .last()
        .and_then(|part| part.as_ident())
        .map(|ident| ident.value.to_ascii_uppercase())
}

/// Functions whose result is BOOLEAN.
///
/// The list is explicit rather than "anything that looks boolean": wrapping a
/// non-BOOLEAN argument in a boolean conversion changes the result, so a name
/// that is not listed here is treated as unknown and left to the planner.
fn boolean_function(name: &str) -> bool {
    matches!(
        name,
        "IS_BOOLEAN"
            | "IS_OBJECT"
            | "IS_ARRAY"
            | "IS_NULL_VALUE"
            | "IS_VARCHAR"
            | "IS_CHAR"
            | "IS_BINARY"
            | "IS_NUMBER"
            | "IS_INTEGER"
            | "IS_DECIMAL"
            | "IS_DOUBLE"
            | "IS_DATE"
            | "IS_TIME"
            | "IS_TIMESTAMP_LTZ"
            | "IS_TIMESTAMP_NTZ"
            | "IS_TIMESTAMP_TZ"
            | "IS_ROLE_IN_SESSION"
            | "IS_DATABASE_ROLE_IN_SESSION"
            | "EQUAL_NULL"
            | "CONTAINS"
            | "STARTSWITH"
            | "STARTS_WITH"
            | "ENDSWITH"
            | "ENDS_WITH"
            | "RLIKE"
            | "REGEXP_LIKE"
            | "REGEXP"
            | "ARRAY_CONTAINS"
            | "ARRAYS_OVERLAP"
            | "IS_ARRAY_CONTAINED_IN"
            // The VARIANT predicates and casts keep their plain names, and
            // `x::BOOLEAN` over a VARIANT becomes `sf_cast_boolean` before this
            // layer runs (see `json_rewrite`).
            | "AS_BOOLEAN"
            | "SF_CAST_BOOLEAN"
            | "SF_JSON_EQ"
            | "BOOLAND"
            | "BOOLOR"
            | "BOOLXOR"
            | "BOOLNOT"
            | "SF_BOOL_AND"
            | "SF_BOOL_OR"
            | "SF_BOOL_XOR"
            | "SF_BOOL_NOT"
            | "SF_BOOL_COERCE"
            | "SF_CONV_TO_BOOLEAN"
            | "SF_CONV_TRY_TO_BOOLEAN"
    )
}

fn is_boolean_type(data_type: &SqlDataType) -> bool {
    match data_type {
        SqlDataType::Boolean | SqlDataType::Bool => true,
        SqlDataType::Custom(name, _) => {
            last_name(name).is_some_and(|name| matches!(name.as_str(), "BOOLEAN" | "BOOL"))
        }
        _ => false,
    }
}

fn is_text_type(data_type: &SqlDataType) -> bool {
    if matches!(
        data_type,
        SqlDataType::Varchar(_)
            | SqlDataType::Char(_)
            | SqlDataType::CharVarying(_)
            | SqlDataType::CharacterVarying(_)
            | SqlDataType::Character(_)
            | SqlDataType::Nvarchar(_)
            | SqlDataType::String(_)
            | SqlDataType::Text
            | SqlDataType::Clob(_)
    ) {
        return true;
    }
    matches!(data_type, SqlDataType::Custom(name, _) if last_name(name).is_some_and(|name| matches!(name.as_str(), "STRING" | "TEXT" | "VARCHAR" | "CHAR" | "NVARCHAR")))
}

fn is_numeric_type(data_type: &SqlDataType) -> bool {
    if matches!(
        data_type,
        SqlDataType::TinyInt(_)
            | SqlDataType::SmallInt(_)
            | SqlDataType::Int(_)
            | SqlDataType::Integer(_)
            | SqlDataType::BigInt(_)
            | SqlDataType::MediumInt(_)
            | SqlDataType::Decimal(_)
            | SqlDataType::Numeric(_)
            | SqlDataType::Dec(_)
            | SqlDataType::Float(_)
            | SqlDataType::Real
            | SqlDataType::Double(_)
            | SqlDataType::DoublePrecision
            | SqlDataType::Float4
            | SqlDataType::Float8
    ) {
        return true;
    }
    matches!(data_type, SqlDataType::Custom(name, _) if last_name(name).is_some_and(|name| matches!(name.as_str(), "NUMBER" | "NUMERIC" | "DECIMAL" | "DEC" | "INT" | "INTEGER" | "BIGINT" | "SMALLINT" | "TINYINT" | "BYTEINT" | "FLOAT" | "FLOAT4" | "FLOAT8" | "DOUBLE" | "REAL")))
}

/// The planable type for a numeric cast target, with Snowflake's `NUMBER`
/// defaults (bare `NUMBER` is `NUMBER(38, 0)`).
fn numeric_cast_data_type(data_type: &SqlDataType) -> Option<SqlDataType> {
    match data_type {
        // A bare `DECIMAL` is Snowflake's `NUMBER(38, 0)`, not the planner's
        // default scale.
        SqlDataType::Decimal(info) | SqlDataType::Numeric(info) | SqlDataType::Dec(info) => {
            Some(SqlDataType::Decimal(match info {
                ExactNumberInfo::None => ExactNumberInfo::PrecisionAndScale(38, 0),
                info => *info,
            }))
        }
        SqlDataType::TinyInt(_)
        | SqlDataType::SmallInt(_)
        | SqlDataType::Int(_)
        | SqlDataType::Integer(_)
        | SqlDataType::BigInt(_)
        | SqlDataType::MediumInt(_) => Some(SqlDataType::BigInt(None)),
        SqlDataType::Float(_)
        | SqlDataType::Real
        | SqlDataType::Double(_)
        | SqlDataType::DoublePrecision
        | SqlDataType::Float4
        | SqlDataType::Float8 => Some(SqlDataType::Double(ExactNumberInfo::None)),
        SqlDataType::Custom(name, arguments) => match last_name(name)?.as_str() {
            "NUMBER" | "NUMERIC" | "DECIMAL" | "DEC" => {
                Some(SqlDataType::Decimal(number_info(arguments)))
            }
            "INT" | "INTEGER" | "BIGINT" | "SMALLINT" | "TINYINT" | "BYTEINT" => {
                Some(SqlDataType::BigInt(None))
            }
            "FLOAT" | "FLOAT4" | "FLOAT8" | "DOUBLE" | "REAL" => {
                Some(SqlDataType::Double(ExactNumberInfo::None))
            }
            _ => None,
        },
        _ => None,
    }
}

/// The target of `TO_NUMBER(x[, p[, s]])`.
fn to_number_target(args: &[Expr]) -> SqlDataType {
    let number = |expr: &Expr| match expr {
        Expr::Value(value) => match &value.value {
            Value::Number(text, _) => text.parse::<u64>().ok(),
            _ => None,
        },
        _ => None,
    };
    let (precision, scale) = match args {
        [_, precision] => (number(precision), None),
        [_, precision, scale] => (number(precision), number(scale)),
        _ => (None, None),
    };
    SqlDataType::Decimal(number_info_from(precision, scale.map(|scale| scale as i64)))
}

/// `NUMBER` / `NUMBER(p)` / `NUMBER(p, s)` with Snowflake's defaults.
fn number_info(arguments: &[String]) -> ExactNumberInfo {
    let (precision, scale) = match arguments {
        [precision] => (precision.parse::<u64>().ok(), None),
        [precision, scale, ..] => (precision.parse::<u64>().ok(), scale.parse::<i64>().ok()),
        [] => (None, None),
    };
    number_info_from(precision, scale)
}

fn number_info_from(precision: Option<u64>, scale: Option<i64>) -> ExactNumberInfo {
    match (precision, scale) {
        (Some(precision), Some(scale)) => ExactNumberInfo::PrecisionAndScale(precision, scale),
        (Some(precision), None) => ExactNumberInfo::Precision(precision),
        _ => ExactNumberInfo::PrecisionAndScale(38, 0),
    }
}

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
