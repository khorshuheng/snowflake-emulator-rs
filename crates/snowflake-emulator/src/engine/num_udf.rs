//! Snowflake's arithmetic operators, as UDFs.
//!
//! `+ - * / %` cannot be left to DataFusion: its decimal kernels use the SQL
//! standard's wide precision/scale rules, and `/` on two integers truncates
//! (`1/2` is `0`, not `0.500000`). Each operator is therefore a UDF that
//! computes the result *at Snowflake's scale* and reports Snowflake's
//! `(precision, scale)` from the operand types at plan time, so both the value
//! and `cursor.description` are right. See `docs/number-functions.md` §3–4 and
//! the rewrite side in `engine/num_rewrite.rs`.
//!
//! Arithmetic is done in `i256` so a 38-digit intermediate cannot overflow
//! `i128`, then range-checked against the computed precision.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, Decimal128Array, Float64Array, StringArray,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Decimal128Type, Field, FieldRef, Float64Type, i256};
use datafusion::common::Result;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::function::{PartitionEvaluatorArgs, WindowUDFFieldArgs};
use datafusion::logical_expr::{
    ColumnarValue, PartitionEvaluator, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility, WindowUDF, WindowUDFImpl,
};

use crate::engine::num_semantics::{self, NumOp};
use crate::error::EmulatorError;

static VARIADIC: LazyLock<Signature> =
    LazyLock::new(|| Signature::variadic_any(Volatility::Immutable));

/// `RANDOM` takes zero or one argument and is volatile: unseeded calls must
/// differ per row, and a seeded call still differs per row (`functions/random`).
static RANDOM_SIGNATURE: LazyLock<Signature> = LazyLock::new(|| {
    Signature::one_of(
        vec![
            datafusion::logical_expr::TypeSignature::Nullary,
            datafusion::logical_expr::TypeSignature::Any(1),
            datafusion::logical_expr::TypeSignature::Any(2),
        ],
        Volatility::Volatile,
    )
});

/// A 64-bit signed integer is `NUMBER(19,0)` on the wire, matching live's
/// `cursor.description` precision of 19 for `RANDOM()`.
const RANDOM_PRECISION: u8 = 19;

/// The five Snowflake arithmetic operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum NumFunction {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
}

impl NumFunction {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Add => "sf_num_add",
            Self::Sub => "sf_num_sub",
            Self::Mul => "sf_num_mul",
            Self::Div => "sf_num_div",
            Self::Mod => "sf_num_mod",
        }
    }

    fn op(self) -> NumOp {
        match self {
            Self::Add => NumOp::Add,
            Self::Sub => NumOp::Sub,
            Self::Mul => NumOp::Mul,
            Self::Div => NumOp::Div,
            Self::Mod => NumOp::Mod,
        }
    }

    /// Recognize an expression the rewriter already produced, so a parent
    /// operator can treat it as numeric without guessing.
    pub(crate) fn from_name(name: &str) -> Option<Self> {
        [Self::Add, Self::Sub, Self::Mul, Self::Div, Self::Mod]
            .into_iter()
            .find(|function| function.name().eq_ignore_ascii_case(name))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct NumUdf {
    pub function: NumFunction,
}

/// How an operand's type feeds Snowflake's precision/scale table.
#[derive(Debug, Clone, Copy)]
enum Operand {
    /// `NUMBER(p,s)`.
    Decimal(u8, u8),
    /// Any integer type: `INT` and friends are `NUMBER(38,0)`.
    Integer,
    /// `FLOAT`, which makes the whole expression FLOAT.
    Float,
}

impl Operand {
    fn precision_scale(self) -> (u8, u8) {
        match self {
            Self::Decimal(precision, scale) => (precision, scale),
            Self::Integer => (crate::model::types::MAX_PRECISION, 0),
            // Not reached: a FLOAT operand short-circuits to FLOAT.
            Self::Float => (crate::model::types::MAX_PRECISION, 0),
        }
    }
}

fn is_integer_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
    )
}

fn operand(data_type: &DataType) -> Result<Operand> {
    match data_type {
        DataType::Decimal128(precision, scale) if *scale >= 0 => {
            Ok(Operand::Decimal(*precision, *scale as u8))
        }
        // A NULL operand imposes no type; NUMBER(38,0) is the neutral choice.
        DataType::Null => Ok(Operand::Integer),
        other if is_integer_type(other) => Ok(Operand::Integer),
        DataType::Float32 | DataType::Float64 => Ok(Operand::Float),
        other => Err(DataFusionError::Plan(format!(
            "numeric operand required, found {other}"
        ))),
    }
}

fn result_type(function: NumFunction, left: &DataType, right: &DataType) -> Result<DataType> {
    let left = operand(left)?;
    let right = operand(right)?;
    if matches!(left, Operand::Float) || matches!(right, Operand::Float) {
        // Snowflake: any FLOAT operand makes the result FLOAT.
        return Ok(DataType::Float64);
    }
    let (precision, scale) = num_semantics::binary_result(
        function.op(),
        left.precision_scale(),
        right.precision_scale(),
    );
    Ok(DataType::Decimal128(precision, scale as i8))
}

impl ScalarUDFImpl for NumUdf {
    fn name(&self) -> &str {
        self.function.name()
    }

    fn signature(&self) -> &Signature {
        &VARIADIC
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        if arg_types.len() != 2 {
            return Err(DataFusionError::Plan(format!(
                "{} expects two operands, got {}",
                self.function.name(),
                arg_types.len()
            )));
        }
        result_type(self.function, &arg_types[0], &arg_types[1])
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 2 {
            return Err(DataFusionError::Plan(format!(
                "{} expects two operands, got {}",
                self.function.name(),
                args.args.len()
            )));
        }
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let output_type = result_type(self.function, arrays[0].data_type(), arrays[1].data_type())?;
        let length = args.number_rows;
        match output_type {
            DataType::Float64 => {
                let left = float_values(&arrays[0])?;
                let right = float_values(&arrays[1])?;
                let mut values = Vec::with_capacity(length);
                for index in 0..length {
                    match (left[index], right[index]) {
                        (Some(left), Some(right)) => {
                            values.push(Some(float_op(self.function, left, right)?))
                        }
                        _ => values.push(None),
                    }
                }
                Ok(ColumnarValue::Array(Arc::new(Float64Array::from(values))))
            }
            DataType::Decimal128(precision, scale) => {
                let (left, left_scale) = decimal_values(&arrays[0])?;
                let (right, right_scale) = decimal_values(&arrays[1])?;
                let output_scale = scale.max(0) as u8;
                // |value| must stay under 10^precision; 10^38 still fits i128.
                let limit = i256::from_i128(10i128.pow(u32::from(precision)));
                let mut values = Vec::with_capacity(length);
                for index in 0..length {
                    let (Some(left), Some(right)) = (left[index], right[index]) else {
                        values.push(None);
                        continue;
                    };
                    let value = decimal_op(
                        self.function,
                        i256::from_i128(left),
                        left_scale,
                        i256::from_i128(right),
                        right_scale,
                        output_scale,
                    )?;
                    let magnitude = value.checked_abs().ok_or_else(overflow)?;
                    if magnitude >= limit {
                        return Err(EmulatorError::NumberOutOfRange(format!(
                            "{} at scale {output_scale}",
                            value.to_i128().unwrap_or(i128::MAX)
                        ))
                        .into());
                    }
                    values.push(value.to_i128());
                }
                let array = Decimal128Array::from(values)
                    .with_precision_and_scale(precision, scale)
                    .map_err(|error| DataFusionError::Execution(error.to_string()))?;
                Ok(ColumnarValue::Array(Arc::new(array)))
            }
            other => Err(DataFusionError::Plan(format!(
                "unsupported result type {other}"
            ))),
        }
    }
}

fn overflow() -> EmulatorError {
    EmulatorError::NumberOutOfRange("arithmetic overflow".to_string())
}

fn float_values(array: &ArrayRef) -> Result<Vec<Option<f64>>> {
    if matches!(array.data_type(), DataType::Null) {
        return Ok(vec![None; array.len()]);
    }
    let values = cast(array, &DataType::Float64)?;
    let values = values.as_primitive::<datafusion::arrow::datatypes::Float64Type>();
    Ok((0..values.len())
        .map(|index| {
            if values.is_null(index) {
                None
            } else {
                Some(values.value(index))
            }
        })
        .collect())
}

/// Operand values as unscaled integers, with the scale they are written at.
fn decimal_values(array: &ArrayRef) -> Result<(Vec<Option<i128>>, u8)> {
    match array.data_type() {
        DataType::Decimal128(_, scale) => {
            let values = array.as_primitive::<Decimal128Type>();
            Ok((
                (0..values.len())
                    .map(|index| {
                        if values.is_null(index) {
                            None
                        } else {
                            Some(values.value(index))
                        }
                    })
                    .collect(),
                (*scale).max(0) as u8,
            ))
        }
        DataType::Null => Ok((vec![None; array.len()], 0)),
        other if is_integer_type(other) => {
            let values = cast(array, &DataType::Decimal128(38, 0))?;
            let values = values.as_primitive::<Decimal128Type>();
            Ok((
                (0..values.len())
                    .map(|index| {
                        if values.is_null(index) {
                            None
                        } else {
                            Some(values.value(index))
                        }
                    })
                    .collect(),
                0,
            ))
        }
        other => Err(DataFusionError::Plan(format!(
            "numeric operand required, found {other}"
        ))),
    }
}

fn float_op(function: NumFunction, left: f64, right: f64) -> Result<f64> {
    match function {
        NumFunction::Add => Ok(left + right),
        NumFunction::Sub => Ok(left - right),
        NumFunction::Mul => Ok(left * right),
        NumFunction::Div => {
            if right == 0.0 {
                return Err(EmulatorError::DivisionByZero.into());
            }
            Ok(left / right)
        }
        NumFunction::Mod => {
            if right == 0.0 {
                return Err(EmulatorError::DivisionByZero.into());
            }
            Ok(left % right)
        }
    }
}

fn power_of_ten(exponent: u32) -> Result<i256> {
    i256::from_i128(10)
        .checked_pow(exponent)
        .ok_or_else(|| overflow().into())
}

fn scale_up(value: i256, digits: u32) -> Result<i256> {
    value
        .checked_mul(power_of_ten(digits)?)
        .ok_or_else(|| overflow().into())
}

/// `left <op> right`, with both unscaled values expressed at `scale`.
fn decimal_op(
    function: NumFunction,
    left: i256,
    left_scale: u8,
    right: i256,
    right_scale: u8,
    scale: u8,
) -> Result<i256> {
    match function {
        NumFunction::Add | NumFunction::Sub | NumFunction::Mod => {
            // Snowflake's scale for these is the larger input scale, so both
            // operands only ever move *up* to the output scale.
            let left = scale_up(left, u32::from(scale.saturating_sub(left_scale)))?;
            let right = scale_up(right, u32::from(scale.saturating_sub(right_scale)))?;
            match function {
                NumFunction::Add => left.checked_add(right).ok_or_else(|| overflow().into()),
                NumFunction::Sub => left.checked_sub(right).ok_or_else(|| overflow().into()),
                _ => {
                    if right == i256::ZERO {
                        return Err(EmulatorError::DivisionByZero.into());
                    }
                    left.checked_rem(right).ok_or_else(|| overflow().into())
                }
            }
        }
        NumFunction::Mul => {
            // The product of the unscaled values is already at scale
            // `s1 + s2`; Snowflake caps the output scale, so divide down with
            // rounding. Rescaling both operands to the output scale first would
            // multiply the scaling in, not out.
            let product = left.checked_mul(right).ok_or_else(overflow)?;
            let product_scale = u32::from(left_scale) + u32::from(right_scale);
            let output_scale = u32::from(scale);
            if product_scale > output_scale {
                let divisor = power_of_ten(product_scale - output_scale)?;
                let quotient = product.checked_div(divisor).ok_or_else(overflow)?;
                let remainder = product.checked_rem(divisor).ok_or_else(overflow)?;
                round_half_away(quotient, remainder, divisor, product < i256::ZERO)
            } else {
                scale_up(product, output_scale - product_scale)
            }
        }
        NumFunction::Div => {
            if right == i256::ZERO {
                return Err(EmulatorError::DivisionByZero.into());
            }
            // value = left * 10^(scale + right_scale - left_scale) / right
            let numerator = scale_up(
                left,
                u32::from(scale) + u32::from(right_scale) - u32::from(left_scale),
            )?;
            let quotient = numerator.checked_div(right).ok_or_else(overflow)?;
            let remainder = numerator.checked_rem(right).ok_or_else(overflow)?;
            let magnitude = right.checked_abs().ok_or_else(overflow)?;
            round_half_away(
                quotient,
                remainder,
                magnitude,
                (numerator < i256::ZERO) != (right < i256::ZERO),
            )
        }
    }
}

/// Round half away from zero, the mode Snowflake uses for decimal division and
/// for a product whose scale is capped.
fn round_half_away(
    quotient: i256,
    remainder: i256,
    magnitude: i256,
    negative: bool,
) -> Result<i256> {
    if remainder == i256::ZERO {
        return Ok(quotient);
    }
    let twice = remainder
        .checked_abs()
        .and_then(|value| value.checked_mul(i256::from_i128(2)))
        .ok_or_else(overflow)?;
    if twice < magnitude {
        return Ok(quotient);
    }
    let adjustment = if negative {
        i256::from_i128(-1)
    } else {
        i256::from_i128(1)
    };
    quotient
        .checked_add(adjustment)
        .ok_or_else(|| overflow().into())
}

pub(crate) fn udfs() -> Vec<ScalarUDF> {
    [
        NumFunction::Add,
        NumFunction::Sub,
        NumFunction::Mul,
        NumFunction::Div,
        NumFunction::Mod,
    ]
    .into_iter()
    .map(|function| ScalarUDF::new_from_impl(NumUdf { function }))
    .collect()
}

// ---------------------------------------------------------------------------
// RATIO_TO_REPORT
// ---------------------------------------------------------------------------

static RATIO_SIGNATURE: LazyLock<Signature> =
    LazyLock::new(|| Signature::any(1, Volatility::Immutable));

/// Snowflake's `RATIO_TO_REPORT` (`functions/ratio_to_report`).
///
/// Implemented as a window UDF rather than an AST rewrite to
/// `x / NULLIF(SUM(x) OVER (…), 0)` so the argument expression is evaluated
/// once per row: duplicating a volatile argument (`RANDOM()`, …) would make the
/// numerator and the partition sum disagree. The rewrite in
/// [`super::window_rewrite`] still owns the syntax rules, dropping `ORDER BY`
/// from the window and rejecting explicit frames.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct RatioToReport;

impl WindowUDFImpl for RatioToReport {
    fn name(&self) -> &str {
        "sf_ratio_to_report"
    }

    fn signature(&self) -> &Signature {
        &RATIO_SIGNATURE
    }

    fn partition_evaluator(
        &self,
        args: PartitionEvaluatorArgs,
    ) -> Result<Box<dyn PartitionEvaluator>> {
        let input = args.input_fields().first().ok_or_else(|| {
            DataFusionError::Plan("RATIO_TO_REPORT takes a single expression".to_string())
        })?;
        Ok(Box::new(RatioToReportEvaluator {
            result: ratio_result_type(input.data_type())?,
        }))
    }

    fn field(&self, args: WindowUDFFieldArgs) -> Result<FieldRef> {
        let input = args.get_input_field(0).ok_or_else(|| {
            DataFusionError::Plan("RATIO_TO_REPORT takes a single expression".to_string())
        })?;
        Ok(Arc::new(Field::new(
            args.name(),
            ratio_result_type(input.data_type())?,
            true,
        )))
    }
}

pub(crate) fn ratio_to_report_udwf() -> WindowUDF {
    WindowUDF::new_from_impl(RatioToReport)
}

/// The result type of `RATIO_TO_REPORT(x)`: the same `(precision, scale)` as
/// `x / SUM(x)`, which is Snowflake's division rule on the argument's type.
fn ratio_result_type(input: &DataType) -> Result<DataType> {
    let operand = operand(input)?;
    if matches!(operand, Operand::Float) {
        return Ok(DataType::Float64);
    }
    let (precision, scale) = operand.precision_scale();
    let (precision, scale) =
        num_semantics::binary_result(NumOp::Div, (precision, scale), (precision, scale));
    Ok(DataType::Decimal128(precision, scale as i8))
}

#[derive(Debug)]
struct RatioToReportEvaluator {
    result: DataType,
}

impl PartitionEvaluator for RatioToReportEvaluator {
    fn evaluate_all(&mut self, values: &[ArrayRef], _num_rows: usize) -> Result<ArrayRef> {
        let input = values.first().ok_or_else(|| {
            DataFusionError::Plan("RATIO_TO_REPORT takes a single expression".to_string())
        })?;
        match self.result {
            DataType::Float64 => ratio_float(input),
            DataType::Decimal128(precision, scale) => {
                ratio_decimal(input, precision, scale.max(0) as u8)
            }
            ref other => Err(DataFusionError::Plan(format!(
                "RATIO_TO_REPORT cannot return {other}"
            ))),
        }
    }
}

fn ratio_float(input: &ArrayRef) -> Result<ArrayRef> {
    let values = float_values(input)?;
    let mut sum = 0.0;
    let mut any = false;
    for value in values.iter().flatten() {
        sum += *value;
        any = true;
    }
    let output = if !any || sum == 0.0 {
        vec![None; values.len()]
    } else {
        values
            .iter()
            .map(|value| value.map(|value| value / sum))
            .collect()
    };
    Ok(Arc::new(Float64Array::from(output)))
}

fn ratio_decimal(input: &ArrayRef, precision: u8, scale: u8) -> Result<ArrayRef> {
    let (values, input_scale) = decimal_values(input)?;
    let mut sum = i256::ZERO;
    let mut any = false;
    for value in values.iter().flatten() {
        sum = sum
            .checked_add(i256::from_i128(*value))
            .ok_or_else(overflow)?;
        any = true;
    }
    let limit = i256::from_i128(10i128.pow(u32::from(precision)));
    let output = if !any || sum == i256::ZERO {
        vec![None; values.len()]
    } else {
        let mut output = Vec::with_capacity(values.len());
        for value in values {
            let Some(value) = value else {
                output.push(None);
                continue;
            };
            let ratio = decimal_op(
                NumFunction::Div,
                i256::from_i128(value),
                input_scale,
                sum,
                input_scale,
                scale,
            )?;
            let magnitude = ratio.checked_abs().ok_or_else(overflow)?;
            if magnitude >= limit {
                return Err(EmulatorError::NumberOutOfRange(format!(
                    "{} at scale {scale}",
                    ratio.to_i128().unwrap_or(i128::MAX)
                ))
                .into());
            }
            output.push(Some(ratio.to_i128().ok_or_else(overflow)?));
        }
        output
    };
    let array = Decimal128Array::from(output)
        .with_precision_and_scale(precision, scale as i8)
        .map_err(|error| DataFusionError::Execution(error.to_string()))?;
    Ok(Arc::new(array))
}

/// `sf_num_<op>(left, right)` as an AST expression.
pub(crate) fn binary_expr(
    function: NumFunction,
    left: datafusion::sql::sqlparser::ast::Expr,
    right: datafusion::sql::sqlparser::ast::Expr,
) -> datafusion::sql::sqlparser::ast::Expr {
    call_expr(function.name(), vec![left, right])
}

/// A plain function call in the AST.
pub(crate) fn call_expr(
    name: &str,
    args: Vec<datafusion::sql::sqlparser::ast::Expr>,
) -> datafusion::sql::sqlparser::ast::Expr {
    use datafusion::sql::sqlparser::ast::{
        Expr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList, FunctionArguments,
        Ident, ObjectName,
    };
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

/// Snowflake's function-form numeric names and the function each maps to.
pub(crate) fn scalar_from_sql_name(name: &str) -> Option<NumScalar> {
    Some(match name {
        "SIGN" => NumScalar::Sign,
        "SQUARE" => NumScalar::Square,
        "FACTORIAL" => NumScalar::Factorial,
        "DIV0" => NumScalar::Div0,
        "DIV0NULL" => NumScalar::Div0Null,
        "WIDTH_BUCKET" => NumScalar::WidthBucket,
        "LN" => NumScalar::Ln,
        "LOG" => NumScalar::Log,
        _ => return Option::None,
    })
}

impl NumScalar {
    pub(crate) fn udf_name(self) -> &'static str {
        self.name()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Int64Array;

    fn eval(function: NumFunction, left: i64, right: i64) -> String {
        let args = ScalarFunctionArgs {
            args: vec![
                ColumnarValue::Array(Arc::new(Int64Array::from(vec![left])) as ArrayRef),
                ColumnarValue::Array(Arc::new(Int64Array::from(vec![right])) as ArrayRef),
            ],
            arg_fields: Vec::new(),
            number_rows: 1,
            return_field: Arc::new(datafusion::arrow::datatypes::Field::new(
                "x",
                DataType::Null,
                true,
            )),
            config_options: Arc::new(Default::default()),
        };
        let udf = NumUdf { function };
        let output = udf.invoke_with_args(args).expect("evaluate");
        let array = output.into_array(1).expect("array");
        let values = array.as_primitive::<Decimal128Type>();
        let scale = match array.data_type() {
            DataType::Decimal128(_, scale) => *scale,
            other => panic!("unexpected {other}"),
        };
        format!("{}e-{}", values.value(0), scale)
    }

    #[test]
    fn integer_division_returns_snowflake_scale() {
        // 1/2 at NUMBER(7,6) -> 500000e-6
        assert_eq!(eval(NumFunction::Div, 1, 2), "500000e-6");
        // 7/2 -> 3.500000
        assert_eq!(eval(NumFunction::Div, 7, 2), "3500000e-6");
        // 1/3 rounds half away from zero at scale 6
        assert_eq!(eval(NumFunction::Div, 1, 3), "333333e-6");
        // 2/3 -> 0.666667
        assert_eq!(eval(NumFunction::Div, 2, 3), "666667e-6");
    }

    #[test]
    fn multiplication_does_not_rescale_twice() {
        // 0.1 (scale 1) * 0.0000000000001 (scale 13) -> scale 13, value 0
        let left = i256::from_i128(1);
        let right = i256::from_i128(1);
        assert_eq!(
            decimal_op(NumFunction::Mul, left, 1, right, 13, 13).expect("mul"),
            i256::ZERO
        );
        // 3.500000 * 2 -> 7.000000 at scale 6
        assert_eq!(
            decimal_op(
                NumFunction::Mul,
                i256::from_i128(3_500_000),
                6,
                i256::from_i128(2),
                0,
                6
            )
            .expect("mul"),
            i256::from_i128(7_000_000)
        );
        // Capped scale rounds half away from zero: 0.15 * 0.15 at scale 2.
        assert_eq!(
            decimal_op(
                NumFunction::Mul,
                i256::from_i128(15),
                2,
                i256::from_i128(15),
                2,
                2
            )
            .expect("mul"),
            i256::from_i128(2)
        );
    }

    #[test]
    fn integer_operators_keep_scale_zero() {
        assert_eq!(eval(NumFunction::Add, 1, 2), "3e-0");
        assert_eq!(eval(NumFunction::Sub, 1, 2), "-1e-0");
        assert_eq!(eval(NumFunction::Mul, 7, 6), "42e-0");
        // Remainder follows the dividend's sign.
        assert_eq!(eval(NumFunction::Mod, -3, 2), "-1e-0");
    }
}

// ---------------------------------------------------------------------------
// Single-purpose numeric functions (phase 3)
// ---------------------------------------------------------------------------

/// Numeric functions that are not binary arithmetic operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum NumScalar {
    Sign,
    Square,
    Factorial,
    Div0,
    Div0Null,
    WidthBucket,
    Ln,
    Log,
}

impl NumScalar {
    fn name(self) -> &'static str {
        match self {
            Self::Sign => "sf_num_sign",
            Self::Square => "sf_num_square",
            Self::Factorial => "sf_num_factorial",
            Self::Div0 => "sf_num_div0",
            Self::Div0Null => "sf_num_div0null",
            Self::WidthBucket => "sf_num_width_bucket",
            Self::Ln => "sf_num_ln",
            Self::Log => "sf_num_log",
        }
    }

    pub(crate) fn arity(self) -> usize {
        match self {
            Self::Log | Self::Div0 | Self::Div0Null => 2,
            Self::WidthBucket => 4,
            _ => 1,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct NumScalarUdf {
    pub function: NumScalar,
}

impl NumScalarUdf {
    fn result_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        let first = arg_types.first().ok_or_else(|| {
            DataFusionError::Plan(format!("{} needs arguments", self.function.name()))
        })?;
        Ok(match self.function {
            // Snowflake documents SQUARE as FLOAT (unless DECFLOAT).
            NumScalar::Square => DataType::Float64,
            // Live Snowflake reports NUMBER(37,0): 33! is the largest value that
            // fits and it has 37 digits.
            NumScalar::Factorial => DataType::Decimal128(37, 0),
            // WIDTH_BUCKET returns an integer; NUMBER(38,0) is the fixed-point form.
            NumScalar::WidthBucket => DataType::Decimal128(crate::model::types::MAX_PRECISION, 0),
            NumScalar::Ln | NumScalar::Log => DataType::Float64,
            // Live Snowflake reports `NUMBER(2,0)` for a fixed-point input
            // (whatever its precision) and `FLOAT` for a float one; the values
            // are only -1 / 0 / 1, so two digits are enough.
            NumScalar::Sign => match operand(first)? {
                Operand::Float => DataType::Float64,
                _ => DataType::Decimal128(2, 0),
            },
            NumScalar::Div0 | NumScalar::Div0Null => {
                let second = arg_types.get(1).ok_or_else(|| {
                    DataFusionError::Plan(format!("{} needs two arguments", self.function.name()))
                })?;
                return result_type(NumFunction::Div, first, second);
            }
        })
    }
}

impl ScalarUDFImpl for NumScalarUdf {
    fn name(&self) -> &str {
        self.function.name()
    }

    fn signature(&self) -> &Signature {
        &VARIADIC
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        if arg_types.len() != self.function.arity() {
            return Err(DataFusionError::Plan(format!(
                "{} expects {} argument(s), got {}",
                self.function.name(),
                self.function.arity(),
                arg_types.len()
            )));
        }
        self.result_type(arg_types)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let length = args.number_rows;
        let types: Vec<DataType> = arrays
            .iter()
            .map(|array| array.data_type().clone())
            .collect();
        match self.result_type(&types)? {
            DataType::Float64 => self.invoke_float(&arrays, length),
            DataType::Decimal128(precision, scale) => {
                self.invoke_decimal(&arrays, length, precision, scale)
            }
            other => Err(DataFusionError::Plan(format!(
                "unsupported result type {other}"
            ))),
        }
    }
}

impl NumScalarUdf {
    fn invoke_float(&self, arrays: &[ArrayRef], length: usize) -> Result<ColumnarValue> {
        let first = float_values(&arrays[0])?;
        let second = match self.function {
            NumScalar::Log | NumScalar::Div0 | NumScalar::Div0Null => {
                Some(float_values(&arrays[1])?)
            }
            _ => None,
        };
        let mut output = Vec::with_capacity(length);
        for index in 0..length {
            let value = first[index];
            let result = match self.function {
                NumScalar::Square => value.map(|value| value * value),
                NumScalar::Sign => value.map(f64::signum),
                NumScalar::Ln => match value {
                    Some(value) if value > 0.0 => Some(value.ln()),
                    Some(value) => {
                        return Err(
                            EmulatorError::Sql(format!("Invalid argument to LN: {value}")).into(),
                        );
                    }
                    None => None,
                },
                NumScalar::Log => {
                    // Snowflake's order is LOG(base, expr).
                    let base = value;
                    let value = second.as_ref().and_then(|values| values[index]);
                    match (base, value) {
                        (Some(base), Some(value)) => {
                            if base <= 0.0 || base == 1.0 {
                                return Err(EmulatorError::Sql(format!(
                                    "Invalid base to LOG: {base}"
                                ))
                                .into());
                            }
                            if value <= 0.0 {
                                return Err(EmulatorError::Sql(format!(
                                    "Invalid argument to LOG: {value}"
                                ))
                                .into());
                            }
                            Some(value.ln() / base.ln())
                        }
                        _ => None,
                    }
                }
                NumScalar::Div0 | NumScalar::Div0Null => {
                    let divisor = second.as_ref().and_then(|values| values[index]);
                    match (value, divisor) {
                        (Some(_), Some(0.0)) | (Some(_), None)
                            if matches!(self.function, NumScalar::Div0Null) =>
                        {
                            Some(0.0)
                        }
                        (Some(_), Some(0.0)) => Some(0.0),
                        (Some(_), None) => None,
                        (Some(value), Some(divisor)) => {
                            float_op(NumFunction::Div, value, divisor).ok()
                        }
                        (None, _) => None,
                    }
                }
                _ => unreachable!("decimal-only scalar in the float path"),
            };
            output.push(result);
        }
        Ok(ColumnarValue::Array(Arc::new(Float64Array::from(output))))
    }

    fn invoke_decimal(
        &self,
        arrays: &[ArrayRef],
        length: usize,
        precision: u8,
        scale: i8,
    ) -> Result<ColumnarValue> {
        let (first, first_scale) = decimal_values(&arrays[0])?;
        let mut output: Vec<Option<i256>> = Vec::with_capacity(length);
        match self.function {
            NumScalar::Sign => {
                let _ = first_scale;
                for value in first {
                    output.push(value.map(|value| match value.cmp(&0) {
                        std::cmp::Ordering::Greater => i256::from_i128(1),
                        std::cmp::Ordering::Less => i256::from_i128(-1),
                        std::cmp::Ordering::Equal => i256::ZERO,
                    }));
                }
            }
            NumScalar::Factorial => {
                for value in first {
                    let Some(value) = value else {
                        output.push(None);
                        continue;
                    };
                    if value < 0 {
                        return Err(EmulatorError::NumericArgumentOutOfRange(format!(
                            "Input of factorial function can't be negative. {value} is invalid."
                        ))
                        .into());
                    }
                    if value > 33 {
                        return Err(EmulatorError::NumericArgumentOutOfRange(format!(
                            "{value} is too large for factorial function."
                        ))
                        .into());
                    }
                    let mut result: i128 = 1;
                    for factor in 1..=value {
                        result = result
                            .checked_mul(factor)
                            .ok_or_else(|| EmulatorError::NumberOutOfRange("FACTORIAL".into()))?;
                    }
                    output.push(Some(i256::from_i128(result)));
                }
            }
            NumScalar::Div0 | NumScalar::Div0Null => {
                let (second, second_scale) = decimal_values(&arrays[1])?;
                let output_scale = scale.max(0) as u8;
                for index in 0..length {
                    let (Some(left), right) = (first[index], second[index]) else {
                        output.push(None);
                        continue;
                    };
                    let value = match right {
                        None if matches!(self.function, NumScalar::Div0Null) => i256::ZERO,
                        None => {
                            output.push(None);
                            continue;
                        }
                        Some(0) => i256::ZERO,
                        Some(right) => decimal_op(
                            NumFunction::Div,
                            i256::from_i128(left),
                            first_scale,
                            i256::from_i128(right),
                            second_scale,
                            output_scale,
                        )?,
                    };
                    output.push(Some(value));
                }
            }
            NumScalar::WidthBucket => {
                let (second, second_scale) = decimal_values(&arrays[1])?;
                let (third, third_scale) = decimal_values(&arrays[2])?;
                let (fourth, fourth_scale) = decimal_values(&arrays[3])?;
                let to_float = |value: Option<i128>, value_scale: u8| {
                    value.map(|value| value as f64 / 10f64.powi(i32::from(value_scale)))
                };
                for index in 0..length {
                    let value = to_float(first[index], first_scale);
                    let min = to_float(second[index], second_scale);
                    let max = to_float(third[index], third_scale);
                    let buckets = to_float(fourth[index], fourth_scale);
                    match (value, min, max, buckets) {
                        (Some(value), Some(min), Some(max), Some(buckets)) => {
                            let bucket = width_bucket(value, min, max, buckets)?;
                            output.push(Some(i256::from_i128(bucket as i128)));
                        }
                        _ => output.push(None),
                    }
                }
            }
            _ => unreachable!("float-only scalar in the decimal path"),
        }
        decimal_output(output, precision, scale)
    }
}

fn decimal_output(values: Vec<Option<i256>>, precision: u8, scale: i8) -> Result<ColumnarValue> {
    let limit = i256::from_i128(10i128.pow(u32::from(precision)));
    let mut output = Vec::with_capacity(values.len());
    for value in values {
        match value {
            None => output.push(None),
            Some(value) => {
                let magnitude = value.checked_abs().ok_or_else(overflow)?;
                if magnitude >= limit {
                    return Err(EmulatorError::NumberOutOfRange(value.to_string()).into());
                }
                output.push(value.to_i128());
            }
        }
    }
    let array = Decimal128Array::from(output)
        .with_precision_and_scale(precision, scale)
        .map_err(|error| DataFusionError::Execution(error.to_string()))?;
    Ok(ColumnarValue::Array(Arc::new(array)))
}

/// `WIDTH_BUCKET` with the documented range checks.
fn width_bucket(value: f64, min: f64, max: f64, buckets: f64) -> Result<f64> {
    if buckets.is_nan() || buckets < 1.0 || buckets.fract() != 0.0 {
        return Err(EmulatorError::Sql(format!(
            "WIDTH_BUCKET requires a positive integer bucket count, got {buckets}"
        ))
        .into());
    }
    if min == max {
        return Err(EmulatorError::Sql(
            "WIDTH_BUCKET range endpoints must not be equal".to_string(),
        )
        .into());
    }
    if value < min {
        return Ok(0.0);
    }
    if value >= max {
        return Ok(buckets + 1.0);
    }
    Ok(((value - min) / (max - min) * buckets).floor() + 1.0)
}

/// The Snowflake result type of a numeric function, for AST-level expression
/// typing (`CASE` branches, `TRY_CAST` source checks). Internal `sf_num_*`
/// names and the SQL spellings their rewrites replace are both covered.
pub(crate) fn function_type(name: &str) -> Option<crate::model::types::SnowflakeType> {
    use crate::model::types::SnowflakeType;
    let number = || SnowflakeType::Number {
        precision: crate::model::types::MAX_PRECISION,
        scale: 0,
    };
    Some(match name.to_ascii_lowercase().as_str() {
        "sf_num_add"
        | "sf_num_sub"
        | "sf_num_mul"
        | "sf_num_div"
        | "sf_num_mod"
        | "sf_num_round"
        | "sf_num_ceil"
        | "sf_num_floor"
        | "sf_num_trunc"
        | "sf_num_to_number"
        | "sf_num_try_to_number"
        | "sf_num_sign"
        | "sf_num_factorial"
        | "sf_num_div0"
        | "sf_num_div0null"
        | "sf_num_width_bucket"
        | "sf_num_bitand"
        | "sf_num_bitor"
        | "sf_num_bitxor"
        | "sf_num_bitnot"
        | "sf_num_bitshiftleft"
        | "sf_num_bitshiftright"
        | "sign"
        | "factorial"
        | "div0"
        | "div0null"
        | "width_bucket"
        | "mod"
        | "round"
        | "ceil"
        | "floor"
        | "trunc"
        | "truncate"
        | "abs"
        | "bitand"
        | "bitor"
        | "bitxor"
        | "bitnot"
        | "bitshiftleft"
        | "bitshiftright"
        | "to_number"
        | "to_decimal"
        | "to_numeric"
        | "try_to_number"
        | "try_to_decimal"
        | "try_to_numeric"
        | "as_number" => number(),
        "sf_num_random" | "random" => SnowflakeType::Number {
            precision: RANDOM_PRECISION,
            scale: 0,
        },
        "sf_num_square" | "sf_num_ln" | "sf_num_log" | "sf_num_normal" | "sf_num_uniform"
        | "square" | "ln" | "log" | "sqrt" | "cbrt" | "power" | "pow" | "exp" | "log10"
        | "log2" | "sin" | "cos" | "tan" | "asin" | "acos" | "atan" | "atan2" | "sinh" | "cosh"
        | "tanh" | "asinh" | "acosh" | "atanh" | "degrees" | "radians" | "pi" | "normal"
        | "uniform" => SnowflakeType::Float,
        "sf_num_bin" | "bin" => SnowflakeType::Text { length: None },
        "sf_num_is_integer" | "sf_num_is_decimal" | "sf_num_is_double" | "is_integer"
        | "is_decimal" | "is_double" | "is_real" => SnowflakeType::Boolean,
        _ => return None,
    })
}

pub(crate) fn scalar_udfs() -> Vec<ScalarUDF> {
    [
        NumScalar::Sign,
        NumScalar::Square,
        NumScalar::Factorial,
        NumScalar::Div0,
        NumScalar::Div0Null,
        NumScalar::WidthBucket,
        NumScalar::Ln,
        NumScalar::Log,
    ]
    .into_iter()
    .map(|function| ScalarUDF::new_from_impl(NumScalarUdf { function }))
    .collect()
}

// ---------------------------------------------------------------------------
// Scale-aware rounding (phase 4)
// ---------------------------------------------------------------------------

/// `ROUND`, `CEIL`, `FLOOR`, `TRUNC` — the functions whose output scale is
/// `clamp(scale_arg, 0, input_scale)` and whose output precision is the input's
/// (`ROUND`) or one digit more (`CEIL`/`FLOOR`/`TRUNC`, for the carry).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum NumRounding {
    Round,
    Ceil,
    Floor,
    Trunc,
}

impl NumRounding {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Round => "sf_num_round",
            Self::Ceil => "sf_num_ceil",
            Self::Floor => "sf_num_floor",
            Self::Trunc => "sf_num_trunc",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct NumRoundingUdf {
    pub function: NumRounding,
}

impl NumRoundingUdf {
    fn output_type(&self, input: &DataType, scale_argument: Option<i64>) -> Result<DataType> {
        match operand(input)? {
            Operand::Float => Ok(DataType::Float64),
            operand @ (Operand::Integer | Operand::Decimal(_, _)) => {
                let (precision, input_scale) = operand.precision_scale();
                let (precision, scale) =
                    num_semantics::rounding_output_type(precision, input_scale, scale_argument);
                Ok(DataType::Decimal128(precision.max(scale), scale as i8))
            }
        }
    }
}

impl ScalarUDFImpl for NumRoundingUdf {
    fn name(&self) -> &str {
        self.function.name()
    }

    fn signature(&self) -> &Signature {
        &VARIADIC
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        let input = arg_types.first().ok_or_else(|| {
            DataFusionError::Plan(format!("{} needs a value", self.function.name()))
        })?;
        self.output_type(input, None)
    }

    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> Result<datafusion::arrow::datatypes::FieldRef> {
        let input = args.arg_fields.first().ok_or_else(|| {
            DataFusionError::Plan(format!("{} needs a value", self.function.name()))
        })?;
        // Snowflake's output scale depends on the scale argument; when it is a
        // constant we can report the exact type.
        let scale = args
            .scalar_arguments
            .get(1)
            .and_then(|value| value.and_then(scalar_as_i64));
        Ok(Arc::new(datafusion::arrow::datatypes::Field::new(
            "ignored_name",
            self.output_type(input.data_type(), scale)?,
            true,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let length = args.number_rows;
        let mode = args
            .args
            .get(2)
            .and_then(scalar_text)
            .unwrap_or_else(|| "HALF_AWAY_FROM_ZERO".to_string());
        let half_to_even = mode.eq_ignore_ascii_case("HALF_TO_EVEN");
        match args.return_field.data_type() {
            DataType::Float64 => {
                let values = float_values(&arrays[0])?;
                let scales = value_list(&arrays[1])?;
                let mut output = Vec::with_capacity(length);
                for index in 0..length {
                    output.push(match (values[index], scales[index]) {
                        (Some(value), Some(scale)) => {
                            Some(float_round(self.function, value, scale, half_to_even))
                        }
                        _ => None,
                    });
                }
                Ok(ColumnarValue::Array(Arc::new(Float64Array::from(output))))
            }
            DataType::Decimal128(precision, scale) => {
                let (values, input_scale) = decimal_values(&arrays[0])?;
                let scales = value_list(&arrays[1])?;
                let mut output = Vec::with_capacity(length);
                for index in 0..length {
                    let (Some(value), Some(argument)) = (values[index], scales[index]) else {
                        output.push(None);
                        continue;
                    };
                    let rounded = round_decimal(
                        self.function,
                        i256::from_i128(value),
                        input_scale,
                        argument,
                        half_to_even,
                    )?;
                    // A non-constant scale argument declares the *input* scale
                    // (Snowflake: "if the input scale isn't constant, the
                    // returned type's scale is the same as the input
                    // expression's"), so the rounded integer has to be put back
                    // at that scale.
                    let actual = argument.clamp(0, i128::from(input_scale)) as u8;
                    output.push(Some(present_at_scale(rounded, actual, *scale as u8)?));
                }
                decimal_output(output, *precision, *scale)
            }
            other => Err(DataFusionError::Plan(format!(
                "unsupported result type {other}"
            ))),
        }
    }
}

fn scalar_as_i64(value: &datafusion::common::ScalarValue) -> Option<i64> {
    use datafusion::common::ScalarValue;
    match value {
        ScalarValue::Int8(Some(value)) => Some(i64::from(*value)),
        ScalarValue::Int16(Some(value)) => Some(i64::from(*value)),
        ScalarValue::Int32(Some(value)) => Some(i64::from(*value)),
        ScalarValue::Int64(Some(value)) => Some(*value),
        ScalarValue::UInt8(Some(value)) => Some(i64::from(*value)),
        ScalarValue::UInt16(Some(value)) => Some(i64::from(*value)),
        ScalarValue::UInt32(Some(value)) => Some(i64::from(*value)),
        ScalarValue::UInt64(Some(value)) => i64::try_from(*value).ok(),
        ScalarValue::Decimal128(Some(value), _, scale) => {
            let divisor = 10i128.checked_pow(u32::try_from(*scale).ok()?)?;
            i64::try_from(*value / divisor).ok()
        }
        _ => None,
    }
}

fn scalar_text(value: &ColumnarValue) -> Option<String> {
    match value {
        ColumnarValue::Scalar(datafusion::common::ScalarValue::Utf8(Some(text))) => {
            Some(text.clone())
        }
        ColumnarValue::Scalar(datafusion::common::ScalarValue::Utf8View(Some(text))) => {
            Some(text.to_string())
        }
        ColumnarValue::Array(array) => array
            .as_any()
            .downcast_ref::<datafusion::arrow::array::StringArray>()
            .and_then(|values| values.is_valid(0).then(|| values.value(0).to_string())),
        _ => None,
    }
}

/// The scale argument per row.
fn value_list(array: &ArrayRef) -> Result<Vec<Option<i128>>> {
    Ok(decimal_values(array)?.0)
}

fn float_round(function: NumRounding, value: f64, scale: i128, half_to_even: bool) -> f64 {
    let Ok(scale) = i32::try_from(scale) else {
        return value;
    };
    let factor = 10f64.powi(scale);
    let scaled = value * factor;
    let rounded = match function {
        NumRounding::Round if half_to_even => scaled.round_ties_even(),
        NumRounding::Round => scaled.round(),
        NumRounding::Ceil => scaled.ceil(),
        NumRounding::Floor => scaled.floor(),
        NumRounding::Trunc => scaled.trunc(),
    };
    rounded / factor
}

/// Re-express an unscaled value from `actual` scale at `declared` scale.
fn present_at_scale(value: i256, actual: u8, declared: u8) -> Result<i256> {
    if declared == actual {
        return Ok(value);
    }
    if declared > actual {
        return scale_up(value, u32::from(declared - actual));
    }
    let divisor = power_of_ten(u32::from(actual - declared))?;
    value.checked_div(divisor).ok_or_else(|| overflow().into())
}

/// Round an unscaled value written at `input_scale` to the position `argument`
/// (which may be negative) and return it at the output scale
/// `clamp(argument, 0, input_scale)`.
fn round_decimal(
    function: NumRounding,
    value: i256,
    input_scale: u8,
    argument: i128,
    half_to_even: bool,
) -> Result<i256> {
    let shift = i128::from(input_scale) - argument;
    if shift <= 0 {
        // The requested scale is at or above the input's: nothing to remove.
        return Ok(value);
    }
    let shift = u32::try_from(shift).map_err(|_| overflow())?;
    let divisor = power_of_ten(shift)?;
    let quotient = value.checked_div(divisor).ok_or_else(overflow)?;
    let remainder = value.checked_rem(divisor).ok_or_else(overflow)?;
    if remainder == i256::ZERO {
        return Ok(quotient);
    }
    let magnitude = remainder.checked_abs().ok_or_else(overflow)?;
    let negative = value < i256::ZERO;
    let away = i256::from_i128(if negative { -1 } else { 1 });
    let adjust = match function {
        NumRounding::Trunc => false,
        NumRounding::Ceil => !negative,
        NumRounding::Floor => negative,
        NumRounding::Round => {
            let twice = magnitude
                .checked_mul(i256::from_i128(2))
                .ok_or_else(overflow)?;
            if twice != divisor {
                twice > divisor
            } else if half_to_even {
                quotient.checked_rem(i256::from_i128(2)) != Some(i256::ZERO)
            } else {
                true
            }
        }
    };
    let rounded = if adjust {
        quotient.checked_add(away).ok_or_else(overflow)?
    } else {
        quotient
    };
    // A negative rounding position leaves the quotient in units of 10^|arg|;
    // the output scale is 0 there, so put the zeros back.
    if argument < 0 {
        let zeros = u32::try_from(-argument).map_err(|_| overflow())?;
        return scale_up(rounded, zeros);
    }
    Ok(rounded)
}

pub(crate) fn rounding_udfs() -> Vec<ScalarUDF> {
    [
        NumRounding::Round,
        NumRounding::Ceil,
        NumRounding::Floor,
        NumRounding::Trunc,
    ]
    .into_iter()
    .map(|function| ScalarUDF::new_from_impl(NumRoundingUdf { function }))
    .collect()
}

#[cfg(test)]
mod rounding_tests {
    use super::*;

    fn round(
        function: NumRounding,
        value: i128,
        input_scale: u8,
        argument: i128,
        half_to_even: bool,
    ) -> i128 {
        round_decimal(
            function,
            i256::from_i128(value),
            input_scale,
            argument,
            half_to_even,
        )
        .expect("round")
        .to_i128()
        .expect("fits")
    }

    #[test]
    fn round_halves_away_from_zero() {
        // 2.5 at scale 1 -> 3
        assert_eq!(round(NumRounding::Round, 25, 1, 0, false), 3);
        // -2.5 -> -3
        assert_eq!(round(NumRounding::Round, -25, 1, 0, false), -3);
        // half to even: 2.5 -> 2, 3.5 -> 4
        assert_eq!(round(NumRounding::Round, 25, 1, 0, true), 2);
        assert_eq!(round(NumRounding::Round, 35, 1, 0, true), 4);
        // 135.135 at scale 3, round to 1 -> 135.1
        assert_eq!(round(NumRounding::Round, 135135, 3, 1, false), 1351);
        // 33.33 at scale 2 rounded to -1 -> 30
        assert_eq!(round(NumRounding::Round, 3333, 2, -1, false), 30);
        // A scale above the input scale has no effect.
        assert_eq!(round(NumRounding::Round, 135135, 3, 50, false), 135135);
    }

    #[test]
    fn rounded_value_is_presented_at_the_declared_scale() {
        // ROUND(1.2345, 2): rounded at scale 2 -> 123; a non-constant scale
        // declares scale 4, so it must be presented as 12300 (1.2300), not 123.
        assert_eq!(
            present_at_scale(i256::from_i128(123), 2, 4).expect("present"),
            i256::from_i128(12300)
        );
        // ROUND(1234.5, -2): 1200 at scale 0, declared scale 1 -> 12000.
        assert_eq!(
            present_at_scale(i256::from_i128(1200), 0, 1).expect("present"),
            i256::from_i128(12000)
        );
        assert_eq!(
            present_at_scale(i256::from_i128(12300), 4, 4).expect("present"),
            i256::from_i128(12300)
        );
    }

    #[test]
    fn variant_numbers_are_classified_from_raw_json() {
        assert!(matches!(
            classify_variant_number("-17"),
            Some(VariantNumber::Integer)
        ));
        assert!(matches!(
            classify_variant_number("123.12"),
            Some(VariantNumber::Decimal)
        ));
        // The class follows the canonical spelling, which resolves an exponent
        // (`1.912e+2` is `191.2`). Live keeps a binary double instead; see
        // docs/semi-structured-types.md, "Remaining deviations".
        assert!(matches!(
            classify_variant_number("1.912e+2"),
            Some(VariantNumber::Decimal)
        ));
        assert!(matches!(
            classify_variant_number("1e0"),
            Some(VariantNumber::Integer)
        ));
        for not_a_number in ["true", "false", "null", "\"abc\"", "[1]", "{}", "abc", ""] {
            assert!(
                classify_variant_number(not_a_number).is_none(),
                "{not_a_number}"
            );
        }
    }

    #[test]
    fn shift_direction_handles_the_extreme_negative_shift() {
        // `-i64::MIN` overflows; the result must be a clamp, not a panic.
        // A negative shift reverses direction: left by i64::MIN is a huge
        // right shift, which saturates to the sign, and vice versa.
        assert_eq!(
            shift_bits(NumBit::ShiftLeft, 1, i64::MIN).expect("shift"),
            0
        );
        assert_eq!(
            shift_bits(NumBit::ShiftLeft, -1, i64::MIN).expect("shift"),
            -1
        );
        assert_eq!(
            shift_bits(NumBit::ShiftRight, -1, i64::MIN).expect("shift"),
            0
        );
        assert_eq!(
            shift_bits(NumBit::ShiftRight, 1, i64::MIN).expect("shift"),
            0
        );
    }

    #[test]
    fn ceil_floor_trunc_directions() {
        // -1.9: ceil -> -1, floor -> -2, trunc -> -1 (all at scale 0)
        assert_eq!(round(NumRounding::Ceil, -19, 1, 0, false), -1);
        assert_eq!(round(NumRounding::Floor, -19, 1, 0, false), -2);
        assert_eq!(round(NumRounding::Trunc, -19, 1, 0, false), -1);
        // 1.9: ceil -> 2, floor -> 1, trunc -> 1
        assert_eq!(round(NumRounding::Ceil, 19, 1, 0, false), 2);
        assert_eq!(round(NumRounding::Floor, 19, 1, 0, false), 1);
        assert_eq!(round(NumRounding::Trunc, 19, 1, 0, false), 1);
        // 135.135 truncated at -2 -> 100
        assert_eq!(round(NumRounding::Trunc, 135135, 3, -2, false), 100);
    }
}

// ---------------------------------------------------------------------------
// Conversion functions (phase 6)
// ---------------------------------------------------------------------------

/// `TO_NUMBER` / `TO_DECIMAL` / `TO_NUMERIC` and their `TRY_` forms.
///
/// Snowflake's signature is `TO_NUMBER(expr [, format] [, precision [, scale]])`
/// with precision defaulting to 38 and scale to 0. The rewrite strips an empty
/// format and passes precision/scale positionally, so this UDF always takes
/// `(expr, precision, scale)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct NumToNumberUdf {
    pub fallible: bool,
}

impl NumToNumberUdf {
    fn name(&self) -> &'static str {
        if self.fallible {
            "sf_num_try_to_number"
        } else {
            "sf_num_to_number"
        }
    }

    /// Precision and scale from the constant arguments, defaulting to 38/0.
    fn precision_scale(&self, args: datafusion::logical_expr::ReturnFieldArgs) -> (u8, u8) {
        let precision = args
            .scalar_arguments
            .get(1)
            .and_then(|value| value.and_then(scalar_as_i64))
            .unwrap_or(i64::from(crate::model::types::MAX_PRECISION));
        let scale = args
            .scalar_arguments
            .get(2)
            .and_then(|value| value.and_then(scalar_as_i64))
            .unwrap_or(0);
        let precision = u8::try_from(precision).unwrap_or(crate::model::types::MAX_PRECISION);
        let precision = precision.clamp(1, crate::model::types::MAX_PRECISION);
        let scale = u8::try_from(scale).unwrap_or(0);
        (precision, scale.min(precision))
    }
}

impl ScalarUDFImpl for NumToNumberUdf {
    fn name(&self) -> &str {
        self.name()
    }

    fn signature(&self) -> &Signature {
        &VARIADIC
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Decimal128(crate::model::types::MAX_PRECISION, 0))
    }

    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> Result<datafusion::arrow::datatypes::FieldRef> {
        let (precision, scale) = self.precision_scale(args);
        Ok(Arc::new(datafusion::arrow::datatypes::Field::new(
            "ignored_name",
            DataType::Decimal128(precision, scale as i8),
            true,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let (precision, scale) = match args.return_field.data_type() {
            DataType::Decimal128(precision, scale) => (*precision, (*scale).max(0) as u8),
            _ => (crate::model::types::MAX_PRECISION, 0),
        };
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let length = args.number_rows;
        let texts = text_values(&arrays[0])?;
        // `TO_NUMBER(expr, format, …)` carries the validated mask as a fourth,
        // encoded scalar argument.
        let mask = args
            .args
            .get(3)
            .and_then(scalar_text)
            .and_then(|encoded| crate::engine::num_format::NumberMask::decode(&encoded));
        let mut output = Vec::with_capacity(length);
        for text in texts.iter() {
            let Some(text) = text else {
                output.push(None);
                continue;
            };
            let text = match &mask {
                Some(mask) => match crate::engine::num_format::clean_input(mask, text) {
                    Some(cleaned) => cleaned,
                    None if self.fallible => {
                        output.push(None);
                        continue;
                    }
                    None => {
                        return Err(EmulatorError::InvalidNumber(text.clone()).into());
                    }
                },
                None => std::borrow::Cow::Borrowed(text.as_str()),
            };
            match crate::engine::json_udf::parse_decimal_outcome(&text, scale, precision) {
                crate::engine::json_udf::DecimalOutcome::Value(value) => output.push(Some(value)),
                crate::engine::json_udf::DecimalOutcome::OutOfRange if self.fallible => {
                    output.push(None)
                }
                crate::engine::json_udf::DecimalOutcome::Unrecognized if self.fallible => {
                    output.push(None)
                }
                crate::engine::json_udf::DecimalOutcome::OutOfRange => {
                    return Err(EmulatorError::NumericValueOutOfRange(format!("'{text}'")).into());
                }
                crate::engine::json_udf::DecimalOutcome::Unrecognized => {
                    return Err(EmulatorError::InvalidNumber(text.to_string()).into());
                }
            }
        }
        let array = Decimal128Array::from(output)
            .with_precision_and_scale(precision, scale as i8)
            .map_err(|error| DataFusionError::Execution(error.to_string()))?;
        Ok(ColumnarValue::Array(Arc::new(array)))
    }
}

/// A value's textual form, which is what every conversion path parses. VARIANT
/// is stored as JSON text here, so quoted strings are unwrapped and JSON
/// booleans/`null` map to 1/0/NULL.
fn text_values(array: &ArrayRef) -> Result<Vec<Option<String>>> {
    use datafusion::arrow::array::{BooleanArray, Float32Array, Float64Array, StringArray};
    if matches!(array.data_type(), DataType::Null) {
        return Ok(vec![None; array.len()]);
    }
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        return Ok((0..values.len())
            .map(|index| {
                if values.is_valid(index) {
                    normalise_variant_text(values.value(index))
                } else {
                    None
                }
            })
            .collect());
    }
    if let Some(values) = array.as_any().downcast_ref::<BooleanArray>() {
        return Ok((0..values.len())
            .map(|index| {
                values
                    .is_valid(index)
                    .then(|| if values.value(index) { "1" } else { "0" }.to_string())
            })
            .collect());
    }
    if let Some(values) = array.as_any().downcast_ref::<Float64Array>() {
        return Ok((0..values.len())
            .map(|index| {
                values
                    .is_valid(index)
                    .then(|| values.value(index).to_string())
            })
            .collect());
    }
    if let Some(values) = array.as_any().downcast_ref::<Float32Array>() {
        return Ok((0..values.len())
            .map(|index| {
                values
                    .is_valid(index)
                    .then(|| values.value(index).to_string())
            })
            .collect());
    }
    if let Some(values) = array.as_any().downcast_ref::<Decimal128Array>() {
        let scale = match array.data_type() {
            DataType::Decimal128(_, scale) => (*scale).max(0) as u32,
            _ => 0,
        };
        return Ok((0..values.len())
            .map(|index| {
                values
                    .is_valid(index)
                    .then(|| format_decimal(values.value(index), scale))
            })
            .collect());
    }
    // Integers: cast to a string via Arrow.
    let cast = cast(array, &DataType::Utf8)?;
    let values = cast.as_any().downcast_ref::<StringArray>().ok_or_else(|| {
        DataFusionError::Plan(format!("cannot convert {} to text", array.data_type()))
    })?;
    Ok((0..values.len())
        .map(|index| {
            values
                .is_valid(index)
                .then(|| values.value(index).to_string())
        })
        .collect())
}

fn format_decimal(value: i128, scale: u32) -> String {
    if scale == 0 {
        return value.to_string();
    }
    let divisor = 10i128.pow(scale);
    let sign = if value < 0 { "-" } else { "" };
    let magnitude = value.unsigned_abs();
    format!(
        "{sign}{}.{:0width$}",
        magnitude / divisor.unsigned_abs(),
        magnitude % divisor.unsigned_abs(),
        width = scale as usize
    )
}

/// The text a value holds, without the TO_NUMBER normalisation.
fn raw_text_values(array: &ArrayRef) -> Result<Vec<Option<String>>> {
    use datafusion::arrow::array::StringArray;
    if matches!(array.data_type(), DataType::Null) {
        return Ok(vec![None; array.len()]);
    }
    let cast = cast(array, &DataType::Utf8)?;
    let values = cast.as_any().downcast_ref::<StringArray>().ok_or_else(|| {
        DataFusionError::Plan(format!("cannot convert {} to text", array.data_type()))
    })?;
    Ok((0..values.len())
        .map(|index| {
            values
                .is_valid(index)
                .then(|| values.value(index).trim().to_string())
        })
        .collect())
}

/// VARIANT is JSON text: unwrap a quoted string, map `true`/`false`, and JSON
/// `null` to SQL NULL.
///
/// Whitespace is trimmed but nothing else is: a live account rejects `'- 0.1'`
/// with `100038 Numeric value '- 0.1' is not recognized` for `::NUMBER`,
/// `TO_NUMBER`, and `TO_NUMBER(TO_VARIANT('- 0.1'))` alike.
fn normalise_variant_text(text: &str) -> Option<String> {
    let trimmed = text.trim();
    if let Some(inner) = trimmed
        .strip_prefix('"')
        .and_then(|rest| rest.strip_suffix('"'))
    {
        return Some(inner.trim().to_string());
    }
    match trimmed {
        "true" => Some("1".to_string()),
        "false" => Some("0".to_string()),
        "null" => None,
        _ => Some(trimmed.to_string()),
    }
}

pub(crate) fn conversion_udfs() -> Vec<ScalarUDF> {
    [false, true]
        .into_iter()
        .map(|fallible| ScalarUDF::new_from_impl(NumToNumberUdf { fallible }))
        .collect()
}

impl NumToNumberUdf {
    pub(crate) fn udf_name(fallible: bool) -> &'static str {
        if fallible {
            "sf_num_try_to_number"
        } else {
            "sf_num_to_number"
        }
    }
}

// ---------------------------------------------------------------------------
// Bitwise functions, VARIANT type predicates and seeded data generation (6b)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum NumBit {
    And,
    Or,
    Xor,
    Not,
    ShiftLeft,
    ShiftRight,
    Bin,
}

impl NumBit {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::And => "sf_num_bitand",
            Self::Or => "sf_num_bitor",
            Self::Xor => "sf_num_bitxor",
            Self::Not => "sf_num_bitnot",
            Self::ShiftLeft => "sf_num_bitshiftleft",
            Self::ShiftRight => "sf_num_bitshiftright",
            Self::Bin => "sf_num_bin",
        }
    }

    pub(crate) fn from_sql_name(name: &str) -> Option<Self> {
        Some(match name {
            "BITAND" => Self::And,
            "BITOR" => Self::Or,
            "BITXOR" => Self::Xor,
            "BITNOT" => Self::Not,
            "BITSHIFTLEFT" => Self::ShiftLeft,
            "BITSHIFTRIGHT" => Self::ShiftRight,
            "BIN" => Self::Bin,
            _ => return Option::None,
        })
    }

    pub(crate) fn arity(self) -> usize {
        match self {
            Self::Not | Self::Bin => 1,
            _ => 2,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct NumBitUdf {
    pub function: NumBit,
}

impl ScalarUDFImpl for NumBitUdf {
    fn name(&self) -> &str {
        self.function.name()
    }

    fn signature(&self) -> &Signature {
        &VARIADIC
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(match self.function {
            NumBit::Bin => DataType::Utf8,
            _ => DataType::Decimal128(crate::model::types::MAX_PRECISION, 0),
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        if arrays.len() != self.function.arity() {
            return Err(DataFusionError::Plan(format!(
                "{} expects {} argument(s), got {}",
                self.function.name(),
                self.function.arity(),
                arrays.len()
            )));
        }
        let (left, _) = decimal_values(&arrays[0])?;
        let right = if self.function.arity() == 2 {
            Some(decimal_values(&arrays[1])?.0)
        } else {
            None
        };
        let length = args.number_rows;
        if matches!(self.function, NumBit::Bin) {
            let mut output: Vec<Option<String>> = Vec::with_capacity(length);
            for value in &left {
                output.push(match value {
                    Some(value) => Some(format!("{:b}", to_bit_integer(*value)?)),
                    None => None,
                });
            }
            return Ok(ColumnarValue::Array(Arc::new(
                datafusion::arrow::array::StringArray::from(output),
            )));
        }
        let mut output: Vec<Option<i128>> = Vec::with_capacity(length);
        for index in 0..length {
            let Some(value) = left[index] else {
                output.push(None);
                continue;
            };
            let value = to_bit_integer(value)?;
            let result = match self.function {
                NumBit::And | NumBit::Or | NumBit::Xor => {
                    let Some(other) = right.as_ref().and_then(|values| values[index]) else {
                        output.push(None);
                        continue;
                    };
                    let other = to_bit_integer(other)?;
                    match self.function {
                        NumBit::And => value & other,
                        NumBit::Or => value | other,
                        NumBit::Xor => value ^ other,
                        _ => unreachable!(),
                    }
                }
                NumBit::Not => !value,
                NumBit::ShiftLeft | NumBit::ShiftRight => {
                    let Some(other) = right.as_ref().and_then(|values| values[index]) else {
                        output.push(None);
                        continue;
                    };
                    let shift = to_bit_integer(other)?;
                    shift_bits(self.function, value, shift)?
                }
                NumBit::Bin => unreachable!(),
            };
            output.push(Some(i128::from(result)));
        }
        let array = Decimal128Array::from(output)
            .with_precision_and_scale(crate::model::types::MAX_PRECISION, 0)
            .map_err(|error| DataFusionError::Execution(error.to_string()))?;
        Ok(ColumnarValue::Array(Arc::new(array)))
    }
}

/// Bitwise functions are documented for integers; 64 bits is the widest
/// Snowflake's own operators cover.
fn to_bit_integer(value: i128) -> Result<i64> {
    i64::try_from(value).map_err(|_| {
        EmulatorError::NumberOutOfRange(format!("{value} does not fit a 64-bit integer")).into()
    })
}

fn shift_bits(function: NumBit, value: i64, shift: i64) -> Result<i64> {
    // A negative shift moves the other way, like `<<` with a signed count.
    let (function, shift) = if shift < 0 {
        let opposite = match function {
            NumBit::ShiftLeft => NumBit::ShiftRight,
            _ => NumBit::ShiftLeft,
        };
        // `-i64::MIN` overflows; any magnitude that large shifts everything out.
        (opposite, shift.checked_neg().unwrap_or(i64::MAX))
    } else {
        (function, shift)
    };
    if shift >= 64 {
        return Ok(match function {
            NumBit::ShiftLeft => 0,
            _ => {
                if value < 0 {
                    -1
                } else {
                    0
                }
            }
        });
    }
    Ok(match function {
        NumBit::ShiftLeft => ((value as u64) << shift) as i64,
        _ => value >> shift,
    })
}

/// `IS_INTEGER` / `IS_DECIMAL` / `IS_DOUBLE` on a VARIANT value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum NumVariantType {
    Integer,
    Decimal,
    Double,
}

impl NumVariantType {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Integer => "sf_num_is_integer",
            Self::Decimal => "sf_num_is_decimal",
            Self::Double => "sf_num_is_double",
        }
    }

    pub(crate) fn from_sql_name(name: &str) -> Option<Self> {
        Some(match name {
            "IS_INTEGER" => Self::Integer,
            "IS_DECIMAL" => Self::Decimal,
            "IS_DOUBLE" | "IS_REAL" => Self::Double,
            _ => return Option::None,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct NumVariantTypeUdf {
    pub function: NumVariantType,
}

impl ScalarUDFImpl for NumVariantTypeUdf {
    fn name(&self) -> &str {
        self.function.name()
    }

    fn signature(&self) -> &Signature {
        &VARIADIC
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        // Classify the raw VARIANT text: the TO_NUMBER normalisation below
        // rewrites JSON `true`/`false` to 1/0, which would make the predicates
        // report a boolean as an integer.
        let texts = raw_text_values(&arrays[0])?;
        let mut output: Vec<Option<bool>> = Vec::with_capacity(args.number_rows);
        for text in &texts {
            let Some(text) = text else {
                output.push(None);
                continue;
            };
            output.push(Some(match classify_variant_number(text) {
                // The predicates widen towards the more general numeric type: an
                // INTEGER is also a DECIMAL and a DOUBLE, and a DECIMAL is also
                // a DOUBLE [docs: `functions/is`, example table].
                Some(VariantNumber::Integer) => matches!(
                    self.function,
                    NumVariantType::Integer | NumVariantType::Decimal | NumVariantType::Double
                ),
                Some(VariantNumber::Decimal) => matches!(
                    self.function,
                    NumVariantType::Decimal | NumVariantType::Double
                ),
                Some(VariantNumber::Double) => matches!(self.function, NumVariantType::Double),
                None => false,
            }));
        }
        Ok(ColumnarValue::Array(Arc::new(
            datafusion::arrow::array::BooleanArray::from(output),
        )))
    }
}

enum VariantNumber {
    Integer,
    Decimal,
    Double,
}

/// Classify the JSON text a VARIANT holds.
///
/// The class has one owner, [`crate::model::json::number_kind`], which follows
/// the *canonical* number spelling: an exponent is resolved, so `1e0` is the
/// integer `1` and `1.5e-3` is the decimal `0.0015`. (Live Snowflake keeps a
/// binary double and reports `DOUBLE` for those; see
/// `docs/semi-structured-types.md`, "Remaining deviations".) Quoted strings,
/// booleans and `null` are not numbers.
fn classify_variant_number(text: &str) -> Option<VariantNumber> {
    use crate::model::json::{self, NumberKind};
    let value = json::try_parse(text.trim())?;
    Some(match json::number_kind(&value)? {
        NumberKind::Integer => VariantNumber::Integer,
        NumberKind::Decimal => VariantNumber::Decimal,
        NumberKind::Double => VariantNumber::Double,
    })
}

/// `NORMAL`, `UNIFORM` and `RANDOM`, seeded so a `gen` argument reproduces its
/// sequence. `RANDOM` returns a signed 64-bit integer; the other two generate
/// FLOATs (and `UNIFORM` an integer when both bounds are integers).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum NumDataGen {
    Normal,
    Uniform,
    Random,
}

impl NumDataGen {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Normal => "sf_num_normal",
            Self::Uniform => "sf_num_uniform",
            Self::Random => "sf_num_random",
        }
    }

    pub(crate) fn from_sql_name(name: &str) -> Option<Self> {
        Some(match name {
            "NORMAL" => Self::Normal,
            "UNIFORM" => Self::Uniform,
            "RANDOM" => Self::Random,
            _ => return Option::None,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct NumDataGenUdf {
    pub function: NumDataGen,
}

impl ScalarUDFImpl for NumDataGenUdf {
    fn name(&self) -> &str {
        self.function.name()
    }

    fn signature(&self) -> &Signature {
        if matches!(self.function, NumDataGen::Random) {
            &RANDOM_SIGNATURE
        } else {
            &VARIADIC
        }
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        if matches!(self.function, NumDataGen::Random) {
            return Ok(DataType::Decimal128(RANDOM_PRECISION, 0));
        }
        // UNIFORM returns an integer when both bounds are integers.
        if matches!(self.function, NumDataGen::Uniform)
            && arg_types.len() >= 2
            && arg_types[..2].iter().all(is_integer_type)
        {
            return Ok(DataType::Decimal128(crate::model::types::MAX_PRECISION, 0));
        }
        Ok(DataType::Float64)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if matches!(self.function, NumDataGen::Random) {
            return invoke_random(args);
        }
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let length = args.number_rows;
        let first = float_values(&arrays[0])?;
        let second = float_values(&arrays[1])?;
        let seed = arrays.get(2).map(float_values).transpose()?;
        let integral = matches!(args.return_field.data_type(), DataType::Decimal128(..));
        let mut values = Vec::with_capacity(length);
        let mut floats = Vec::with_capacity(length);
        for index in 0..length {
            let (Some(first), Some(second)) = (first[index], second[index]) else {
                values.push(None);
                floats.push(None);
                continue;
            };
            let mut generator = SplitMix64::new(seed_from(seed.as_ref(), index));
            let value = match self.function {
                NumDataGen::Uniform => {
                    let unit = generator.next_unit();
                    if integral {
                        let low = first.ceil();
                        let high = second.floor();
                        if high < low {
                            values.push(None);
                            floats.push(None);
                            continue;
                        }
                        let span = (high - low) as i128 + 1;
                        let pick = (unit * span as f64).floor() as i128;
                        values.push(Some(low as i128 + pick));
                        floats.push(None);
                        continue;
                    }
                    first + unit * (second - first)
                }
                NumDataGen::Normal => first + second * generator.next_normal(),
                NumDataGen::Random => unreachable!("RANDOM returns from invoke_random"),
            };
            values.push(None);
            floats.push(Some(value));
        }
        if integral {
            let array = Decimal128Array::from(values)
                .with_precision_and_scale(crate::model::types::MAX_PRECISION, 0)
                .map_err(|error| DataFusionError::Execution(error.to_string()))?;
            return Ok(ColumnarValue::Array(Arc::new(array)));
        }
        Ok(ColumnarValue::Array(Arc::new(Float64Array::from(floats))))
    }
}

/// Evaluate `RANDOM([seed])` as a signed 64-bit integer from splitmix64.
///
/// An unseeded call draws a fresh seed for every row; a seeded call derives the
/// value from `(seed, row)`, so two calls with the same seed in one row agree
/// while rows and repeated statement executions keep the same sequence.
fn invoke_random(args: ScalarFunctionArgs) -> Result<ColumnarValue> {
    let length = args.number_rows;
    let arrays = ColumnarValue::values_to_arrays(&args.args)?;
    let seeds = arrays.first().map(random_seeds).transpose()?;
    let row_numbers = arrays.get(1).map(random_seeds).transpose()?;
    let mut values = Vec::with_capacity(length);
    for index in 0..length {
        let value = match &seeds {
            Some(seeds) => {
                let seed = seeds
                    .get(index)
                    .or_else(|| seeds.first())
                    .copied()
                    .ok_or_else(|| {
                        DataFusionError::Internal("RANDOM seed column is empty".to_string())
                    })?;
                let row = row_numbers
                    .as_ref()
                    .and_then(|rows| rows.get(index).or_else(|| rows.first()).copied())
                    .map(|row| row as u64)
                    .unwrap_or(index as u64);
                seeded_random(seed, row)
            }
            None => SplitMix64::new(fresh_random_seed()).next_u64() as i64,
        };
        values.push(Some(i128::from(value)));
    }
    let array = Decimal128Array::from(values)
        .with_precision_and_scale(RANDOM_PRECISION, 0)
        .map_err(|error| DataFusionError::Execution(error.to_string()))?;
    Ok(ColumnarValue::Array(Arc::new(array)))
}

fn seeded_random(seed: i64, row: u64) -> i64 {
    let mixed = (seed as u64)
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .wrapping_add(row);
    SplitMix64::new(mixed).next_u64() as i64
}

/// A counter seeded from the clock so a process never draws the same sequence
/// twice, while distinct calls and rows inside one process cannot repeat.
fn fresh_random_seed() -> u64 {
    static FRESH_SEED: LazyLock<AtomicU64> = LazyLock::new(|| {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_nanos() as u64)
            .unwrap_or(0);
        AtomicU64::new(nanos)
    });
    FRESH_SEED.fetch_add(1, Ordering::Relaxed)
}

/// Convert the optional `RANDOM` seed argument to signed 64-bit integers.
///
/// A live account accepts any numeric seed or numeric text, rounds a fraction
/// half away from zero, refuses NULL, and names a non-numeric argument's type;
/// `functions/random` only states "integer" in prose.
fn random_seeds(array: &ArrayRef) -> Result<Vec<i64>> {
    let length = array.len();
    let mut seeds = Vec::with_capacity(length);
    match array.data_type() {
        DataType::Null => Err(EmulatorError::RandomSeedNull.into()),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            let values = cast(array, &DataType::Utf8)?;
            let values = values
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| invalid_random_seed_type(array.data_type()))?;
            for index in 0..length {
                if values.is_null(index) {
                    return Err(EmulatorError::RandomSeedNull.into());
                }
                seeds.push(parse_random_seed_text(values.value(index))?);
            }
            Ok(seeds)
        }
        DataType::Float32 | DataType::Float64 => {
            let values = cast(array, &DataType::Float64)?;
            let values = values.as_primitive::<Float64Type>();
            for index in 0..length {
                if values.is_null(index) {
                    return Err(EmulatorError::RandomSeedNull.into());
                }
                seeds.push(float_seed(values.value(index))?);
            }
            Ok(seeds)
        }
        DataType::Decimal128(_, scale) => {
            let values = array.as_primitive::<Decimal128Type>();
            for index in 0..length {
                if values.is_null(index) {
                    return Err(EmulatorError::RandomSeedNull.into());
                }
                seeds.push(decimal_seed(values.value(index), i32::from(*scale))?);
            }
            Ok(seeds)
        }
        other if is_integer_type(other) => {
            let (values, _) = decimal_values(array)?;
            for value in values {
                let value = value.ok_or(EmulatorError::RandomSeedNull)?;
                seeds.push(
                    i64::try_from(value)
                        .map_err(|_| EmulatorError::InvalidNumber(value.to_string()))?,
                );
            }
            Ok(seeds)
        }
        other => Err(invalid_random_seed_type(other).into()),
    }
}

fn invalid_random_seed_type(data_type: &DataType) -> EmulatorError {
    EmulatorError::InvalidArgumentTypes {
        function: "RANDOM".to_string(),
        types: format!(
            "({})",
            crate::model::types::snowflake_type_for_arrow(data_type)
                .map(|snowflake_type| snowflake_type.sql_type())
                .unwrap_or_else(|| data_type.to_string())
        ),
    }
}

fn parse_random_seed_text(text: &str) -> Result<i64> {
    let text = text.trim();
    match crate::engine::json_udf::parse_decimal_outcome(
        text,
        0,
        crate::model::types::MAX_PRECISION,
    ) {
        crate::engine::json_udf::DecimalOutcome::Value(value) => {
            i64::try_from(value).map_err(|_| EmulatorError::InvalidNumber(value.to_string()).into())
        }
        crate::engine::json_udf::DecimalOutcome::OutOfRange
        | crate::engine::json_udf::DecimalOutcome::Unrecognized => {
            Err(EmulatorError::InvalidNumber(text.to_string()).into())
        }
    }
}

fn decimal_seed(value: i128, scale: i32) -> Result<i64> {
    let rounded = rescale_seed(value, scale)
        .ok_or_else(|| EmulatorError::InvalidNumber(value.to_string()))?;
    i64::try_from(rounded).map_err(|_| EmulatorError::InvalidNumber(rounded.to_string()).into())
}

fn rescale_seed(value: i128, scale: i32) -> Option<i128> {
    if scale == 0 {
        return Some(value);
    }
    if scale > 0 {
        let divisor = 10i128.checked_pow(u32::try_from(scale).ok()?)?;
        let half = divisor / 2;
        let rounded = if value >= 0 {
            value.checked_add(half)?
        } else {
            value.checked_sub(half)?
        };
        Some(rounded / divisor)
    } else {
        let factor = 10i128.checked_pow(u32::try_from(-scale).ok()?)?;
        value.checked_mul(factor)
    }
}

fn float_seed(value: f64) -> Result<i64> {
    let rounded = value.round();
    if !rounded.is_finite() || rounded < i64::MIN as f64 || rounded >= 9223372036854775808.0 {
        return Err(EmulatorError::InvalidNumber(value.to_string()).into());
    }
    Ok(rounded as i64)
}

/// A deterministic seed: the `gen` argument's bits, or an arbitrary value when
/// the caller did not give one. Deterministic per (seed, row) so repeated
/// calls in one statement still differ.
fn seed_from(seed: Option<&Vec<Option<f64>>>, index: usize) -> u64 {
    let base = seed
        .and_then(|values| values.get(index).copied().flatten())
        .map(|value| value.to_bits())
        .unwrap_or_else(|| {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|duration| duration.as_nanos() as u64)
                .unwrap_or(0)
        });
    // Mix in the row so one seeded call per row is not the same number.
    base.wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .wrapping_add(index as u64)
}

/// splitmix64: tiny, deterministic, and good enough for a seeded emulator.
struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn next_unit(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }

    fn next_normal(&mut self) -> f64 {
        let u1 = self.next_unit().max(f64::MIN_POSITIVE);
        let u2 = self.next_unit();
        (-2.0 * u1.ln()).sqrt() * (2.0 * std::f64::consts::PI * u2).cos()
    }
}

pub(crate) fn extra_udfs() -> Vec<ScalarUDF> {
    let bits = [
        NumBit::And,
        NumBit::Or,
        NumBit::Xor,
        NumBit::Not,
        NumBit::ShiftLeft,
        NumBit::ShiftRight,
        NumBit::Bin,
    ]
    .into_iter()
    .map(|function| ScalarUDF::new_from_impl(NumBitUdf { function }));
    let types = [
        NumVariantType::Integer,
        NumVariantType::Decimal,
        NumVariantType::Double,
    ]
    .into_iter()
    .map(|function| ScalarUDF::new_from_impl(NumVariantTypeUdf { function }));
    let generators = [NumDataGen::Normal, NumDataGen::Uniform, NumDataGen::Random]
        .into_iter()
        .map(|function| ScalarUDF::new_from_impl(NumDataGenUdf { function }));
    bits.chain(types).chain(generators).collect()
}
