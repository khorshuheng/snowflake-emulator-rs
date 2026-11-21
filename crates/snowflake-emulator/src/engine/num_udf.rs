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

use std::sync::{Arc, LazyLock};

use datafusion::arrow::array::{Array, ArrayRef, AsArray, Decimal128Array, Float64Array};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Decimal128Type, i256};
use datafusion::common::Result;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

use crate::engine::num_semantics::{self, NumOp};
use crate::error::EmulatorError;

static VARIADIC: LazyLock<Signature> =
    LazyLock::new(|| Signature::variadic_any(Volatility::Immutable));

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
        [
            Self::Add,
            Self::Sub,
            Self::Mul,
            Self::Div,
            Self::Mod,
        ]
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
        let output_type = result_type(
            self.function,
            arrays[0].data_type(),
            arrays[1].data_type(),
        )?;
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

/// `sf_num_<op>(left, right)` as an AST expression.
pub(crate) fn binary_expr(
    function: NumFunction,
    left: datafusion::sql::sqlparser::ast::Expr,
    right: datafusion::sql::sqlparser::ast::Expr,
) -> datafusion::sql::sqlparser::ast::Expr {
    use datafusion::sql::sqlparser::ast::{
        Expr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList, FunctionArguments,
        Ident, ObjectName,
    };
    Expr::Function(Function {
        name: ObjectName::from(vec![Ident::new(function.name())]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: [left, right]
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
            decimal_op(NumFunction::Mul, i256::from_i128(3_500_000), 6, i256::from_i128(2), 0, 6)
                .expect("mul"),
            i256::from_i128(7_000_000)
        );
        // Capped scale rounds half away from zero: 0.15 * 0.15 at scale 2.
        assert_eq!(
            decimal_op(NumFunction::Mul, i256::from_i128(15), 2, i256::from_i128(15), 2, 2)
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
