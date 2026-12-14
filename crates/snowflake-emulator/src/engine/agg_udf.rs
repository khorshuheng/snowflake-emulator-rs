//! Snowflake aggregates that DataFusion does not provide, plus the wrapper that
//! applies Snowflake's implicit VARCHAR-to-number cast to an aggregate argument.
//!
//! Everything here is registered under an internal `sf_agg_*` name;
//! [`crate::engine::agg_rewrite`] maps the Snowflake spelling onto it. The rules
//! live in the doc pages cited per function, and the deviations are collected in
//! `docs/aggregate-functions.md`.
//!
//! State is JSON text in one `Utf8` field for every aggregate, so `merge_batch`
//! (window frames, multi-partition aggregation) has one shape to parse. Values
//! inside a state are written as the text Arrow displays them as and read back
//! by casting to the argument's own `DataType`, which keeps decimals, dates and
//! timestamps exact without a second type system here.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use datafusion::arrow::array::{Array, ArrayRef, Float64Array, StringArray};
use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::common::{Result, ScalarValue};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::format_state_name;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, ColumnarValue, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, Volatility,
};
use datafusion::physical_expr::PhysicalExpr;
use serde_json::{Number, Value};

use crate::engine::str_convert::parse_boolean;
use crate::error::EmulatorError;
use crate::model::types::SnowflakeType;

static IMMUTABLE: LazyLock<Signature> =
    LazyLock::new(|| Signature::variadic_any(Volatility::Immutable));

// ---------------------------------------------------------------------------
// Shared helpers
// ---------------------------------------------------------------------------

/// The text Arrow displays a cell as, or `None` for SQL NULL.
pub(crate) fn cell_text(array: &ArrayRef, row: usize) -> Option<String> {
    if matches!(array.data_type(), DataType::Null) || array.is_null(row) {
        return None;
    }
    array_value_to_string(array, row).ok()
}

/// Read a value written by [`cell_text`] back as a `ScalarValue` of `dtype`.
fn text_to_scalar(text: &str, dtype: &DataType) -> Option<ScalarValue> {
    if matches!(dtype, DataType::Null) {
        return Some(ScalarValue::Null);
    }
    let array: ArrayRef = Arc::new(StringArray::from(vec![text]));
    let casted = datafusion::arrow::compute::cast(&array, dtype).ok()?;
    ScalarValue::try_from_array(&casted, 0).ok()
}

/// A cell as a numeric value, matching Snowflake's implicit casts: numbers as
/// they are, booleans as `0`/`1`, and text parsed as a number (which is how the
/// docs describe the implicit VARCHAR cast of the numeric aggregates).
pub(crate) fn cell_f64(array: &ArrayRef, row: usize) -> Result<Option<f64>> {
    if matches!(array.data_type(), DataType::Null) || array.is_null(row) {
        return Ok(None);
    }
    let value = ScalarValue::try_from_array(array, row)?;
    if let ScalarValue::Utf8(Some(text))
    | ScalarValue::LargeUtf8(Some(text))
    | ScalarValue::Utf8View(Some(text)) = &value
    {
        let trimmed = text.trim();
        return trimmed
            .parse::<f64>()
            .map(Some)
            .map_err(|_| numeric_error(text));
    }
    match value.cast_to(&DataType::Float64)? {
        ScalarValue::Float64(value) => Ok(value),
        _ => Ok(None),
    }
}

/// A cell as a boolean: booleans as they are, numbers as "non-zero", and text
/// through `TO_BOOLEAN`'s accept list.
pub(crate) fn cell_bool(array: &ArrayRef, row: usize) -> Result<Option<bool>> {
    if matches!(array.data_type(), DataType::Null) || array.is_null(row) {
        return Ok(None);
    }
    let value = ScalarValue::try_from_array(array, row)?;
    if let ScalarValue::Utf8(Some(text))
    | ScalarValue::LargeUtf8(Some(text))
    | ScalarValue::Utf8View(Some(text)) = &value
    {
        return match parse_boolean(text) {
            Ok(value) => Ok(Some(value)),
            // The wire carries the code and SQLSTATE (`100037`/`22018`) next to
            // the message; the message itself is Snowflake's plain
            // "Boolean value … is not recognized", which is what a driver prints
            // *with* the code in front. Baking the prefix into the message
            // doubled it.
            Err(_) => Err(EmulatorError::InvalidBoolean(text.to_string()).into()),
        };
    }
    // Numbers are TRUE when they are not zero (`functions/booland_agg`); Arrow
    // has no decimal-to-boolean cast, so this is done on the value.
    if matches!(
        array.data_type(),
        DataType::Decimal128(..) | DataType::Decimal256(..)
    ) {
        return Ok(cell_f64(array, row)?.map(|value| value != 0.0));
    }
    match value.cast_to(&DataType::Boolean)? {
        ScalarValue::Boolean(value) => Ok(value),
        _ => match cell_f64(array, row)? {
            Some(value) => Ok(Some(value != 0.0)),
            None => Ok(None),
        },
    }
}

fn numeric_error(text: &str) -> DataFusionError {
    DataFusionError::Execution(format!(
        "100038 (22018): Numeric value '{text}' is not recognized"
    ))
}

/// The data type a numeric aggregate works on: text is read as a number
/// (`functions/avg`: "implicitly casts the input to floating point values"),
/// everything else keeps its own type.
fn numeric_arg(dtype: &DataType) -> DataType {
    match dtype {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => DataType::Float64,
        other => other.clone(),
    }
}

/// `s + 3`, the scale Snowflake declares for `MEDIAN` and `PERCENTILE_CONT` of a
/// fixed-point argument (`functions/median` prints `20.00000` for
/// `DECIMAL(10,2)`; `functions/percentile_cont` prints `10.00000`).
pub(crate) fn statistics_scale(scale: i8) -> u8 {
    (scale.max(0) as u8).saturating_add(3).min(37)
}

/// A decimal result from a computed `f64`, rounded half away from zero.
fn decimal_from_f64(value: f64, scale: u8) -> ScalarValue {
    let factor = 10f64.powi(scale as i32);
    let scaled = (value * factor).round();
    if !scaled.is_finite() || scaled.abs() >= 1e38 {
        return ScalarValue::Decimal128(None, 38, scale as i8);
    }
    ScalarValue::Decimal128(
        Some(scaled as i128),
        crate::model::types::MAX_PRECISION,
        scale as i8,
    )
}

fn state_value(text: &str) -> ScalarValue {
    ScalarValue::Utf8(Some(text.to_string()))
}

pub(crate) fn json_text(value: &Value) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| "null".to_string())
}

/// Evaluate an argument expression that the docs require to be a constant.
pub(crate) fn constant_scalar(expr: &Arc<dyn PhysicalExpr>) -> Option<ScalarValue> {
    let batch = RecordBatch::new_empty(Arc::new(Schema::empty()));
    match expr.evaluate(&batch).ok()? {
        ColumnarValue::Scalar(value) => Some(value),
        ColumnarValue::Array(array) if array.len() == 1 => {
            ScalarValue::try_from_array(&array, 0).ok()
        }
        _ => None,
    }
}

/// The percentile argument of `PERCENTILE_DISC`, which the docs require to be a
/// constant between `0.0` and `1.0`.
fn literal_percentile(expr: &Arc<dyn PhysicalExpr>) -> Result<f64> {
    let Some(value) = constant_scalar(expr) else {
        return Err(DataFusionError::Plan(
            "Percentile value for 'PERCENTILE_DISC' must be a literal".to_string(),
        ));
    };
    let percentile = match value.cast_to(&DataType::Float64)? {
        ScalarValue::Float64(Some(value)) => value,
        _ => {
            return Err(DataFusionError::Plan(
                "Percentile value for 'PERCENTILE_DISC' must be a literal".to_string(),
            ));
        }
    };
    if !(0.0..=1.0).contains(&percentile) {
        return Err(DataFusionError::Plan(format!(
            "Invalid percentile value {percentile}: the percentile must be between 0.0 and 1.0"
        )));
    }
    Ok(percentile)
}

// ---------------------------------------------------------------------------
// `sf_agg_numeric`: the implicit VARCHAR-to-number cast
// ---------------------------------------------------------------------------

/// Wrap an argument of one of the documented numeric aggregates.
///
/// `AVG`, `SUM`, `STDDEV` and the rest say "When passed a VARCHAR expression,
/// this function implicitly casts the input to floating point values"; DataFusion
/// rejects text outright. The wrapper is a no-op for every other type (its return
/// type is the argument's own), so wrapping unconditionally does not disturb the
/// arithmetic types the emulator already gets right.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct NumericArg;

impl ScalarUDFImpl for NumericArg {
    fn name(&self) -> &str {
        "sf_agg_numeric"
    }

    fn signature(&self) -> &Signature {
        &IMMUTABLE
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(match arg_types.first() {
            Some(dtype) => numeric_arg(dtype),
            None => DataType::Float64,
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let Some(argument) = args.args.first() else {
            return Ok(ColumnarValue::Scalar(ScalarValue::Float64(None)));
        };
        // Only text needs work; every other type passes through untouched.
        let needs_cast = matches!(
            argument.data_type(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        );
        if !needs_cast {
            return Ok(argument.clone());
        }
        match argument {
            ColumnarValue::Scalar(value) => {
                let (ScalarValue::Utf8(text)
                | ScalarValue::LargeUtf8(text)
                | ScalarValue::Utf8View(text)) = value
                else {
                    return Ok(ColumnarValue::Scalar(ScalarValue::Float64(None)));
                };
                let Some(text) = text else {
                    return Ok(ColumnarValue::Scalar(ScalarValue::Float64(None)));
                };
                Ok(ColumnarValue::Scalar(ScalarValue::Float64(Some(
                    text.trim()
                        .parse::<f64>()
                        .map_err(|_| numeric_error(text))?,
                ))))
            }
            ColumnarValue::Array(array) => {
                let mut values = Vec::with_capacity(array.len());
                for row in 0..array.len() {
                    values.push(match cell_text(array, row) {
                        Some(text) => Some(
                            text.trim()
                                .parse::<f64>()
                                .map_err(|_| numeric_error(&text))?,
                        ),
                        None => None,
                    });
                }
                Ok(ColumnarValue::Array(Arc::new(Float64Array::from(values))))
            }
        }
    }
}

// ---------------------------------------------------------------------------
// The aggregates
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[allow(
    clippy::enum_variant_names,
    reason = "the variants are named for the Snowflake aggregates they implement"
)]
pub enum Agg {
    CountIf,
    MaxBy,
    MinBy,
    Mode,
    PercentileDisc,
    Kurtosis,
    Skew,
    BoolAnd,
    BoolOr,
    BoolXor,
    BitAnd,
    BitOr,
    BitXor,
    ListAgg,
}

impl Agg {
    const ALL: [Agg; 14] = [
        Self::CountIf,
        Self::MaxBy,
        Self::MinBy,
        Self::Mode,
        Self::PercentileDisc,
        Self::Kurtosis,
        Self::Skew,
        Self::BoolAnd,
        Self::BoolOr,
        Self::BoolXor,
        Self::BitAnd,
        Self::BitOr,
        Self::BitXor,
        Self::ListAgg,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::CountIf => "sf_agg_count_if",
            Self::MaxBy => "sf_agg_max_by",
            Self::MinBy => "sf_agg_min_by",
            Self::Mode => "sf_agg_mode",
            Self::PercentileDisc => "sf_agg_percentile_disc",
            Self::Kurtosis => "sf_agg_kurtosis",
            Self::Skew => "sf_agg_skew",
            Self::BoolAnd => "sf_agg_bool_and",
            Self::BoolOr => "sf_agg_bool_or",
            Self::BoolXor => "sf_agg_bool_xor",
            Self::BitAnd => "sf_agg_bit_and",
            Self::BitOr => "sf_agg_bit_or",
            Self::BitXor => "sf_agg_bit_xor",
            Self::ListAgg => "sf_agg_listagg",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AggUdaf {
    pub function: Agg,
}

impl AggregateUDFImpl for AggUdaf {
    fn name(&self) -> &str {
        self.function.name()
    }

    fn signature(&self) -> &Signature {
        &IMMUTABLE
    }

    /// The numeric aggregates read text as a number; booleans, text and numbers
    /// are all accepted by `BIT*_AGG` and `BOOL*_AGG` and converted in the
    /// accumulator, so only the quantiles need a declared coercion.
    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        Ok(match self.function {
            // `PERCENTILE_DISC` is an ordered-set aggregate: the ordering
            // expression comes first and the percentile second.
            Agg::PercentileDisc => arg_types
                .iter()
                .enumerate()
                .map(|(index, dtype)| {
                    if index == 0 {
                        numeric_arg(dtype)
                    } else {
                        dtype.clone()
                    }
                })
                .collect(),
            Agg::Kurtosis | Agg::Skew => arg_types.iter().map(numeric_arg).collect(),
            _ => arg_types.to_vec(),
        })
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(match self.function {
            Agg::CountIf => DataType::Int64,
            // `MAX_BY(x, y[, k])`: the returned column's type, or an ARRAY when
            // `k` is given (`functions/max_by`).
            Agg::MaxBy | Agg::MinBy => match arg_types.len() {
                3 => DataType::Utf8,
                _ => arg_types.first().cloned().unwrap_or(DataType::Utf8),
            },
            Agg::Mode => arg_types.first().cloned().unwrap_or(DataType::Utf8),
            Agg::PercentileDisc => arg_types.first().cloned().unwrap_or(DataType::Utf8),
            // `functions/kurtosis`: DOUBLE for FLOAT input, DECIMAL otherwise;
            // the doc's example prints twelve decimals for both INTEGER and
            // DECIMAL(10,2) input.
            Agg::Kurtosis => match arg_types.first() {
                Some(dtype) if is_float(dtype) => DataType::Float64,
                _ => DataType::Decimal128(crate::model::types::MAX_PRECISION, 12),
            },
            Agg::Skew => DataType::Float64,
            Agg::BoolAnd | Agg::BoolOr | Agg::BoolXor => DataType::Boolean,
            // Live returns the *input's* integer width with scale 0:
            // `BITAND_AGG(NUMBER(10,0))` is `NUMBER(10,0)`, `BITAND_AGG(NUMBER(10,2))`
            // is `NUMBER(8,0)` and an `INT` (which is `NUMBER(38,0)`) stays 38.
            Agg::BitAnd | Agg::BitOr | Agg::BitXor => DataType::Decimal128(
                arg_types
                    .first()
                    .map(integer_digits)
                    .unwrap_or(crate::model::types::MAX_PRECISION),
                0,
            ),
            Agg::ListAgg => DataType::Utf8,
        })
    }

    /// `PERCENTILE_DISC` is documented with the ordered-set syntax,
    /// `PERCENTILE_DISC(p) WITHIN GROUP (ORDER BY expr)`, so DataFusion prepends
    /// the ordering expression to the argument list.
    fn supports_within_group_clause(&self) -> bool {
        matches!(self.function, Agg::PercentileDisc | Agg::ListAgg)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(
            format_state_name(args.name, "state"),
            DataType::Utf8,
            true,
        ))])
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let value_type = args
            .expr_fields
            .first()
            .map(|field| field.data_type().clone())
            .unwrap_or(DataType::Null);
        Ok(match self.function {
            Agg::CountIf => Box::new(CountIfAccumulator::default()),
            Agg::MaxBy | Agg::MinBy => {
                let by_type = args
                    .expr_fields
                    .get(1)
                    .map(|field| field.data_type().clone())
                    .unwrap_or(DataType::Null);
                let limit = match args.exprs.get(2) {
                    Some(expr) => Some(literal_count(expr, self.function)?),
                    None => None,
                };
                Box::new(ExtremesByAccumulator {
                    function: self.function,
                    value_type: value_type.clone(),
                    by_type,
                    limit,
                    pairs: Vec::new(),
                })
            }
            Agg::Mode => Box::new(ModeAccumulator {
                value_type: value_type.clone(),
                counts: HashMap::new(),
                order: Vec::new(),
            }),
            Agg::PercentileDisc => {
                let percentile = literal_percentile(args.exprs.get(1).ok_or_else(|| {
                    DataFusionError::Plan(
                        "PERCENTILE_DISC requires a percentile argument".to_string(),
                    )
                })?)?;
                let descending = args
                    .order_bys
                    .first()
                    .map(|ordering| ordering.options.descending)
                    .unwrap_or(false);
                Box::new(QuantileDiscAccumulator {
                    percentile: if descending {
                        1.0 - percentile
                    } else {
                        percentile
                    },
                    value_type: value_type.clone(),
                    values: Vec::new(),
                })
            }
            Agg::Kurtosis | Agg::Skew => Box::new(MomentsAccumulator {
                function: self.function,
                count: 0,
                sum1: 0.0,
                sum2: 0.0,
                sum3: 0.0,
                sum4: 0.0,
            }),
            Agg::BoolAnd | Agg::BoolOr | Agg::BoolXor => Box::new(BoolAccumulator {
                function: self.function,
                value: None,
                saw_value: false,
            }),
            Agg::BitAnd | Agg::BitOr | Agg::BitXor => Box::new(BitAccumulator {
                function: self.function,
                value: None,
                precision: args
                    .expr_fields
                    .first()
                    .map(|field| integer_digits(field.data_type()))
                    .unwrap_or(crate::model::types::MAX_PRECISION),
            }),
            Agg::ListAgg => {
                // With `WITHIN GROUP (ORDER BY …)` DataFusion prepends the
                // ordering expression, so the value and delimiter move up one.
                let value_index = usize::from(!args.order_bys.is_empty());
                Box::new(ListAggAccumulator {
                    distinct: args.is_distinct,
                    sort: args.order_bys.first().map(|ordering| ordering.options),
                    value_index,
                    key_type: if args.order_bys.is_empty() {
                        DataType::Null
                    } else {
                        args.expr_fields
                            .first()
                            .map(|field| field.data_type().clone())
                            .unwrap_or(DataType::Null)
                    },
                    delimiter: listagg_delimiter(&args, value_index + 1)?,
                    pairs: Vec::new(),
                    rows: 0,
                })
            }
        })
    }
}

fn is_float(dtype: &DataType) -> bool {
    matches!(
        dtype,
        DataType::Float16 | DataType::Float32 | DataType::Float64
    )
}

/// `MAX_BY(x, y, k)`: `k` must be a constant between 1 and 1000
/// (`functions/max_by`).
fn literal_count(expr: &Arc<dyn PhysicalExpr>, function: Agg) -> Result<usize> {
    let Some(value) = constant_scalar(expr) else {
        return Err(DataFusionError::Plan(
            "The maximum number of values to return must be a constant".to_string(),
        ));
    };
    let count = match value.cast_to(&DataType::Int64)? {
        ScalarValue::Int64(Some(value)) => value,
        _ => {
            return Err(DataFusionError::Plan(
                "The maximum number of values to return must be a constant".to_string(),
            ));
        }
    };
    if !(1..=1000).contains(&count) {
        return Err(DataFusionError::Plan(format!(
            "Invalid value {count} for the maximum number of values to return; \
             {} requires a positive constant no greater than 1000",
            function.name().to_uppercase()
        )));
    }
    Ok(count as usize)
}

// ---------------------------------------------------------------------------
// COUNT_IF
// ---------------------------------------------------------------------------

/// `functions/count_if`: the number of rows whose condition is TRUE. NULL and
/// FALSE do not count.
#[derive(Debug, Default)]
struct CountIfAccumulator {
    count: i64,
}

impl Accumulator for CountIfAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let Some(condition) = values.first() else {
            return Ok(());
        };
        for row in 0..condition.len() {
            if cell_bool(condition, row)? == Some(true) {
                self.count += 1;
            }
        }
        Ok(())
    }

    /// `COUNT_IF`'s running count is the SUM-like state: the rows leaving a
    /// sliding frame decrement exactly the rows `update_batch` counted.
    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let Some(condition) = values.first() else {
            return Ok(());
        };
        for row in 0..condition.len() {
            if cell_bool(condition, row)? == Some(true) {
                self.count -= 1;
            }
        }
        Ok(())
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::Int64(Some(self.count)))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![state_value(&json_text(&Value::from(self.count)))])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        for row in 0..states.first().map(|array| array.len()).unwrap_or(0) {
            let Some(text) = states.first().and_then(|array| cell_text(array, row)) else {
                continue;
            };
            if let Ok(Value::Number(number)) = serde_json::from_str::<Value>(&text) {
                self.count += number.as_i64().unwrap_or(0);
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// MAX_BY / MIN_BY
// ---------------------------------------------------------------------------

/// `functions/max_by`: the value of `x` on the row with the greatest (or least)
/// `y`. NULL `y` values are ignored, and a group whose `y` column is entirely
/// NULL yields NULL. With a third argument the result is an ARRAY of up to that
/// many values, ordered by `y`.
#[derive(Debug)]
struct ExtremesByAccumulator {
    function: Agg,
    value_type: DataType,
    by_type: DataType,
    limit: Option<usize>,
    pairs: Vec<(ScalarValue, ScalarValue)>,
}

/// Order two `by` values the way the aggregate wants them: `MAX_BY` sorts
/// descending, `MIN_BY` ascending.
fn extremes_order(function: Agg, left: &ScalarValue, right: &ScalarValue) -> std::cmp::Ordering {
    let Some(ordering) = left.partial_cmp(right) else {
        // Types the comparison cannot order (VARIANT) keep the order they were
        // seen in, which "one of those values" allows.
        return std::cmp::Ordering::Equal;
    };
    if function == Agg::MaxBy {
        ordering.reverse()
    } else {
        ordering
    }
}

impl Accumulator for ExtremesByAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let (Some(value_column), Some(by_column)) = (values.first(), values.get(1)) else {
            return Ok(());
        };
        for row in 0..value_column.len() {
            if matches!(by_column.data_type(), DataType::Null) || by_column.is_null(row) {
                continue;
            }
            let value = ScalarValue::try_from_array(value_column, row)?;
            let by = ScalarValue::try_from_array(by_column, row)?;
            self.pairs.push((by, value));
        }
        if let Some(limit) = self.limit
            && self.pairs.len() > limit * 2
        {
            // Keep at most `limit` candidates so a large group does not grow the
            // state without bound.
            let function = self.function;
            self.pairs
                .sort_by(|left, right| extremes_order(function, &left.0, &right.0));
            self.pairs.truncate(limit);
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        if self.pairs.is_empty() {
            return Ok(match self.limit {
                Some(_) => ScalarValue::Utf8(None),
                None => ScalarValue::try_from(&self.value_type).unwrap_or(ScalarValue::Null),
            });
        }
        let function = self.function;
        self.pairs
            .sort_by(|left, right| extremes_order(function, &left.0, &right.0));
        match self.limit {
            None => Ok(self.pairs[0].1.clone()),
            Some(limit) => {
                let values: Vec<Value> = self
                    .pairs
                    .iter()
                    .take(limit)
                    .map(|(_, value)| scalar_json(value))
                    .collect();
                Ok(state_value(&json_text(&Value::Array(values))))
            }
        }
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
            + self.pairs.capacity() * std::mem::size_of::<(ScalarValue, ScalarValue)>()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let pairs: Vec<Value> = self
            .pairs
            .iter()
            .map(|(by, value)| {
                Value::Array(vec![
                    Value::String(json_text(&scalar_json(by))),
                    Value::String(json_text(&scalar_json(value))),
                ])
            })
            .collect();
        Ok(vec![state_value(&json_text(&Value::Array(pairs)))])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let Some(array) = states.first() else {
            return Ok(());
        };
        for row in 0..array.len() {
            let Some(text) = cell_text(array, row) else {
                continue;
            };
            let Ok(Value::Array(pairs)) = serde_json::from_str::<Value>(&text) else {
                continue;
            };
            for pair in pairs {
                let Value::Array(pair) = pair else { continue };
                let (Some(by_text), Some(value_text)) = (
                    pair.first()
                        .and_then(|value| value.as_str().map(str::to_string)),
                    pair.get(1)
                        .and_then(|value| value.as_str().map(str::to_string)),
                ) else {
                    continue;
                };
                let (Some(by), Some(value)) = (
                    text_to_scalar(&by_text, &self.by_type),
                    text_to_scalar(&value_text, &self.value_type),
                ) else {
                    continue;
                };
                self.pairs.push((by, value));
            }
        }
        Ok(())
    }
}

/// A `ScalarValue` as the JSON value an ARRAY result carries.
pub(crate) fn scalar_json(value: &ScalarValue) -> Value {
    match value {
        ScalarValue::Boolean(Some(value)) => Value::Bool(*value),
        ScalarValue::Decimal128(Some(value), _, scale) => decimal_json(*value, *scale),
        ScalarValue::Int8(Some(value)) => Value::from(*value),
        ScalarValue::Int16(Some(value)) => Value::from(*value),
        ScalarValue::Int32(Some(value)) => Value::from(*value),
        ScalarValue::Int64(Some(value)) => Value::from(*value),
        ScalarValue::UInt8(Some(value)) => Value::from(*value),
        ScalarValue::UInt16(Some(value)) => Value::from(*value),
        ScalarValue::UInt32(Some(value)) => Value::from(*value),
        ScalarValue::UInt64(Some(value)) => Value::from(*value),
        ScalarValue::Float32(Some(value)) => float_json(*value as f64),
        ScalarValue::Float64(Some(value)) => float_json(*value),
        ScalarValue::Utf8(Some(value)) | ScalarValue::LargeUtf8(Some(value)) => {
            Value::String(value.clone())
        }
        other => match other.is_null() {
            true => Value::Null,
            false => Value::String(other.to_string()),
        },
    }
}

fn float_json(value: f64) -> Value {
    Number::from_f64(value).map_or(Value::Null, Value::Number)
}

fn decimal_json(value: i128, scale: i8) -> Value {
    if scale <= 0 {
        return Value::from(value);
    }
    let factor = 10i128.checked_pow(scale as u32);
    let Some(factor) = factor else {
        return Value::String(value.to_string());
    };
    let negative = value < 0;
    let magnitude = value.unsigned_abs();
    let integer = magnitude / factor as u128;
    let fraction = magnitude % factor as u128;
    let text = format!(
        "{}{}.{:0width$}",
        if negative { "-" } else { "" },
        integer,
        fraction,
        width = scale as usize
    );
    json_number(&text).unwrap_or(Value::String(text))
}

fn json_number(text: &str) -> Option<Value> {
    let number: f64 = text.parse().ok()?;
    Number::from_f64(number).map(Value::Number)
}

// ---------------------------------------------------------------------------
// MODE
// ---------------------------------------------------------------------------

/// `functions/mode`: the most frequent non-NULL value. Ties return one of the
/// tied values (`functions/mode`: "MODE returns one of those values"); this
/// implementation returns the one seen first.
#[derive(Debug)]
struct ModeAccumulator {
    value_type: DataType,
    counts: HashMap<String, (usize, ScalarValue)>,
    order: Vec<String>,
}

impl Accumulator for ModeAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let Some(column) = values.first() else {
            return Ok(());
        };
        for row in 0..column.len() {
            let Some(text) = cell_text(column, row) else {
                continue;
            };
            let value = ScalarValue::try_from_array(column, row)?;
            match self.counts.get_mut(&text) {
                Some((count, _)) => *count += 1,
                None => {
                    self.counts.insert(text.clone(), (1, value));
                    self.order.push(text);
                }
            }
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let mut best: Option<&String> = None;
        for text in &self.order {
            let count = self.counts.get(text).map(|(count, _)| *count).unwrap_or(0);
            let better = best
                .and_then(|current| self.counts.get(current))
                .map(|(best_count, _)| count > *best_count)
                .unwrap_or(true);
            if better {
                best = Some(text);
            }
        }
        match best.and_then(|text| self.counts.get(text)) {
            Some((_, value)) => Ok(value.clone()),
            None => Ok(ScalarValue::try_from(&self.value_type).unwrap_or(ScalarValue::Null)),
        }
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
            + self
                .counts
                .keys()
                .map(|key| key.capacity() + std::mem::size_of::<(usize, ScalarValue)>())
                .sum::<usize>()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let entries: Vec<Value> = self
            .order
            .iter()
            .filter_map(|text| {
                let (count, _) = self.counts.get(text)?;
                Some(Value::Array(vec![
                    Value::from(*count as u64),
                    Value::String(text.clone()),
                ]))
            })
            .collect();
        Ok(vec![state_value(&json_text(&Value::Array(entries)))])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let Some(array) = states.first() else {
            return Ok(());
        };
        for row in 0..array.len() {
            let Some(text) = cell_text(array, row) else {
                continue;
            };
            let Ok(Value::Array(entries)) = serde_json::from_str::<Value>(&text) else {
                continue;
            };
            for entry in entries {
                let Value::Array(entry) = entry else { continue };
                let (Some(count), Some(value)) = (
                    entry.first().and_then(|value| value.as_u64()),
                    entry.get(1).and_then(|value| value.as_str()),
                ) else {
                    continue;
                };
                match self.counts.get_mut(value) {
                    Some((existing, _)) => *existing += count as usize,
                    None => {
                        let Some(scalar) = text_to_scalar(value, &self.value_type) else {
                            continue;
                        };
                        self.counts
                            .insert(value.to_string(), (count as usize, scalar));
                        self.order.push(value.to_string());
                    }
                }
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// PERCENTILE_DISC
// ---------------------------------------------------------------------------

/// `functions/percentile_disc`: the value at rank `ceil(p * n)` among the
/// non-NULL inputs (the doc's example picks `10.00` for `0.25` of five values,
/// `12.5` interpolating in `PERCENTILE_CONT` but not here).
#[derive(Debug)]
struct QuantileDiscAccumulator {
    percentile: f64,
    value_type: DataType,
    values: Vec<ScalarValue>,
}

impl Accumulator for QuantileDiscAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let Some(column) = values.first() else {
            return Ok(());
        };
        for row in 0..column.len() {
            if matches!(column.data_type(), DataType::Null) || column.is_null(row) {
                continue;
            }
            self.values.push(ScalarValue::try_from_array(column, row)?);
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        if self.values.is_empty() {
            return Ok(ScalarValue::try_from(&self.value_type).unwrap_or(ScalarValue::Null));
        }
        self.values
            .sort_by(|left, right| left.partial_cmp(right).unwrap_or(std::cmp::Ordering::Equal));
        let length = self.values.len();
        let rank = (self.percentile * length as f64).ceil() as i64 - 1;
        let index = rank.clamp(0, length as i64 - 1) as usize;
        Ok(self.values[index].clone())
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.values.capacity() * std::mem::size_of::<ScalarValue>()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let values: Vec<Value> = self.values.iter().map(scalar_json).collect();
        Ok(vec![state_value(&json_text(&Value::Array(values)))])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let Some(array) = states.first() else {
            return Ok(());
        };
        for row in 0..array.len() {
            let Some(text) = cell_text(array, row) else {
                continue;
            };
            let Ok(Value::Array(values)) = serde_json::from_str::<Value>(&text) else {
                continue;
            };
            for value in values {
                self.values.push(json_scalar(&value));
            }
        }
        Ok(())
    }
}

/// The inverse of [`scalar_json`] for the state round trip. Values keep their
/// JSON scalar shape; the aggregate's own output type fixes the final type.
pub(crate) fn json_scalar(value: &Value) -> ScalarValue {
    match value {
        Value::Null => ScalarValue::Null,
        Value::Bool(value) => ScalarValue::Boolean(Some(*value)),
        Value::Number(number) => {
            if let Some(value) = number.as_i64() {
                ScalarValue::Float64(Some(value as f64))
            } else {
                ScalarValue::Float64(number.as_f64())
            }
        }
        Value::String(text) => ScalarValue::Utf8(Some(text.clone())),
        other => ScalarValue::Utf8(Some(json_text(other))),
    }
}

// ---------------------------------------------------------------------------
// KURTOSIS / SKEW
// ---------------------------------------------------------------------------

/// Sample skewness and excess kurtosis, both from the raw power sums (the
/// formulas are in `functions/skew` and `functions/kurtosis`):
///
/// ```text
/// skew     = n²/((n-1)(n-2)) * m3 / k2^1.5
/// kurtosis = n(n+1)/((n-1)(n-2)(n-3)) * n*m4/k2² - 3(n-1)²/((n-2)(n-3))
///
/// m_k = Σ(x - x̄)^k / n          k2 = Σ(x - x̄)² / (n-1)
/// ```
#[derive(Debug)]
struct MomentsAccumulator {
    function: Agg,
    count: u64,
    sum1: f64,
    sum2: f64,
    sum3: f64,
    sum4: f64,
}

impl MomentsAccumulator {
    fn evaluate_moments(&self) -> Option<f64> {
        let n = self.count as f64;
        if self.count < 2 {
            return None;
        }
        let mean = self.sum1 / n;
        // Central moments from the raw sums, so one pass over the rows suffices.
        let sum2 = self.sum2 - n * mean * mean;
        if sum2 <= 0.0 {
            return None;
        }
        let k2 = sum2 / (n - 1.0);
        match self.function {
            Agg::Skew => {
                if self.count < 3 {
                    return None;
                }
                let m3 = (self.sum3 - 3.0 * mean * self.sum2 + 2.0 * n * mean.powi(3)) / n;
                Some(n * n / ((n - 1.0) * (n - 2.0)) * m3 / k2.powf(1.5))
            }
            Agg::Kurtosis => {
                if self.count < 4 {
                    return None;
                }
                let m4 = (self.sum4 - 4.0 * mean * self.sum3 + 6.0 * mean * mean * self.sum2
                    - 3.0 * n * mean.powi(4))
                    / n;
                Some(
                    n * (n + 1.0) / ((n - 1.0) * (n - 2.0) * (n - 3.0)) * (n * m4 / (k2 * k2))
                        - 3.0 * (n - 1.0).powi(2) / ((n - 2.0) * (n - 3.0)),
                )
            }
            _ => None,
        }
    }
}

impl Accumulator for MomentsAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let Some(column) = values.first() else {
            return Ok(());
        };
        for row in 0..column.len() {
            let Some(value) = cell_f64(column, row)? else {
                continue;
            };
            self.count += 1;
            self.sum1 += value;
            self.sum2 += value * value;
            self.sum3 += value * value * value;
            self.sum4 += value * value * value * value;
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let value = self.evaluate_moments();
        match self.function {
            // The doc declares DOUBLE for SKEW, and DECIMAL for KURTOSIS unless
            // the input is floating point (handled by the declared type, which
            // is what `return_type` reports).
            Agg::Kurtosis => Ok(match value {
                Some(value) => decimal_from_f64(value, 12),
                None => ScalarValue::Decimal128(None, crate::model::types::MAX_PRECISION, 12),
            }),
            _ => Ok(ScalarValue::Float64(value)),
        }
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let state = Value::Array(vec![
            Value::from(self.count),
            float_json(self.sum1),
            float_json(self.sum2),
            float_json(self.sum3),
            float_json(self.sum4),
        ]);
        Ok(vec![state_value(&json_text(&state))])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let Some(array) = states.first() else {
            return Ok(());
        };
        for row in 0..array.len() {
            let Some(text) = cell_text(array, row) else {
                continue;
            };
            let Ok(Value::Array(sums)) = serde_json::from_str::<Value>(&text) else {
                continue;
            };
            let number = |index: usize| sums.get(index).and_then(Value::as_f64).unwrap_or(0.0);
            self.count += sums.first().and_then(Value::as_u64).unwrap_or(0);
            self.sum1 += number(1);
            self.sum2 += number(2);
            self.sum3 += number(3);
            self.sum4 += number(4);
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// BOOLAND_AGG / BOOLOR_AGG / BOOLXOR_AGG
// ---------------------------------------------------------------------------

/// The boolean aggregates ignore NULLs, convert non-zero numbers to TRUE and
/// read text through `TO_BOOLEAN` (`functions/booland_agg`). `BOOLXOR_AGG` is
/// TRUE when an odd number of TRUE values is seen.
#[derive(Debug)]
struct BoolAccumulator {
    function: Agg,
    value: Option<bool>,
    saw_value: bool,
}

impl Accumulator for BoolAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let Some(column) = values.first() else {
            return Ok(());
        };
        for row in 0..column.len() {
            let Some(value) = cell_bool(column, row)? else {
                continue;
            };
            self.saw_value = true;
            self.value = Some(match (self.function, self.value) {
                (Agg::BoolAnd, Some(current)) => current && value,
                (Agg::BoolAnd, None) => value,
                (Agg::BoolOr, Some(current)) => current || value,
                (Agg::BoolOr, None) => value,
                (Agg::BoolXor, Some(current)) => current ^ value,
                (Agg::BoolXor, None) => value,
                _ => value,
            });
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::Boolean(self.value))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let state = Value::Array(vec![
            Value::Bool(self.saw_value),
            self.value.map_or(Value::Null, Value::Bool),
        ]);
        Ok(vec![state_value(&json_text(&state))])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let Some(array) = states.first() else {
            return Ok(());
        };
        for row in 0..array.len() {
            let Some(text) = cell_text(array, row) else {
                continue;
            };
            let Ok(Value::Array(state)) = serde_json::from_str::<Value>(&text) else {
                continue;
            };
            if !state.first().and_then(Value::as_bool).unwrap_or(false) {
                continue;
            }
            let value = state.get(1).and_then(Value::as_bool);
            self.saw_value = true;
            self.value = match (self.function, self.value, value) {
                (Agg::BoolAnd, Some(current), Some(value)) => Some(current && value),
                (Agg::BoolOr, Some(current), Some(value)) => Some(current || value),
                (Agg::BoolXor, Some(current), Some(value)) => Some(current ^ value),
                (_, None, value) => value,
                (_, current, None) => current,
                (_, current, _) => current,
            };
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// BITAND_AGG / BITOR_AGG / BITXOR_AGG
// ---------------------------------------------------------------------------

/// `functions/bitand_agg`: the bitwise fold of the inputs, each rounded to the
/// nearest integer first. Text is read as a number (a value that cannot be cast
/// is treated as NULL, per the page's usage notes).
#[derive(Debug)]
struct BitAccumulator {
    function: Agg,
    value: Option<i128>,
    /// The declared `NUMBER(precision, 0)`, which `evaluate` must produce.
    precision: u8,
}

fn round_to_integer(value: f64) -> Option<i128> {
    if !value.is_finite() {
        return None;
    }
    let rounded = value.round();
    if rounded < i128::MIN as f64 || rounded > i128::MAX as f64 {
        return None;
    }
    Some(rounded as i128)
}

fn cell_integer(array: &ArrayRef, row: usize) -> Option<i128> {
    if matches!(array.data_type(), DataType::Null) || array.is_null(row) {
        return None;
    }
    match ScalarValue::try_from_array(array, row).ok()? {
        ScalarValue::Decimal128(Some(value), _, scale) => {
            if scale <= 0 {
                Some(value)
            } else {
                round_to_integer(value as f64 / 10f64.powi(scale as i32))
            }
        }
        ScalarValue::Int8(Some(value)) => Some(value as i128),
        ScalarValue::Int16(Some(value)) => Some(value as i128),
        ScalarValue::Int32(Some(value)) => Some(value as i128),
        ScalarValue::Int64(Some(value)) => Some(value as i128),
        ScalarValue::UInt8(Some(value)) => Some(value as i128),
        ScalarValue::UInt16(Some(value)) => Some(value as i128),
        ScalarValue::UInt32(Some(value)) => Some(value as i128),
        ScalarValue::UInt64(Some(value)) => Some(value as i128),
        // Text that cannot be read as a number is treated as NULL.
        other => round_to_integer(cell_f64(array, row).ok().flatten()?).or_else(|| {
            let _ = other;
            None
        }),
    }
}

/// The integer digits an aggregate keeps: `NUMBER(p,s)` has `p - s`, an Arrow
/// integer is Snowflake's `NUMBER(38,0)`.
pub(crate) fn integer_digits(data_type: &DataType) -> u8 {
    match data_type {
        DataType::Decimal128(precision, scale) => {
            let digits = i16::from(*precision) - i16::from(*scale).max(0);
            u8::try_from(digits.max(1)).unwrap_or(crate::model::types::MAX_PRECISION)
        }
        _ => crate::model::types::MAX_PRECISION,
    }
}

impl Accumulator for BitAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let Some(column) = values.first() else {
            return Ok(());
        };
        for row in 0..column.len() {
            let Some(value) = cell_integer(column, row) else {
                continue;
            };
            self.value = Some(match (self.function, self.value) {
                (Agg::BitAnd, Some(current)) => current & value,
                (Agg::BitOr, Some(current)) => current | value,
                (Agg::BitXor, Some(current)) => current ^ value,
                (_, current) => current.unwrap_or(value),
            });
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(match self.value {
            Some(value) => ScalarValue::Decimal128(Some(value), self.precision, 0),
            None => ScalarValue::Decimal128(None, self.precision, 0),
        })
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let state = self
            .value
            .map_or(Value::Null, |value| Value::from(value as i64));
        Ok(vec![state_value(&json_text(&state))])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let Some(array) = states.first() else {
            return Ok(());
        };
        for row in 0..array.len() {
            let Some(text) = cell_text(array, row) else {
                continue;
            };
            let Ok(value) = serde_json::from_str::<Value>(&text) else {
                continue;
            };
            let Some(value) = value.as_i64() else {
                continue;
            };
            let value = value as i128;
            self.value = Some(match (self.function, self.value) {
                (Agg::BitAnd, Some(current)) => current & value,
                (Agg::BitOr, Some(current)) => current | value,
                (Agg::BitXor, Some(current)) => current ^ value,
                (_, current) => current.unwrap_or(value),
            });
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// LISTAGG
// ---------------------------------------------------------------------------

/// `LISTAGG( [DISTINCT] expr [, delimiter] ) [WITHIN GROUP (ORDER BY …)]`
/// (`functions/listagg`): the non-NULL values joined by `delimiter`, defaulting
/// to the empty string.
///
/// The doc page separates the two empty cases: "If all input expressions evaluate
/// to NULL, the output is an empty string", while a group with no rows keeps the
/// aggregate's NULL (the distinction `COUNT(*)` makes, and what
/// `tests/connector/test_string_functions.py::test_listagg` pins).
#[derive(Debug)]
struct ListAggAccumulator {
    distinct: bool,
    /// The `WITHIN GROUP` sort options, if the call had an ordering.
    sort: Option<SortOptions>,
    /// Argument position of the value: 0, or 1 when the ordering expression was
    /// prepended.
    value_index: usize,
    /// The ordering expression's type, needed to rebuild the sort key from the
    /// serialized state.
    key_type: DataType,
    delimiter: String,
    /// `(sort key, value)`. Unordered calls store a `None` key.
    pairs: Vec<(Option<ScalarValue>, String)>,
    /// Rows seen, including those whose value was NULL. Both "no rows" and
    /// "rows, all NULL" answer with the empty string (live), so this only drives
    /// whether any value was collected.
    rows: u64,
}

/// The delimiter must be a constant (`functions/listagg`: "The delimiter must be
/// a constant"), which the planner hands over as a scalar argument.
fn listagg_delimiter(args: &AccumulatorArgs, index: usize) -> Result<String> {
    let Some(expr) = args.exprs.get(index) else {
        return Ok(String::new());
    };
    let Some(value) = constant_scalar(expr) else {
        return Err(DataFusionError::Plan(
            "LISTAGG delimiter must be a constant".to_string(),
        ));
    };
    match value {
        ScalarValue::Utf8(Some(text)) | ScalarValue::LargeUtf8(Some(text)) => Ok(text),
        other if other.is_null() => Ok(String::new()),
        other => Ok(other.to_string()),
    }
}

impl Accumulator for ListAggAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let Some(value_column) = values.get(self.value_index) else {
            return Ok(());
        };
        let key_column = (self.value_index == 1).then(|| values.first()).flatten();
        for row in 0..value_column.len() {
            self.rows += 1;
            let Some(text) = cell_text(value_column, row) else {
                continue;
            };
            if self.distinct && self.pairs.iter().any(|(_, value)| *value == text) {
                continue;
            }
            let key = match key_column {
                Some(column) => {
                    if matches!(column.data_type(), DataType::Null) || column.is_null(row) {
                        None
                    } else {
                        Some(ScalarValue::try_from_array(column, row)?)
                    }
                }
                None => None,
            };
            self.pairs.push((key, text));
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        // A group with no rows is the empty string, not NULL: live answers
        // `LISTAGG(x, ',')` over `WHERE 1 = 0` with `''`, the docs' "If the input
        // is empty, an empty string is returned".
        if self.rows == 0 {
            return Ok(ScalarValue::Utf8(Some(String::new())));
        }
        if let Some(options) = self.sort {
            self.pairs
                .sort_by(|left, right| compare_sort_keys(&left.0, &right.0, options));
        }
        let joined = self
            .pairs
            .iter()
            .map(|(_, value)| value.as_str())
            .collect::<Vec<_>>()
            .join(&self.delimiter);
        Ok(ScalarValue::Utf8(Some(joined)))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
            + self
                .pairs
                .iter()
                .map(|(_, value)| value.capacity())
                .sum::<usize>()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let pairs: Vec<Value> = self
            .pairs
            .iter()
            .map(|(key, value)| {
                Value::Array(vec![
                    key.as_ref().map_or(Value::Null, |key| {
                        Value::String(json_text(&scalar_json(key)))
                    }),
                    Value::String(value.clone()),
                ])
            })
            .collect();
        let state = serde_json::json!({ "rows": self.rows, "pairs": pairs });
        Ok(vec![state_value(&json_text(&state))])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let Some(array) = states.first() else {
            return Ok(());
        };
        for row in 0..array.len() {
            let Some(text) = cell_text(array, row) else {
                continue;
            };
            let Ok(state) = serde_json::from_str::<Value>(&text) else {
                continue;
            };
            self.rows += state.get("rows").and_then(Value::as_u64).unwrap_or(0);
            let Some(Value::Array(pairs)) = state.get("pairs") else {
                continue;
            };
            for pair in pairs.clone() {
                let Value::Array(pair) = pair else { continue };
                let Some(value) = pair.get(1).and_then(|value| value.as_str()) else {
                    continue;
                };
                let key = match pair.first().and_then(|key| key.as_str()) {
                    Some(json) => serde_json::from_str::<Value>(json)
                        .ok()
                        .as_ref()
                        .and_then(|value| text_to_scalar(&json_text(value), &self.key_type)),
                    None => None,
                };
                if self.distinct && self.pairs.iter().any(|(_, seen)| seen == value) {
                    continue;
                }
                self.pairs.push((key, value.to_string()));
            }
        }
        Ok(())
    }
}

/// Order two `LISTAGG` keys, following Arrow's null placement rules.
fn compare_sort_keys(
    left: &Option<ScalarValue>,
    right: &Option<ScalarValue>,
    options: SortOptions,
) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    match (left, right) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => {
            if options.nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (Some(_), None) => {
            if options.nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (Some(left), Some(right)) => {
            let ordering = left.partial_cmp(right).unwrap_or(Ordering::Equal);
            if options.descending {
                ordering.reverse()
            } else {
                ordering
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Registration
// ---------------------------------------------------------------------------

pub fn udafs() -> Vec<AggregateUDF> {
    Agg::ALL
        .iter()
        .copied()
        .map(|function| AggregateUDF::new_from_impl(AggUdaf { function }))
        .collect()
}

pub fn udfs() -> Vec<ScalarUDF> {
    vec![ScalarUDF::new_from_impl(NumericArg)]
}

/// The Snowflake shape an aggregate of this module returns, where Arrow's own
/// type is not already the shape the wire reports. `MAX_BY`'s three-argument
/// form is the array case; the rest agree with their Arrow type.
pub fn aggregate_type(name: &str, argument_count: usize) -> Option<SnowflakeType> {
    Some(match name.to_ascii_lowercase().as_str() {
        "sf_agg_max_by" | "sf_agg_min_by" if argument_count >= 3 => SnowflakeType::Array,
        _ => return None,
    })
}
