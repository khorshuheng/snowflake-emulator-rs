//! `GREATEST`/`LEAST` and their null-ignoring spellings.
//!
//! Snowflake's plain names return NULL when *any* argument is NULL, while
//! `GREATEST_IGNORE_NULLS` and `LEAST_IGNORE_NULLS` skip NULL arguments and
//! return NULL only when every argument is NULL. DataFusion's built-in
//! `greatest`/`least` implement the skipping rule, so the plain SQL names are
//! rewritten here onto UDFs with the Snowflake null rule.
//!
//! The return type is the first non-NULL argument's type; a numeric first
//! argument widens according to every numeric argument in the list, while a
//! non-numeric first argument requires the others to convert to it. A
//! semi-structured argument takes the VARIANT path, where arguments are JSON
//! documents compared with Snowflake's VARIANT order ([`json_udf::json_sort_key`]).

use std::sync::{Arc, LazyLock};

use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, NullArray, StringArray, make_comparator,
};
use datafusion::arrow::buffer::BooleanBuffer;
use datafusion::arrow::compute::kernels::zip::zip;
use datafusion::arrow::compute::{SortOptions, cast};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{Result, ScalarValue};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

use super::common_types;
use super::json_udf;
use crate::model::types::SnowflakeType;

static VARIADIC: LazyLock<Signature> =
    LazyLock::new(|| Signature::variadic_any(Volatility::Immutable));

/// Which of the four Snowflake names a call uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum GreatestFunction {
    Greatest,
    Least,
    GreatestIgnoreNulls,
    LeastIgnoreNulls,
}

impl GreatestFunction {
    /// The function a SQL name maps to, or `None` for another name.
    pub(crate) fn from_sql_name(name: &str) -> Option<Self> {
        Some(match name.to_ascii_uppercase().as_str() {
            "GREATEST" => Self::Greatest,
            "LEAST" => Self::Least,
            "GREATEST_IGNORE_NULLS" => Self::GreatestIgnoreNulls,
            "LEAST_IGNORE_NULLS" => Self::LeastIgnoreNulls,
            _ => return None,
        })
    }

    /// The Snowflake spelling, for messages a user reads.
    pub(crate) fn sql_name(self) -> &'static str {
        match self {
            Self::Greatest => "GREATEST",
            Self::Least => "LEAST",
            Self::GreatestIgnoreNulls => "GREATEST_IGNORE_NULLS",
            Self::LeastIgnoreNulls => "LEAST_IGNORE_NULLS",
        }
    }

    /// The non-variant UDF a SQL name is rewritten to.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Greatest => "sf_greatest",
            Self::Least => "sf_least",
            Self::GreatestIgnoreNulls => "sf_greatest_ignore_nulls",
            Self::LeastIgnoreNulls => "sf_least_ignore_nulls",
        }
    }

    /// The VARIANT UDF the JSON pass uses when an argument is semi-structured.
    pub(crate) fn variant_name(self) -> &'static str {
        match self {
            Self::Greatest => "sf_greatest_variant",
            Self::Least => "sf_least_variant",
            Self::GreatestIgnoreNulls => "sf_greatest_ignore_nulls_variant",
            Self::LeastIgnoreNulls => "sf_least_ignore_nulls_variant",
        }
    }

    /// The rule behind a non-variant UDF name, for type resolution after planning.
    pub(crate) fn from_udf_name(name: &str) -> Option<Self> {
        let lower = name.to_ascii_lowercase();
        [
            Self::Greatest,
            Self::Least,
            Self::GreatestIgnoreNulls,
            Self::LeastIgnoreNulls,
        ]
        .into_iter()
        .find(|function| function.name() == lower)
    }

    /// The VARIANT UDF name for a non-variant UDF name, when there is one.
    pub(crate) fn variant_of_udf(name: &str) -> Option<&'static str> {
        Self::from_udf_name(name).map(Self::variant_name)
    }

    fn is_greatest(self) -> bool {
        matches!(self, Self::Greatest | Self::GreatestIgnoreNulls)
    }

    fn ignore_nulls(self) -> bool {
        matches!(self, Self::GreatestIgnoreNulls | Self::LeastIgnoreNulls)
    }
}

/// The Snowflake type of a call that produces a semi-structured value.
pub(crate) fn function_type(name: &str) -> Option<SnowflakeType> {
    let lower = name.to_ascii_lowercase();
    [
        GreatestFunction::Greatest,
        GreatestFunction::Least,
        GreatestFunction::GreatestIgnoreNulls,
        GreatestFunction::LeastIgnoreNulls,
    ]
    .into_iter()
    .any(|function| function.variant_name() == lower)
    .then_some(SnowflakeType::Variant)
}

/// The type of one argument as far as the declared-result rule is concerned.
pub(crate) enum DeclaredArg {
    Known(SnowflakeType),
    Null,
    Unknown,
}

/// Snowflake's declared type for `GREATEST`/`LEAST`:
///
/// - the first non-NULL argument determines the result type;
/// - if it is numeric, the result widens across every numeric argument (FLOAT
///   wins over fixed point, and fixed-point precisions/scales merge);
/// - otherwise every later argument must be convertible to the first type.
///
/// `None` means the type cannot be decided here, so the caller falls back to the
/// Arrow type.
pub(crate) fn declared_type(
    _function: GreatestFunction,
    arguments: &[DeclaredArg],
) -> Option<SnowflakeType> {
    let mut known = Vec::new();
    for argument in arguments {
        match argument {
            DeclaredArg::Null => {}
            DeclaredArg::Unknown => return None,
            DeclaredArg::Known(data_type) => known.push(data_type.clone()),
        }
    }
    let first = known.first()?.clone();
    if is_numeric(&first) {
        let mut result = normalize_numeric(&first);
        for next in &known[1..] {
            result = widen_numeric(&result, next)?;
        }
        return Some(result);
    }
    for next in &known[1..] {
        if !convertible_to(&first, next) {
            return None;
        }
    }
    Some(first)
}

fn is_numeric(data_type: &SnowflakeType) -> bool {
    matches!(
        data_type,
        SnowflakeType::Integer | SnowflakeType::Number { .. } | SnowflakeType::Float
    )
}

fn normalize_numeric(data_type: &SnowflakeType) -> SnowflakeType {
    match data_type {
        SnowflakeType::Integer => SnowflakeType::Number {
            precision: crate::model::types::MAX_PRECISION,
            scale: 0,
        },
        other => other.clone(),
    }
}

fn fixed_point_parts(data_type: &SnowflakeType) -> Option<(u8, u8)> {
    match data_type {
        SnowflakeType::Integer => Some((crate::model::types::MAX_PRECISION, 0)),
        SnowflakeType::Number { precision, scale } => Some((*precision, *scale)),
        _ => None,
    }
}

fn widen_numeric(left: &SnowflakeType, right: &SnowflakeType) -> Option<SnowflakeType> {
    if matches!(left, SnowflakeType::Float) || matches!(right, SnowflakeType::Float) {
        return Some(SnowflakeType::Float);
    }
    let right = match right {
        SnowflakeType::Text { .. } => SnowflakeType::Number {
            precision: 18,
            scale: 5,
        },
        other => other.clone(),
    };
    let (left_precision, left_scale) = fixed_point_parts(left)?;
    let (right_precision, right_scale) = fixed_point_parts(&right)?;
    let integer_digits = (i32::from(left_precision) - i32::from(left_scale))
        .max(i32::from(right_precision) - i32::from(right_scale));
    let scale = left_scale.max(right_scale);
    let precision =
        (integer_digits + i32::from(scale)).min(i32::from(crate::model::types::MAX_PRECISION));
    Some(SnowflakeType::Number {
        precision: u8::try_from(precision).unwrap_or(crate::model::types::MAX_PRECISION),
        scale,
    })
}

fn convertible_to(target: &SnowflakeType, source: &SnowflakeType) -> bool {
    if target == source {
        return true;
    }
    match target {
        SnowflakeType::Text { .. } => true,
        SnowflakeType::Boolean => matches!(
            source,
            SnowflakeType::Boolean
                | SnowflakeType::Integer
                | SnowflakeType::Number { .. }
                | SnowflakeType::Float
                | SnowflakeType::Text { .. }
        ),
        SnowflakeType::Date
        | SnowflakeType::Time { .. }
        | SnowflakeType::TimestampNtz { .. }
        | SnowflakeType::TimestampLtz { .. }
        | SnowflakeType::TimestampTz { .. } => matches!(
            source,
            SnowflakeType::Text { .. }
                | SnowflakeType::Date
                | SnowflakeType::Time { .. }
                | SnowflakeType::TimestampNtz { .. }
                | SnowflakeType::TimestampLtz { .. }
                | SnowflakeType::TimestampTz { .. }
        ),
        SnowflakeType::Binary { .. } => {
            matches!(
                source,
                SnowflakeType::Binary { .. } | SnowflakeType::Text { .. }
            )
        }
        _ => false,
    }
}

/// How the Arrow planner types the call's result.
fn arrow_result_type(function: GreatestFunction, arg_types: &[DataType]) -> Result<DataType> {
    if arg_types.is_empty() {
        return Err(DataFusionError::Plan(format!(
            "{} requires at least one argument",
            function.sql_name()
        )));
    }
    let Some(first) = arg_types
        .iter()
        .find(|data_type| !matches!(data_type, DataType::Null))
    else {
        return Ok(DataType::Null);
    };
    if !common_types::is_numeric(first) {
        return Ok(first.clone());
    }
    let mut merged = first.clone();
    for data_type in arg_types {
        if matches!(data_type, DataType::Null) {
            continue;
        }
        let Some(next) = common_types::common_type(&merged, data_type) else {
            return Err(DataFusionError::Plan(format!(
                "{} cannot compare arguments of incompatible types",
                function.sql_name()
            )));
        };
        if !common_types::is_numeric(&next) {
            return Err(DataFusionError::Plan(format!(
                "{} cannot convert {} to a numeric type",
                function.sql_name(),
                data_type
            )));
        }
        merged = next;
    }
    Ok(merged)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct GreatestUdf {
    pub function: GreatestFunction,
    pub variant: bool,
}

impl ScalarUDFImpl for GreatestUdf {
    fn name(&self) -> &str {
        if self.variant {
            self.function.variant_name()
        } else {
            self.function.name()
        }
    }

    fn signature(&self) -> &Signature {
        &VARIADIC
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        if self.variant {
            if arg_types.is_empty() {
                return Err(DataFusionError::Plan(format!(
                    "{} requires at least one argument",
                    self.function.variant_name()
                )));
            }
            Ok(DataType::Utf8)
        } else {
            arrow_result_type(self.function, arg_types)
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if self.variant {
            self.invoke_variant(&args)
        } else {
            self.invoke_values(&args)
        }
    }
}

impl GreatestUdf {
    fn invoke_values(&self, args: &ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let Some(first_array) = arrays.first() else {
            return Err(DataFusionError::Plan(format!(
                "{} requires at least one argument",
                self.function.sql_name()
            )));
        };
        let length = first_array.len();
        let types: Vec<DataType> = arrays
            .iter()
            .map(|array| array.data_type().clone())
            .collect();
        let result_type = arrow_result_type(self.function, &types)?;
        if matches!(result_type, DataType::Null) {
            return Ok(ColumnarValue::Array(Arc::new(NullArray::new(length))));
        }
        let mut casted = Vec::with_capacity(arrays.len());
        for array in &arrays {
            casted.push(cast_argument(array, &result_type)?);
        }
        if casted.len() == 1 {
            return Ok(ColumnarValue::Array(Arc::clone(&casted[0])));
        }
        let sort_options = if self.function.is_greatest() {
            SortOptions {
                descending: false,
                nulls_first: true,
            }
        } else {
            SortOptions {
                descending: false,
                nulls_first: false,
            }
        };
        let mut result = Arc::clone(&casted[0]);
        for next in &casted[1..] {
            let comparator = make_comparator(result.as_ref(), next.as_ref(), sort_options)?;
            let keep = BooleanArray::new(
                BooleanBuffer::collect_bool(length, |index| {
                    let ordering = comparator(index, index);
                    if self.function.is_greatest() {
                        ordering.is_ge()
                    } else {
                        ordering.is_le()
                    }
                }),
                None,
            );
            result = zip(&keep, &result, next)?;
        }
        let valid = BooleanArray::new(
            BooleanBuffer::collect_bool(length, |index| {
                if self.function.ignore_nulls() {
                    casted.iter().any(|array| !array.is_null(index))
                } else {
                    casted.iter().all(|array| !array.is_null(index))
                }
            }),
            None,
        );
        let nulls = ScalarValue::try_new_null(&result_type)?.to_array_of_size(length)?;
        Ok(ColumnarValue::Array(zip(&valid, &result, &nulls)?))
    }

    fn invoke_variant(&self, args: &ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let Some(first_array) = arrays.first() else {
            return Err(DataFusionError::Plan(format!(
                "{} requires at least one argument",
                self.function.variant_name()
            )));
        };
        let length = first_array.len();
        let mut output: Vec<Option<String>> = Vec::with_capacity(length);
        for row in 0..length {
            let mut saw_null = false;
            let mut chosen: Option<(Vec<u8>, String)> = None;
            for array in &arrays {
                if json_udf::is_null_argument(array, row) {
                    saw_null = true;
                    continue;
                }
                let value = json_udf::parse_argument(array, row).ok_or_else(|| {
                    DataFusionError::Execution(format!(
                        "{} received a non-JSON argument",
                        self.function.variant_name()
                    ))
                })?;
                let key = json_udf::json_sort_key(&value);
                let text = datafusion::arrow::util::display::array_value_to_string(array, row)
                    .map_err(|error| {
                        DataFusionError::Execution(format!(
                            "{}: {error}",
                            self.function.variant_name()
                        ))
                    })?;
                let replace = match &chosen {
                    None => true,
                    Some((best, _)) => {
                        if self.function.is_greatest() {
                            key > *best
                        } else {
                            key < *best
                        }
                    }
                };
                if replace {
                    chosen = Some((key, text));
                }
            }
            if !self.function.ignore_nulls() && saw_null {
                output.push(None);
            } else {
                output.push(chosen.map(|(_, text)| text));
            }
        }
        Ok(ColumnarValue::Array(Arc::new(StringArray::from(output))))
    }
}

fn cast_argument(array: &ArrayRef, target: &DataType) -> Result<ArrayRef> {
    if array.data_type() == target {
        return Ok(Arc::clone(array));
    }
    if matches!(array.data_type(), DataType::Null) {
        return ScalarValue::try_new_null(target)?.to_array_of_size(array.len());
    }
    Ok(cast(array, target)?)
}

/// The four SQL functions in both their SQL-typed and VARIANT forms.
pub(crate) fn udfs() -> Vec<ScalarUDF> {
    let mut udfs = Vec::new();
    for function in [
        GreatestFunction::Greatest,
        GreatestFunction::Least,
        GreatestFunction::GreatestIgnoreNulls,
        GreatestFunction::LeastIgnoreNulls,
    ] {
        udfs.push(ScalarUDF::new_from_impl(GreatestUdf {
            function,
            variant: false,
        }));
        udfs.push(ScalarUDF::new_from_impl(GreatestUdf {
            function,
            variant: true,
        }));
    }
    udfs
}
