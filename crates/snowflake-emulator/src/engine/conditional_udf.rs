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
use datafusion::arrow::compute::{CastOptions, SortOptions, cast_with_options};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{Result, ScalarValue};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

use super::bool_semantics;
use super::common_types;
use super::json_udf;
use super::str_udf;
use crate::error::EmulatorError;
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
        Self::from_any_udf_name(name).and_then(|(function, variant)| (!variant).then_some(function))
    }

    /// The rule behind either UDF name, and whether it is the VARIANT form.
    pub(crate) fn from_any_udf_name(name: &str) -> Option<(Self, bool)> {
        let lower = name.to_ascii_lowercase();
        for function in [
            Self::Greatest,
            Self::Least,
            Self::GreatestIgnoreNulls,
            Self::LeastIgnoreNulls,
        ] {
            if function.name() == lower {
                return Some((function, false));
            }
            if function.variant_name() == lower {
                return Some((function, true));
            }
        }
        None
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
    if matches!(first, SnowflakeType::Text { .. }) {
        let mut length = Some(0u64);
        for data_type in &known {
            match data_type {
                SnowflakeType::Text {
                    length: Some(value),
                } => {
                    if let Some(current) = length {
                        length = Some(current.max(*value));
                    }
                }
                SnowflakeType::Text { length: None } => length = None,
                // A later argument is converted to text; its width is not
                // known here, so let the caller report the computed maximum.
                _ => length = None,
            }
        }
        return Some(SnowflakeType::Text { length });
    }
    Some(first)
}

/// The first semi-structured argument's type for the VARIANT UDF, or
/// `VARIANT` when the call has no semi-structured argument to name.
pub(crate) fn variant_result_type(arguments: &[DeclaredArg]) -> SnowflakeType {
    for argument in arguments {
        if let DeclaredArg::Known(data_type) = argument {
            return match data_type {
                SnowflakeType::Variant | SnowflakeType::Object | SnowflakeType::Array => {
                    data_type.clone()
                }
                _ => SnowflakeType::Variant,
            };
        }
    }
    SnowflakeType::Variant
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
        SnowflakeType::Text { .. } | SnowflakeType::Variant => SnowflakeType::Number {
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
        SnowflakeType::Variant | SnowflakeType::Object | SnowflakeType::Array => true,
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
        for data_type in arg_types {
            if !compatible_with_first(first, data_type) {
                return Err(invalid_argument_types(function, arg_types));
            }
        }
        return Ok(first.clone());
    }
    let mut merged = first.clone();
    for data_type in arg_types {
        if matches!(data_type, DataType::Null) {
            continue;
        }
        let Some(next) = common_types::common_type(&merged, data_type) else {
            return Err(invalid_argument_types(function, arg_types));
        };
        if !common_types::is_numeric(&next) {
            return Err(invalid_argument_types(function, arg_types));
        }
        merged = next;
    }
    Ok(merged)
}

/// Whether a later argument can be converted to a non-numeric first type.
fn compatible_with_first(first: &DataType, other: &DataType) -> bool {
    use DataType::*;
    if matches!(other, Null) || first == other {
        return true;
    }
    let numeric = matches!(
        other,
        Int8 | Int16
            | Int32
            | Int64
            | UInt8
            | UInt16
            | UInt32
            | UInt64
            | Float16
            | Float32
            | Float64
            | Decimal128(_, _)
            | Decimal256(_, _)
    );
    match first {
        Utf8 | LargeUtf8 | Utf8View => {
            numeric
                || matches!(
                    other,
                    Boolean
                        | Utf8
                        | LargeUtf8
                        | Utf8View
                        | Binary
                        | LargeBinary
                        | BinaryView
                        | Date32
                        | Date64
                        | Time32(_)
                        | Time64(_)
                        | Timestamp(_, _)
                )
        }
        Boolean => {
            numeric && !matches!(other, Float16 | Float32 | Float64)
                || matches!(other, Boolean | Utf8 | LargeUtf8 | Utf8View)
        }
        Date32 | Date64 => {
            matches!(
                other,
                Date32 | Date64 | Timestamp(_, _) | Utf8 | LargeUtf8 | Utf8View
            )
        }
        Time32(_) | Time64(_) => {
            matches!(other, Time32(_) | Time64(_) | Utf8 | LargeUtf8 | Utf8View)
        }
        Timestamp(_, _) => {
            matches!(
                other,
                Timestamp(_, _) | Date32 | Date64 | Utf8 | LargeUtf8 | Utf8View
            )
        }
        Binary | LargeBinary | BinaryView => {
            matches!(
                other,
                Binary | LargeBinary | BinaryView | Utf8 | LargeUtf8 | Utf8View
            )
        }
        _ => false,
    }
}

fn arrow_type_label(data_type: &DataType) -> String {
    if matches!(data_type, DataType::Null) {
        return "NULL".to_string();
    }
    crate::model::types::snowflake_type_for_arrow(data_type)
        .map(|snowflake_type| snowflake_type.sql_type())
        .unwrap_or_else(|| data_type.to_string())
}

fn invalid_argument_types(function: GreatestFunction, arg_types: &[DataType]) -> DataFusionError {
    EmulatorError::InvalidArgumentTypes {
        function: function.sql_name().to_string(),
        types: format!(
            "({})",
            arg_types
                .iter()
                .map(arrow_type_label)
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
    .into()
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
            let mut chosen: Option<(Vec<u8>, usize)> = None;
            for (index, array) in arrays.iter().enumerate() {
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
                    chosen = Some((key, index));
                }
            }
            if !self.function.ignore_nulls() && saw_null {
                output.push(None);
            } else if let Some((_, index)) = chosen {
                let text =
                    datafusion::arrow::util::display::array_value_to_string(&arrays[index], row)
                        .map_err(|error| {
                            DataFusionError::Execution(format!(
                                "{}: {error}",
                                self.function.variant_name()
                            ))
                        })?;
                output.push(Some(text));
            } else {
                output.push(None);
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
    if matches!(target, DataType::Boolean)
        && matches!(
            array.data_type(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        )
    {
        let texts = str_udf::text_column(array)?;
        let mut values = Vec::with_capacity(array.len());
        for row in 0..array.len() {
            values.push(match texts.value(row) {
                Some(value) => Some(bool_semantics::text(value).ok_or_else(|| {
                    DataFusionError::from(EmulatorError::InvalidBoolean(value.to_string()))
                })?),
                None => None,
            });
        }
        return Ok(Arc::new(BooleanArray::from(values)));
    }
    // Safe casting turns an unparseable value into NULL; Snowflake raises the
    // conversion error instead, so every argument conversion is strict.
    let options = CastOptions {
        safe: false,
        ..Default::default()
    };
    Ok(cast_with_options(array, target, &options)?)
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
