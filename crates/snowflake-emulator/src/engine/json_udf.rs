//! Scalar functions backing Snowflake's semi-structured data types
//! (`VARIANT`, `OBJECT`, `ARRAY`).
//!
//! Semi-structured values are `Utf8` cells holding compact canonical JSON text
//! (see [`crate::model::json`]). These functions are registered under their
//! Snowflake names so plain `SELECT PARSE_JSON(...)` works without a rewrite;
//! the `sf_` prefixed entries are internal helpers emitted by
//! [`crate::engine::json_rewrite`].

use super::scalars::is_text;
use std::sync::{Arc, LazyLock};

use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, Int64Builder, StringArray, StringBuilder,
};
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::common::Result;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use serde_json::{Map, Value};

use crate::error::EmulatorError;
use crate::model::json;

static VARIADIC: LazyLock<Signature> =
    LazyLock::new(|| Signature::variadic_any(Volatility::Immutable));

/// `OBJECT_CONSTRUCT()` and `OBJECT_CONSTRUCT_KEEP_NULL()` are legal calls that
/// produce `{}`, which `Signature::variadic_any` rejects (it requires at least
/// one argument). The array layer spells this the same way.
static CONSTRUCTOR: LazyLock<Signature> = LazyLock::new(|| {
    Signature::one_of(
        vec![TypeSignature::Nullary, TypeSignature::VariadicAny],
        Volatility::Immutable,
    )
});

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum JsonFunction {
    ParseJson,
    TryParseJson,
    ToVariant,
    ToJson,
    ObjectConstruct,
    ObjectConstructKeepNull,
    ObjectKeys,
    TypeOf,
    IsObject,
    IsArray,
    IsNullValue,
    StripNullValue,
    ObjectInsert,
    ObjectDelete,
    ObjectPick,
    AsObject,
    AsArray,
    AsVarchar,
    AsChar,
    AsBoolean,
    AsInteger,
    AsDouble,
    AsReal,
    AsDate,
    AsTime,
    AsTimestampNtz,
    AsTimestampLtz,
    AsTimestampTz,
    AsBinary,
    IsVarchar,
    IsChar,
    IsNumber,
    IsInteger,
    IsDecimal,
    IsDouble,
    IsBoolean,
    IsDate,
    IsDateValue,
    IsTime,
    IsTimestampNtz,
    IsTimestampLtz,
    IsTimestampTz,
    IsBinary,
    ToArray,
    ToObject,
    Get,
    GetPath,
    GetIgnoreCase,
    CheckJson,
    JsonEq,
    JsonGet,
    JsonText,
    JsonCanonical,
    JsonSortKey,
    AssertObject,
    AssertArray,
    FlattenList,
    FlatSeq,
    FlatKey,
    FlatPath,
    FlatIndex,
    FlatValue,
    FlatThis,
    CastNumber,
    CastDecimal,
    CastDouble,
    CastInteger,
    CastBoolean,
    CastDate,
    CastTimestamp,
    CastTime,
    /// The `TRY_CAST` spelling of the casts above: a value that cannot be
    /// converted is NULL instead of an error [docs: `functions/try_cast`].
    TryCastNumber,
    TryCastDecimal,
    TryCastDouble,
    TryCastInteger,
    TryCastBoolean,
    TryCastDate,
    TryCastTimestamp,
    TryCastTime,
    /// Internal: a typed NULL for a `CAST(NULL AS GEOGRAPHY/GEOMETRY)` or
    /// `TRY_CAST(NULL AS GEOGRAPHY/GEOMETRY)` target.
    GeographyNull,
    GeometryNull,
}

impl JsonFunction {
    pub fn name(self) -> &'static str {
        match self {
            Self::ParseJson => "parse_json",
            Self::TryParseJson => "try_parse_json",
            Self::ToVariant => "to_variant",
            Self::ToJson => "to_json",
            Self::ObjectConstruct => "object_construct",
            Self::ObjectConstructKeepNull => "object_construct_keep_null",
            Self::ObjectKeys => "object_keys",
            Self::TypeOf => "typeof",
            Self::IsObject => "is_object",
            Self::IsArray => "is_array",
            Self::IsNullValue => "is_null_value",
            Self::StripNullValue => "strip_null_value",
            Self::ObjectInsert => "object_insert",
            Self::ObjectDelete => "object_delete",
            Self::ObjectPick => "object_pick",
            Self::AsObject => "as_object",
            Self::AsArray => "as_array",
            Self::AsVarchar => "as_varchar",
            Self::AsChar => "as_char",
            Self::AsBoolean => "as_boolean",
            Self::AsInteger => "as_integer",
            Self::AsDouble => "as_double",
            Self::AsReal => "as_real",
            Self::AsDate => "as_date",
            Self::AsTime => "as_time",
            Self::AsTimestampNtz => "as_timestamp_ntz",
            Self::AsTimestampLtz => "as_timestamp_ltz",
            Self::AsTimestampTz => "as_timestamp_tz",
            Self::AsBinary => "as_binary",
            Self::IsVarchar => "is_varchar",
            Self::IsChar => "is_char",
            Self::IsNumber => "is_number",
            Self::IsInteger => "is_integer",
            Self::IsDecimal => "is_decimal",
            Self::IsDouble => "is_double",
            Self::IsBoolean => "is_boolean",
            Self::IsDate => "is_date",
            Self::IsDateValue => "is_date_value",
            Self::IsTime => "is_time",
            Self::IsTimestampNtz => "is_timestamp_ntz",
            Self::IsTimestampLtz => "is_timestamp_ltz",
            Self::IsTimestampTz => "is_timestamp_tz",
            Self::IsBinary => "is_binary",
            Self::ToArray => "to_array",
            Self::ToObject => "to_object",
            Self::Get => "get",
            Self::GetPath => "get_path",
            Self::GetIgnoreCase => "get_ignore_case",
            Self::CheckJson => "check_json",
            Self::JsonEq => "sf_json_eq",
            Self::JsonGet => "sf_json_get",
            Self::JsonText => "sf_json_text",
            Self::JsonCanonical => "sf_json_canon",
            Self::JsonSortKey => "sf_json_sort_key",
            Self::AssertObject => "sf_json_object",
            Self::AssertArray => "sf_json_array",
            Self::FlattenList => "sf_flatten_list",
            Self::FlatSeq => "sf_flat_seq",
            Self::FlatKey => "sf_flat_key",
            Self::FlatPath => "sf_flat_path",
            Self::FlatIndex => "sf_flat_index",
            Self::FlatValue => "sf_flat_value",
            Self::FlatThis => "sf_flat_this",
            Self::CastNumber => "sf_cast_number",
            Self::CastDecimal => "sf_cast_decimal",
            Self::CastDouble => "sf_cast_double",
            Self::CastInteger => "sf_cast_integer",
            Self::CastBoolean => "sf_cast_boolean",
            Self::CastDate => "sf_cast_date",
            Self::CastTimestamp => "sf_cast_timestamp",
            Self::CastTime => "sf_cast_time",
            Self::TryCastNumber => "sf_try_cast_number",
            Self::TryCastDecimal => "sf_try_cast_decimal",
            Self::TryCastDouble => "sf_try_cast_double",
            Self::TryCastInteger => "sf_try_cast_integer",
            Self::TryCastBoolean => "sf_try_cast_boolean",
            Self::TryCastDate => "sf_try_cast_date",
            Self::TryCastTimestamp => "sf_try_cast_timestamp",
            Self::TryCastTime => "sf_try_cast_time",
            Self::GeographyNull => "sf_geography_null",
            Self::GeometryNull => "sf_geometry_null",
        }
    }

    /// The cast this function performs, whether or not it is the `TRY_` form.
    fn cast_base(self) -> Self {
        match self {
            Self::TryCastNumber => Self::CastNumber,
            Self::TryCastDecimal => Self::CastDecimal,
            Self::TryCastDouble => Self::CastDouble,
            Self::TryCastInteger => Self::CastInteger,
            Self::TryCastBoolean => Self::CastBoolean,
            Self::TryCastDate => Self::CastDate,
            Self::TryCastTimestamp => Self::CastTimestamp,
            Self::TryCastTime => Self::CastTime,
            other => other,
        }
    }

    fn is_try_cast(self) -> bool {
        self != self.cast_base()
    }
}

/// The Snowflake shape a value produced by these functions has, used for
/// result-column type provenance.
/// The Snowflake shape a value produced by these functions has, used for
/// result-column type provenance.
///
/// Return types follow each function's `## Returns` section: `GET`,
/// `GET_PATH` and `GET_IGNORE_CASE` return `VARIANT`; `TO_ARRAY` returns
/// `ARRAY`; `TO_OBJECT` returns `OBJECT`.
pub fn function_type(name: &str) -> Option<crate::model::types::SnowflakeType> {
    use crate::model::types::SnowflakeType;
    let number = || SnowflakeType::Number {
        precision: crate::model::types::MAX_PRECISION,
        scale: 0,
    };
    Some(match name.to_ascii_lowercase().as_str() {
        "parse_json" | "try_parse_json" | "to_variant" | "sf_json_get" | "sf_json_canon"
        | "strip_null_value" | "get" | "get_path" | "get_ignore_case" | "sf_flat_value"
        | "sf_flat_this" => SnowflakeType::Variant,
        "object_construct"
        | "object_construct_keep_null"
        | "object_insert"
        | "object_delete"
        | "object_pick"
        | "object_agg"
        | "to_object"
        | "as_object"
        | "sf_json_object" => SnowflakeType::Object,
        "object_keys" | "to_array" | "as_array" | "sf_json_array" | "flatten_list"
        | "sf_flatten_list" => SnowflakeType::Array,
        "sf_flat_seq"
        | "sf_flat_index"
        | "sf_cast_integer"
        | "sf_try_cast_integer"
        | "as_integer" => SnowflakeType::Integer,
        "sf_cast_number" | "sf_cast_decimal" | "sf_try_cast_number" | "sf_try_cast_decimal" => {
            number()
        }
        "sf_cast_double" | "sf_try_cast_double" | "as_double" | "as_real" => SnowflakeType::Float,
        "sf_flat_key" | "sf_flat_path" | "as_varchar" | "as_char" | "to_json" | "typeof"
        | "sf_json_text" | "sf_json_sort_key" | "check_json" => {
            SnowflakeType::Text { length: None }
        }
        "as_date" | "sf_cast_date" | "sf_try_cast_date" => SnowflakeType::Date,
        "as_time" | "sf_cast_time" | "sf_try_cast_time" => SnowflakeType::Time { precision: 9 },
        "as_timestamp_ntz" => SnowflakeType::TimestampNtz { precision: 9 },
        "sf_cast_timestamp" | "sf_try_cast_timestamp" => {
            SnowflakeType::TimestampNtz { precision: 6 }
        }
        "as_timestamp_ltz" => SnowflakeType::TimestampLtz { precision: 9 },
        "as_timestamp_tz" => SnowflakeType::TimestampTz { precision: 9 },
        "as_binary" => SnowflakeType::Binary { length: None },
        "sf_geography_null" => SnowflakeType::Geography,
        "sf_geometry_null" => SnowflakeType::Geometry,
        "sf_cast_boolean" | "sf_try_cast_boolean" | "as_boolean" => SnowflakeType::Boolean,
        "is_object" | "is_array" | "is_null_value" | "is_varchar" | "is_char" | "is_number"
        | "is_integer" | "is_decimal" | "is_double" | "is_boolean" | "is_date"
        | "is_date_value" | "is_time" | "is_timestamp_ntz" | "is_timestamp_ltz"
        | "is_timestamp_tz" | "is_binary" | "sf_json_eq" => SnowflakeType::Boolean,
        _ => return None,
    })
}

fn flatten_fields() -> datafusion::arrow::datatypes::Fields {
    vec![
        Arc::new(datafusion::arrow::datatypes::Field::new(
            "seq",
            DataType::Int64,
            true,
        )),
        Arc::new(datafusion::arrow::datatypes::Field::new(
            "key",
            DataType::Utf8,
            true,
        )),
        Arc::new(datafusion::arrow::datatypes::Field::new(
            "path",
            DataType::Utf8,
            true,
        )),
        Arc::new(datafusion::arrow::datatypes::Field::new(
            "index",
            DataType::Int64,
            true,
        )),
        Arc::new(datafusion::arrow::datatypes::Field::new(
            "value",
            DataType::Utf8,
            true,
        )),
        Arc::new(datafusion::arrow::datatypes::Field::new(
            "this",
            DataType::Utf8,
            true,
        )),
    ]
    .into()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct JsonUdf {
    pub function: JsonFunction,
}

impl ScalarUDFImpl for JsonUdf {
    fn name(&self) -> &str {
        self.function.name()
    }

    fn signature(&self) -> &Signature {
        match self.function {
            JsonFunction::ObjectConstruct | JsonFunction::ObjectConstructKeepNull => &CONSTRUCTOR,
            _ => &VARIADIC,
        }
    }

    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> Result<Arc<datafusion::arrow::datatypes::Field>> {
        if self.function.cast_base() == JsonFunction::CastDecimal
            && let (Some(precision), Some(scale)) = (
                args.scalar_arguments.get(1).and_then(|value| *value),
                args.scalar_arguments.get(2).and_then(|value| *value),
            )
            && let (Some(precision), Some(scale)) = (int_value(precision), int_value(scale))
            && (1..=crate::model::types::MAX_PRECISION as i64).contains(&precision)
        {
            return Ok(Arc::new(datafusion::arrow::datatypes::Field::new(
                self.function.name(),
                DataType::Decimal128(precision as u8, scale as i8),
                true,
            )));
        }
        Ok(Arc::new(datafusion::arrow::datatypes::Field::new(
            self.function.name(),
            self.return_type(
                &args
                    .arg_fields
                    .iter()
                    .map(|field| field.data_type().clone())
                    .collect::<Vec<_>>(),
            )?,
            true,
        )))
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(match self.function.cast_base() {
            JsonFunction::FlatSeq | JsonFunction::FlatIndex => DataType::Int64,
            JsonFunction::IsObject
            | JsonFunction::IsArray
            | JsonFunction::IsNullValue
            | JsonFunction::IsVarchar
            | JsonFunction::IsChar
            | JsonFunction::IsNumber
            | JsonFunction::IsInteger
            | JsonFunction::IsDecimal
            | JsonFunction::IsDouble
            | JsonFunction::IsBoolean
            | JsonFunction::IsDate
            | JsonFunction::IsDateValue
            | JsonFunction::IsTime
            | JsonFunction::IsTimestampNtz
            | JsonFunction::IsTimestampLtz
            | JsonFunction::IsTimestampTz
            | JsonFunction::IsBinary
            | JsonFunction::JsonEq => DataType::Boolean,
            JsonFunction::CastNumber => DataType::Decimal128(crate::model::types::MAX_PRECISION, 0),
            JsonFunction::CastDecimal => {
                DataType::Decimal128(crate::model::types::MAX_PRECISION, 0)
            }
            JsonFunction::CastDouble => DataType::Float64,
            JsonFunction::CastInteger => DataType::Int64,
            JsonFunction::CastBoolean => DataType::Boolean,
            JsonFunction::CastDate => DataType::Date32,
            JsonFunction::CastTimestamp => {
                DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Microsecond, None)
            }
            JsonFunction::CastTime => {
                DataType::Time64(datafusion::arrow::datatypes::TimeUnit::Nanosecond)
            }
            JsonFunction::FlattenList => {
                DataType::List(Arc::new(datafusion::arrow::datatypes::Field::new(
                    "item",
                    DataType::Struct(flatten_fields()),
                    true,
                )))
            }
            JsonFunction::AsBoolean => DataType::Boolean,
            // Snowflake's INTEGER is `NUMBER(38,0)`, and a JSON integer can hold
            // all 38 digits; `Int64` would silently drop the top half.
            JsonFunction::AsInteger => DataType::Decimal128(crate::model::types::MAX_PRECISION, 0),
            JsonFunction::AsDouble | JsonFunction::AsReal => DataType::Float64,
            JsonFunction::AsVarchar | JsonFunction::AsChar => DataType::Utf8,
            JsonFunction::AsDate => DataType::Date32,
            JsonFunction::AsTime => {
                DataType::Time64(datafusion::arrow::datatypes::TimeUnit::Nanosecond)
            }
            JsonFunction::AsTimestampNtz => {
                DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Microsecond, None)
            }
            JsonFunction::AsTimestampLtz | JsonFunction::AsTimestampTz => DataType::Timestamp(
                datafusion::arrow::datatypes::TimeUnit::Microsecond,
                Some("UTC".into()),
            ),
            JsonFunction::AsBinary => DataType::Binary,
            // Hex text whose lexicographic order is Snowflake's VARIANT order.
            // Text rather than `Binary` because DataFusion refuses a *range*
            // frame over `Binary` ("Cannot run range queries on datatype:
            // Binary"), which a window's `ORDER BY` needs; hex preserves the
            // byte order it encodes.
            JsonFunction::JsonSortKey => DataType::Utf8,
            _ => DataType::Utf8,
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        // A constructor called with no arguments has no argument rows to inherit
        // a length from; it still returns one row.
        let length = if arrays.is_empty() {
            1
        } else {
            args.number_rows
        };
        match self.function {
            JsonFunction::IsObject
            | JsonFunction::IsArray
            | JsonFunction::IsNullValue
            | JsonFunction::IsVarchar
            | JsonFunction::IsChar
            | JsonFunction::IsNumber
            | JsonFunction::IsInteger
            | JsonFunction::IsDecimal
            | JsonFunction::IsDouble
            | JsonFunction::IsBoolean
            | JsonFunction::IsDate
            | JsonFunction::IsDateValue
            | JsonFunction::IsTime
            | JsonFunction::IsTimestampNtz
            | JsonFunction::IsTimestampLtz
            | JsonFunction::IsTimestampTz
            | JsonFunction::IsBinary => {
                let parsed = parse_arguments(&arrays[0], length);
                let mut output = Vec::with_capacity(length);
                for value in parsed {
                    output.push(value.map(|value| match self.function {
                        JsonFunction::IsVarchar | JsonFunction::IsChar => {
                            matches!(value, serde_json::Value::String(text) if json::split_tagged(&text).is_none())
                        }
                        JsonFunction::IsNumber => value.is_number(),
                        JsonFunction::IsInteger => {
                            crate::model::json::number_kind(&value)
                                == Some(crate::model::json::NumberKind::Integer)
                        }
                        JsonFunction::IsDecimal => {
                            crate::model::json::number_kind(&value)
                                == Some(crate::model::json::NumberKind::Decimal)
                        }
                        JsonFunction::IsDouble => {
                            crate::model::json::number_kind(&value)
                                == Some(crate::model::json::NumberKind::Double)
                        }
                        JsonFunction::IsBoolean => value.is_boolean(),
                        JsonFunction::IsObject => value.is_object(),
                        JsonFunction::IsArray => value.is_array(),
                        JsonFunction::IsDate | JsonFunction::IsDateValue => {
                            has_variant_tag(&value, json::VariantTag::Date)
                        }
                        JsonFunction::IsTime => has_variant_tag(&value, json::VariantTag::Time),
                        JsonFunction::IsTimestampNtz => {
                            has_variant_tag(&value, json::VariantTag::TimestampNtz)
                        }
                        // `TIMESTAMP_LTZ` and `TIMESTAMP_TZ` share one Arrow type,
                        // so one tag answers both predicates.
                        JsonFunction::IsTimestampLtz | JsonFunction::IsTimestampTz => {
                            has_variant_tag(&value, json::VariantTag::TimestampTz)
                        }
                        JsonFunction::IsBinary => has_variant_tag(&value, json::VariantTag::Binary),
                        _ => value.is_null(),
                    }));
                }
                Ok(ColumnarValue::Array(Arc::new(BooleanArray::from(output))))
            }
            JsonFunction::ObjectKeys => {
                let parsed = parse_arguments(&arrays[0], length);
                let mut output = Vec::with_capacity(length);
                for value in parsed {
                    output.push(
                        value
                            .and_then(|value| match value {
                                Value::Object(map) => Some(Value::Array(
                                    map.keys().cloned().map(Value::String).collect(),
                                )),
                                _ => None,
                            })
                            .map(|value| emit(&value))
                            .transpose()?,
                    );
                }
                Ok(text_array(output))
            }
            JsonFunction::ParseJson | JsonFunction::JsonCanonical => {
                let mut output = Vec::with_capacity(length);
                let parse_json = self.function == JsonFunction::ParseJson;
                for index in 0..length {
                    // `PARSE_JSON` keeps its duplicate-key parameter; the internal
                    // canonicaliser accepts an optional escape flag used by the
                    // VARIANT write path for a user document.
                    let allow_duplicates = if parse_json {
                        parse_parameter(arrays.get(1), index)?
                    } else {
                        false
                    };
                    let escape_user = if parse_json {
                        true
                    } else {
                        is_text(arrays[0].data_type())
                            && arrays
                                .get(1)
                                .and_then(|array| boolean_argument(array, index))
                                .unwrap_or(false)
                    };
                    output.push(
                        strict_document_mode(&arrays[0], index, allow_duplicates)?
                            .map(|value| {
                                let value = if escape_user {
                                    json::escape_user_value(&value)
                                } else {
                                    value
                                };
                                emit(&value)
                            })
                            .transpose()?,
                    );
                }
                Ok(text_array(output))
            }
            JsonFunction::TryParseJson => {
                let mut output = Vec::with_capacity(length);
                for index in 0..length {
                    let allow_duplicates = parse_parameter(arrays.get(1), index)?;
                    output.push(
                        strict_document_mode(&arrays[0], index, allow_duplicates)
                            .ok()
                            .flatten()
                            .map(|value| emit(&json::escape_user_value(&value)))
                            .transpose()?,
                    );
                }
                Ok(text_array(output))
            }
            JsonFunction::ToVariant => {
                let mut output = Vec::with_capacity(length);
                for index in 0..length {
                    output.push(
                        wrap_argument(&arrays[0], index)
                            .map(|value| emit(&value))
                            .transpose()?,
                    );
                }
                Ok(text_array(output))
            }
            JsonFunction::ToJson => {
                let mut output = Vec::with_capacity(length);
                for index in 0..length {
                    // Parse a stored variant document first: a string variant is
                    // already JSON text, and a typed scalar carries an internal
                    // tag that the VARCHAR result must not show. Plain text that
                    // is not a document keeps the lenient string fallback.
                    let document = strict_document(&arrays[0], index)
                        .ok()
                        .flatten()
                        .or_else(|| lenient_document(&arrays[0], index))
                        .map(|value| json::untag(&value));
                    output.push(document.map(|value| emit(&value)).transpose()?);
                }
                Ok(text_array(output))
            }
            JsonFunction::ObjectConstruct | JsonFunction::ObjectConstructKeepNull => {
                let keep_null = self.function == JsonFunction::ObjectConstructKeepNull;
                // Live rejects a key that is not `VARCHAR` outright rather than
                // coercing it (`002270`), and a repeated key is an error rather
                // than a last-wins overwrite (`100103`).
                for index in (0..arrays.len()).step_by(2) {
                    let data_type = arrays[index].data_type();
                    if !matches!(
                        data_type,
                        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null
                    ) {
                        return Err(EmulatorError::InvalidKeyType {
                            // Snowflake spells the function the user called.
                            function: if keep_null {
                                "OBJECT_CONSTRUCT_KEEP_NULL"
                            } else {
                                "OBJECT_CONSTRUCT"
                            }
                            .to_string(),
                            data_type: crate::model::types::snowflake_type_for_arrow(data_type)
                                .map(|snowflake_type| snowflake_type.sql_type())
                                .unwrap_or_else(|| data_type.to_string()),
                        }
                        .into());
                    }
                }
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    let mut map = Map::new();
                    let mut index = 0;
                    while index + 1 < arrays.len() {
                        let key = key_argument(&arrays[index], row);
                        let value = &arrays[index + 1];
                        if let Some(key) = key {
                            if map.contains_key(&key) && !is_null_argument(value, row) {
                                return Err(EmulatorError::DuplicateFieldKey(key).into());
                            }
                            if is_null_argument(value, row) {
                                // OBJECT_CONSTRUCT drops a SQL-NULL value;
                                // OBJECT_CONSTRUCT_KEEP_NULL keeps the pair with
                                // a JSON null [docs:
                                // `functions/object_construct_keep_null#usage-notes`].
                                if keep_null {
                                    map.insert(key, Value::Null);
                                }
                            } else if let Some(value) = canonical_argument(value, row) {
                                map.insert(key, value);
                            }
                        }
                        index += 2;
                    }
                    output.push(Some(Value::Object(map)));
                }
                Ok(text_array(
                    output
                        .into_iter()
                        .map(|value| value.map(|value| emit(&value)).transpose())
                        .collect::<Result<Vec<_>>>()?,
                ))
            }
            JsonFunction::TypeOf => {
                // A SQL FLOAT is `DOUBLE` whatever its text looks like: live
                // reports `TYPEOF(1e38)`, `TYPEOF(1.5::FLOAT)` and
                // `TYPEOF(123456789.5::DOUBLE)` as `DOUBLE`, and the JSON
                // classification below would call the first INTEGER and the
                // second DECIMAL.
                let float_argument =
                    matches!(arrays[0].data_type(), DataType::Float32 | DataType::Float64);
                let mut output = Vec::with_capacity(length);
                for index in 0..length {
                    if float_argument && !arrays[0].is_null(index) {
                        output.push(Some("DOUBLE".to_string()));
                        continue;
                    }
                    output.push(Some(match strict_document(&arrays[0], index)? {
                        Some(value) => json::type_name(&value).to_string(),
                        None => {
                            if arrays[0].is_null(index) {
                                "NULL".to_string()
                            } else {
                                "VARCHAR".to_string()
                            }
                        }
                    }));
                }
                Ok(text_array(output))
            }
            JsonFunction::StripNullValue => {
                let parsed = parse_arguments(&arrays[0], length);
                let mut output = Vec::with_capacity(length);
                for value in parsed {
                    output.push(match value {
                        Some(Value::Null) | None => None,
                        Some(value) => Some(emit(&value)?),
                    });
                }
                Ok(text_array(output))
            }
            // `AS_<type>` returns NULL rather than an error when the VARIANT does
            // not hold that type, and the argument is read the way a wrapped SQL
            // value is: a VARCHAR stays a string, so `AS_OBJECT('{"a":1}')` is
            // NULL and `AS_VARCHAR('x')` is `x` [docs: `functions/as`].
            JsonFunction::AsObject | JsonFunction::AsArray => {
                let parsed = canonical_arguments(&arrays[0], length);
                let mut output = Vec::with_capacity(length);
                for value in parsed {
                    output.push(
                        value
                            .and_then(|value| match (&self.function, &value) {
                                (JsonFunction::AsObject, Value::Object(_)) => Some(value),
                                (JsonFunction::AsArray, Value::Array(_)) => Some(value),
                                _ => None,
                            })
                            .map(|value| emit(&value))
                            .transpose()?,
                    );
                }
                Ok(text_array(output))
            }
            JsonFunction::AsVarchar | JsonFunction::AsChar => {
                let parsed = canonical_arguments(&arrays[0], length);
                let mut output = Vec::with_capacity(length);
                for value in parsed {
                    // Strict: only a VARCHAR value converts; a JSON null, number
                    // or container is a type mismatch and yields NULL
                    // [docs: `functions/as_char-varchar`].
                    output.push(match value {
                        Some(Value::String(text)) => {
                            // A tagged scalar (DATE/TIME/...) is not a VARCHAR,
                            // even though its storage is a JSON string.
                            json::split_tagged(&text)
                                .is_none()
                                .then(|| json::unescape_user_string(&text))
                        }
                        _ => None,
                    });
                }
                Ok(text_array(output))
            }
            JsonFunction::AsDate
            | JsonFunction::AsTime
            | JsonFunction::AsTimestampNtz
            | JsonFunction::AsTimestampLtz
            | JsonFunction::AsTimestampTz
            | JsonFunction::AsBinary => {
                let parsed = canonical_arguments(&arrays[0], length);
                let mut dates = Vec::with_capacity(length);
                let mut times = Vec::with_capacity(length);
                let mut timestamps = Vec::with_capacity(length);
                let mut binaries: Vec<Option<Vec<u8>>> = Vec::with_capacity(length);
                for value in parsed {
                    let tagged = value.as_ref().and_then(|value| match value {
                        Value::String(text) => json::split_tagged(text),
                        _ => None,
                    });
                    match self.function {
                        JsonFunction::AsDate => dates.push(match tagged {
                            Some((json::VariantTag::Date, payload)) => tagged_scalar_value(payload)
                                .and_then(|argument| date_value(&argument).ok().flatten()),
                            _ => None,
                        }),
                        JsonFunction::AsTime => times.push(match tagged {
                            Some((json::VariantTag::Time, payload)) => tagged_scalar_value(payload)
                                .and_then(|argument| time_value(&argument).ok().flatten()),
                            _ => None,
                        }),
                        JsonFunction::AsTimestampNtz => timestamps.push(match tagged {
                            Some((json::VariantTag::TimestampNtz, payload)) => {
                                tagged_scalar_value(payload)
                                    .and_then(|argument| timestamp_value(&argument).ok().flatten())
                            }
                            _ => None,
                        }),
                        // One stored timestamp tag backs both zone-bearing
                        // types because Arrow collapses LTZ and TZ.
                        JsonFunction::AsTimestampLtz | JsonFunction::AsTimestampTz => timestamps
                            .push(match tagged {
                                Some((json::VariantTag::TimestampTz, payload)) => {
                                    tagged_scalar_value(payload).and_then(|argument| {
                                        timestamp_value(&argument).ok().flatten()
                                    })
                                }
                                _ => None,
                            }),
                        JsonFunction::AsBinary => binaries.push(match tagged {
                            Some((json::VariantTag::Binary, payload)) => hex::decode(payload).ok(),
                            _ => None,
                        }),
                        _ => unreachable!("matched the AS_* family above"),
                    }
                }
                let array: ArrayRef = match self.function {
                    JsonFunction::AsDate => {
                        Arc::new(datafusion::arrow::array::Date32Array::from(dates))
                    }
                    JsonFunction::AsTime => {
                        Arc::new(datafusion::arrow::array::Time64NanosecondArray::from(times))
                    }
                    JsonFunction::AsBinary => {
                        let slices: Vec<Option<&[u8]>> =
                            binaries.iter().map(|bytes| bytes.as_deref()).collect();
                        Arc::new(datafusion::arrow::array::BinaryArray::from(slices))
                    }
                    JsonFunction::AsTimestampLtz | JsonFunction::AsTimestampTz => Arc::new(
                        datafusion::arrow::array::TimestampMicrosecondArray::from(timestamps)
                            .with_timezone("UTC"),
                    ),
                    _ => Arc::new(datafusion::arrow::array::TimestampMicrosecondArray::from(
                        timestamps,
                    )),
                };
                Ok(ColumnarValue::Array(array))
            }
            JsonFunction::AsBoolean
            | JsonFunction::AsInteger
            | JsonFunction::AsDouble
            | JsonFunction::AsReal => {
                let parsed = canonical_arguments(&arrays[0], length);
                let mut booleans: Vec<Option<bool>> = Vec::with_capacity(length);
                let mut numbers: Vec<Option<i128>> = Vec::with_capacity(length);
                let mut floats: Vec<Option<f64>> = Vec::with_capacity(length);
                for value in parsed {
                    match self.function {
                        JsonFunction::AsBoolean => {
                            booleans.push(value.as_ref().and_then(Value::as_bool));
                        }
                        JsonFunction::AsInteger => {
                            numbers.push(integer_variant(value.as_ref())?);
                        }
                        _ => floats.push(value.as_ref().and_then(double_variant)),
                    }
                }
                let array: ArrayRef = match self.function {
                    JsonFunction::AsBoolean => Arc::new(BooleanArray::from(booleans)),
                    JsonFunction::AsInteger => Arc::new(
                        datafusion::arrow::array::Decimal128Array::from(numbers)
                            .with_precision_and_scale(crate::model::types::MAX_PRECISION, 0)
                            .map_err(|error| DataFusionError::Execution(error.to_string()))?,
                    ),
                    _ => Arc::new(datafusion::arrow::array::Float64Array::from(floats)),
                };
                Ok(ColumnarValue::Array(array))
            }
            JsonFunction::ToArray => {
                let parsed = parse_arguments(&arrays[0], length);
                let mut output = Vec::with_capacity(length);
                for value in parsed {
                    output.push(
                        value
                            .and_then(|value| match value {
                                Value::Array(_) => Some(value),
                                Value::Null => None,
                                other => Some(Value::Array(vec![other])),
                            })
                            .map(|value| emit(&value))
                            .transpose()?,
                    );
                }
                Ok(text_array(output))
            }
            JsonFunction::ToObject => {
                let parsed = parse_arguments(&arrays[0], length);
                let mut output = Vec::with_capacity(length);
                for value in parsed {
                    output.push(match value {
                        Some(Value::Object(_)) => value.map(|value| emit(&value)).transpose()?,
                        Some(Value::Null) | None => None,
                        Some(other) => {
                            return Err(DataFusionError::Execution(format!(
                                "TO_OBJECT cannot convert {} to an object",
                                json::type_name(&other)
                            )));
                        }
                    });
                }
                Ok(text_array(output))
            }
            JsonFunction::JsonEq => {
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    let left = strict_document(&arrays[0], row)?;
                    let right = json_argument(&arrays[1], row);
                    output.push(match (left, right) {
                        (Some(left), Some(right)) => Some(json_equal(&left, &right)),
                        _ => None,
                    });
                }
                Ok(ColumnarValue::Array(Arc::new(BooleanArray::from(output))))
            }
            JsonFunction::Get
            | JsonFunction::GetPath
            | JsonFunction::JsonGet
            | JsonFunction::GetIgnoreCase => {
                let parsed = parse_arguments(&arrays[0], length);
                let mut output = Vec::with_capacity(length);
                for (row, document) in parsed.iter().enumerate() {
                    let Some(document) = document.as_ref() else {
                        output.push(None);
                        continue;
                    };
                    let found = match self.function {
                        JsonFunction::Get => match get_key(&arrays[1], row) {
                            Ok(Some(segment)) => json::resolve(document, &[segment]),
                            // A negative or non-integer index is out of bounds.
                            Ok(None) | Err(()) => None,
                        },
                        JsonFunction::GetIgnoreCase => match text_argument(&arrays[1], row) {
                            Some(key) if key.is_empty() => {
                                return Err(DataFusionError::Execution(
                                    "get_ignore_case: field_name must not be an empty string"
                                        .to_string(),
                                ));
                            }
                            Some(key) => get_ignore_case(document, &key),
                            None => None,
                        },
                        _ => match text_argument(&arrays[1], row) {
                            Some(path) => match json::parse_path(&path) {
                                Ok(segments) => json::resolve(document, &segments),
                                Err(_) => None,
                            },
                            None => None,
                        },
                    };
                    // A JSON null is a value: only a missing element is SQL NULL.
                    output.push(found.map(json::canonical));
                }
                Ok(text_array(output))
            }
            JsonFunction::CheckJson => {
                let mut output = Vec::with_capacity(length);
                for index in 0..length {
                    output.push(check_json(&arrays[0], index));
                }
                Ok(text_array(output))
            }
            JsonFunction::JsonText => {
                let mut output = Vec::with_capacity(length);
                for index in 0..length {
                    output.push(text_argument(&arrays[0], index).and_then(|text| {
                        match json::try_parse(&text) {
                            // A JSON null has no SQL text representation.
                            Some(Value::Null) => None,
                            Some(value) => Some(json::text_value(&value)),
                            None => Some(text),
                        }
                    }));
                }
                Ok(text_array(output))
            }
            JsonFunction::JsonSortKey => {
                let mut output: Vec<Option<Vec<u8>>> = Vec::with_capacity(length);
                for row in 0..length {
                    output.push(parse_argument(&arrays[0], row).map(|value| json_sort_key(&value)));
                }
                let values: Vec<Option<String>> = output
                    .into_iter()
                    .map(|bytes| bytes.map(hex::encode))
                    .collect();
                Ok(ColumnarValue::Array(Arc::new(StringArray::from(values))))
            }
            JsonFunction::ObjectInsert => {
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    let document = parse_argument(&arrays[0], row);
                    let Some(Value::Object(mut map)) = document else {
                        output.push(None);
                        continue;
                    };
                    let key = key_argument(&arrays[1], row);
                    let value = canonical_argument(&arrays[2], row);
                    let update = arrays
                        .get(3)
                        .and_then(|array| boolean_argument(array, row))
                        .unwrap_or(false);
                    if let (Some(key), Some(value)) = (key, value) {
                        if map.contains_key(&key) && !update {
                            return Err(DataFusionError::Execution(format!(
                                "object_insert: key '{key}' already exists; pass updateFlag => TRUE to replace it"
                            )));
                        }
                        map.insert(key, value);
                    }
                    output.push(Some(emit(&Value::Object(map))?));
                }
                Ok(text_array(output))
            }
            JsonFunction::ObjectDelete | JsonFunction::ObjectPick => {
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    let Some(Value::Object(map)) = parse_argument(&arrays[0], row) else {
                        output.push(None);
                        continue;
                    };
                    let keys = pick_keys(self.function, &arrays[1..], row);
                    if self.function == JsonFunction::ObjectDelete {
                        let mut result = map;
                        for key in keys {
                            result.remove(&key);
                        }
                        output.push(Some(emit(&Value::Object(result))?));
                    } else {
                        // Keys that are not in the source object are ignored
                        // [docs: `functions/object_pick`].
                        let mut result = Map::new();
                        for key in keys {
                            if let Some(value) = map.get(&key) {
                                result.insert(key, value.clone());
                            }
                        }
                        output.push(Some(emit(&Value::Object(result))?));
                    }
                }
                Ok(text_array(output))
            }
            JsonFunction::FlattenList => {
                let mut rows: Vec<Vec<FlatRow>> = Vec::with_capacity(length);
                for row in 0..length {
                    let document = strict_document(&arrays[0], row)?;
                    // `PATH => NULL` matches nothing, while a missing `PATH`
                    // flattens the outermost element.
                    let path = match arrays.get(1) {
                        Some(array) => text_argument(array, row),
                        None => Some(String::new()),
                    };
                    let outer = arrays
                        .get(2)
                        .and_then(|array| bool_argument(array, row))
                        .unwrap_or(false);
                    let recursive = arrays
                        .get(3)
                        .and_then(|array| bool_argument(array, row))
                        .unwrap_or(false);
                    let mode = match arrays.get(4).and_then(|array| text_argument(array, row)) {
                        Some(text) => FlattenMode::parse(&text).map_err(|()| {
                            DataFusionError::Execution(format!(
                                "invalid FLATTEN MODE '{text}'; expected OBJECT, ARRAY, or BOTH"
                            ))
                        })?,
                        None => FlattenMode::Both,
                    };
                    rows.push(flatten_rows(
                        document.as_ref(),
                        path.as_deref(),
                        outer,
                        recursive,
                        mode,
                    ));
                }
                Ok(ColumnarValue::Array(build_flatten_list(rows)))
            }
            JsonFunction::FlatSeq
            | JsonFunction::FlatKey
            | JsonFunction::FlatPath
            | JsonFunction::FlatIndex
            | JsonFunction::FlatValue
            | JsonFunction::FlatThis => {
                let field = match self.function {
                    JsonFunction::FlatSeq => "seq",
                    JsonFunction::FlatKey => "key",
                    JsonFunction::FlatPath => "path",
                    JsonFunction::FlatIndex => "index",
                    JsonFunction::FlatValue => "value",
                    _ => "this",
                };
                let structs = arrays[0]
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::StructArray>()
                    .ok_or_else(|| {
                        DataFusionError::Execution(format!(
                            "{} expects a FLATTEN row",
                            self.function.name()
                        ))
                    })?;
                let column = structs.column_by_name(field).cloned().ok_or_else(|| {
                    DataFusionError::Execution(format!("FLATTEN has no '{field}' column"))
                })?;
                Ok(ColumnarValue::Array(column))
            }
            JsonFunction::CastDecimal | JsonFunction::TryCastDecimal => {
                // The declared return type is the authority: it is derived from
                // the literal precision/scale by `return_field_from_args`.
                let (precision, scale) = match args.return_field.data_type() {
                    DataType::Decimal128(precision, scale) => (*precision, (*scale).max(0) as u8),
                    _ => (crate::model::types::MAX_PRECISION, 0),
                };
                if !matches!(args.args.get(1), Some(ColumnarValue::Scalar(_)))
                    || !matches!(args.args.get(2), Some(ColumnarValue::Scalar(_)))
                {
                    return Err(DataFusionError::Execution(
                        "NUMBER precision and scale must be constants".to_string(),
                    ));
                }
                let try_cast = self.function.is_try_cast();
                let mut values: Vec<Option<i128>> = Vec::with_capacity(length);
                for index in 0..length {
                    let Some(argument) = variant_argument(&arrays[0], index)? else {
                        values.push(None);
                        continue;
                    };
                    values.push(row_value(try_cast, || {
                        decimal_value(&argument, precision, scale)
                    })?);
                }
                let array = datafusion::arrow::array::Decimal128Array::from(values)
                    .with_precision_and_scale(precision, scale as i8)
                    .map_err(|error| DataFusionError::Execution(error.to_string()))?;
                Ok(ColumnarValue::Array(Arc::new(array)))
            }
            JsonFunction::CastNumber
            | JsonFunction::CastDouble
            | JsonFunction::CastInteger
            | JsonFunction::CastBoolean
            | JsonFunction::CastDate
            | JsonFunction::CastTime
            | JsonFunction::CastTimestamp
            | JsonFunction::TryCastNumber
            | JsonFunction::TryCastDouble
            | JsonFunction::TryCastInteger
            | JsonFunction::TryCastBoolean
            | JsonFunction::TryCastDate
            | JsonFunction::TryCastTime
            | JsonFunction::TryCastTimestamp => {
                let try_cast = self.function.is_try_cast();
                let mut numbers = Vec::with_capacity(length);
                let mut floats = Vec::with_capacity(length);
                let mut integers = Vec::with_capacity(length);
                let mut booleans = Vec::with_capacity(length);
                let mut dates = Vec::with_capacity(length);
                let mut timestamps = Vec::with_capacity(length);
                let mut times = Vec::with_capacity(length);
                for index in 0..length {
                    let Some(argument) = variant_argument(&arrays[0], index)? else {
                        match self.function.cast_base() {
                            JsonFunction::CastNumber => numbers.push(None),
                            JsonFunction::CastDouble => floats.push(None),
                            JsonFunction::CastInteger => integers.push(None),
                            JsonFunction::CastBoolean => booleans.push(None),
                            JsonFunction::CastDate => dates.push(None),
                            JsonFunction::CastTime => times.push(None),
                            _ => timestamps.push(None),
                        }
                        continue;
                    };
                    match self.function.cast_base() {
                        JsonFunction::CastNumber => {
                            numbers.push(row_value(try_cast, || number_value(&argument))?);
                        }
                        JsonFunction::CastDouble => {
                            floats.push(row_value(try_cast, || double_value(&argument))?);
                        }
                        JsonFunction::CastInteger => {
                            integers.push(row_value(try_cast, || integer_value(&argument))?);
                        }
                        JsonFunction::CastBoolean => {
                            booleans.push(row_value(try_cast, || boolean_value(&argument))?);
                        }
                        JsonFunction::CastDate => {
                            dates.push(row_value(try_cast, || date_value(&argument))?);
                        }
                        JsonFunction::CastTime => {
                            times.push(row_value(try_cast, || time_value(&argument))?);
                        }
                        _ => {
                            timestamps.push(row_value(try_cast, || timestamp_value(&argument))?);
                        }
                    }
                }
                let array: ArrayRef = match self.function.cast_base() {
                    JsonFunction::CastNumber => Arc::new(
                        datafusion::arrow::array::Decimal128Array::from(numbers)
                            .with_precision_and_scale(crate::model::types::MAX_PRECISION, 0)
                            .map_err(|error| DataFusionError::Execution(error.to_string()))?,
                    ),
                    JsonFunction::CastDouble => {
                        Arc::new(datafusion::arrow::array::Float64Array::from(floats))
                    }
                    JsonFunction::CastInteger => {
                        Arc::new(datafusion::arrow::array::Int64Array::from(integers))
                    }
                    JsonFunction::CastBoolean => {
                        Arc::new(datafusion::arrow::array::BooleanArray::from(booleans))
                    }
                    JsonFunction::CastDate => {
                        Arc::new(datafusion::arrow::array::Date32Array::from(dates))
                    }
                    JsonFunction::CastTime => {
                        Arc::new(datafusion::arrow::array::Time64NanosecondArray::from(times))
                    }
                    _ => Arc::new(datafusion::arrow::array::TimestampMicrosecondArray::from(
                        timestamps,
                    )),
                };
                Ok(ColumnarValue::Array(array))
            }
            JsonFunction::GeographyNull | JsonFunction::GeometryNull => {
                Ok(text_array(vec![None::<String>; length]))
            }
            JsonFunction::AssertObject | JsonFunction::AssertArray => {
                let mut output = Vec::with_capacity(length);
                for index in 0..length {
                    let document = strict_document(&arrays[0], index)?;
                    let canonical = match document {
                        None => None,
                        Some(mut value) => {
                            let matches = match self.function {
                                JsonFunction::AssertObject => value.is_object(),
                                _ => value.is_array(),
                            };
                            let expected = if self.function == JsonFunction::AssertObject {
                                "OBJECT"
                            } else {
                                "ARRAY"
                            };
                            if !matches {
                                return Err(DataFusionError::Execution(format!(
                                    "Expression of type {} cannot be inserted into a column of type {expected}",
                                    json::type_name(&value)
                                )));
                            }
                            let escape_user = is_text(arrays[0].data_type())
                                && arrays
                                    .get(1)
                                    .and_then(|array| boolean_argument(array, index))
                                    .unwrap_or(false);
                            if escape_user {
                                value = json::escape_user_value(&value);
                            }
                            Some(emit(&value)?)
                        }
                    };
                    output.push(canonical);
                }
                Ok(text_array(output))
            }
        }
    }
}

/// Snowflake equality between a `VARIANT` value and a SQL value: the right-hand
/// side is represented as JSON, so a VARCHAR compares as a JSON string and a
/// JSON string is not equal to a JSON number.
pub(crate) fn json_equal(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::Null, Value::Null) => true,
        (Value::Bool(left), Value::Bool(right)) => left == right,
        (Value::Number(left), Value::Number(right)) => numbers_equal(left, right),
        (Value::String(left), Value::String(right)) => left == right,
        (Value::Array(left), Value::Array(right)) => {
            left.len() == right.len()
                && left
                    .iter()
                    .zip(right.iter())
                    .all(|(left, right)| json_equal(left, right))
        }
        (Value::Object(left), Value::Object(right)) => {
            left.len() == right.len()
                && left
                    .iter()
                    .all(|(key, left)| right.get(key).is_some_and(|right| json_equal(left, right)))
        }
        _ => false,
    }
}

fn numbers_equal(left: &serde_json::Number, right: &serde_json::Number) -> bool {
    let (left, right) = (left.to_string(), right.to_string());
    if let (Ok(left), Ok(right)) = (left.parse::<i128>(), right.parse::<i128>()) {
        return left == right;
    }
    match (left.parse::<f64>(), right.parse::<f64>()) {
        (Ok(left), Ok(right)) => left == right,
        _ => left == right,
    }
}

/// Canonical text for a value that leaves an expression, enforcing the
/// per-value size limit.
pub(crate) fn emit(value: &Value) -> Result<String> {
    json::canonical_checked(value).map_err(|error| DataFusionError::Execution(error.to_string()))
}

fn text_array(values: Vec<Option<String>>) -> ColumnarValue {
    ColumnarValue::Array(Arc::new(StringArray::from(values)))
}

pub(crate) fn parse_argument(array: &ArrayRef, row: usize) -> Option<Value> {
    strict_document(array, row).ok().flatten()
}

fn parse_arguments(array: &ArrayRef, length: usize) -> Vec<Option<Value>> {
    let mut output = Vec::with_capacity(length);
    for row in 0..length {
        output.push(parse_argument(array, row));
    }
    output
}

/// [`canonical_argument`] for every row, used by the `AS_*` family.
fn canonical_arguments(array: &ArrayRef, length: usize) -> Vec<Option<Value>> {
    let mut output = Vec::with_capacity(length);
    for row in 0..length {
        output.push(canonical_argument(array, row));
    }
    output
}

/// The text of a VARIANT that holds an INTEGER, as a `NUMBER(38,0)`.
fn integer_variant(value: Option<&Value>) -> Result<Option<i128>> {
    let Some(value) = value else {
        return Ok(None);
    };
    if json::number_kind(value) != Some(json::NumberKind::Integer) {
        return Ok(None);
    }
    let text = value.to_string();
    // The value *is* an INTEGER but does not fit `NUMBER(38,0)`: Snowflake raises
    // here rather than returning NULL.
    parse_decimal(&text, 0, crate::model::types::MAX_PRECISION)
        .map(Some)
        .ok_or_else(|| {
            DataFusionError::Execution(format!(
                "AS_INTEGER: {text} does not fit NUMBER({}, 0)",
                crate::model::types::MAX_PRECISION
            ))
        })
}

/// The value of a VARIANT that holds a DOUBLE.
/// A string whose lexicographic order is Snowflake's VARIANT order (encoded as
/// hex, so the bytes stay text-comparable).
///
/// Live ranks the types `BOOLEAN < NUMBER < VARCHAR < OBJECT < ARRAY <
/// NULL_VALUE` (a JSON null sorts last, as its own type), compares numbers
/// numerically and strings by code point, and compares arrays element by
/// element — `[1] < [1,2]` because the shorter one is a prefix. Objects compare
/// by their canonical text here; live's intra-object order does not follow the
/// keys, which is documented.
pub(crate) fn json_sort_key(value: &Value) -> Vec<u8> {
    let mut key = Vec::new();
    encode_sort_key(value, &mut key);
    key
}

fn encode_sort_key(value: &Value, key: &mut Vec<u8>) {
    match value {
        Value::Bool(item) => {
            key.push(1);
            key.push(u8::from(*item));
        }
        Value::Number(number) => {
            key.push(2);
            encode_number(&number.to_string(), key);
        }
        Value::String(text) => {
            key.push(3);
            key.extend_from_slice(text.as_bytes());
            key.push(0);
        }
        Value::Object(map) => {
            key.push(4);
            key.extend_from_slice(json::canonical(value).as_bytes());
            key.push(0);
            let _ = map;
        }
        Value::Array(items) => {
            key.push(5);
            for item in items {
                encode_sort_key(item, key);
            }
            key.push(0);
        }
        Value::Null => key.push(6),
    }
}

/// Numeric order from bytes: sign class, then the decimal exponent, then the
/// significant digits. Negative values invert the encoding, which reverses the
/// order inside the class.
///
/// The exponent is the count of digits the value has to the left of its decimal
/// point *within the significant digits*, which is `len(integer)` once the
/// spelling's leading zeros are discounted: `15` → 2, `1.5` → 1, `0.15` → 0,
/// `0.0015` → −2. Getting this wrong makes `0.15` compare equal to `15`, which
/// is what a live account does not do.
fn encode_number(text: &str, key: &mut Vec<u8>) {
    let (negative, body) = match text.strip_prefix('-') {
        Some(body) => (true, body),
        None => (false, text),
    };
    let (integer, fraction) = match body.split_once('.') {
        Some((integer, fraction)) => (integer, fraction),
        None => (body, ""),
    };
    let spelled: String = format!("{integer}{fraction}");
    let digits = spelled.trim_start_matches('0');
    if digits.is_empty() {
        // Zero, whatever its spelling.
        key.push(1);
        return;
    }
    // The digits the spelling spends on leading zeros (`0.0015` spends three:
    // the `0` of the integer part and two in the fraction).
    let leading_zeros = spelled.len() - digits.len();
    let exponent = integer.len() as i32 - leading_zeros as i32;
    // Significant digits only: a trailing zero carries no information and would
    // otherwise split equal values (`1.50` and `1.5`).
    let digits = digits.trim_end_matches('0');
    let mut body = Vec::new();
    body.push(u8::from(negative));
    let biased = (exponent + 0x8000) as u16;
    body.extend_from_slice(&biased.to_be_bytes());
    body.extend_from_slice(digits.as_bytes());
    body.push(0);
    if negative {
        // Invert so a larger magnitude sorts first among negatives.
        body[0] = 0;
        for byte in body.iter_mut().skip(1) {
            *byte = 0xFF - *byte;
        }
    } else {
        body[0] = 2;
    }
    key.extend_from_slice(&body);
}

/// `AS_DOUBLE` reads a DECIMAL or a DOUBLE, but not an exact INTEGER: live
/// answers `AS_DOUBLE(PARSE_JSON('3.21'))` with 3.21 and
/// `AS_DOUBLE(PARSE_JSON('15'))` with NULL.
fn double_variant(value: &Value) -> Option<f64> {
    matches!(
        json::number_kind(value),
        Some(json::NumberKind::Decimal | json::NumberKind::Double)
    )
    .then(|| value.as_f64())
    .flatten()
}

/// `CHECK_JSON`: NULL when the document is valid JSON (or the input is SQL NULL),
/// otherwise the parser's message.
///
/// A VARIANT that holds a *string* is checked by content, which is what the docs'
/// example table shows: the variant `"{\"ValidKey1\": …}"` reports the error of
/// the text inside it [docs: `functions/check_json`]. Every other JSON value is
/// valid by construction.
fn check_json(array: &ArrayRef, row: usize) -> Option<String> {
    match canonical_argument(array, row)? {
        Value::String(text) => {
            if text.trim().is_empty() {
                // An empty document is PARSE_JSON's NULL case, not an error.
                return None;
            }
            json::parse(&text).err().map(|error| {
                error
                    .to_string()
                    .trim_start_matches("Error parsing JSON: ")
                    .to_string()
            })
        }
        _ => None,
    }
}

/// Case-insensitive object field lookup for `GET_IGNORE_CASE`.
fn get_ignore_case<'a>(document: &'a Value, key: &str) -> Option<&'a Value> {
    let Value::Object(map) = document else {
        return None;
    };
    map.get(key).or_else(|| {
        map.iter()
            .find(|(name, _)| name.eq_ignore_ascii_case(key))
            .map(|(_, value)| value)
    })
}

/// Keys of `OBJECT_DELETE`/`OBJECT_PICK`.
///
/// Both take the keys as separate arguments; `OBJECT_PICK` also accepts one
/// `ARRAY` of keys, which `OBJECT_DELETE` does not document.
fn pick_keys(function: JsonFunction, arrays: &[ArrayRef], row: usize) -> Vec<String> {
    if function == JsonFunction::ObjectPick
        && arrays.len() == 1
        && let Some(Value::Array(items)) = parse_argument(&arrays[0], row)
    {
        return items
            .into_iter()
            .filter_map(|item| match item {
                Value::String(key) => Some(key),
                _ => None,
            })
            .collect();
    }
    arrays
        .iter()
        .filter_map(|array| text_argument(array, row))
        .collect()
}

/// Strict JSON document interpretation, used by `PARSE_JSON`: text must be
/// valid JSON; empty/whitespace-only and SQL NULL become SQL NULL.
pub(crate) fn strict_document(array: &ArrayRef, row: usize) -> Result<Option<Value>> {
    strict_document_mode(array, row, false)
}

/// `PARSE_JSON`'s `'s'` (strict, the default) and `'d'` (allow duplicate keys,
/// last value wins) modes [docs: `functions/parse_json#arguments`].
fn strict_document_mode(
    array: &ArrayRef,
    row: usize,
    allow_duplicates: bool,
) -> Result<Option<Value>> {
    // The untyped SQL NULL literal arrives as a `NullArray`, which carries no
    // validity bitmap, so `is_null` is false for it.
    if matches!(array.data_type(), DataType::Null) || array.is_null(row) {
        return Ok(None);
    }
    if is_text(array.data_type()) {
        let text = text_at(array, row).unwrap_or_default();
        if text.trim().is_empty() {
            return Ok(None);
        }
        let parsed = if allow_duplicates {
            json::parse_last_wins(&text)
        } else {
            json::parse(&text)
        };
        return parsed
            .map(Some)
            .map_err(|error| DataFusionError::Execution(error.to_string()));
    }
    Ok(native_value(array, row))
}

/// `PARSE_JSON`'s optional parameter: `'s'` (default) rejects duplicate object
/// keys, `'d'` keeps the last value of a duplicated key.
fn parse_parameter(array: Option<&ArrayRef>, row: usize) -> Result<bool> {
    let Some(array) = array else {
        return Ok(false);
    };
    match text_argument(array, row) {
        None => Ok(false),
        Some(text) => match text.trim().to_ascii_lowercase().as_str() {
            "" | "s" => Ok(false),
            "d" => Ok(true),
            other => Err(DataFusionError::Execution(format!(
                "invalid PARSE_JSON parameter '{other}'; expected 's' (strict) or 'd' (allow duplicates)"
            ))),
        },
    }
}

/// Lenient interpretation used by `TO_JSON`: non-JSON text becomes a JSON
/// string instead of raising an error.
fn lenient_document(array: &ArrayRef, row: usize) -> Option<Value> {
    json_argument(array, row)
}

/// Interpret one argument as a JSON value, parsing text that is an embedded
/// document. Numbers and booleans keep their native type.
///
/// This is the *lenient* reading used by `TO_JSON`, the object constructors and
/// the variant comparisons; `TO_VARIANT` must not use it (see
/// [`wrap_argument`]).
pub(crate) fn json_argument(array: &ArrayRef, row: usize) -> Option<Value> {
    if matches!(array.data_type(), DataType::Null) || array.is_null(row) {
        return None;
    }
    if is_text(array.data_type()) {
        let text = text_at(array, row).unwrap_or_default();
        let trimmed = text.trim_start();
        if (trimmed.starts_with('{') || trimmed.starts_with('['))
            && let Some(value) = json::try_parse(&text)
        {
            return Some(value);
        }
        return Some(Value::String(text));
    }
    native_value(array, row)
}

/// Read a *value* argument that [`super::json_rewrite`] wrapped in `to_variant`.
///
/// The wrapped form is canonical JSON text, so a strict parse is unambiguous:
/// `'5'` arrives as `"5"` (a string), `5` as `5`, a variant expression such as
/// `v:a` as the document it holds, and `PARSE_JSON('null')` as JSON null. When an
/// argument was not wrapped — a statement form that skips the rewrite, or a UDF
/// called directly — the text is parsed when it is a document and otherwise kept
/// as a string.
pub(crate) fn canonical_argument(array: &ArrayRef, row: usize) -> Option<Value> {
    strict_document(array, row)
        .ok()
        .flatten()
        .or_else(|| json_argument(array, row))
}

/// Read an object key argument.
///
/// A VARCHAR key is used as-is, a *variant* string loses its JSON quotes
/// (`v:k` holding `"role"` is the key `role`, where reading the cell as text
/// would give `"\"role\""`), a non-string value is coerced to its JSON text the
/// way Snowflake coerces keys to VARCHAR, and a NULL key drops the pair.
fn key_argument(array: &ArrayRef, row: usize) -> Option<String> {
    match canonical_argument(array, row)? {
        Value::Null => None,
        Value::String(text) => Some(json::unescape_user_string(&text)),
        other => Some(json::text_value(&other)),
    }
}

/// `true` when the cell is SQL NULL. The untyped `NULL` literal arrives as a
/// `Null` array, which carries no validity bitmap.
pub(crate) fn is_null_argument(array: &ArrayRef, row: usize) -> bool {
    matches!(array.data_type(), DataType::Null) || array.is_null(row)
}

/// Interpret one argument as a JSON value *without* parsing text: a string stays
/// a JSON string even when the text happens to be a JSON document.
///
/// `TO_VARIANT` and the `::VARIANT` cast both mean this, and the difference is
/// observable: `PARSE_JSON('{"PI":3.14}')` is an OBJECT while
/// `TO_VARIANT('{"PI":3.14}')` is the VARCHAR `{"PI":3.14}`, and the two do not
/// compare equal. [docs: `functions/parse_json#comparing-parse_json-and-to_variant`]
fn wrap_argument(array: &ArrayRef, row: usize) -> Option<Value> {
    if matches!(array.data_type(), DataType::Null) || array.is_null(row) {
        return None;
    }
    if is_text(array.data_type()) {
        return Some(Value::String(json::escape_user_string(
            &text_at(array, row).unwrap_or_default(),
        )));
    }
    native_value(array, row)
}

fn native_value(array: &ArrayRef, row: usize) -> Option<Value> {
    if matches!(array.data_type(), DataType::Null) || array.is_null(row) {
        return None;
    }
    if matches!(array.data_type(), DataType::Boolean) {
        return boolean_argument(array, row).map(Value::Bool);
    }
    if let Some((tag, payload)) = typed_payload(array, row) {
        return Some(Value::String(json::tagged_string(tag, &payload)));
    }
    let text = array_value_to_string(array, row).ok()?;
    Some(json::try_parse(&text).unwrap_or(Value::String(text)))
}

/// The cast-derived tag and text payload of a typed SQL value wrapped as a
/// VARIANT. The tags follow the Arrow types the engine uses, which collapse
/// `TIMESTAMP_LTZ` and `TIMESTAMP_TZ` onto one zone-bearing timestamp.
fn typed_payload(array: &ArrayRef, row: usize) -> Option<(json::VariantTag, String)> {
    match array.data_type() {
        DataType::Date32 | DataType::Date64 => {
            Some((json::VariantTag::Date, date_payload(array, row)?))
        }
        DataType::Time32(_) | DataType::Time64(_) => {
            Some((json::VariantTag::Time, time_payload(array, row)?))
        }
        DataType::Timestamp(_, timezone) => {
            let tag = if timezone.is_some() {
                json::VariantTag::TimestampTz
            } else {
                json::VariantTag::TimestampNtz
            };
            Some((tag, timestamp_payload(array, row)?))
        }
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
            Some((json::VariantTag::Binary, binary_payload(array, row)?))
        }
        _ => None,
    }
}

fn date_payload(array: &ArrayRef, row: usize) -> Option<String> {
    let days = if let Some(values) = array
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Date32Array>()
    {
        i64::from(values.value(row))
    } else {
        array
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Date64Array>()?
            .value(row)
            .div_euclid(86_400_000)
    };
    let date = chrono::DateTime::from_timestamp(days * 86_400, 0)?.date_naive();
    Some(date.format("%Y-%m-%d").to_string())
}

fn time_payload(array: &ArrayRef, row: usize) -> Option<String> {
    let nanos = if let Some(values) = array
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Time64NanosecondArray>()
    {
        i128::from(values.value(row))
    } else if let Some(values) = array
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Time64MicrosecondArray>()
    {
        i128::from(values.value(row)) * 1_000
    } else if let Some(values) = array
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Time32SecondArray>()
    {
        i128::from(values.value(row)) * 1_000_000_000
    } else {
        i128::from(
            array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Time32MillisecondArray>()?
                .value(row),
        ) * 1_000_000
    };
    let seconds = u32::try_from(nanos.div_euclid(1_000_000_000)).ok()?;
    let fraction = u32::try_from(nanos.rem_euclid(1_000_000_000)).ok()?;
    let time = chrono::NaiveTime::from_num_seconds_from_midnight_opt(seconds, fraction)?;
    Some(format_time(time))
}

fn format_time(time: chrono::NaiveTime) -> String {
    use chrono::Timelike;
    let base = time.format("%H:%M:%S").to_string();
    let nanos = time.nanosecond();
    if nanos == 0 {
        base
    } else {
        let digits = format!("{nanos:09}");
        format!("{base}.{}", digits.trim_end_matches('0'))
    }
}

fn timestamp_payload(array: &ArrayRef, row: usize) -> Option<String> {
    use datafusion::arrow::array::{
        TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
        TimestampSecondArray,
    };
    use datafusion::arrow::datatypes::TimeUnit;
    let (value, unit_nanos) = match array.data_type() {
        DataType::Timestamp(TimeUnit::Second, _) => (
            array
                .as_any()
                .downcast_ref::<TimestampSecondArray>()?
                .value(row),
            1_000_000_000i128,
        ),
        DataType::Timestamp(TimeUnit::Millisecond, _) => (
            array
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()?
                .value(row),
            1_000_000i128,
        ),
        DataType::Timestamp(TimeUnit::Microsecond, _) => (
            array
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()?
                .value(row),
            1_000i128,
        ),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => (
            array
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()?
                .value(row),
            1i128,
        ),
        _ => return None,
    };
    let total = i128::from(value) * unit_nanos;
    let seconds = i64::try_from(total.div_euclid(1_000_000_000)).ok()?;
    let nanos = u32::try_from(total.rem_euclid(1_000_000_000)).ok()?;
    let naive = chrono::DateTime::from_timestamp(seconds, nanos)?.naive_utc();
    use chrono::Timelike;
    let base = naive.format("%Y-%m-%d %H:%M:%S").to_string();
    let fraction = naive.nanosecond();
    if fraction == 0 {
        Some(base)
    } else {
        let digits = format!("{fraction:09}");
        Some(format!("{base}.{}", digits.trim_end_matches('0')))
    }
}

fn binary_payload(array: &ArrayRef, row: usize) -> Option<String> {
    if let Some(values) = array
        .as_any()
        .downcast_ref::<datafusion::arrow::array::BinaryArray>()
    {
        return Some(hex::encode_upper(values.value(row)));
    }
    if let Some(values) = array
        .as_any()
        .downcast_ref::<datafusion::arrow::array::LargeBinaryArray>()
    {
        return Some(hex::encode_upper(values.value(row)));
    }
    if let Some(values) = array
        .as_any()
        .downcast_ref::<datafusion::arrow::array::BinaryViewArray>()
    {
        return Some(hex::encode_upper(values.value(row)));
    }
    None
}

fn text_at(array: &ArrayRef, row: usize) -> Option<String> {
    if matches!(array.data_type(), DataType::Null) || array.is_null(row) {
        return None;
    }
    array_value_to_string(array, row).ok()
}

fn text_argument(array: &ArrayRef, row: usize) -> Option<String> {
    text_at(array, row)
}

/// One VARIANT argument, decoded one level: the scalar casts read the value a
/// document holds and refuse the rest the way live does (`100071`), rather than
/// answering NULL for a value the target type cannot read.
enum VariantValue {
    Text(String),
    Number(String),
    Bool(bool),
    /// JSON `null`, which converts to SQL NULL rather than failing.
    Null,
    /// An OBJECT or ARRAY, which no scalar conversion accepts.
    Container,
}

/// The decoded value plus the document text it came from, which live repeats in
/// its error message (`"abc"` keeps its quotes).
struct VariantArgument {
    value: VariantValue,
    raw: String,
    /// The typed-VARIANT tag, when the stored scalar carried one. The scalar
    /// casts other than DATE accept the payload as its text; DATE distinguishes
    /// a VARIANT holding a DATE from one holding a TIME or TIMESTAMP.
    tag: Option<json::VariantTag>,
}

impl VariantArgument {
    /// The text the parsers below read. `None` is SQL NULL or a JSON null; a
    /// container is the `100071` error.
    fn scalar_text(&self, target: &'static str) -> Result<Option<&str>> {
        match &self.value {
            VariantValue::Null => Ok(None),
            VariantValue::Text(text) | VariantValue::Number(text) => Ok(Some(text)),
            VariantValue::Bool(value) => Ok(Some(if *value { "true" } else { "false" })),
            VariantValue::Container => {
                Err(EmulatorError::variant_cast_datafusion(&self.raw, target))
            }
        }
    }

    /// The numeric conversion's view: a boolean variant is `1`/`0`
    /// (`functions/to_decimal`: "If the variant contains a Boolean value, the
    /// result is 0 or 1").
    fn number_text(&self, target: &'static str) -> Result<Option<&str>> {
        match &self.value {
            VariantValue::Bool(value) => Ok(Some(if *value { "1" } else { "0" })),
            _ => self.scalar_text(target),
        }
    }

    fn is_number(&self) -> bool {
        matches!(self.value, VariantValue::Number(_))
    }
}

fn variant_argument(array: &ArrayRef, row: usize) -> Result<Option<VariantArgument>> {
    if matches!(array.data_type(), DataType::Null) || array.is_null(row) {
        return Ok(None);
    }
    let mut raw = text_at(array, row).unwrap_or_default();
    let Some(document) = json::try_parse(&raw) else {
        // Not a document: a plain string, which the casts read as text.
        return Ok(Some(VariantArgument {
            value: VariantValue::Text(raw.clone()),
            raw,
            tag: None,
        }));
    };
    let mut tag = None;
    let value = match document {
        Value::Null => VariantValue::Null,
        Value::String(text) => match json::split_tagged(&text) {
            Some((found, payload)) => {
                tag = Some(found);
                // A typed scalar displays with its default format and quotes
                // the way the JSON string does, which is what live repeats in
                // `Failed to cast variant value "…" to DATE`.
                let rendered = json::text_value(&Value::String(text.clone()));
                raw = serde_json::to_string(&rendered).unwrap_or(rendered);
                VariantValue::Text(payload.to_string())
            }
            None => VariantValue::Text(json::unescape_user_string(&text)),
        },
        Value::Number(number) => VariantValue::Number(number.to_string()),
        Value::Bool(value) => VariantValue::Bool(value),
        Value::Object(_) | Value::Array(_) => VariantValue::Container,
    };
    Ok(Some(VariantArgument { value, raw, tag }))
}

fn has_variant_tag(value: &Value, wanted: json::VariantTag) -> bool {
    matches!(
        value,
        Value::String(text) if json::split_tagged(text).is_some_and(|(tag, _)| tag == wanted)
    )
}

fn tagged_scalar_value(payload: &str) -> Option<VariantArgument> {
    Some(VariantArgument {
        value: VariantValue::Text(payload.to_string()),
        raw: payload.to_string(),
        tag: None,
    })
}

/// One row of a `CAST`/`TRY_CAST` pair: a failing `TRY_CAST` row is NULL rather
/// than an error [docs: `functions/try_cast`], and the strict cast raises the
/// error unchanged.
fn row_value<T>(try_cast: bool, convert: impl FnOnce() -> Result<Option<T>>) -> Result<Option<T>> {
    match convert() {
        Ok(value) => Ok(value),
        Err(_) if try_cast => Ok(None),
        Err(error) => Err(error),
    }
}

/// `CAST(variant AS NUMBER)` — a number, or the text that reads as one
/// [docs: `functions/to_number`].
fn number_value(argument: &VariantArgument) -> Result<Option<i128>> {
    let text = argument.number_text("FIXED")?;
    let value = text.and_then(parse_number);
    if text.is_some() && value.is_none() {
        return Err(EmulatorError::variant_cast_datafusion(
            &argument.raw,
            "FIXED",
        ));
    }
    Ok(value)
}

fn double_value(argument: &VariantArgument) -> Result<Option<f64>> {
    let text = argument.number_text("REAL")?;
    let value = text.and_then(|text| text.trim().parse::<f64>().ok());
    if text.is_some() && value.is_none() {
        return Err(EmulatorError::variant_cast_datafusion(
            &argument.raw,
            "REAL",
        ));
    }
    Ok(value)
}

fn integer_value(argument: &VariantArgument) -> Result<Option<i64>> {
    let text = argument.number_text("FIXED")?;
    let value = match text.and_then(|text| text.trim().parse::<f64>().ok()) {
        Some(value) if value >= i64::MIN as f64 && value <= i64::MAX as f64 => {
            Some(value.round() as i64)
        }
        Some(value) => {
            return Err(DataFusionError::Execution(format!(
                "Numeric value '{value}' is out of range for an integer"
            )));
        }
        None => None,
    };
    if text.is_some() && value.is_none() {
        return Err(EmulatorError::variant_cast_datafusion(
            &argument.raw,
            "FIXED",
        ));
    }
    Ok(value)
}

fn boolean_value(argument: &VariantArgument) -> Result<Option<bool>> {
    match &argument.value {
        VariantValue::Bool(value) => Ok(Some(*value)),
        _ => {
            let text = argument.scalar_text("BOOLEAN")?;
            // A number reads as zero/non-zero (`functions/to_boolean`).
            let value = text.and_then(|text| match text.trim().to_ascii_lowercase().as_str() {
                "true" | "1" => Some(true),
                "false" | "0" => Some(false),
                _ => text.trim().parse::<f64>().ok().map(|value| value != 0.0),
            });
            if text.is_some() && value.is_none() {
                return Err(EmulatorError::variant_cast_datafusion(
                    &argument.raw,
                    "BOOLEAN",
                ));
            }
            Ok(value)
        }
    }
}

/// `CAST(variant AS DATE)` — a variant date comes out of a *string*: live
/// refuses a JSON number (`Failed to cast variant value 1 to DATE`), and the
/// string is converted by the rules `functions/to_date` states for a VARCHAR,
/// because a VARIANT containing a string *is* a string conversion. A VARIANT
/// holding a DATE preserves it; one holding a TIME or TIMESTAMP is refused,
/// because "TO_DATE accepts a TIMESTAMP value, it does not accept a TIMESTAMP
/// value inside a VARIANT" [docs: `functions/to_date`].
fn date_value(argument: &VariantArgument) -> Result<Option<i32>> {
    if matches!(argument.tag, Some(tag) if tag != json::VariantTag::Date) {
        return Err(EmulatorError::variant_cast_datafusion(
            &argument.raw,
            "DATE",
        ));
    }
    if argument.is_number() {
        return Err(EmulatorError::variant_cast_datafusion(
            &argument.raw,
            "DATE",
        ));
    }
    let Some(text) = argument.scalar_text("DATE")? else {
        return Ok(None);
    };
    super::dt_udf::auto_date(text)
        .map(|date| {
            (date - chrono::NaiveDate::from_ymd_opt(1970, 1, 1).expect("epoch date")).num_days()
                as i32
        })
        .ok_or_else(|| EmulatorError::variant_cast_datafusion(&argument.raw, "DATE"))
        .map(Some)
}

fn time_value(argument: &VariantArgument) -> Result<Option<i64>> {
    // TIME converts from a variant *string* only, like DATE: live refuses a
    // number.
    let text = argument.scalar_text("TIME")?;
    let value = text.and_then(parse_time_nanos);
    if text.is_some() && value.is_none() {
        return Err(EmulatorError::variant_cast_datafusion(
            &argument.raw,
            "TIME",
        ));
    }
    Ok(value)
}

fn timestamp_value(argument: &VariantArgument) -> Result<Option<i64>> {
    let text = argument.scalar_text("TIMESTAMP_NTZ")?;
    // A JSON number is an epoch reading; a string is a timestamp
    // (`functions/to_timestamp`, usage notes).
    let value = text.and_then(|text| {
        if argument.is_number() {
            parse_epoch_micros(text)
        } else {
            parse_timestamp_micros(text)
        }
    });
    if text.is_some() && value.is_none() {
        return Err(EmulatorError::variant_cast_datafusion(
            &argument.raw,
            "TIMESTAMP_NTZ",
        ));
    }
    Ok(value)
}

fn decimal_value(argument: &VariantArgument, precision: u8, scale: u8) -> Result<Option<i128>> {
    let text = argument.number_text("FIXED")?;
    let value = text.and_then(|text| parse_decimal(text, scale, precision));
    if text.is_some() && value.is_none() {
        return Err(EmulatorError::variant_cast_datafusion(
            &argument.raw,
            "FIXED",
        ));
    }
    Ok(value)
}

/// A time read out of a variant string: `HH:MM`, `HH:MM:SS`, and a fractional
/// second, which is what `TO_TIME`'s AUTO format accepts.
fn parse_time_nanos(text: &str) -> Option<i64> {
    for format in ["%H:%M:%S%.f", "%H:%M", "%H:%M:%S"] {
        if let Ok(time) = chrono::NaiveTime::parse_from_str(text.trim(), format) {
            use chrono::Timelike;
            return Some(
                i64::from(time.num_seconds_from_midnight()) * 1_000_000_000
                    + i64::from(time.nanosecond()),
            );
        }
    }
    None
}

/// A number the numeric conversions accept: an exact integer if it fits, else the
/// rounded `f64` reading.
fn parse_number(text: &str) -> Option<i128> {
    let text = text.trim();
    text.parse::<i128>()
        .ok()
        .or_else(|| text.parse::<f64>().ok().map(|value| value.round() as i128))
}

/// A JSON number read as epoch units, with the thresholds `functions/to_date`
/// states: below 31536000000 it is seconds, then milliseconds, then
/// microseconds, and anything larger is nanoseconds.
fn parse_epoch_micros(text: &str) -> Option<i64> {
    let value = text.trim().parse::<f64>().ok()?;
    let micros = if value < 31_536_000_000.0 {
        value * 1e6
    } else if value < 31_536_000_000_000.0 {
        value * 1e3
    } else if value < 31_536_000_000_000_000.0 {
        value
    } else {
        value / 1e3
    };
    (micros >= i64::MIN as f64 && micros <= i64::MAX as f64).then_some(micros.round() as i64)
}

fn parse_timestamp_micros(text: &str) -> Option<i64> {
    let text = text.trim();
    parse_naive_timestamp(text).or_else(|| {
        // A `TIMESTAMP_NTZ` value keeps the wallclock it was written with, so an
        // offset suffix is dropped (`'… 03:04:05 +02:00'::TIMESTAMP_NTZ` is
        // 03:04:05, live).
        let wallclock = without_offset(text);
        (wallclock != text).then(|| parse_naive_timestamp(wallclock))?
    })
}

fn parse_naive_timestamp(text: &str) -> Option<i64> {
    let text = text.trim();
    for format in [
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%d %H:%M:%S",
    ] {
        if let Ok(value) = chrono::NaiveDateTime::parse_from_str(text, format) {
            return Some(value.and_utc().timestamp_micros());
        }
    }
    chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d")
        .ok()
        .and_then(|date| date.and_hms_opt(0, 0, 0))
        .map(|value| value.and_utc().timestamp_micros())
}

/// The text without a trailing UTC designator or `±HH:MM`/`±HHMM` offset.
fn without_offset(text: &str) -> &str {
    let text = text.trim_end();
    if let Some(rest) = text.strip_suffix('Z').or_else(|| text.strip_suffix('z')) {
        return rest.trim_end();
    }
    for length in [6, 5] {
        if text.len() <= length {
            continue;
        }
        let (head, tail) = text.split_at(text.len() - length);
        let sign = tail.starts_with(['+', '-']);
        if sign && tail[1..].chars().all(|c| c.is_ascii_digit() || c == ':') {
            return head.trim_end();
        }
    }
    text
}

fn bool_argument(array: &ArrayRef, row: usize) -> Option<bool> {
    if matches!(array.data_type(), DataType::Null) || array.is_null(row) {
        return None;
    }
    if let Some(values) = array
        .as_any()
        .downcast_ref::<datafusion::arrow::array::BooleanArray>()
    {
        return Some(values.value(row));
    }
    text_argument(array, row)
        .map(|text| matches!(text.trim().to_ascii_uppercase().as_str(), "TRUE" | "1"))
}

fn boolean_argument(array: &ArrayRef, row: usize) -> Option<bool> {
    array
        .as_any()
        .downcast_ref::<BooleanArray>()
        .and_then(|values| values.is_valid(row).then(|| values.value(row)))
}

/// Returns `Ok(None)` for SQL NULL and `Err(())` for an out-of-range index.
fn get_key(array: &ArrayRef, row: usize) -> Result<Option<json::PathSegment>, ()> {
    if matches!(array.data_type(), DataType::Null) || array.is_null(row) {
        return Ok(None);
    }
    if let Some(values) = array
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
    {
        let index = values.value(row);
        return match usize::try_from(index) {
            Ok(index) => Ok(Some(json::PathSegment::Index(index))),
            Err(_) => Err(()),
        };
    }
    let Some(text) = text_at(array, row) else {
        return Ok(None);
    };
    match text.parse::<usize>() {
        Ok(index) => Ok(Some(json::PathSegment::Index(index))),
        Err(_) => Ok(Some(json::PathSegment::Key(text))),
    }
}

fn int_value(value: &datafusion::common::ScalarValue) -> Option<i64> {
    match value {
        datafusion::common::ScalarValue::Int8(Some(value)) => Some(*value as i64),
        datafusion::common::ScalarValue::Int16(Some(value)) => Some(*value as i64),
        datafusion::common::ScalarValue::Int32(Some(value)) => Some(*value as i64),
        datafusion::common::ScalarValue::Int64(Some(value)) => Some(*value),
        datafusion::common::ScalarValue::UInt8(Some(value)) => Some(*value as i64),
        datafusion::common::ScalarValue::UInt16(Some(value)) => Some(*value as i64),
        datafusion::common::ScalarValue::UInt32(Some(value)) => Some(*value as i64),
        datafusion::common::ScalarValue::UInt64(Some(value)) => i64::try_from(*value).ok(),
        _ => None,
    }
}

/// Why a `NUMBER(p,s)` conversion produced no value.
///
/// Snowflake splits the two failures: text it cannot read as a number (or a
/// value too large for the 39-digit accumulator) is `100038 (22018) Numeric
/// value '…' is not recognized`, while a value that was read but does not fit
/// the declared precision is `100039 (22003) … is out of range`. Which one a
/// string gets is measurable: `'1e38'::NUMBER(38,0)` is out of range (39 digits
/// fit the accumulator) but `'99e37'::NUMBER(38,0)` and `'1e39'::NUMBER(38,0)`
/// are not recognized (both exceed it), so the split follows the accumulator,
/// not the digit count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DecimalOutcome {
    /// The value, as the integer form implied by the target scale.
    Value(i128),
    /// Read as a number, but wider than the declared precision.
    OutOfRange,
    /// Not a number Snowflake reads, or too wide for the accumulator.
    Unrecognized,
}

/// Exact `NUMBER(p,s)` conversion: the decimal text is scaled as an `i128`
/// instead of going through `f64`, and rounded half away from zero.
///
/// The exponent is bounded by the target precision before any padding happens,
/// so a value such as `1e999999999` cannot allocate gigabytes.
pub(crate) fn parse_decimal(text: &str, scale: u8, precision: u8) -> Option<i128> {
    match parse_decimal_outcome(text, scale, precision) {
        DecimalOutcome::Value(value) => Some(value),
        DecimalOutcome::OutOfRange | DecimalOutcome::Unrecognized => None,
    }
}

/// [`parse_decimal`], reporting which failure it was.
///
/// The grammar is Snowflake's string grammar, not Arrow's: surrounding
/// whitespace is trimmed, and a missing mantissa or exponent is read as 0
/// (`'E'` and `'1e'` are 0 and 1), which `functions/to_decimal` states as
/// "omitting the mantissa or exponent is allowed and is interpreted as 0".
pub(crate) fn parse_decimal_outcome(text: &str, scale: u8, precision: u8) -> DecimalOutcome {
    let text = text.trim();
    if text.is_empty() {
        return DecimalOutcome::Unrecognized;
    }
    let (mantissa, exponent) = match text.find(['e', 'E']) {
        Some(index) => match exponent_value(&text[index + 1..]) {
            Some(exponent) => (&text[..index], exponent),
            None => return DecimalOutcome::Unrecognized,
        },
        None => (text, 0),
    };
    let negative = mantissa.starts_with('-');
    let unsigned = mantissa.trim_start_matches(['-', '+']);
    let (integer_part, fraction_part) = match unsigned.split_once('.') {
        Some((integer, fraction)) => (integer, fraction),
        None => (unsigned, ""),
    };
    if !integer_part
        .chars()
        .chain(fraction_part.chars())
        .all(|character| character.is_ascii_digit())
    {
        return DecimalOutcome::Unrecognized;
    }
    // A mantissa with no digits at all is 0 when a decimal point or an exponent
    // is written (`'.'`, `'-.'`, `'e5'`, `'E'`), and not a number without one
    // (`''`, `'-'`, `'+'`).
    if integer_part.is_empty() && fraction_part.is_empty() {
        if unsigned.contains('.') || text.len() != mantissa.len() {
            return DecimalOutcome::Value(0);
        }
        return DecimalOutcome::Unrecognized;
    }
    // A zero mantissa stays zero whatever the exponent is.
    if integer_part
        .chars()
        .chain(fraction_part.chars())
        .all(|character| character == '0')
    {
        return DecimalOutcome::Value(0);
    }
    let mut digits = format!("{integer_part}{fraction_part}");
    let current_scale = fraction_part.len() as i64 - i64::from(exponent);
    let target = i64::from(scale);
    if current_scale < target {
        let pad = target - current_scale;
        // `i128` holds at most 39 decimal digits, so anything that would need a
        // 40th cannot be accumulated and is "not recognized" rather than "out of
        // range". The bound also keeps a hostile exponent from allocating.
        if pad > MAX_ACCUMULATOR_DIGITS {
            return DecimalOutcome::Unrecognized;
        }
        for _ in 0..pad {
            digits.push('0');
        }
    } else if current_scale > target {
        let Some(cut) = usize::try_from(current_scale - target).ok() else {
            return DecimalOutcome::Unrecognized;
        };
        if cut >= digits.len() {
            // Every digit is dropped, so only an exactly-half step rounds up:
            // `0.5` at scale 0 is 1, `0.05` is 0.
            let round_up = cut == digits.len() && digits.as_bytes()[0] >= b'5';
            digits = if round_up { "1" } else { "0" }.to_string();
        } else {
            let split = digits.len() - cut;
            let round_up = digits.as_bytes()[split] >= b'5';
            digits.truncate(split);
            if round_up {
                let mut carry = digits.as_bytes().to_vec();
                let bytes = carry.clone();
                let mut index = bytes.len();
                let mut overflow = true;
                while index > 0 {
                    index -= 1;
                    let digit = bytes[index];
                    if digit < b'9' {
                        carry[index] = digit + 1;
                        overflow = false;
                        break;
                    }
                    carry[index] = b'0';
                }
                if overflow {
                    carry.insert(0, b'1');
                }
                digits = match String::from_utf8(carry) {
                    Ok(digits) => digits,
                    Err(_) => return DecimalOutcome::Unrecognized,
                };
            }
        }
    }
    // The accumulator decides before the declared precision does: `1e38`
    // (39 digits) still fits it and is "out of range", while `1e39` (40) and
    // `99e37` (= 9.9e38) overflow it and are "not recognized" — which is what a
    // live account answers for each.
    let value: i128 = if digits.trim_start_matches('0').is_empty() {
        0
    } else {
        match digits.parse() {
            Ok(value) => value,
            Err(_) => return DecimalOutcome::Unrecognized,
        }
    };
    if digits.trim_start_matches('0').len() > precision as usize {
        return DecimalOutcome::OutOfRange;
    }
    DecimalOutcome::Value(if negative { -value } else { value })
}

/// Decimal digits an `i128` accumulator can hold (`i128::MAX` has 39).
const MAX_ACCUMULATOR_DIGITS: i64 = 39;

/// The exponent of a numeric literal's `e` part, with Snowflake's leniency: an
/// omitted or sign-only exponent is 0 (`'1e'` and `'1e-'` are 1). `None` means
/// the exponent text is not a number at all (`'e.'`, `'1e 10'`).
fn exponent_value(text: &str) -> Option<i32> {
    let digits = text.trim_start_matches(['+', '-']);
    if digits.is_empty() {
        return Some(0);
    }
    if !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    // A value past `i32` is still "very large"/"very negative" for the checks
    // below, and must not turn `0e999…9` into an error.
    Some(
        text.parse::<i64>()
            .map(|exponent| {
                i32::try_from(exponent).unwrap_or(if exponent < 0 { i32::MIN } else { i32::MAX })
            })
            .unwrap_or(i32::MAX),
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FlattenMode {
    Object,
    Array,
    Both,
}

impl FlattenMode {
    fn parse(text: &str) -> Result<Self, ()> {
        match text.trim().to_ascii_uppercase().as_str() {
            "OBJECT" => Ok(Self::Object),
            "ARRAY" => Ok(Self::Array),
            "BOTH" | "" => Ok(Self::Both),
            _ => Err(()),
        }
    }

    fn emits_objects(self) -> bool {
        matches!(self, Self::Object | Self::Both)
    }

    fn emits_arrays(self) -> bool {
        matches!(self, Self::Array | Self::Both)
    }
}

#[derive(Debug, Clone, Default)]
struct FlatRow {
    key: Option<String>,
    path: String,
    index: Option<i64>,
    value: Option<String>,
    this: Option<String>,
}

/// Expand one input document into FLATTEN rows.
///
/// `PATH` is resolved first; `OUTER` produces a single all-NULL row when the
/// path is missing or the value has no entries; `RECURSIVE` also walks nested
/// containers, with `MODE` deciding whether object keys, array elements, or both
/// produce rows.
fn flatten_rows(
    document: Option<&Value>,
    path: Option<&str>,
    outer: bool,
    recursive: bool,
    mode: FlattenMode,
) -> Vec<FlatRow> {
    let Some(document) = document else {
        // SQL NULL input: Snowflake documents neither case; emit no rows.
        return Vec::new();
    };
    let segments = path.and_then(|path| json::parse_path(path).ok());
    let mut rows = Vec::new();
    let target = segments.and_then(|segments| json::resolve(document, &segments));
    let path_text = path.unwrap_or_default();
    let Some(target) = target else {
        if outer {
            rows.push(FlatRow {
                this: Some(json::canonical(document)),
                ..FlatRow::default()
            });
        }
        return rows;
    };
    expand_value(target, path_text, recursive, outer, mode, &mut rows);
    rows
}

fn expand_value(
    value: &Value,
    path: &str,
    recursive: bool,
    outer: bool,
    mode: FlattenMode,
    rows: &mut Vec<FlatRow>,
) {
    let start = rows.len();
    match value {
        Value::Object(map) => {
            let container = json::canonical(value);
            for (key, entry) in map {
                let child_path = if path.is_empty() {
                    key.clone()
                } else {
                    format!("{path}.{key}")
                };
                if mode.emits_objects() {
                    rows.push(FlatRow {
                        key: Some(key.clone()),
                        path: child_path.clone(),
                        index: None,
                        value: Some(json::canonical(entry)),
                        this: Some(container.clone()),
                    });
                }
                if recursive && is_container(entry) {
                    expand_value(entry, &child_path, true, false, mode, rows);
                }
            }
        }
        Value::Array(items) => {
            let container = json::canonical(value);
            for (index, entry) in items.iter().enumerate() {
                let child_path = format!("{path}[{index}]");
                if mode.emits_arrays() {
                    rows.push(FlatRow {
                        key: None,
                        path: child_path.clone(),
                        index: Some(index as i64),
                        value: Some(json::canonical(entry)),
                        this: Some(container.clone()),
                    });
                }
                if recursive && is_container(entry) {
                    expand_value(entry, &child_path, true, false, mode, rows);
                }
            }
        }
        _ => {}
    }
    if rows.len() == start && outer {
        push_empty_row(path, value, rows);
    }
}

fn is_container(value: &Value) -> bool {
    value.is_object() || value.is_array()
}

fn push_empty_row(path: &str, value: &Value, rows: &mut Vec<FlatRow>) {
    rows.push(FlatRow {
        key: None,
        path: path.to_string(),
        index: None,
        value: None,
        this: Some(json::canonical(value)),
    });
}

fn build_flatten_list(rows: Vec<Vec<FlatRow>>) -> ArrayRef {
    let mut seq = Int64Builder::new();
    let mut key = StringBuilder::new();
    let mut path = StringBuilder::new();
    let mut index = Int64Builder::new();
    let mut value = StringBuilder::new();
    let mut this = StringBuilder::new();
    let mut offsets: Vec<i32> = vec![0];
    let mut current = 0i32;
    for (record, group) in rows.iter().enumerate() {
        for row in group {
            // `SEQ` is the 1-based input record's sequence number, so every row a
            // record expands into repeats it (live: `SPLIT_TO_TABLE` over two
            // inputs reports 1,1,1,2,2).
            seq.append_value(record as i64 + 1);
            match &row.key {
                Some(text) => key.append_value(text),
                None => key.append_null(),
            }
            path.append_value(&row.path);
            match row.index {
                Some(number) => index.append_value(number),
                None => index.append_null(),
            }
            match &row.value {
                Some(text) => value.append_value(text),
                None => value.append_null(),
            }
            match &row.this {
                Some(text) => this.append_value(text),
                None => this.append_null(),
            }
        }
        current += group.len() as i32;
        offsets.push(current);
    }
    let fields = flatten_fields();
    let structs = datafusion::arrow::array::StructArray::new(
        fields.clone(),
        vec![
            Arc::new(seq.finish()),
            Arc::new(key.finish()),
            Arc::new(path.finish()),
            Arc::new(index.finish()),
            Arc::new(value.finish()),
            Arc::new(this.finish()),
        ],
        None,
    );
    Arc::new(datafusion::arrow::array::ListArray::new(
        Arc::new(datafusion::arrow::datatypes::Field::new(
            "item",
            DataType::Struct(fields),
            true,
        )),
        datafusion::arrow::buffer::OffsetBuffer::new(
            datafusion::arrow::buffer::ScalarBuffer::from(offsets),
        ),
        Arc::new(structs),
        None,
    ))
}

pub fn udfs() -> Vec<ScalarUDF> {
    [
        JsonFunction::ParseJson,
        JsonFunction::TryParseJson,
        JsonFunction::ToVariant,
        JsonFunction::ToJson,
        JsonFunction::ObjectConstruct,
        JsonFunction::ObjectConstructKeepNull,
        JsonFunction::ObjectKeys,
        JsonFunction::TypeOf,
        JsonFunction::IsObject,
        JsonFunction::IsVarchar,
        JsonFunction::IsChar,
        JsonFunction::IsNumber,
        JsonFunction::IsInteger,
        JsonFunction::IsDecimal,
        JsonFunction::IsDouble,
        JsonFunction::IsBoolean,
        JsonFunction::IsDate,
        JsonFunction::IsDateValue,
        JsonFunction::IsTime,
        JsonFunction::IsTimestampNtz,
        JsonFunction::IsTimestampLtz,
        JsonFunction::IsTimestampTz,
        JsonFunction::IsBinary,
        JsonFunction::IsArray,
        JsonFunction::IsNullValue,
        JsonFunction::StripNullValue,
        JsonFunction::ObjectInsert,
        JsonFunction::ObjectDelete,
        JsonFunction::ObjectPick,
        JsonFunction::AsObject,
        JsonFunction::AsArray,
        JsonFunction::AsVarchar,
        JsonFunction::AsChar,
        JsonFunction::AsBoolean,
        JsonFunction::AsInteger,
        JsonFunction::AsDouble,
        JsonFunction::AsReal,
        JsonFunction::AsDate,
        JsonFunction::AsTime,
        JsonFunction::AsTimestampNtz,
        JsonFunction::AsTimestampLtz,
        JsonFunction::AsTimestampTz,
        JsonFunction::AsBinary,
        JsonFunction::ToArray,
        JsonFunction::ToObject,
        JsonFunction::Get,
        JsonFunction::GetPath,
        JsonFunction::GetIgnoreCase,
        JsonFunction::CheckJson,
        JsonFunction::JsonEq,
        JsonFunction::JsonGet,
        JsonFunction::JsonText,
        JsonFunction::JsonCanonical,
        JsonFunction::JsonSortKey,
        JsonFunction::AssertObject,
        JsonFunction::AssertArray,
        JsonFunction::FlattenList,
        JsonFunction::FlatSeq,
        JsonFunction::FlatKey,
        JsonFunction::FlatPath,
        JsonFunction::FlatIndex,
        JsonFunction::FlatValue,
        JsonFunction::FlatThis,
        JsonFunction::CastNumber,
        JsonFunction::CastDecimal,
        JsonFunction::CastDouble,
        JsonFunction::CastInteger,
        JsonFunction::CastBoolean,
        JsonFunction::CastDate,
        JsonFunction::CastTime,
        JsonFunction::CastTimestamp,
        JsonFunction::TryCastNumber,
        JsonFunction::TryCastDecimal,
        JsonFunction::TryCastDouble,
        JsonFunction::TryCastInteger,
        JsonFunction::TryCastBoolean,
        JsonFunction::TryCastDate,
        JsonFunction::TryCastTime,
        JsonFunction::TryCastTimestamp,
        JsonFunction::GeographyNull,
        JsonFunction::GeometryNull,
    ]
    .into_iter()
    .map(|function| ScalarUDF::new_from_impl(JsonUdf { function }))
    .collect()
}

/// `OBJECT_AGG(key, value)`: one OBJECT per group. NULL keys and NULL values are
/// ignored, and a duplicated key inside a group is an error
/// [docs: `functions/object_agg#usage-notes`].
///
/// An empty group yields `{}`, the choice `ARRAY_AGG` makes here for `[]`; the
/// docs state neither case, so this is recorded in the design notes rather than
/// inferred.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ObjectAggUdaf {
    signature: Signature,
}

impl ObjectAggUdaf {
    fn new() -> Self {
        Self {
            signature: Signature::any(2, Volatility::Immutable),
        }
    }
}

impl datafusion::logical_expr::AggregateUDFImpl for ObjectAggUdaf {
    fn name(&self) -> &str {
        "object_agg"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn accumulator(
        &self,
        _args: datafusion::logical_expr::function::AccumulatorArgs,
    ) -> Result<Box<dyn datafusion::logical_expr::Accumulator>> {
        Ok(Box::new(ObjectAggAccumulator::default()))
    }
}

#[derive(Debug, Default)]
struct ObjectAggAccumulator {
    entries: Map<String, Value>,
}

impl ObjectAggAccumulator {
    fn insert(&mut self, key: String, value: Value) -> Result<()> {
        if self.entries.contains_key(&key) {
            return Err(DataFusionError::Execution(format!(
                "Duplicate field key '{key}'"
            )));
        }
        self.entries.insert(key, value);
        Ok(())
    }

    fn document(&self) -> String {
        json::canonical(&Value::Object(self.entries.clone()))
    }

    fn merge_document(&mut self, document: Value) -> Result<()> {
        let Value::Object(map) = document else {
            return Ok(());
        };
        for (key, value) in map {
            self.insert(key, value)?;
        }
        Ok(())
    }
}

impl datafusion::logical_expr::Accumulator for ObjectAggAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        if values.len() < 2 {
            return Ok(());
        }
        for row in 0..values[0].len() {
            // Tuples with a NULL key or value are ignored.
            let Some(key) = key_argument(&values[0], row) else {
                continue;
            };
            let Some(value) = canonical_argument(&values[1], row) else {
                continue;
            };
            self.insert(key, value)?;
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<datafusion::common::ScalarValue> {
        Ok(datafusion::common::ScalarValue::Utf8(Some(self.document())))
    }

    fn size(&self) -> usize {
        // `size_of_val` alone would report a constant and hide the accumulated
        // keys and values from DataFusion's memory accounting.
        std::mem::size_of_val(self)
            + self
                .entries
                .iter()
                .map(|(key, value)| key.capacity() + json::canonical(value).len())
                .sum::<usize>()
    }

    fn state(&mut self) -> Result<Vec<datafusion::common::ScalarValue>> {
        Ok(vec![datafusion::common::ScalarValue::Utf8(Some(
            self.document(),
        ))])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let Some(states) = states.first() else {
            return Ok(());
        };
        for row in 0..states.len() {
            if let Some(text) = text_at(states, row)
                && let Some(document) = json::try_parse(&text)
            {
                self.merge_document(document)?;
            }
        }
        Ok(())
    }
}

pub fn udafs() -> Vec<datafusion::logical_expr::AggregateUDF> {
    vec![datafusion::logical_expr::AggregateUDF::from(
        ObjectAggUdaf::new(),
    )]
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Int64Array;

    fn invoke(function: JsonFunction, args: Vec<ColumnarValue>) -> ColumnarValue {
        invoke_with(function, args, DataType::Utf8)
    }

    fn invoke_with(
        function: JsonFunction,
        args: Vec<ColumnarValue>,
        return_type: DataType,
    ) -> ColumnarValue {
        let udf = JsonUdf { function };
        let number_rows = match args.first() {
            Some(ColumnarValue::Array(array)) => array.len(),
            _ => 1,
        };
        let arg_fields = args
            .iter()
            .map(|argument| {
                Arc::new(datafusion::arrow::datatypes::Field::new(
                    "arg",
                    argument.data_type(),
                    true,
                ))
            })
            .collect::<Vec<_>>();
        udf.invoke_with_args(ScalarFunctionArgs {
            args,
            arg_fields,
            number_rows,
            return_field: Arc::new(datafusion::arrow::datatypes::Field::new(
                "out",
                return_type,
                true,
            )),
            config_options: Arc::new(Default::default()),
        })
        .expect("udf invocation")
    }

    fn text(values: Vec<Option<&str>>) -> ColumnarValue {
        ColumnarValue::Array(Arc::new(StringArray::from(values)))
    }

    fn strings(value: ColumnarValue) -> Vec<Option<String>> {
        let ColumnarValue::Array(array) = value else {
            panic!("expected array");
        };
        let values = array
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("string array");
        (0..values.len())
            .map(|index| {
                values
                    .is_valid(index)
                    .then(|| values.value(index).to_string())
            })
            .collect()
    }

    #[test]
    fn to_variant_wraps_text_instead_of_parsing_it() {
        // `PARSE_JSON('{"PI":3.14}')` is an OBJECT; `TO_VARIANT` of the same
        // text is the VARCHAR, and a document is not reinterpreted.
        let output = strings(invoke(
            JsonFunction::ToVariant,
            vec![text(vec![
                Some("{\"PI\":3.14}"),
                Some("[1,2]"),
                Some("abc"),
                None,
            ])],
        ));
        assert_eq!(output[0].as_deref(), Some("\"{\\\"PI\\\":3.14}\""));
        assert_eq!(output[1].as_deref(), Some("\"[1,2]\""));
        assert_eq!(output[2].as_deref(), Some("\"abc\""));
        assert_eq!(output[3], None);

        // Non-text values keep their native type.
        let output = strings(invoke(
            JsonFunction::ToVariant,
            vec![ColumnarValue::Array(Arc::new(Int64Array::from(vec![54])))],
        ));
        assert_eq!(output[0].as_deref(), Some("54"));
    }

    #[test]
    fn parse_json_canonicalises_and_rejects_bad_documents() {
        let output = strings(invoke(
            JsonFunction::ParseJson,
            vec![text(vec![Some(" { \"b\":1,\"a\":2 } "), None])],
        ));
        assert_eq!(output[0].as_deref(), Some("{\"a\":2,\"b\":1}"));
        assert_eq!(output[1], None);

        let udf = JsonUdf {
            function: JsonFunction::ParseJson,
        };
        let error = udf
            .invoke_with_args(ScalarFunctionArgs {
                args: vec![text(vec![Some("nope")])],
                arg_fields: vec![Arc::new(datafusion::arrow::datatypes::Field::new(
                    "arg",
                    DataType::Utf8,
                    true,
                ))],
                number_rows: 1,
                return_field: Arc::new(datafusion::arrow::datatypes::Field::new(
                    "out",
                    DataType::Utf8,
                    true,
                )),
                config_options: Arc::new(Default::default()),
            })
            .expect_err("invalid document must raise");
        assert!(error.to_string().contains("Error parsing JSON"));
    }

    #[test]
    fn object_construct_skips_sql_nulls() {
        let output = strings(invoke(
            JsonFunction::ObjectConstruct,
            vec![
                text(vec![Some("b"), Some("a")]),
                text(vec![Some("1"), None]),
            ],
        ));
        // An unwrapped value argument is read strictly, so `"1"` is the number.
        // The SQL path wraps a VARCHAR first (`to_variant('1')` → `"1"`), which
        // keeps it a string — see `object_values_keep_their_sql_type`.
        assert_eq!(output[0].as_deref(), Some("{\"b\":1}"));
    }

    #[test]
    fn object_construct_keep_null_retains_a_null_value() {
        // The value cell is SQL NULL: OBJECT_CONSTRUCT drops the pair,
        // _KEEP_NULL keeps it with a JSON null.
        let drop = strings(invoke(
            JsonFunction::ObjectConstruct,
            vec![
                text(vec![Some("a")]),
                ColumnarValue::Array(Arc::new(datafusion::arrow::array::NullArray::new(1))),
            ],
        ));
        assert_eq!(drop[0].as_deref(), Some("{}"));
        let keep = strings(invoke(
            JsonFunction::ObjectConstructKeepNull,
            vec![
                text(vec![Some("a")]),
                ColumnarValue::Array(Arc::new(datafusion::arrow::array::NullArray::new(1))),
            ],
        ));
        assert_eq!(keep[0].as_deref(), Some("{\"a\":null}"));
    }

    #[test]
    fn object_constructors_accept_no_arguments() {
        assert_eq!(
            strings(invoke(JsonFunction::ObjectConstruct, vec![]))[0].as_deref(),
            Some("{}")
        );
        assert_eq!(
            strings(invoke(JsonFunction::ObjectConstructKeepNull, vec![]))[0].as_deref(),
            Some("{}")
        );
    }

    #[test]
    fn parse_json_honours_the_duplicate_key_parameter() {
        let output = strings(invoke(
            JsonFunction::ParseJson,
            vec![text(vec![Some("{\"a\":1,\"a\":2}")]), text(vec![Some("d")])],
        ));
        assert_eq!(output[0].as_deref(), Some("{\"a\":2}"));

        let error = JsonUdf {
            function: JsonFunction::ParseJson,
        }
        .invoke_with_args(ScalarFunctionArgs {
            args: vec![text(vec![Some("{}")]), text(vec![Some("x")])],
            arg_fields: vec![
                Arc::new(datafusion::arrow::datatypes::Field::new(
                    "arg",
                    DataType::Utf8,
                    true,
                )),
                Arc::new(datafusion::arrow::datatypes::Field::new(
                    "arg",
                    DataType::Utf8,
                    true,
                )),
            ],
            number_rows: 1,
            return_field: Arc::new(datafusion::arrow::datatypes::Field::new(
                "out",
                DataType::Utf8,
                true,
            )),
            config_options: Arc::new(Default::default()),
        })
        .expect_err("an unknown parameter must raise");
        assert!(error.to_string().contains("PARSE_JSON parameter"));
    }

    #[test]
    fn as_functions_require_the_matching_variant_type() {
        // A JSON string value converts; a JSON null and a non-string do not.
        let output = strings(invoke(
            JsonFunction::AsVarchar,
            vec![text(vec![Some("\"x\""), Some("null"), Some("[1]")])],
        ));
        assert_eq!(output[0].as_deref(), Some("x"));
        assert_eq!(output[1], None);
        assert_eq!(output[2], None);

        let output = strings(invoke(
            JsonFunction::AsObject,
            vec![text(vec![Some("{\"a\":1}"), Some("[1]")])],
        ));
        assert_eq!(output[0].as_deref(), Some("{\"a\":1}"));
        assert_eq!(output[1], None);

        let output = invoke_with(
            JsonFunction::AsBoolean,
            vec![text(vec![Some("true"), Some("1")])],
            DataType::Boolean,
        );
        let ColumnarValue::Array(array) = output else {
            panic!("expected array");
        };
        let values = array
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("boolean array");
        assert!(values.value(0));
        assert!(values.is_null(1));
    }

    #[test]
    fn as_integer_keeps_the_full_number_range() {
        // A 30-digit JSON integer is an INTEGER and fits NUMBER(38,0).
        let output = invoke_with(
            JsonFunction::AsInteger,
            vec![text(vec![Some("123456789012345678901234567890")])],
            DataType::Decimal128(crate::model::types::MAX_PRECISION, 0),
        );
        let ColumnarValue::Array(array) = output else {
            panic!("expected array");
        };
        let values = array
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Decimal128Array>()
            .expect("decimal array");
        assert_eq!(values.value(0), 123456789012345678901234567890i128,);

        // A DECIMAL is not an INTEGER.
        let output = invoke_with(
            JsonFunction::AsInteger,
            vec![text(vec![Some("1.5")])],
            DataType::Decimal128(crate::model::types::MAX_PRECISION, 0),
        );
        let ColumnarValue::Array(array) = output else {
            panic!("expected array");
        };
        assert!(array.is_null(0));

        // Beyond 38 digits Snowflake raises rather than returning NULL.
        let error = JsonUdf {
            function: JsonFunction::AsInteger,
        }
        .invoke_with_args(ScalarFunctionArgs {
            args: vec![text(vec![Some("1234567890123456789012345678901234567890")])],
            arg_fields: vec![Arc::new(datafusion::arrow::datatypes::Field::new(
                "arg",
                DataType::Utf8,
                true,
            ))],
            number_rows: 1,
            return_field: Arc::new(datafusion::arrow::datatypes::Field::new(
                "out",
                DataType::Decimal128(crate::model::types::MAX_PRECISION, 0),
                true,
            )),
            config_options: Arc::new(Default::default()),
        })
        .expect_err("an out-of-range INTEGER must raise");
        assert!(error.to_string().contains("does not fit NUMBER(38, 0)"));
    }

    #[test]
    fn check_json_reports_only_invalid_documents() {
        let output = strings(invoke(
            JsonFunction::CheckJson,
            vec![text(vec![
                Some("{\"a\":1}"),
                Some("{\"a\":}"),
                Some("null"),
                None,
            ])],
        ));
        assert_eq!(output[0], None);
        assert!(output[1].is_some());
        assert_eq!(output[2], None);
        assert_eq!(output[3], None);
    }

    #[test]
    fn object_delete_and_pick_select_keys() {
        let output = strings(invoke(
            JsonFunction::ObjectDelete,
            vec![
                text(vec![Some("{\"a\":1,\"b\":2,\"c\":3}")]),
                text(vec![Some("a")]),
                text(vec![Some("b")]),
            ],
        ));
        assert_eq!(output[0].as_deref(), Some("{\"c\":3}"));

        let output = strings(invoke(
            JsonFunction::ObjectPick,
            vec![
                text(vec![Some("{\"a\":1,\"b\":2,\"c\":3}")]),
                text(vec![Some("c")]),
                text(vec![Some("missing")]),
            ],
        ));
        assert_eq!(output[0].as_deref(), Some("{\"c\":3}"));

        // Only OBJECT_PICK documents the ARRAY-of-keys form.
        let output = strings(invoke(
            JsonFunction::ObjectPick,
            vec![
                text(vec![Some("{\"a\":1,\"b\":2}")]),
                text(vec![Some("[\"b\"]")]),
            ],
        ));
        assert_eq!(output[0].as_deref(), Some("{\"b\":2}"));
        let output = strings(invoke(
            JsonFunction::ObjectDelete,
            vec![
                text(vec![Some("{\"a\":1,\"b\":2}")]),
                text(vec![Some("[\"a\"]")]),
            ],
        ));
        assert_eq!(output[0].as_deref(), Some("{\"a\":1,\"b\":2}"));
    }

    #[test]
    fn get_ignore_case_matches_object_keys() {
        let output = strings(invoke(
            JsonFunction::GetIgnoreCase,
            vec![
                text(vec![Some("{\"Key\":1}"), Some("{\"Key\":1}")]),
                text(vec![Some("key"), Some("nope")]),
            ],
        ));
        assert_eq!(output[0].as_deref(), Some("1"));
        assert_eq!(output[1], None);
    }

    #[test]
    fn object_agg_collects_pairs_and_rejects_duplicates() {
        use datafusion::logical_expr::Accumulator;

        fn cells(values: Vec<Option<&str>>) -> ArrayRef {
            ColumnarValue::values_to_arrays(&[text(values)])
                .expect("arrays")
                .remove(0)
        }

        let mut accumulator = ObjectAggAccumulator::default();
        accumulator
            .update_batch(&[
                cells(vec![Some("name"), Some("age"), None]),
                cells(vec![Some("\"Joe\""), Some("21"), Some("1")]),
            ])
            .expect("accumulate");
        // The NULL key and the NULL value are both skipped.
        assert_eq!(accumulator.document(), "{\"age\":21,\"name\":\"Joe\"}");

        let error = accumulator
            .update_batch(&[cells(vec![Some("name")]), cells(vec![Some("1")])])
            .expect_err("a duplicate key must raise");
        assert!(error.to_string().contains("Duplicate field key 'name'"));
    }

    #[test]
    fn object_keys_are_sorted() {
        let output = strings(invoke(
            JsonFunction::ObjectKeys,
            vec![text(vec![Some("{\"b\":1,\"a\":2}")])],
        ));
        assert_eq!(output[0].as_deref(), Some("[\"a\",\"b\"]"));
    }

    #[test]
    fn json_text_strips_string_quotes_and_nulls_json_null() {
        let output = strings(invoke(
            JsonFunction::JsonText,
            vec![text(vec![
                Some("\"hello\""),
                Some("{\"a\":1}"),
                Some("plain"),
                Some("null"),
            ])],
        ));
        assert_eq!(output[0].as_deref(), Some("hello"));
        assert_eq!(output[1].as_deref(), Some("{\"a\":1}"));
        assert_eq!(output[2].as_deref(), Some("plain"));
        assert_eq!(output[3], None);
    }

    #[test]
    fn decimal_parsing_is_bounded_by_the_exponent() {
        // Must return quickly instead of padding a billion zeros.
        assert_eq!(parse_decimal("1e999999999", 0, 38), None);
        assert_eq!(parse_decimal("0e999999999", 0, 38), Some(0));
        assert_eq!(parse_decimal("1e30", 0, 38), Some(10i128.pow(30)));
        assert_eq!(parse_decimal("1e-999999999", 0, 38), Some(0));
    }

    #[test]
    fn string_to_decimal_follows_snowflake_grammar() {
        use super::{DecimalOutcome, parse_decimal_outcome};
        let outcome =
            |text: &str, scale: u8, precision: u8| parse_decimal_outcome(text, scale, precision);
        // Whitespace is trimmed; a missing mantissa or exponent is 0.
        assert_eq!(
            outcome(" 1e10 ", 0, 38),
            DecimalOutcome::Value(10_000_000_000)
        );
        assert_eq!(outcome("E", 0, 38), DecimalOutcome::Value(0));
        assert_eq!(outcome("e5", 0, 38), DecimalOutcome::Value(0));
        assert_eq!(outcome("1e", 0, 38), DecimalOutcome::Value(1));
        assert_eq!(outcome("1e-", 0, 38), DecimalOutcome::Value(1));
        assert_eq!(outcome(".e5", 0, 38), DecimalOutcome::Value(0));
        assert_eq!(outcome(".5e1", 0, 38), DecimalOutcome::Value(5));
        assert_eq!(outcome("0e999999999", 0, 38), DecimalOutcome::Value(0));
        // A space inside the number, or no digits at all, is not a number.
        assert_eq!(outcome("- 1e10", 0, 38), DecimalOutcome::Unrecognized);
        assert_eq!(outcome("", 0, 38), DecimalOutcome::Unrecognized);
        assert_eq!(outcome(" ", 0, 38), DecimalOutcome::Unrecognized);
        assert_eq!(outcome("-", 0, 38), DecimalOutcome::Unrecognized);
        assert_eq!(outcome("e.", 0, 38), DecimalOutcome::Unrecognized);
        // Rounding is half away from zero into the declared scale.
        assert_eq!(outcome("9e-38", 37, 38), DecimalOutcome::Value(1));
        assert_eq!(outcome("4e-38", 37, 38), DecimalOutcome::Value(0));
        assert_eq!(outcome("5e-38", 37, 38), DecimalOutcome::Value(1));
        assert_eq!(outcome("2.5", 0, 38), DecimalOutcome::Value(3));
        assert_eq!(outcome("-2.5", 0, 38), DecimalOutcome::Value(-3));
        // The accumulator decides before the declared precision does.
        assert_eq!(outcome("1e38", 0, 38), DecimalOutcome::OutOfRange);
        assert_eq!(outcome("1e10", 0, 5), DecimalOutcome::OutOfRange);
        assert_eq!(outcome("1e39", 0, 38), DecimalOutcome::Unrecognized);
        assert_eq!(outcome("99e37", 0, 38), DecimalOutcome::Unrecognized);
        assert_eq!(outcome("1e38", 5, 38), DecimalOutcome::Unrecognized);
    }

    #[test]
    fn decimal_parsing_rounds_half_away_from_zero() {
        assert_eq!(parse_decimal("1.005", 2, 3), Some(101));
        assert_eq!(parse_decimal("1.004", 2, 3), Some(100));
        assert_eq!(parse_decimal("-1.005", 2, 3), Some(-101));
        assert_eq!(parse_decimal("42", 0, 38), Some(42));
        assert_eq!(parse_decimal("1e2", 0, 38), Some(100));
        assert_eq!(parse_decimal("123.456", 1, 38), Some(1235));
        assert_eq!(parse_decimal("0.5", 0, 38), Some(1));
        assert_eq!(parse_decimal("not a number", 0, 38), None);
        assert_eq!(parse_decimal("1234", 0, 3), None);
    }

    #[test]
    fn json_equality_is_type_sensitive() {
        let json_value = |text: &str| json::parse(text).expect("json");
        assert!(json_equal(&json_value("\"x\""), &json_value("\"x\"")));
        assert!(!json_equal(&json_value("1"), &json_value("\"1\"")));
        assert!(json_equal(&json_value("1"), &json_value("1.0")));
        assert!(json_equal(&json_value("[1, 2]"), &json_value("[1, 2]")));
        assert!(!json_equal(&json_value("[1, 2]"), &json_value("[1]")));
        assert!(json_equal(
            &json_value("{\"b\":1,\"a\":2}"),
            &json_value("{\"a\":2,\"b\":1}")
        ));
        assert!(json_equal(&json_value("null"), &json_value("null")));
        assert!(!json_equal(&json_value("null"), &json_value("1")));
    }

    #[test]
    fn get_rejects_negative_and_out_of_range_indexes() {
        let output = strings(invoke(
            JsonFunction::Get,
            vec![
                text(vec![Some("[10,20]")]),
                ColumnarValue::Array(Arc::new(Int64Array::from(vec![-1i64]))),
            ],
        ));
        assert_eq!(output[0], None);
    }

    #[test]
    fn flatten_rejects_unknown_mode() {
        let udf = JsonUdf {
            function: JsonFunction::FlattenList,
        };
        let error = udf
            .invoke_with_args(ScalarFunctionArgs {
                args: vec![
                    text(vec![Some("{\"a\":1}")]),
                    text(vec![Some("")]),
                    ColumnarValue::Scalar(datafusion::common::ScalarValue::Boolean(Some(false))),
                    ColumnarValue::Scalar(datafusion::common::ScalarValue::Boolean(Some(false))),
                    text(vec![Some("BOGUS")]),
                ],
                arg_fields: vec![Arc::new(datafusion::arrow::datatypes::Field::new(
                    "arg",
                    DataType::Utf8,
                    true,
                ))],
                number_rows: 1,
                return_field: Arc::new(datafusion::arrow::datatypes::Field::new(
                    "out",
                    DataType::Utf8,
                    true,
                )),
                config_options: Arc::new(Default::default()),
            })
            .expect_err("unknown mode must raise");
        assert!(error.to_string().contains("invalid FLATTEN MODE"));
    }

    #[test]
    fn decimal_cast_rejects_non_constant_scale() {
        let udf = JsonUdf {
            function: JsonFunction::CastDecimal,
        };
        let error = udf
            .invoke_with_args(ScalarFunctionArgs {
                args: vec![
                    text(vec![Some("1.5")]),
                    ColumnarValue::Array(Arc::new(Int64Array::from(vec![10i64]))),
                    ColumnarValue::Array(Arc::new(Int64Array::from(vec![2i64]))),
                ],
                arg_fields: vec![Arc::new(datafusion::arrow::datatypes::Field::new(
                    "arg",
                    DataType::Utf8,
                    true,
                ))],
                number_rows: 1,
                return_field: Arc::new(datafusion::arrow::datatypes::Field::new(
                    "out",
                    DataType::Decimal128(38, 0),
                    true,
                )),
                config_options: Arc::new(Default::default()),
            })
            .expect_err("non-constant scale must raise");
        assert!(error.to_string().contains("must be constants"));
    }
}
