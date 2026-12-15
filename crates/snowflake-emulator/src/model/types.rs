use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};
use datafusion::sql::sqlparser::ast::{DataType as SqlDataType, ObjectName};

use crate::error::EmulatorError;

pub const DEFAULT_VARCHAR_LENGTH: u64 = 16_777_216;
pub const DEFAULT_BINARY_LENGTH: u64 = 8_388_608;
pub const MAX_PRECISION: u8 = 38;
pub const MAX_SCALE: u8 = 37;
pub const DEFAULT_TEMPORAL_PRECISION: u8 = 9;
pub const MAX_VARCHAR_LENGTH: u64 = 134_217_728;
pub const MAX_BINARY_LENGTH: u64 = 67_108_864;
pub const HIDDEN_OFFSET_PREFIX: &str = "__sf_offset_";
/// Prefix of every column the emulator adds for its own bookkeeping (hidden
/// `TIMESTAMP_TZ` offsets, `TOP ... WITH TIES` ranking keys). Such columns are
/// removed from the result before it is returned to the client.
pub const HIDDEN_PREFIX: &str = "__sf_";

/// Whether a declared type is one of the three semi-structured types, which the
/// engine stores and compares by their JSON text rather than by a scalar value.
pub fn is_semi_structured(snowflake_type: &SnowflakeType) -> bool {
    matches!(
        snowflake_type,
        SnowflakeType::Variant | SnowflakeType::Object | SnowflakeType::Array
    )
}

pub fn is_hidden_column(name: &str) -> bool {
    name.starts_with(HIDDEN_PREFIX)
}

/// DECFLOAT is deliberately excluded: Snowflake's exact 38-significant-digit
/// decimal-float type needs its own storage, ordering and arithmetic, and a
/// half implementation would silently return wrong numbers. See
/// `docs/number-functions.md` §13 (decision D7).
pub const DECFLOAT_UNSUPPORTED: &str = "DECFLOAT is not supported by the emulator (a deliberate exclusion; see docs/number-functions.md)";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TimestampTypeMapping {
    #[default]
    Ntz,
    Ltz,
    Tz,
}

impl TimestampTypeMapping {
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_uppercase().as_str() {
            "TIMESTAMP_NTZ" | "NTZ" => Some(Self::Ntz),
            "TIMESTAMP_LTZ" | "LTZ" => Some(Self::Ltz),
            "TIMESTAMP_TZ" | "TZ" => Some(Self::Tz),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ntz => "TIMESTAMP_NTZ",
            Self::Ltz => "TIMESTAMP_LTZ",
            Self::Tz => "TIMESTAMP_TZ",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SnowflakeType {
    Integer,
    Number { precision: u8, scale: u8 },
    Float,
    Text { length: Option<u64> },
    Binary { length: Option<u64> },
    Boolean,
    Date,
    Time { precision: u8 },
    TimestampNtz { precision: u8 },
    TimestampLtz { precision: u8 },
    TimestampTz { precision: u8 },
    Variant,
    Object,
    Array,
    Geography,
    Geometry,
}

impl SnowflakeType {
    pub fn from_sql(data_type: &SqlDataType) -> Result<Self, EmulatorError> {
        Self::from_sql_with_mapping(data_type, TimestampTypeMapping::Ntz)
    }

    pub fn from_sql_with_mapping(
        data_type: &SqlDataType,
        timestamp_mapping: TimestampTypeMapping,
    ) -> Result<Self, EmulatorError> {
        match data_type {
            SqlDataType::TinyInt(length)
            | SqlDataType::SmallInt(length)
            | SqlDataType::Int(length)
            | SqlDataType::Integer(length)
            | SqlDataType::BigInt(length)
            | SqlDataType::MediumInt(length) => {
                if length.is_some() {
                    return Err(EmulatorError::Unsupported(
                        "integer aliases cannot specify precision or scale".to_string(),
                    ));
                }
                Ok(Self::Integer)
            }
            SqlDataType::Decimal(info) | SqlDataType::Numeric(info) | SqlDataType::Dec(info) => {
                let (precision, scale) = extract_precision_scale(info)?;
                Ok(Self::Number { precision, scale })
            }
            SqlDataType::Float(_)
            | SqlDataType::Real
            | SqlDataType::Double(_)
            | SqlDataType::DoublePrecision => Ok(Self::Float),
            SqlDataType::Char(length) | SqlDataType::Character(length) => Ok(Self::Text {
                length: validate_text_length(Some(extract_character_length(length).unwrap_or(1)))?,
            }),
            SqlDataType::Varchar(length)
            | SqlDataType::CharVarying(length)
            | SqlDataType::CharacterVarying(length)
            | SqlDataType::Nvarchar(length) => Ok(Self::Text {
                length: validate_text_length(extract_character_length(length))?,
            }),
            SqlDataType::String(length) => Ok(Self::Text {
                length: validate_text_length(*length)?,
            }),
            SqlDataType::Text => Ok(Self::Text { length: None }),
            SqlDataType::Binary(length) | SqlDataType::Blob(length) => Ok(Self::Binary {
                length: validate_binary_length(*length)?,
            }),
            SqlDataType::Varbinary(length) => Ok(Self::Binary {
                length: validate_binary_length(extract_binary_length(length))?,
            }),
            SqlDataType::Boolean | SqlDataType::Bool => Ok(Self::Boolean),
            SqlDataType::Date => Ok(Self::Date),
            SqlDataType::Time(precision, _) => Ok(Self::Time {
                precision: parse_temporal_precision(*precision, "TIME")?,
            }),
            SqlDataType::Datetime(precision) => Ok(Self::TimestampNtz {
                precision: parse_temporal_precision(*precision, "DATETIME")?,
            }),
            SqlDataType::Timestamp(precision, timezone) => {
                let precision = parse_temporal_precision(*precision, "TIMESTAMP")?;
                if matches!(
                    timezone,
                    datafusion::sql::sqlparser::ast::TimezoneInfo::WithTimeZone
                        | datafusion::sql::sqlparser::ast::TimezoneInfo::Tz
                ) {
                    return Ok(Self::TimestampTz { precision });
                }
                match timestamp_mapping {
                    TimestampTypeMapping::Ntz => Ok(Self::TimestampNtz { precision }),
                    TimestampTypeMapping::Ltz => Ok(Self::TimestampLtz { precision }),
                    TimestampTypeMapping::Tz => Ok(Self::TimestampTz { precision }),
                }
            }
            SqlDataType::TimestampNtz(precision) => Ok(Self::TimestampNtz {
                precision: parse_temporal_precision(*precision, "TIMESTAMP_NTZ")?,
            }),
            SqlDataType::Custom(name, arguments) => Self::from_custom(name, arguments),
            SqlDataType::Array(_) => Ok(Self::Array),
            SqlDataType::Uuid => Ok(Self::Text { length: None }),
            SqlDataType::JSON => Ok(Self::Variant),
            other => Err(EmulatorError::Unsupported(format!(
                "SQL type {other} is not supported by the emulator"
            ))),
        }
    }

    fn from_custom(name: &ObjectName, arguments: &[String]) -> Result<Self, EmulatorError> {
        let canonical = name.to_string().to_uppercase();
        match canonical.as_str() {
            "NUMBER" | "DECIMAL" | "DEC" | "NUMERIC" => {
                let precision = arguments
                    .first()
                    .and_then(|value| value.parse::<u64>().ok())
                    .unwrap_or(MAX_PRECISION as u64);
                let scale = arguments
                    .get(1)
                    .and_then(|value| value.parse::<i64>().ok())
                    .unwrap_or(0);
                parse_number_type(precision, scale)
            }
            "FLOAT4" | "FLOAT8" | "DOUBLE" | "REAL" | "FLOAT" => Ok(Self::Float),
            "CHAR" | "CHARACTER" | "NCHAR" => Ok(Self::Text {
                length: validate_text_length(Some(
                    arguments
                        .first()
                        .and_then(|value| value.parse::<u64>().ok())
                        .unwrap_or(1),
                ))?,
            }),
            "STRING" | "TEXT" | "VARCHAR2" | "NVARCHAR" | "NVARCHAR2" => Ok(Self::Text {
                length: validate_text_length(
                    arguments
                        .first()
                        .and_then(|value| value.parse::<u64>().ok()),
                )?,
            }),
            "BYTEINT" => {
                if arguments.is_empty() {
                    // Snowflake: BYTEINT is an alias of NUMBER(3,0).
                    Ok(Self::Number {
                        precision: 3,
                        scale: 0,
                    })
                } else {
                    Err(EmulatorError::Unsupported(
                        "BYTEINT cannot specify precision or scale".to_string(),
                    ))
                }
            }
            "VARBINARY" => Ok(Self::Binary { length: None }),
            "TIME" => Ok(Self::Time {
                precision: parse_temporal_precision(
                    arguments
                        .first()
                        .and_then(|value| value.parse::<u64>().ok()),
                    "TIME",
                )?,
            }),
            "TIMESTAMP_NTZ" => Ok(Self::TimestampNtz {
                precision: parse_temporal_precision(
                    arguments
                        .first()
                        .and_then(|value| value.parse::<u64>().ok()),
                    "TIMESTAMP_NTZ",
                )?,
            }),
            "TIMESTAMP_LTZ" => Ok(Self::TimestampLtz {
                precision: parse_temporal_precision(
                    arguments
                        .first()
                        .and_then(|value| value.parse::<u64>().ok()),
                    "TIMESTAMP_LTZ",
                )?,
            }),
            "TIMESTAMP_TZ" => Ok(Self::TimestampTz {
                precision: parse_temporal_precision(
                    arguments
                        .first()
                        .and_then(|value| value.parse::<u64>().ok()),
                    "TIMESTAMP_TZ",
                )?,
            }),
            "VARIANT" => Ok(Self::Variant),
            "OBJECT" => Ok(Self::Object),
            "ARRAY" => Ok(Self::Array),
            "GEOGRAPHY" => Ok(Self::Geography),
            "GEOMETRY" => Ok(Self::Geometry),
            "DECFLOAT" => Err(EmulatorError::Unsupported(DECFLOAT_UNSUPPORTED.to_string())),
            other => Err(EmulatorError::Unsupported(format!(
                "Snowflake type {other} is not supported by the emulator"
            ))),
        }
    }

    /// Recover the declared Snowflake type from a query result column. Used by
    /// CTAS so source declarations are preserved instead of being inferred from
    /// the Arrow representation alone.
    pub fn from_result_column(column: &ResultColumn) -> Self {
        match column.wire_type.as_str() {
            "fixed" => {
                if matches!(
                    column.arrow_type,
                    DataType::Int8
                        | DataType::Int16
                        | DataType::Int32
                        | DataType::Int64
                        | DataType::UInt8
                        | DataType::UInt16
                        | DataType::UInt32
                        | DataType::UInt64
                ) {
                    Self::Integer
                } else {
                    Self::Number {
                        precision: column.precision.unwrap_or(MAX_PRECISION),
                        scale: column.scale,
                    }
                }
            }
            "real" => Self::Float,
            "text" => Self::Text {
                // An unknown expression length is `VARCHAR(134217728)` on the
                // wire, but a stored CTAS/view column keeps the 16 MB default.
                length: match column.length {
                    Some(MAX_VARCHAR_LENGTH) if column.computed_text_length => {
                        Some(DEFAULT_VARCHAR_LENGTH)
                    }
                    other => other,
                },
            },
            "binary" => Self::Binary {
                length: column.length,
            },
            "boolean" => Self::Boolean,
            "date" => Self::Date,
            "time" => Self::Time {
                precision: column.scale,
            },
            "timestamp_ntz" => Self::TimestampNtz {
                precision: column.scale,
            },
            "timestamp_ltz" => Self::TimestampLtz {
                precision: column.scale,
            },
            "timestamp_tz" => Self::TimestampTz {
                precision: column.scale,
            },
            "variant" => Self::Variant,
            "object" => Self::Object,
            "array" => Self::Array,
            "geography" => Self::Geography,
            "geometry" => Self::Geometry,
            // A query result reaches here only after `result_columns` refused an
            // unmapped Arrow type, so the fallback is unreachable for user
            // queries.
            _ => snowflake_type_for_arrow(&column.arrow_type)
                .unwrap_or(SnowflakeType::Text { length: None }),
        }
    }

    pub fn arrow_type(&self) -> DataType {
        match self {
            Self::Integer => DataType::Decimal128(MAX_PRECISION, 0),
            Self::Number { precision, scale } => {
                let storage_precision = (*precision).max(*scale).min(MAX_PRECISION);
                DataType::Decimal128(storage_precision, *scale as i8)
            }
            Self::Float => DataType::Float64,
            Self::Text { .. } => DataType::Utf8,
            Self::Binary { .. } => DataType::Binary,
            Self::Boolean => DataType::Boolean,
            Self::Date => DataType::Date32,
            Self::Time { .. } => DataType::Time64(TimeUnit::Nanosecond),
            Self::TimestampNtz { precision } => {
                DataType::Timestamp(storage_time_unit(*precision), None)
            }
            Self::TimestampLtz { precision } | Self::TimestampTz { precision } => {
                DataType::Timestamp(storage_time_unit(*precision), Some("UTC".into()))
            }
            Self::Variant | Self::Object | Self::Array | Self::Geography | Self::Geometry => {
                DataType::Utf8
            }
        }
    }

    pub fn storage_arrow_type(&self) -> DataType {
        match self {
            Self::Time { .. } => DataType::Int64,
            _ => self.arrow_type(),
        }
    }

    pub fn wire_type(&self) -> &'static str {
        match self {
            Self::Integer | Self::Number { .. } => "fixed",
            Self::Float => "real",
            Self::Text { .. } => "text",
            Self::Binary { .. } => "binary",
            Self::Boolean => "boolean",
            Self::Date => "date",
            Self::Time { .. } => "time",
            Self::TimestampNtz { .. } => "timestamp_ntz",
            Self::TimestampLtz { .. } => "timestamp_ltz",
            Self::TimestampTz { .. } => "timestamp_tz",
            Self::Variant => "variant",
            Self::Object => "object",
            Self::Array => "array",
            Self::Geography => "geography",
            Self::Geometry => "geometry",
        }
    }

    /// The type as Snowflake prints it inside a *signature*.
    ///
    /// `DESC FUNCTION f(NUMBER)` prints `(X NUMBER)` for a parameter declared
    /// `NUMBER(10,2)`, and `SHOW USER FUNCTIONS` prints `F(NUMBER) RETURN
    /// NUMBER`; precision, scale and length are absent. Verified against a live
    /// account: `f(NUMBER(10,2))` and `f(NUMBER(38,0))` are the same signature
    /// (creating both fails with `Object 'F' already exists`), likewise
    /// `VARCHAR(10)`/`VARCHAR(20)`. `udf-sql-limitations` states the same rule
    /// for values.
    pub fn signature_type(&self) -> String {
        match self {
            Self::Number { .. } | Self::Integer => "NUMBER".to_string(),
            Self::Text { .. } => "VARCHAR".to_string(),
            Self::Binary { .. } => "BINARY".to_string(),
            Self::Time { .. } => "TIME".to_string(),
            Self::TimestampNtz { .. } => "TIMESTAMP_NTZ".to_string(),
            Self::TimestampLtz { .. } => "TIMESTAMP_LTZ".to_string(),
            Self::TimestampTz { .. } => "TIMESTAMP_TZ".to_string(),
            other => other.sql_type(),
        }
    }

    pub fn sql_type(&self) -> String {
        match self {
            Self::Integer => "NUMBER(38,0)".to_string(),
            Self::Number { precision, scale } => format!("NUMBER({precision},{scale})"),
            Self::Float => "FLOAT".to_string(),
            Self::Text { length } => {
                format!("VARCHAR({})", length.unwrap_or(DEFAULT_VARCHAR_LENGTH))
            }
            Self::Binary { length } => {
                format!("BINARY({})", length.unwrap_or(DEFAULT_BINARY_LENGTH))
            }
            Self::Boolean => "BOOLEAN".to_string(),
            Self::Date => "DATE".to_string(),
            Self::Time { precision } => format!("TIME({precision})"),
            Self::TimestampNtz { precision } => format!("TIMESTAMP_NTZ({precision})"),
            Self::TimestampLtz { precision } => format!("TIMESTAMP_LTZ({precision})"),
            Self::TimestampTz { precision } => format!("TIMESTAMP_TZ({precision})"),
            Self::Variant => "VARIANT".to_string(),
            Self::Object => "OBJECT".to_string(),
            Self::Array => "ARRAY".to_string(),
            Self::Geography => "GEOGRAPHY".to_string(),
            Self::Geometry => "GEOMETRY".to_string(),
        }
    }

    /// The type name `SYSTEM$TYPEOF` reports for this type, with the storage
    /// annotation Snowflake appends (`NUMBER(10,2)[SB1]`, `VARCHAR(5)[LOB]`).
    ///
    /// The annotation is Snowflake's internal storage width, not a size. For a
    /// fixed-point value the width follows the *value*: a live account reports
    /// `SYSTEM$TYPEOF(1)` as `NUMBER(1,0)[SB1]`, `SYSTEM$TYPEOF(10000)` as
    /// `NUMBER(5,0)[SB2]` and `SYSTEM$TYPEOF(1e10)` as `NUMBER(11,0)[SB8]`,
    /// while a `NUMBER(5,0)` **column** holding 1 reports `[SB1]`. So the class
    /// is only knowable when the value is (a literal); see
    /// [`Self::system_typeof_at`]. Reproduced because scripts do compare the
    /// string.
    pub fn system_typeof(&self) -> String {
        self.system_typeof_at(None)
    }

    /// [`Self::system_typeof`] for a value whose scaled integer form is known.
    ///
    /// `scaled` is the literal's stored integer (`1.25` at scale 2 is `125`),
    /// which is what selects a fixed-point value's `SB` class. `None` means the
    /// value is unknown — a column read — and Snowflake reports the narrowest
    /// class for the ordinary case, `SB1`.
    pub fn system_typeof_at(&self, scaled: Option<i128>) -> String {
        let class = scaled.map(storage_class).unwrap_or("SB1");
        match self {
            Self::Integer => format!("NUMBER(38,0)[{class}]"),
            Self::Number { precision, scale } => {
                format!("NUMBER({precision},{scale})[{class}]")
            }
            Self::Float => "FLOAT[DOUBLE]".to_string(),
            Self::Variant => "VARIANT[LOB]".to_string(),
            Self::Object => "OBJECT[LOB]".to_string(),
            Self::Array => "ARRAY[LOB]".to_string(),
            // Live reports a geospatial value as `VARIANT[LOB]`, whatever its
            // declared type (both `TO_GEOGRAPHY(...)` and a `GEOGRAPHY` column
            // holding a point answer that).
            Self::Geography | Self::Geometry => "VARIANT[LOB]".to_string(),
            other => {
                let unit = match other {
                    Self::Text { .. } | Self::Binary { .. } => "[LOB]",
                    Self::Date => "[SB4]",
                    // The temporal class follows the fractional precision:
                    // live reports `TIME(4)[SB4]`/`TIME(5)[SB8]` and
                    // `TIMESTAMP_NTZ(7)[SB8]`/`TIMESTAMP_NTZ(8)[SB16]`.
                    Self::Time { precision } => {
                        if *precision <= 4 {
                            "[SB4]"
                        } else {
                            "[SB8]"
                        }
                    }
                    Self::TimestampNtz { precision }
                    | Self::TimestampLtz { precision }
                    | Self::TimestampTz { precision } => {
                        if *precision <= 7 {
                            "[SB8]"
                        } else {
                            "[SB16]"
                        }
                    }
                    _ => "[SB1]",
                };
                format!("{}{unit}", other.sql_type())
            }
        }
    }

    /// `data_type` payload of `SHOW COLUMNS`: a JSON object with the type class
    /// and the properties Snowflake reports for it.
    ///
    /// `nullable` is the column's own nullability, not the type's: Snowflake
    /// repeats it inside the payload and scripts read it from there.
    pub fn show_data_type(&self, nullable: bool) -> String {
        let nullable = if nullable { "true" } else { "false" };
        match self {
            Self::Integer => format!(
                "{{\"type\":\"FIXED\",\"precision\":38,\"scale\":0,\"nullable\":{nullable}}}"
            ),
            Self::Number { precision, scale } => format!(
                "{{\"type\":\"FIXED\",\"precision\":{precision},\"scale\":{scale},\"nullable\":{nullable}}}"
            ),
            Self::Float => format!("{{\"type\":\"REAL\",\"nullable\":{nullable}}}"),
            Self::Text { length } => {
                let length = length.unwrap_or(DEFAULT_VARCHAR_LENGTH);
                // Snowflake reserves four bytes per character in `byteLength`.
                format!(
                    "{{\"type\":\"TEXT\",\"length\":{length},\"byteLength\":{},\"nullable\":{nullable},\"fixed\":false}}",
                    length.saturating_mul(4)
                )
            }
            Self::Binary { length } => {
                let length = length.unwrap_or(DEFAULT_BINARY_LENGTH);
                format!(
                    "{{\"type\":\"BINARY\",\"length\":{length},\"byteLength\":{length},\"nullable\":{nullable},\"fixed\":true}}"
                )
            }
            Self::Boolean => format!("{{\"type\":\"BOOLEAN\",\"nullable\":{nullable}}}"),
            Self::Date => format!("{{\"type\":\"DATE\",\"nullable\":{nullable}}}"),
            // A temporal payload puts the precision in `scale`; `precision` is 0.
            Self::Time { precision } => format!(
                "{{\"type\":\"TIME\",\"precision\":0,\"scale\":{precision},\"nullable\":{nullable}}}"
            ),
            Self::TimestampNtz { precision } => format!(
                "{{\"type\":\"TIMESTAMP_NTZ\",\"precision\":0,\"scale\":{precision},\"nullable\":{nullable}}}"
            ),
            Self::TimestampLtz { precision } => format!(
                "{{\"type\":\"TIMESTAMP_LTZ\",\"precision\":0,\"scale\":{precision},\"nullable\":{nullable}}}"
            ),
            Self::TimestampTz { precision } => format!(
                "{{\"type\":\"TIMESTAMP_TZ\",\"precision\":0,\"scale\":{precision},\"nullable\":{nullable}}}"
            ),
            Self::Variant => format!("{{\"type\":\"VARIANT\",\"nullable\":{nullable}}}"),
            Self::Object => format!("{{\"type\":\"OBJECT\",\"nullable\":{nullable}}}"),
            Self::Array => format!("{{\"type\":\"ARRAY\",\"nullable\":{nullable}}}"),
            Self::Geography => format!(
                "{{\"type\":\"GEOGRAPHY\",\"outputType\":\"OBJECT\",\"nullable\":{nullable}}}"
            ),
            Self::Geometry => format!(
                "{{\"type\":\"GEOMETRY\",\"outputType\":\"OBJECT\",\"nullable\":{nullable}}}"
            ),
        }
    }

    pub fn precision_scale(&self) -> (Option<u8>, u8) {
        match self {
            Self::Integer => (Some(MAX_PRECISION), 0),
            Self::Number { precision, scale } => (Some(*precision), *scale),
            _ => (None, 0),
        }
    }

    pub fn fractional_precision(&self) -> Option<u8> {
        match self {
            Self::Time { precision }
            | Self::TimestampNtz { precision }
            | Self::TimestampLtz { precision }
            | Self::TimestampTz { precision } => Some(*precision),
            _ => None,
        }
    }

    pub fn length(&self) -> Option<u64> {
        match self {
            Self::Text { length } | Self::Binary { length } => *length,
            _ => None,
        }
    }

    pub fn field(&self, name: &str) -> Field {
        Field::new(name, self.arrow_type(), true)
    }
}

pub(crate) fn validate_text_length(length: Option<u64>) -> Result<Option<u64>, EmulatorError> {
    if let Some(length) = length
        && !(1..=MAX_VARCHAR_LENGTH).contains(&length)
    {
        return Err(EmulatorError::Unsupported(format!(
            "VARCHAR length must be between 1 and {MAX_VARCHAR_LENGTH}, got {length}"
        )));
    }
    Ok(length)
}

fn validate_binary_length(length: Option<u64>) -> Result<Option<u64>, EmulatorError> {
    if let Some(length) = length
        && length > MAX_BINARY_LENGTH
    {
        return Err(EmulatorError::Unsupported(format!(
            "BINARY length must not exceed {MAX_BINARY_LENGTH}, got {length}"
        )));
    }
    Ok(length)
}

pub(crate) fn parse_number_type(
    precision: u64,
    scale: i64,
) -> Result<SnowflakeType, EmulatorError> {
    if !(1..=MAX_PRECISION as u64).contains(&precision) {
        return Err(EmulatorError::Unsupported(format!(
            "NUMBER precision must be between 1 and {MAX_PRECISION}, got {precision}"
        )));
    }
    if !(0..=MAX_SCALE as i64).contains(&scale) {
        return Err(EmulatorError::Unsupported(format!(
            "NUMBER scale must be between 0 and {MAX_SCALE}, got {scale}"
        )));
    }
    if scale > precision as i64 {
        return Err(EmulatorError::Unsupported(format!(
            "NUMBER scale ({scale}) cannot exceed precision ({precision})"
        )));
    }
    Ok(SnowflakeType::Number {
        precision: precision as u8,
        scale: scale as u8,
    })
}

pub(crate) fn parse_temporal_precision(
    precision: Option<u64>,
    type_name: &str,
) -> Result<u8, EmulatorError> {
    let precision = precision.unwrap_or(DEFAULT_TEMPORAL_PRECISION as u64);
    if precision > DEFAULT_TEMPORAL_PRECISION as u64 {
        return Err(EmulatorError::Unsupported(format!(
            "{type_name} precision must be between 0 and {DEFAULT_TEMPORAL_PRECISION}, got {precision}"
        )));
    }
    Ok(precision as u8)
}

/// The arrow unit a timestamp column is stored in, at every precision.
///
/// Microseconds, not nanoseconds: an `i64` nanosecond count spans 1677-09-21 to
/// 2262-04-11, which cannot hold the 0001-01-01 to 9999-12-31 range Snowflake
/// documents for DATE and TIMESTAMP (`sql-reference/data-types-datetime`), while
/// an `i64` microsecond count spans about ±292 000 years. The price is the
/// seventh to ninth fractional digits, which are stored as zero; live keeps them,
/// and `docs/date-time-functions.md` records the difference. The declared
/// precision is unchanged, so `DESCRIBE`, `cursor.description` and
/// `SYSTEM$TYPEOF` still answer `TIMESTAMP_NTZ(9)`.
pub const STORAGE_TIME_UNIT: TimeUnit = TimeUnit::Microsecond;

pub fn storage_time_unit(_precision: u8) -> TimeUnit {
    STORAGE_TIME_UNIT
}

fn extract_precision_scale(
    info: &datafusion::sql::sqlparser::ast::ExactNumberInfo,
) -> Result<(u8, u8), EmulatorError> {
    use datafusion::sql::sqlparser::ast::ExactNumberInfo;
    let (precision, scale) = match info {
        ExactNumberInfo::None => (MAX_PRECISION as u64, 0),
        ExactNumberInfo::Precision(precision) => (*precision, 0),
        ExactNumberInfo::PrecisionAndScale(precision, scale) => (*precision, *scale),
    };
    let snowflake_type = parse_number_type(precision, scale)?;
    match snowflake_type {
        SnowflakeType::Number { precision, scale } => Ok((precision, scale)),
        _ => unreachable!("parse_number_type returns NUMBER"),
    }
}

fn extract_character_length(
    length: &Option<datafusion::sql::sqlparser::ast::CharacterLength>,
) -> Option<u64> {
    use datafusion::sql::sqlparser::ast::CharacterLength;
    match length {
        Some(CharacterLength::IntegerLength { length, .. }) => Some(*length),
        Some(CharacterLength::Max) | None => None,
    }
}

fn extract_binary_length(
    length: &Option<datafusion::sql::sqlparser::ast::BinaryLength>,
) -> Option<u64> {
    use datafusion::sql::sqlparser::ast::BinaryLength;
    match length {
        Some(BinaryLength::IntegerLength { length }) => Some(*length),
        Some(BinaryLength::Max) | None => None,
    }
}

/// Snowflake `AUTOINCREMENT` / `IDENTITY` sequence parameters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnIdentity {
    pub start: i64,
    pub step: i64,
    /// `ORDER` (true) or `NOORDER` (false, the Snowflake default).
    pub order: bool,
}

impl Default for ColumnIdentity {
    fn default() -> Self {
        Self {
            start: 1,
            step: 1,
            order: false,
        }
    }
}

#[derive(Debug, Clone)]
pub struct DeclaredColumn {
    /// Storage key: the lowercased identifier used for Delta fields, arrow
    /// schemas, and DataFusion name resolution.
    pub name: String,
    /// Snowflake display name: exactly as written when the identifier was
    /// quoted, upper-cased when it was not. `None` means "derive from `name`".
    pub display: Option<String>,
    pub snowflake_type: SnowflakeType,
    pub nullable: bool,
    /// Rendered `DEFAULT` expression, applied when the column is omitted.
    pub default_sql: Option<String>,
    /// `true` when the default came with `ALTER TABLE ... ADD COLUMN`; Snowflake
    /// then refuses to drop it (`alter-table-column`, DROP DEFAULT notes).
    pub default_locked: bool,
    pub identity: Option<ColumnIdentity>,
    pub comment: Option<String>,
    pub collation: Option<String>,
    pub primary_key: bool,
    pub unique: bool,
    pub check_sql: Option<String>,
    pub references: Option<String>,
    /// Set for the placeholder type of a `CREATE TABLE t (a, b) AS SELECT ...`
    /// column list, which takes its type from the query.
    pub inferred_type: bool,
    /// True when the text length was synthesized for a computed expression
    /// (`VARCHAR(134217728)`) rather than declared by a column or cast.
    pub computed_text_length: bool,
}

impl Default for DeclaredColumn {
    fn default() -> Self {
        Self {
            name: String::new(),
            display: None,
            snowflake_type: SnowflakeType::Integer,
            nullable: true,
            default_sql: None,
            default_locked: false,
            identity: None,
            comment: None,
            collation: None,
            primary_key: false,
            unique: false,
            check_sql: None,
            references: None,
            inferred_type: false,
            computed_text_length: false,
        }
    }
}

impl DeclaredColumn {
    pub fn new(name: impl Into<String>, snowflake_type: SnowflakeType) -> Self {
        Self {
            name: name.into(),
            snowflake_type,
            ..Default::default()
        }
    }

    /// A computed expression's declared type. Its text length is the wire
    /// maximum when unknown, but a `CREATE TABLE AS SELECT` column keeps the
    /// 16 MB DDL default.
    pub fn expression(name: impl Into<String>, snowflake_type: SnowflakeType) -> Self {
        let mut column = Self::new(name, snowflake_type);
        column.computed_text_length = true;
        column
    }

    /// Snowflake-visible column name.
    pub fn display_name(&self) -> String {
        match &self.display {
            Some(display) => display.clone(),
            None => snowflake_name(&self.name),
        }
    }

    /// `true` when a `DEFAULT` expression exists; `AUTOINCREMENT`/`IDENTITY`
    /// columns report the sequence as their default, like Snowflake does.
    pub fn default_display(&self) -> Option<String> {
        if let Some(default) = &self.default_sql {
            return Some(default.clone());
        }
        self.identity_display()
    }

    /// The `IDENTITY START n INCREMENT m [NO]ORDER` clause Snowflake shows for
    /// an autoincrement column, in both `DESCRIBE TABLE`'s `default` and
    /// `SHOW COLUMNS`' `autoincrement`.
    pub fn identity_display(&self) -> Option<String> {
        self.identity.as_ref().map(|identity| {
            format!(
                "IDENTITY START {} INCREMENT {} {}",
                identity.start,
                identity.step,
                if identity.order { "ORDER" } else { "NOORDER" }
            )
        })
    }

    pub fn field(&self) -> Field {
        self.snowflake_type.field(&self.name)
    }

    pub fn storage_field(&self) -> Field {
        Field::new(
            &self.name,
            self.snowflake_type.storage_arrow_type(),
            self.nullable,
        )
    }

    pub fn hidden_offset_name(&self) -> String {
        format!("{HIDDEN_OFFSET_PREFIX}{}", self.name)
    }

    pub fn storage_fields(&self) -> Vec<Field> {
        match &self.snowflake_type {
            SnowflakeType::TimestampTz { .. } => vec![
                self.storage_field(),
                Field::new(self.hidden_offset_name(), DataType::Int32, true),
            ],
            _ => vec![self.storage_field()],
        }
    }
}

#[derive(Debug, Clone)]
pub struct ResultColumn {
    pub name: String,
    pub wire_type: String,
    pub precision: Option<u8>,
    pub scale: u8,
    pub length: Option<u64>,
    /// True when `length` is the wire maximum synthesized for a computed text
    /// expression, rather than a declared `VARCHAR(n)`.
    pub computed_text_length: bool,
    pub nullable: bool,
    pub arrow_type: DataType,
}

impl ResultColumn {
    /// A column the *user* named: an unquoted identifier is reported upper-case,
    /// as Snowflake reports `SELECT 1 AS x` as `X`.
    pub fn from_arrow(name: &str, data_type: &DataType, nullable: bool) -> Self {
        let name = snowflake_name(name);
        let mut column = Self::from_arrow_verbatim(&name, data_type, nullable);
        // A computed text expression has no declared length; Snowflake reports
        // the maximum (128 MB) rather than leaving it unset or at the 16 MB
        // default of a declared column.
        if matches!(
            data_type,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        ) {
            column.length = Some(MAX_VARCHAR_LENGTH);
            column.computed_text_length = true;
        }
        column
    }

    /// Like [`Self::from_arrow`], but the column name is used exactly as given.
    ///
    /// Snowflake's `SHOW` and `DESCRIBE` results use lower-case column names
    /// (`table_name`, `null?`), which the unquoted-identifier normalisation in
    /// [`snowflake_name`] would upper-case; a query result keeps that
    /// normalisation (`SELECT 1 AS x` reports `X`).
    pub fn from_arrow_verbatim(name: &str, data_type: &DataType, nullable: bool) -> Self {
        let name = name.to_string();
        let (wire_type, precision, scale, length) = match data_type {
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64 => ("fixed".to_string(), Some(MAX_PRECISION), 0, None),
            DataType::Float32 | DataType::Float64 => ("real".to_string(), None, 0, None),
            DataType::Decimal128(precision, scale) => (
                "fixed".to_string(),
                Some(*precision),
                (*scale).max(0) as u8,
                None,
            ),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                ("text".to_string(), None, 0, None)
            }
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
                ("binary".to_string(), None, 0, None)
            }
            DataType::Boolean => ("boolean".to_string(), None, 0, None),
            DataType::Date32 | DataType::Date64 => ("date".to_string(), None, 0, None),
            DataType::Time32(unit) => ("time".to_string(), None, time32_precision(unit), None),
            DataType::Time64(unit) => ("time".to_string(), None, unit_precision(unit), None),
            DataType::Timestamp(unit, timezone) => (
                if timezone.is_some() {
                    "timestamp_tz".to_string()
                } else {
                    "timestamp_ntz".to_string()
                },
                None,
                unit_precision(unit),
                None,
            ),
            DataType::Null => ("text".to_string(), None, 0, None),
            // No Snowflake value maps to these; the renderers reject the column
            // with [`unsupported_arrow_type`] before the wire type is read.
            DataType::Float16
            | DataType::Duration(_)
            | DataType::Interval(_)
            | DataType::FixedSizeBinary(_)
            | DataType::List(_)
            | DataType::ListView(_)
            | DataType::FixedSizeList(_, _)
            | DataType::LargeList(_)
            | DataType::LargeListView(_)
            | DataType::Struct(_)
            | DataType::Union(_, _)
            | DataType::Dictionary(_, _)
            | DataType::Decimal32(_, _)
            | DataType::Decimal64(_, _)
            | DataType::Decimal256(_, _)
            | DataType::Map(_, _)
            | DataType::RunEndEncoded(_, _) => ("unsupported".to_string(), None, 0, None),
        };
        Self {
            name,
            wire_type,
            precision,
            scale,
            length,
            computed_text_length: false,
            nullable,
            arrow_type: data_type.clone(),
        }
    }

    pub fn dml_column(name: &str) -> Self {
        Self {
            name: name.to_string(),
            wire_type: "fixed".to_string(),
            precision: Some(MAX_PRECISION),
            scale: 0,
            length: None,
            computed_text_length: false,
            nullable: false,
            arrow_type: DataType::UInt64,
        }
    }

    pub fn from_declared(column: &DeclaredColumn) -> Self {
        Self::from_declared_named(column, &column.name)
    }

    pub fn from_declared_named(column: &DeclaredColumn, output_name: &str) -> Self {
        let (precision, scale) = match column.snowflake_type.fractional_precision() {
            Some(fractional) => (None, fractional),
            None => column.snowflake_type.precision_scale(),
        };
        let name = if output_name == column.name {
            column.display_name()
        } else {
            snowflake_name(output_name)
        };
        Self {
            name,
            wire_type: column.snowflake_type.wire_type().to_string(),
            precision,
            scale,
            // A declared bare VARCHAR carries the 16 MB default in its column
            // metadata, while a computed text expression with an unknown length
            // is declared with the maximum by `stmt_columns`.
            length: match &column.snowflake_type {
                SnowflakeType::Text { length: None } => Some(DEFAULT_VARCHAR_LENGTH),
                other => other.length(),
            },
            computed_text_length: column.computed_text_length,
            nullable: column.nullable,
            arrow_type: column.snowflake_type.arrow_type(),
        }
    }
}

pub fn snowflake_name(name: &str) -> String {
    if name.chars().any(|character| character.is_ascii_uppercase()) {
        return name.to_string();
    }
    if name
        .chars()
        .all(|character| !character.is_ascii_lowercase())
    {
        return name.to_string();
    }
    name.to_uppercase()
}

/// The `SB` storage class that holds this scaled integer value.
///
/// Measured on a live account, the boundary is the *signed* range of each width,
/// not the positive maximum: 127/-128 → `SB1`, 128/-129 → `SB2`, 32768 and
/// -32768 → `SB4`/`SB2`, 2^31 → `SB4`, 2^31+1 → `SB8`, 2^63 → `SB8`, 2^63+1 →
/// `SB16`. `SYSTEM$TYPEOF(1.25::NUMBER(38,10))` is `SB8` because 1.25 at scale
/// 10 is 12500000000, which needs eight bytes — the rule is the value, not the
/// declared precision.
pub fn storage_class(scaled: i128) -> &'static str {
    // Signed ranges, not magnitudes: -128 is `SB1` but 128 is `SB2`.
    if (-(1i128 << 7)..1 << 7).contains(&scaled) {
        "SB1"
    } else if (-(1i128 << 15)..1 << 15).contains(&scaled) {
        "SB2"
    } else if (-(1i128 << 31)..1 << 31).contains(&scaled) {
        "SB4"
    } else if (-(1i128 << 63)..1 << 63).contains(&scaled) {
        "SB8"
    } else {
        "SB16"
    }
}

/// The Snowflake type an Arrow type maps to, or `None` when the engine has no
/// Snowflake value for it.
///
/// Every Arrow type is named, so a new one cannot inherit a text fallback: it
/// is a compile error here until it is mapped or refused by name. The unmapped
/// types have no Snowflake counterpart; under a `text` column Arrow would render
/// a `Duration(µs)` as `PT86400S` and a `Struct` as a debug dump.
pub fn snowflake_type_for_arrow(data_type: &DataType) -> Option<SnowflakeType> {
    Some(match data_type {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => SnowflakeType::Integer,
        DataType::Float32 | DataType::Float64 => SnowflakeType::Float,
        DataType::Decimal128(precision, scale) => SnowflakeType::Number {
            precision: *precision,
            scale: (*scale).max(0) as u8,
        },
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            SnowflakeType::Text { length: None }
        }
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
            SnowflakeType::Binary { length: None }
        }
        DataType::Boolean => SnowflakeType::Boolean,
        DataType::Date32 | DataType::Date64 => SnowflakeType::Date,
        DataType::Time32(unit) => SnowflakeType::Time {
            precision: time32_precision(unit),
        },
        DataType::Time64(unit) => SnowflakeType::Time {
            precision: unit_precision(unit),
        },
        DataType::Timestamp(unit, timezone) => {
            let precision = unit_precision(unit);
            if timezone.is_some() {
                SnowflakeType::TimestampTz { precision }
            } else {
                SnowflakeType::TimestampNtz { precision }
            }
        }
        DataType::Null => SnowflakeType::Text { length: None },
        DataType::Float16
        | DataType::Duration(_)
        | DataType::Interval(_)
        | DataType::FixedSizeBinary(_)
        | DataType::List(_)
        | DataType::ListView(_)
        | DataType::FixedSizeList(_, _)
        | DataType::LargeList(_)
        | DataType::LargeListView(_)
        | DataType::Struct(_)
        | DataType::Union(_, _)
        | DataType::Dictionary(_, _)
        | DataType::Decimal32(_, _)
        | DataType::Decimal64(_, _)
        | DataType::Decimal256(_, _)
        | DataType::Map(_, _)
        | DataType::RunEndEncoded(_, _) => return None,
    })
}

/// The refusal for an Arrow value with no Snowflake representation, naming the
/// Arrow type the statement produced.
pub fn unsupported_arrow_type(data_type: &DataType) -> EmulatorError {
    EmulatorError::Unsupported(format!(
        "Arrow type {data_type} has no Snowflake representation"
    ))
}

pub fn unit_precision(unit: &TimeUnit) -> u8 {
    match unit {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 3,
        TimeUnit::Microsecond => 6,
        TimeUnit::Nanosecond => 9,
    }
}

fn time32_precision(unit: &TimeUnit) -> u8 {
    match unit {
        TimeUnit::Second => 0,
        _ => 3,
    }
}
