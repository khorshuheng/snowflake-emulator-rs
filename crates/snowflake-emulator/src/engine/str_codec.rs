//! Snowflake encoders, digests, compression and generators.
//!
//! These are the self-contained string functions: no row-source rewrites, no
//! cross-cutting semantics, just a per-value transformation. They are kept in
//! their own module so `str_udf` stays about manipulation.
//!
//! Framing rules worth remembering (all from the doc pages named per function):
//! `MD5`/`SHA1`/`SHA2` return **hex VARCHAR**, their `_BINARY` siblings return
//! raw `BINARY`, and `MD5_NUMBER_*` reinterprets digest bytes as an unsigned
//! 64-bit integer.

use std::sync::{Arc, LazyLock};

use base64::Engine as _;
use datafusion::arrow::array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array,
    Decimal128Array, Decimal256Array, Float32Array, Float64Array, Int8Array, Int16Array,
    Int32Array, Int64Array, LargeBinaryArray, LargeStringArray, StringArray, StringViewArray,
    Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray, Time64NanosecondArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::Result;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

use crate::model::json::{self, VariantTag};
use crate::model::types::SnowflakeType;

use super::str_udf::{
    MAX_TEXT_BYTES, int_column, opt_int_column, opt_text_column, optional_value, text_column,
};

static VARIADIC: LazyLock<Signature> =
    LazyLock::new(|| Signature::variadic_any(Volatility::Immutable));

/// `variadic_any` rejects a zero-argument call, and a random UUID must not be
/// constant-folded, so `UUID_STRING` gets its own signature.
static UUID_SIGNATURE: LazyLock<Signature> = LazyLock::new(|| {
    Signature::one_of(
        vec![
            datafusion::logical_expr::TypeSignature::Nullary,
            datafusion::logical_expr::TypeSignature::VariadicAny,
        ],
        Volatility::Volatile,
    )
});

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CodecFunction {
    Base64Encode,
    Base64DecodeBinary,
    Base64DecodeString,
    TryBase64DecodeBinary,
    TryBase64DecodeString,
    HexEncode,
    HexDecodeBinary,
    HexDecodeString,
    TryHexDecodeBinary,
    TryHexDecodeString,
    Md5,
    Md5Binary,
    Md5NumberLower64,
    Md5NumberUpper64,
    Sha1,
    Sha1Binary,
    Sha2,
    Sha2Binary,
    Compress,
    DecompressBinary,
    DecompressString,
    UuidString,
    RandStr,
    Hash,
    HashVariant,
}

impl CodecFunction {
    pub fn name(self) -> &'static str {
        match self {
            Self::Base64Encode => "sf_codec_base64_encode",
            Self::Base64DecodeBinary => "sf_codec_base64_decode_binary",
            Self::Base64DecodeString => "sf_codec_base64_decode_string",
            Self::TryBase64DecodeBinary => "sf_codec_try_base64_decode_binary",
            Self::TryBase64DecodeString => "sf_codec_try_base64_decode_string",
            Self::HexEncode => "sf_codec_hex_encode",
            Self::HexDecodeBinary => "sf_codec_hex_decode_binary",
            Self::HexDecodeString => "sf_codec_hex_decode_string",
            Self::TryHexDecodeBinary => "sf_codec_try_hex_decode_binary",
            Self::TryHexDecodeString => "sf_codec_try_hex_decode_string",
            Self::Md5 => "sf_codec_md5",
            Self::Md5Binary => "sf_codec_md5_binary",
            Self::Md5NumberLower64 => "sf_codec_md5_number_lower64",
            Self::Md5NumberUpper64 => "sf_codec_md5_number_upper64",
            Self::Sha1 => "sf_codec_sha1",
            Self::Sha1Binary => "sf_codec_sha1_binary",
            Self::Sha2 => "sf_codec_sha2",
            Self::Sha2Binary => "sf_codec_sha2_binary",
            Self::Compress => "sf_codec_compress",
            Self::DecompressBinary => "sf_codec_decompress_binary",
            Self::DecompressString => "sf_codec_decompress_string",
            Self::UuidString => "sf_codec_uuid_string",
            Self::RandStr => "sf_codec_randstr",
            Self::Hash => "sf_codec_hash",
            Self::HashVariant => "sf_codec_hash_variant",
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        Some(match name.to_ascii_lowercase().as_str() {
            "sf_codec_base64_encode" => Self::Base64Encode,
            "sf_codec_base64_decode_binary" => Self::Base64DecodeBinary,
            "sf_codec_base64_decode_string" => Self::Base64DecodeString,
            "sf_codec_try_base64_decode_binary" => Self::TryBase64DecodeBinary,
            "sf_codec_try_base64_decode_string" => Self::TryBase64DecodeString,
            "sf_codec_hex_encode" => Self::HexEncode,
            "sf_codec_hex_decode_binary" => Self::HexDecodeBinary,
            "sf_codec_hex_decode_string" => Self::HexDecodeString,
            "sf_codec_try_hex_decode_binary" => Self::TryHexDecodeBinary,
            "sf_codec_try_hex_decode_string" => Self::TryHexDecodeString,
            "sf_codec_md5" => Self::Md5,
            "sf_codec_md5_binary" => Self::Md5Binary,
            "sf_codec_md5_number_lower64" => Self::Md5NumberLower64,
            "sf_codec_md5_number_upper64" => Self::Md5NumberUpper64,
            "sf_codec_sha1" => Self::Sha1,
            "sf_codec_sha1_binary" => Self::Sha1Binary,
            "sf_codec_sha2" => Self::Sha2,
            "sf_codec_sha2_binary" => Self::Sha2Binary,
            "sf_codec_compress" => Self::Compress,
            "sf_codec_decompress_binary" => Self::DecompressBinary,
            "sf_codec_decompress_string" => Self::DecompressString,
            "sf_codec_uuid_string" => Self::UuidString,
            "sf_codec_randstr" => Self::RandStr,
            "sf_codec_hash" => Self::Hash,
            "sf_codec_hash_variant" => Self::HashVariant,
            _ => return None,
        })
    }

    fn arity(self) -> (usize, Option<usize>) {
        match self {
            Self::Base64Encode => (1, Some(3)),
            Self::Base64DecodeBinary
            | Self::Base64DecodeString
            | Self::TryBase64DecodeBinary
            | Self::TryBase64DecodeString => (1, Some(2)),
            Self::HexEncode => (1, Some(2)),
            // The decode family takes an optional `case` argument Snowflake
            // accepts and ignores for input that is already hex digits.
            Self::HexDecodeBinary
            | Self::HexDecodeString
            | Self::TryHexDecodeBinary
            | Self::TryHexDecodeString => (1, Some(2)),
            Self::Md5 | Self::Md5Binary | Self::Md5NumberLower64 | Self::Md5NumberUpper64 => {
                (1, Some(1))
            }
            Self::Sha1 | Self::Sha1Binary => (1, Some(1)),
            Self::Sha2 | Self::Sha2Binary => (1, Some(2)),
            Self::Compress => (2, Some(2)),
            Self::DecompressBinary | Self::DecompressString => (2, Some(2)),
            Self::UuidString => (0, Some(2)),
            Self::RandStr => (1, Some(2)),
            Self::Hash => (1, None),
            Self::HashVariant => (2, None),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CodecUdf {
    pub function: CodecFunction,
}

impl ScalarUDFImpl for CodecUdf {
    fn name(&self) -> &str {
        self.function.name()
    }

    fn signature(&self) -> &Signature {
        match self.function {
            CodecFunction::UuidString => &UUID_SIGNATURE,
            _ => &VARIADIC,
        }
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(match self.function {
            CodecFunction::Base64DecodeBinary
            | CodecFunction::TryBase64DecodeBinary
            | CodecFunction::HexDecodeBinary
            | CodecFunction::TryHexDecodeBinary
            | CodecFunction::Md5Binary
            | CodecFunction::Sha1Binary
            | CodecFunction::Sha2Binary
            | CodecFunction::Compress
            | CodecFunction::DecompressBinary => DataType::Binary,
            CodecFunction::Md5NumberLower64 | CodecFunction::Md5NumberUpper64 => DataType::UInt64,
            CodecFunction::Hash | CodecFunction::HashVariant => DataType::Int64,
            _ => DataType::Utf8,
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let (minimum, maximum) = self.function.arity();
        if args.args.len() < minimum || maximum.is_some_and(|maximum| args.args.len() > maximum) {
            return Err(DataFusionError::Execution(format!(
                "{} expects {} arguments, got {}",
                self.function.name(),
                match maximum {
                    Some(maximum) if maximum == minimum => format!("{minimum}"),
                    Some(maximum) => format!("{minimum} to {maximum}"),
                    None => format!("at least {minimum}"),
                },
                args.args.len()
            )));
        }
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let length = args.number_rows;
        match self.function {
            CodecFunction::Base64Encode => {
                let inputs = bytes_column(&arrays[0])?;
                let line_lengths = opt_int_column(&arrays, 1)?;
                let alphabets = opt_text_column(&arrays, 2)?;
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    let line_length = optional_value(&line_lengths, row).unwrap_or(Some(0));
                    let alphabet_arg = optional_value(&alphabets, row).unwrap_or(Some(""));
                    let Some(input) = inputs.value(row) else {
                        output.push(None);
                        continue;
                    };
                    match (line_length, alphabet_arg) {
                        (Some(line_length), Some(alphabet_arg)) => output.push(Some(
                            base64_encode(input, line_length, alphabet_arg)
                                .map_err(DataFusionError::Execution)?,
                        )),
                        _ => output.push(None),
                    }
                }
                Ok(ColumnarValue::Array(Arc::new(StringArray::from(output))))
            }
            CodecFunction::Base64DecodeBinary
            | CodecFunction::Base64DecodeString
            | CodecFunction::TryBase64DecodeBinary
            | CodecFunction::TryBase64DecodeString => {
                let inputs = text_column(&arrays[0])?;
                let alphabets = opt_text_column(&arrays, 1)?;
                let to_string = matches!(
                    self.function,
                    CodecFunction::Base64DecodeString | CodecFunction::TryBase64DecodeString
                );
                let tolerated = matches!(
                    self.function,
                    CodecFunction::TryBase64DecodeBinary | CodecFunction::TryBase64DecodeString
                );
                let mut binary = Vec::with_capacity(length);
                let mut text = Vec::with_capacity(length);
                for row in 0..length {
                    let alphabet_arg = optional_value(&alphabets, row).unwrap_or(Some(""));
                    let Some(input) = inputs.value(row) else {
                        binary.push(None);
                        text.push(None);
                        continue;
                    };
                    let Some(alphabet_arg) = alphabet_arg else {
                        binary.push(None);
                        text.push(None);
                        continue;
                    };
                    match base64_decode(input, alphabet_arg) {
                        Ok(decoded) => match decode_text(&decoded, to_string) {
                            Ok(value) => {
                                text.push(value);
                                binary.push(Some(decoded));
                            }
                            Err(error) if tolerated => {
                                let _ = error;
                                text.push(None);
                                binary.push(None);
                            }
                            Err(error) => return Err(DataFusionError::Execution(error)),
                        },
                        Err(error) if tolerated => {
                            let _ = error;
                            text.push(None);
                            binary.push(None);
                        }
                        Err(error) => return Err(DataFusionError::Execution(error)),
                    }
                }
                if to_string {
                    Ok(ColumnarValue::Array(Arc::new(StringArray::from(text))))
                } else {
                    Ok(ColumnarValue::Array(Arc::new(binary_array(binary))))
                }
            }
            CodecFunction::HexEncode => {
                let inputs = bytes_column(&arrays[0])?;
                let cases = opt_int_column(&arrays, 1)?;
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    let case = optional_value(&cases, row).unwrap_or(Some(1));
                    let Some(input) = inputs.value(row) else {
                        output.push(None);
                        continue;
                    };
                    let Some(case) = case else {
                        output.push(None);
                        continue;
                    };
                    output.push(Some(match case {
                        0 => hex::encode(input),
                        1 => hex::encode_upper(input),
                        other => {
                            return Err(DataFusionError::Execution(format!(
                                "HEX_ENCODE case argument must be 0 or 1, got {other}"
                            )));
                        }
                    }));
                }
                Ok(ColumnarValue::Array(Arc::new(StringArray::from(output))))
            }
            CodecFunction::HexDecodeBinary
            | CodecFunction::HexDecodeString
            | CodecFunction::TryHexDecodeBinary
            | CodecFunction::TryHexDecodeString => {
                let inputs = text_column(&arrays[0])?;
                let to_string = matches!(
                    self.function,
                    CodecFunction::HexDecodeString | CodecFunction::TryHexDecodeString
                );
                let tolerated = matches!(
                    self.function,
                    CodecFunction::TryHexDecodeBinary | CodecFunction::TryHexDecodeString
                );
                let mut binary = Vec::with_capacity(length);
                let mut text = Vec::with_capacity(length);
                for row in 0..length {
                    let Some(input) = inputs.value(row) else {
                        binary.push(None);
                        text.push(None);
                        continue;
                    };
                    match hex::decode(input) {
                        Ok(decoded) => match decode_text(&decoded, to_string) {
                            Ok(value) => {
                                text.push(value);
                                binary.push(Some(decoded));
                            }
                            Err(error) if tolerated => {
                                let _ = error;
                                text.push(None);
                                binary.push(None);
                            }
                            Err(error) => return Err(DataFusionError::Execution(error)),
                        },
                        Err(error) if tolerated => {
                            let _ = error;
                            text.push(None);
                            binary.push(None);
                        }
                        Err(error) => {
                            return Err(DataFusionError::Execution(format!(
                                "invalid hexadecimal input: {error}"
                            )));
                        }
                    }
                }
                if to_string {
                    Ok(ColumnarValue::Array(Arc::new(StringArray::from(text))))
                } else {
                    Ok(ColumnarValue::Array(Arc::new(binary_array(binary))))
                }
            }
            CodecFunction::Md5
            | CodecFunction::Md5Binary
            | CodecFunction::Md5NumberLower64
            | CodecFunction::Md5NumberUpper64 => {
                use md5::Digest as _;
                let inputs = bytes_column(&arrays[0])?;
                let mut text = Vec::with_capacity(length);
                let mut binary = Vec::with_capacity(length);
                let mut numbers = Vec::with_capacity(length);
                for row in 0..length {
                    let Some(input) = inputs.value(row) else {
                        text.push(None);
                        binary.push(None);
                        numbers.push(None);
                        continue;
                    };
                    let digest = md5::Md5::digest(input);
                    text.push(Some(hex::encode(digest)));
                    binary.push(Some(digest.to_vec()));
                    // The digest bytes are reinterpreted as an unsigned 64-bit
                    // integer and returned as a positive fixed-point value:
                    // live Snowflake answers `MD5_NUMBER_LOWER64('x')` with
                    // 17710500428000290726, which no `Int64` can hold.
                    numbers.push(Some(match self.function {
                        CodecFunction::Md5NumberUpper64 => {
                            u64::from_be_bytes(digest[..8].try_into().expect("8 bytes"))
                        }
                        _ => u64::from_be_bytes(digest[8..].try_into().expect("8 bytes")),
                    }));
                }
                match self.function {
                    CodecFunction::Md5Binary => {
                        Ok(ColumnarValue::Array(Arc::new(binary_array(binary))))
                    }
                    CodecFunction::Md5NumberLower64 | CodecFunction::Md5NumberUpper64 => {
                        Ok(ColumnarValue::Array(Arc::new(UInt64Array::from(numbers))))
                    }
                    _ => Ok(ColumnarValue::Array(Arc::new(StringArray::from(text)))),
                }
            }
            CodecFunction::Sha1 | CodecFunction::Sha1Binary => {
                use sha1::Digest as _;
                let inputs = bytes_column(&arrays[0])?;
                let mut text = Vec::with_capacity(length);
                let mut binary = Vec::with_capacity(length);
                for row in 0..length {
                    let Some(input) = inputs.value(row) else {
                        text.push(None);
                        binary.push(None);
                        continue;
                    };
                    let digest = sha1::Sha1::digest(input);
                    text.push(Some(hex::encode(digest)));
                    binary.push(Some(digest.to_vec()));
                }
                if self.function == CodecFunction::Sha1Binary {
                    Ok(ColumnarValue::Array(Arc::new(binary_array(binary))))
                } else {
                    Ok(ColumnarValue::Array(Arc::new(StringArray::from(text))))
                }
            }
            CodecFunction::Sha2 | CodecFunction::Sha2Binary => {
                let inputs = bytes_column(&arrays[0])?;
                let sizes = opt_int_column(&arrays, 1)?;
                let mut text = Vec::with_capacity(length);
                let mut binary = Vec::with_capacity(length);
                for row in 0..length {
                    let size = optional_value(&sizes, row).unwrap_or(Some(256));
                    let Some(input) = inputs.value(row) else {
                        text.push(None);
                        binary.push(None);
                        continue;
                    };
                    let Some(size) = size else {
                        text.push(None);
                        binary.push(None);
                        continue;
                    };
                    let digest = sha2_digest(input, size).map_err(DataFusionError::Execution)?;
                    text.push(Some(hex::encode(&digest)));
                    binary.push(Some(digest));
                }
                if self.function == CodecFunction::Sha2Binary {
                    Ok(ColumnarValue::Array(Arc::new(binary_array(binary))))
                } else {
                    Ok(ColumnarValue::Array(Arc::new(StringArray::from(text))))
                }
            }
            CodecFunction::Compress => {
                let inputs = bytes_column(&arrays[0])?;
                let methods = text_column(&arrays[1])?;
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    output.push(match (inputs.value(row), methods.value(row)) {
                        (Some(input), Some(method)) => {
                            Some(compress(input, method).map_err(DataFusionError::Execution)?)
                        }
                        _ => None,
                    });
                }
                Ok(ColumnarValue::Array(Arc::new(binary_array(output))))
            }
            CodecFunction::DecompressBinary | CodecFunction::DecompressString => {
                let inputs = bytes_column(&arrays[0])?;
                let methods = text_column(&arrays[1])?;
                let to_string = self.function == CodecFunction::DecompressString;
                let mut binary = Vec::with_capacity(length);
                let mut text = Vec::with_capacity(length);
                for row in 0..length {
                    match (inputs.value(row), methods.value(row)) {
                        (Some(input), Some(method)) => {
                            let decoded =
                                decompress(input, method).map_err(DataFusionError::Execution)?;
                            text.push(
                                decode_text(&decoded, to_string)
                                    .map_err(DataFusionError::Execution)?,
                            );
                            binary.push(Some(decoded));
                        }
                        _ => {
                            text.push(None);
                            binary.push(None);
                        }
                    }
                }
                if to_string {
                    Ok(ColumnarValue::Array(Arc::new(StringArray::from(text))))
                } else {
                    Ok(ColumnarValue::Array(Arc::new(binary_array(binary))))
                }
            }
            CodecFunction::UuidString => {
                let namespaces = opt_text_column(&arrays, 0)?;
                let names = opt_text_column(&arrays, 1)?;
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    match (
                        optional_value(&namespaces, row),
                        optional_value(&names, row),
                    ) {
                        // No arguments: a random v4 UUID.
                        (None, _) => output.push(Some(uuid::Uuid::new_v4().to_string())),
                        (Some(None), _) | (_, Some(None)) => output.push(None),
                        (Some(Some(namespace)), Some(Some(name))) => {
                            let namespace = uuid::Uuid::parse_str(namespace).map_err(|error| {
                                DataFusionError::Execution(format!(
                                    "UUID_STRING namespace is not a valid UUID: {error}"
                                ))
                            })?;
                            output.push(Some(
                                uuid::Uuid::new_v5(&namespace, name.as_bytes()).to_string(),
                            ));
                        }
                        (Some(Some(_)), None) => {
                            return Err(DataFusionError::Execution(
                                "UUID_STRING requires both a namespace and a name".to_string(),
                            ));
                        }
                    }
                }
                Ok(ColumnarValue::Array(Arc::new(StringArray::from(output))))
            }
            CodecFunction::RandStr => {
                let lengths = int_column(&arrays[0])?;
                let generators = opt_int_column(&arrays, 1)?;
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    let generator = optional_value(&generators, row).unwrap_or(Some(0));
                    let Some(length_arg) = lengths.value(row) else {
                        output.push(None);
                        continue;
                    };
                    let Some(generator) = generator else {
                        output.push(None);
                        continue;
                    };
                    if length_arg < 0 {
                        return Err(DataFusionError::Execution(format!(
                            "RANDSTR length {length_arg} must not be negative"
                        )));
                    }
                    output.push(Some(randstr(length_arg as usize, generator)));
                }
                Ok(ColumnarValue::Array(Arc::new(StringArray::from(output))))
            }
            CodecFunction::Hash => {
                // Snowflake's algorithm is not published; this is a stable,
                // type-aware, order-sensitive fold of the argument list, never NULL.
                hash_columns(&arrays, None, length)
            }
            CodecFunction::HashVariant => {
                let flags = match args.args.first() {
                    Some(ColumnarValue::Scalar(datafusion::common::ScalarValue::Utf8(Some(
                        text,
                    )))) => text.clone(),
                    Some(ColumnarValue::Scalar(datafusion::common::ScalarValue::LargeUtf8(
                        Some(text),
                    ))) => text.clone(),
                    _ => {
                        return Err(DataFusionError::Execution(
                            "sf_codec_hash_variant expects a constant flags argument".to_string(),
                        ));
                    }
                };
                let variant_flags = parse_hash_flags(&flags, arrays.len() - 1)?;
                hash_columns(&arrays[1..], Some(&variant_flags), length)
            }
        }
    }
}

/// Per-row bytes view over a `BINARY` or string argument.
pub(crate) struct BytesColumn {
    values: Vec<Option<Vec<u8>>>,
}

impl BytesColumn {
    pub(crate) fn value(&self, row: usize) -> Option<&[u8]> {
        self.values.get(row).and_then(|value| value.as_deref())
    }
}

pub(crate) fn bytes_column(array: &ArrayRef) -> Result<BytesColumn> {
    let values = match array.data_type() {
        DataType::Binary => {
            let array = array
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or_else(|| type_error(array))?;
            (0..array.len())
                .map(|row| (!array.is_null(row)).then(|| array.value(row).to_vec()))
                .collect()
        }
        DataType::LargeBinary => {
            let array = array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::LargeBinaryArray>()
                .ok_or_else(|| type_error(array))?;
            (0..array.len())
                .map(|row| (!array.is_null(row)).then(|| array.value(row).to_vec()))
                .collect()
        }
        DataType::Null => vec![None; array.len()],
        // Snowflake accepts a string wherever it accepts binary.
        _ => {
            let text = text_column(array)?;
            (0..array.len())
                .map(|row| text.value(row).map(|value| value.as_bytes().to_vec()))
                .collect()
        }
    };
    Ok(BytesColumn { values })
}

/// A `*_DECODE_STRING` result must be valid UTF-8; Snowflake raises rather than
/// substituting replacement characters.
fn decode_text(decoded: &[u8], to_string: bool) -> Result<Option<String>, String> {
    if !to_string {
        return Ok(None);
    }
    String::from_utf8(decoded.to_vec())
        .map(Some)
        .map_err(|error| format!("decoded value is not valid UTF-8: {error}"))
}

fn binary_array(values: Vec<Option<Vec<u8>>>) -> BinaryArray {
    let borrowed: Vec<Option<&[u8]>> = values.iter().map(|value| value.as_deref()).collect();
    BinaryArray::from(borrowed)
}

fn type_error(array: &ArrayRef) -> DataFusionError {
    DataFusionError::Execution(format!(
        "expected a VARCHAR or BINARY argument, got {}",
        array.data_type()
    ))
}

/// The two trailing symbols (indexes 62 and 63) and the padding character from
/// `BASE64_ENCODE`'s `alphabet` argument (`functions/base64_encode`).
fn base64_symbols(alphabet_arg: &str) -> Result<(char, char, char), String> {
    let characters: Vec<char> = alphabet_arg.chars().collect();
    match characters.as_slice() {
        [] => Ok(('+', '/', '=')),
        [first, second] => Ok((*first, *second, '=')),
        [first, second, padding] => Ok((*first, *second, *padding)),
        _ => Err("base64 alphabet must name both of its last two symbols".to_string()),
    }
}

/// `BASE64_ENCODE(input[, max_line_length[, alphabet]])`.
fn base64_encode(input: &[u8], max_line_length: i64, alphabet_arg: &str) -> Result<String, String> {
    let (last, second_last, padding) = base64_symbols(alphabet_arg)?;
    let encoded = base64::engine::general_purpose::STANDARD.encode(input);
    let translated: String = encoded
        .chars()
        .map(|character| match character {
            '+' => last,
            '/' => second_last,
            '=' => padding,
            other => other,
        })
        .collect();
    if max_line_length <= 0 {
        return Ok(translated);
    }
    let width = max_line_length as usize;
    let mut output = String::with_capacity(translated.len() + translated.len() / width + 1);
    for (index, chunk) in translated.as_bytes().chunks(width).enumerate() {
        if index > 0 {
            output.push('\n');
        }
        output.push_str(std::str::from_utf8(chunk).map_err(|error| error.to_string())?);
    }
    // A line break follows the final line as well.
    output.push('\n');
    Ok(output)
}

/// `BASE64_DECODE_*`: translate the caller's alphabet back to the standard one
/// before decoding, ignoring line breaks.
fn base64_decode(input: &str, alphabet_arg: &str) -> Result<Vec<u8>, String> {
    let (last, second_last, padding) = base64_symbols(alphabet_arg)?;
    let translated: String = input
        .chars()
        .filter(|character| !character.is_whitespace())
        .map(|character| {
            if character == last {
                '+'
            } else if character == second_last {
                '/'
            } else if character == padding {
                '='
            } else {
                character
            }
        })
        .collect();
    base64::engine::general_purpose::STANDARD
        .decode(translated.as_bytes())
        .map_err(|error| format!("invalid base64 input: {error}"))
}

fn sha2_digest(input: &[u8], size: i64) -> Result<Vec<u8>, String> {
    use sha2::Digest as _;
    Ok(match size {
        224 => sha2::Sha224::digest(input).to_vec(),
        256 => sha2::Sha256::digest(input).to_vec(),
        384 => sha2::Sha384::digest(input).to_vec(),
        512 => sha2::Sha512::digest(input).to_vec(),
        other => {
            return Err(format!(
                "SHA2 digest size {other} is not supported; expected 224, 256, 384 or 512"
            ));
        }
    })
}

/// `(method, level)` from `COMPRESS`'s method argument, e.g. `zlib(1)`.
fn compression_method(method: &str) -> Result<(String, Option<i64>), String> {
    let method = method.trim();
    let (name, level) = match method.split_once('(') {
        Some((name, rest)) => {
            let rest = rest
                .strip_suffix(')')
                .ok_or_else(|| format!("compression method '{method}' is malformed"))?;
            let level = rest
                .trim()
                .parse::<i64>()
                .map_err(|_| format!("compression level '{rest}' is not an integer"))?;
            if level < 0 {
                return Err(format!("compression level {level} must not be negative"));
            }
            (name, Some(level))
        }
        None => (method, None),
    };
    Ok((name.to_ascii_uppercase(), level))
}

fn compress(input: &[u8], method: &str) -> Result<Vec<u8>, String> {
    let (name, level) = compression_method(method)?;
    let level = level.filter(|level| *level > 0);
    match name.as_str() {
        "SNAPPY" => snap::raw::Encoder::new()
            .compress_vec(input)
            .map_err(|error| format!("snappy compression failed: {error}")),
        "ZLIB" => {
            use flate2::write::ZlibEncoder;
            use std::io::Write as _;
            let mut encoder = ZlibEncoder::new(
                Vec::new(),
                flate2::Compression::new(level.map_or(6, |level| level as u32)),
            );
            encoder
                .write_all(input)
                .map_err(|error| format!("zlib compression failed: {error}"))?;
            encoder
                .finish()
                .map_err(|error| format!("zlib compression failed: {error}"))
        }
        "ZSTD" => zstd::stream::encode_all(input, level.map_or(0, |level| level as i32))
            .map_err(|error| format!("zstd compression failed: {error}")),
        "BZ2" => {
            use bzip2::write::BzEncoder;
            use std::io::Write as _;
            let mut encoder = BzEncoder::new(
                Vec::new(),
                bzip2::Compression::new(level.map_or(6, |level| level as u32)),
            );
            encoder
                .write_all(input)
                .map_err(|error| format!("bzip2 compression failed: {error}"))?;
            encoder
                .finish()
                .map_err(|error| format!("bzip2 compression failed: {error}"))
        }
        other => Err(format!(
            "'{other}' is not a supported compression method; expected SNAPPY, ZLIB, ZSTD or BZ2"
        )),
    }
}

fn decompress(input: &[u8], method: &str) -> Result<Vec<u8>, String> {
    let (name, _) = compression_method(method)?;
    match name.as_str() {
        "SNAPPY" => {
            let length = snap::raw::decompress_len(input)
                .map_err(|error| format!("snappy decompression failed: {error}"))?;
            check_decompressed_length(length)?;
            snap::raw::Decoder::new()
                .decompress_vec(input)
                .map_err(|error| format!("snappy decompression failed: {error}"))
        }
        "ZLIB" => {
            use std::io::Read as _;
            let decoder = flate2::read::ZlibDecoder::new(input);
            let mut output = Vec::new();
            decoder
                .take(MAX_TEXT_BYTES + 1)
                .read_to_end(&mut output)
                .map_err(|error| format!("zlib decompression failed: {error}"))?;
            check_decompressed_length(output.len())?;
            Ok(output)
        }
        "ZSTD" => {
            use std::io::Read as _;
            // Stream through a bounded reader: `decode_all` allocates the whole
            // output first, so a small highly-compressible payload would be a
            // memory bomb that the length check only notices afterwards.
            let decoder = zstd::stream::read::Decoder::new(input)
                .map_err(|error| format!("zstd decompression failed: {error}"))?;
            let mut output = Vec::new();
            decoder
                .take(MAX_TEXT_BYTES + 1)
                .read_to_end(&mut output)
                .map_err(|error| format!("zstd decompression failed: {error}"))?;
            check_decompressed_length(output.len())?;
            Ok(output)
        }
        "BZ2" => {
            use std::io::Read as _;
            let decoder = bzip2::read::BzDecoder::new(input);
            let mut output = Vec::new();
            decoder
                .take(MAX_TEXT_BYTES + 1)
                .read_to_end(&mut output)
                .map_err(|error| format!("bzip2 decompression failed: {error}"))?;
            check_decompressed_length(output.len())?;
            Ok(output)
        }
        other => Err(format!(
            "'{other}' is not a supported compression method; expected SNAPPY, ZLIB, ZSTD or BZ2"
        )),
    }
}

/// Decompression is the one place an attacker-supplied length can allocate
/// unbounded memory, so every path checks before and after.
fn check_decompressed_length(length: usize) -> Result<(), String> {
    if length as u64 > MAX_TEXT_BYTES {
        return Err(format!(
            "decompressed value of {length} bytes exceeds the {MAX_TEXT_BYTES}-byte limit"
        ));
    }
    Ok(())
}

const RANDSTR_ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// `RANDSTR(length, gen)`.
///
/// Snowflake seeds a Mersenne twister from `gen`; this uses a small xorshift
/// instead, so results are deterministic per `gen` (testable) without matching
/// Snowflake's exact sequence — deviation 13 in `docs/string-functions.md`.
fn randstr(length: usize, generator: i64) -> String {
    let mut state = (generator as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..length)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            RANDSTR_ALPHABET[(state % RANDSTR_ALPHABET.len() as u64) as usize] as char
        })
        .collect()
}

const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

fn fnv1a(state: u64, bytes: &[u8]) -> u64 {
    bytes.iter().fold(state, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(FNV_PRIME)
    })
}

/// SplitMix64 finalizer: spreads the folded argument hash.
fn avalanche(mut value: u64) -> u64 {
    value ^= value >> 30;
    value = value.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value ^= value >> 27;
    value = value.wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

/// Render an unscaled decimal with its scale, preserving the sign.
fn decimal_render(negative: bool, digits: &str, scale: i32) -> String {
    let mut text = if scale > 0 {
        let scale = scale as usize;
        if digits.len() > scale {
            format!(
                "{}.{}",
                &digits[..digits.len() - scale],
                &digits[digits.len() - scale..]
            )
        } else {
            format!("0.{}{}", "0".repeat(scale - digits.len()), digits)
        }
    } else if scale < 0 {
        format!("{digits}{}", "0".repeat((-scale) as usize))
    } else {
        digits.to_string()
    };
    if negative {
        text.insert(0, '-');
    }
    text
}

/// Append a numeric value as one canonical token: tag `#`, then its decimal
/// digits with fractional trailing zeros dropped and negative zero folded to
/// zero. Integer, decimal and float spellings of the same value match.
fn push_number(bytes: &mut Vec<u8>, text: &str) {
    let (negative, digits) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    let whole = whole.trim_start_matches('0');
    let whole = if whole.is_empty() { "0" } else { whole };
    let fraction = fraction.trim_end_matches('0');
    bytes.push(b'#');
    if whole == "0" && fraction.is_empty() {
        bytes.push(b'0');
        return;
    }
    if negative {
        bytes.push(b'-');
    }
    bytes.extend_from_slice(whole.as_bytes());
    if !fraction.is_empty() {
        bytes.push(b'.');
        bytes.extend_from_slice(fraction.as_bytes());
    }
}

fn push_float64(bytes: &mut Vec<u8>, value: f64) {
    if value.is_nan() {
        bytes.extend_from_slice(b"fnan");
    } else if value.is_infinite() {
        if value > 0.0 {
            bytes.extend_from_slice(b"finf");
        } else {
            bytes.extend_from_slice(b"f-inf");
        }
    } else {
        push_number(bytes, &value.to_string());
    }
}

fn push_float32(bytes: &mut Vec<u8>, value: f32) {
    if value.is_nan() {
        bytes.extend_from_slice(b"fnan");
    } else if value.is_infinite() {
        if value > 0.0 {
            bytes.extend_from_slice(b"finf");
        } else {
            bytes.extend_from_slice(b"f-inf");
        }
    } else {
        push_number(bytes, &value.to_string());
    }
}

macro_rules! push_primitive_number {
    ($bytes:expr, $array:expr, $row:expr, $ty:ty) => {{
        let values = $array
            .as_any()
            .downcast_ref::<$ty>()
            .ok_or_else(|| type_error($array))?;
        push_number($bytes, &values.value($row).to_string());
    }};
}

/// One `HASH` argument cell as its canonical type-tagged bytes. Strings and
/// binary share the raw-bytes tag, matching live `HASH('a') =
/// HASH(TO_BINARY('61','HEX'))`; booleans fold into the numeric token, matching
/// live `HASH(TRUE) = HASH(1)`; dates, times and timestamps keep separate tags
/// and normalize to a single epoch unit so equal instants compare equal.
fn append_hash_value(bytes: &mut Vec<u8>, array: &ArrayRef, row: usize) -> Result<()> {
    bytes.clear();
    if matches!(array.data_type(), DataType::Null) || array.is_null(row) {
        bytes.push(b'n');
        return Ok(());
    }
    match array.data_type() {
        DataType::Boolean => {
            let values = array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| type_error(array))?;
            push_number(bytes, if values.value(row) { "1" } else { "0" });
        }
        DataType::Int8 => push_primitive_number!(bytes, array, row, Int8Array),
        DataType::Int16 => push_primitive_number!(bytes, array, row, Int16Array),
        DataType::Int32 => push_primitive_number!(bytes, array, row, Int32Array),
        DataType::Int64 => push_primitive_number!(bytes, array, row, Int64Array),
        DataType::UInt8 => push_primitive_number!(bytes, array, row, UInt8Array),
        DataType::UInt16 => push_primitive_number!(bytes, array, row, UInt16Array),
        DataType::UInt32 => push_primitive_number!(bytes, array, row, UInt32Array),
        DataType::UInt64 => push_primitive_number!(bytes, array, row, UInt64Array),
        DataType::Float32 => {
            let values = array
                .as_any()
                .downcast_ref::<Float32Array>()
                .ok_or_else(|| type_error(array))?;
            push_float32(bytes, values.value(row));
        }
        DataType::Float64 => {
            let values = array
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(|| type_error(array))?;
            push_float64(bytes, values.value(row));
        }
        DataType::Decimal128(_, scale) => {
            let values = array
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .ok_or_else(|| type_error(array))?;
            let value = values.value(row);
            let text = decimal_render(
                value < 0,
                &value.unsigned_abs().to_string(),
                i32::from(*scale),
            );
            push_number(bytes, &text);
        }
        DataType::Decimal256(_, scale) => {
            let values = array
                .as_any()
                .downcast_ref::<Decimal256Array>()
                .ok_or_else(|| type_error(array))?;
            let raw = values.value(row).to_string();
            let (negative, digits) = raw
                .strip_prefix('-')
                .map_or((false, raw.as_str()), |digits| (true, digits));
            let text = decimal_render(negative, digits, i32::from(*scale));
            push_number(bytes, &text);
        }
        DataType::Utf8 => {
            let values = array
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| type_error(array))?;
            bytes.push(b's');
            bytes.extend_from_slice(values.value(row).as_bytes());
        }
        DataType::LargeUtf8 => {
            let values = array
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .ok_or_else(|| type_error(array))?;
            bytes.push(b's');
            bytes.extend_from_slice(values.value(row).as_bytes());
        }
        DataType::Utf8View => {
            let values = array
                .as_any()
                .downcast_ref::<StringViewArray>()
                .ok_or_else(|| type_error(array))?;
            bytes.push(b's');
            bytes.extend_from_slice(values.value(row).as_bytes());
        }
        DataType::Binary => {
            let values = array
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or_else(|| type_error(array))?;
            bytes.push(b's');
            bytes.extend_from_slice(values.value(row));
        }
        DataType::LargeBinary => {
            let values = array
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .ok_or_else(|| type_error(array))?;
            bytes.push(b's');
            bytes.extend_from_slice(values.value(row));
        }
        DataType::BinaryView => {
            let values = array
                .as_any()
                .downcast_ref::<BinaryViewArray>()
                .ok_or_else(|| type_error(array))?;
            bytes.push(b's');
            bytes.extend_from_slice(values.value(row));
        }
        DataType::Date32 => {
            let values = array
                .as_any()
                .downcast_ref::<Date32Array>()
                .ok_or_else(|| type_error(array))?;
            bytes.push(b'd');
            bytes.extend_from_slice(&i64::from(values.value(row)).to_le_bytes());
        }
        DataType::Date64 => {
            let values = array
                .as_any()
                .downcast_ref::<Date64Array>()
                .ok_or_else(|| type_error(array))?;
            bytes.push(b'd');
            bytes.extend_from_slice(&values.value(row).div_euclid(86_400_000).to_le_bytes());
        }
        DataType::Time32(unit) => {
            let nanos = match unit {
                TimeUnit::Second => {
                    let values = array
                        .as_any()
                        .downcast_ref::<Time32SecondArray>()
                        .ok_or_else(|| type_error(array))?;
                    i64::from(values.value(row)) * 1_000_000_000
                }
                TimeUnit::Millisecond => {
                    let values = array
                        .as_any()
                        .downcast_ref::<Time32MillisecondArray>()
                        .ok_or_else(|| type_error(array))?;
                    i64::from(values.value(row)) * 1_000_000
                }
                other => {
                    return Err(DataFusionError::Execution(format!(
                        "HASH cannot encode TIME32({other:?})"
                    )));
                }
            };
            bytes.push(b'm');
            bytes.extend_from_slice(&nanos.to_le_bytes());
        }
        DataType::Time64(unit) => {
            let nanos = match unit {
                TimeUnit::Microsecond => {
                    let values = array
                        .as_any()
                        .downcast_ref::<Time64MicrosecondArray>()
                        .ok_or_else(|| type_error(array))?;
                    values.value(row) * 1_000
                }
                TimeUnit::Nanosecond => {
                    let values = array
                        .as_any()
                        .downcast_ref::<Time64NanosecondArray>()
                        .ok_or_else(|| type_error(array))?;
                    values.value(row)
                }
                other => {
                    return Err(DataFusionError::Execution(format!(
                        "HASH cannot encode TIME64({other:?})"
                    )));
                }
            };
            bytes.push(b'm');
            bytes.extend_from_slice(&nanos.to_le_bytes());
        }
        DataType::Timestamp(unit, _) => {
            let nanos: i128 = match unit {
                TimeUnit::Second => {
                    let values = array
                        .as_any()
                        .downcast_ref::<TimestampSecondArray>()
                        .ok_or_else(|| type_error(array))?;
                    i128::from(values.value(row)) * 1_000_000_000
                }
                TimeUnit::Millisecond => {
                    let values = array
                        .as_any()
                        .downcast_ref::<TimestampMillisecondArray>()
                        .ok_or_else(|| type_error(array))?;
                    i128::from(values.value(row)) * 1_000_000
                }
                TimeUnit::Microsecond => {
                    let values = array
                        .as_any()
                        .downcast_ref::<TimestampMicrosecondArray>()
                        .ok_or_else(|| type_error(array))?;
                    i128::from(values.value(row)) * 1_000
                }
                TimeUnit::Nanosecond => {
                    let values = array
                        .as_any()
                        .downcast_ref::<TimestampNanosecondArray>()
                        .ok_or_else(|| type_error(array))?;
                    i128::from(values.value(row))
                }
            };
            bytes.push(b't');
            bytes.extend_from_slice(&nanos.to_le_bytes());
        }
        _ => {
            let text = datafusion::arrow::util::display::array_value_to_string(array, row)
                .map_err(|error| {
                    DataFusionError::Execution(format!(
                        "HASH cannot encode {}: {error}",
                        array.data_type()
                    ))
                })?;
            bytes.push(b'o');
            bytes.extend_from_slice(text.as_bytes());
        }
    }
    Ok(())
}

/// Parse the constant flags argument that `json_rewrite` prepends when a HASH
/// argument is semi-structured: one `v`/`s` character per value argument.
fn parse_hash_flags(flags: &str, count: usize) -> Result<Vec<bool>> {
    let characters: Vec<char> = flags.chars().collect();
    if characters.len() != count {
        return Err(DataFusionError::Execution(format!(
            "sf_codec_hash_variant flags length {} does not match {count} arguments",
            characters.len()
        )));
    }
    characters
        .into_iter()
        .map(|character| match character {
            'v' => Ok(true),
            's' => Ok(false),
            other => Err(DataFusionError::Execution(format!(
                "sf_codec_hash_variant has invalid flag '{other}'"
            ))),
        })
        .collect()
}

/// Hash one row across the argument columns, optionally marking semi-structured
/// arguments whose stored JSON text must be canonicalised by value family.
fn hash_columns(
    arrays: &[ArrayRef],
    variant_flags: Option<&[bool]>,
    length: usize,
) -> Result<ColumnarValue> {
    let mut output = Vec::with_capacity(length);
    let mut cell = Vec::new();
    for row in 0..length {
        let mut state = FNV_OFFSET;
        for (index, array) in arrays.iter().enumerate() {
            if variant_flags.is_some_and(|flags| flags[index]) {
                append_variant_hash_value(&mut cell, array, row)?;
            } else {
                append_hash_value(&mut cell, array, row)?;
            }
            // Frame each argument by its length so `HASH('ab','c')` and
            // `HASH('a','bc')` cannot collide.
            state = fnv1a(state, &(cell.len() as u64).to_le_bytes());
            state = fnv1a(state, &cell);
        }
        output.push(Some(avalanche(state) as i64));
    }
    Ok(ColumnarValue::Array(Arc::new(Int64Array::from(output))))
}

/// One `HASH` argument holding a semi-structured value.
///
/// `functions/hash` guarantees that NUMBER, FLOAT and TIMESTAMP_TZ values within
/// a VARIANT column hash by value: a JSON number matches the SQL number/float
/// spelling, a JSON string loses its quotes, and two TIMESTAMP_TZ variants of the
/// same instant match. OBJECT and ARRAY keep a distinct tag so they do not
/// collide with a VARCHAR holding the same document text.
fn append_variant_hash_value(bytes: &mut Vec<u8>, array: &ArrayRef, row: usize) -> Result<()> {
    bytes.clear();
    if matches!(array.data_type(), DataType::Null) || array.is_null(row) {
        bytes.push(b'n');
        return Ok(());
    }
    let Some(value) = super::json_udf::canonical_argument(array, row) else {
        bytes.push(b'n');
        return Ok(());
    };
    match value {
        serde_json::Value::Null => bytes.extend_from_slice(b"vn"),
        serde_json::Value::Bool(flag) => {
            bytes.extend_from_slice(if flag { b"vb1" } else { b"vb0" });
        }
        serde_json::Value::Number(_) => {
            let text = json::canonical(&value);
            push_number(bytes, &text);
        }
        serde_json::Value::String(text) => match json::split_tagged(&text) {
            Some((tag, payload)) => {
                bytes.push(b'v');
                let label: &[u8] = match tag {
                    VariantTag::Date => b"date:",
                    VariantTag::Time => b"time:",
                    VariantTag::TimestampNtz => b"timestamp_ntz:",
                    VariantTag::TimestampTz => b"timestamp_tz:",
                    VariantTag::Binary => b"binary:",
                };
                bytes.extend_from_slice(label);
                bytes.extend_from_slice(payload.as_bytes());
            }
            None => {
                bytes.push(b's');
                bytes.extend_from_slice(json::unescape_user_string(&text).as_bytes());
            }
        },
        serde_json::Value::Array(_) | serde_json::Value::Object(_) => {
            bytes.push(b'j');
            bytes.extend_from_slice(json::canonical(&value).as_bytes());
        }
    }
    Ok(())
}

/// One cell of a `HASH_AGG` argument as type-tagged bytes.
///
/// `functions/hash_agg` allows "a general expression of any Snowflake data type,
/// except GEOGRAPHY and GEOMETRY", and "any two rows that compare as equal and
/// have compatible types are guaranteed to hash to the same value". The tag makes
/// `HASH_AGG(1)` differ from `HASH_AGG('1')`; a NULL participates through the
/// null tag rather than being skipped.
fn hash_cell(array: &ArrayRef, row: usize) -> Vec<u8> {
    if matches!(array.data_type(), DataType::Null) || array.is_null(row) {
        return vec![b'n'];
    }
    let text = datafusion::arrow::util::display::array_value_to_string(array, row)
        .unwrap_or_else(|_| String::new());
    let mut bytes = Vec::with_capacity(text.len() + 24);
    // The tag names the argument's type family, so the comparison rule above
    // holds across the arrow types that a compatible Snowflake type maps to.
    bytes.extend_from_slice(match array.data_type() {
        DataType::Boolean => b"b".as_slice(),
        DataType::Decimal128(..) | DataType::Decimal256(..) => b"d".as_slice(),
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => b"i".as_slice(),
        DataType::Float16 | DataType::Float32 | DataType::Float64 => b"f".as_slice(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => b"s".as_slice(),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => b"x".as_slice(),
        _ => b"o".as_slice(),
    });
    bytes.push(b':');
    bytes.extend_from_slice(text.as_bytes());
    bytes
}

/// `HASH_AGG`: the group's hash, order-insensitive and never NULL.
///
/// Implemented as a DataFusion aggregate UDF rather than a rewrite because the
/// state has to accumulate across rows. An empty group yields `0`, which is what
/// `functions/hash_agg` documents. Every argument column participates ("an
/// aggregated hash value over all columns for all records"), and `DISTINCT`
/// hashes the distinct rows, which the accumulator removes itself because
/// DataFusion leaves `is_distinct` to the aggregate.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct HashAgg {
    signature: Arc<datafusion::logical_expr::Signature>,
}

impl HashAgg {
    pub fn new() -> Self {
        Self {
            signature: Arc::new(datafusion::logical_expr::Signature::variadic_any(
                Volatility::Immutable,
            )),
        }
    }
}

impl Default for HashAgg {
    fn default() -> Self {
        Self::new()
    }
}

impl datafusion::logical_expr::AggregateUDFImpl for HashAgg {
    fn name(&self) -> &str {
        "sf_codec_hash_agg"
    }

    fn signature(&self) -> &datafusion::logical_expr::Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        // `functions/hash_agg` declares `NUMBER(19,0)` (live agrees), which is
        // the width of the 64-bit hash.
        Ok(DataType::Decimal128(19, 0))
    }

    fn accumulator(
        &self,
        args: datafusion::logical_expr::function::AccumulatorArgs,
    ) -> Result<Box<dyn datafusion::logical_expr::Accumulator>> {
        Ok(Box::new(HashAccumulator {
            sum: 0,
            saw_row: false,
            distinct: args.is_distinct,
            seen: std::collections::HashSet::new(),
        }))
    }
}

#[derive(Debug)]
struct HashAccumulator {
    sum: u64,
    saw_row: bool,
    distinct: bool,
    /// `HASH_AGG(DISTINCT …)`: the row identities already hashed.
    seen: std::collections::HashSet<Vec<u8>>,
}

impl datafusion::logical_expr::Accumulator for HashAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        if values.is_empty() {
            return Ok(());
        }
        let rows = values[0].len();
        for row in 0..rows {
            let mut identity = Vec::new();
            for column in values {
                identity.extend_from_slice(&hash_cell(column, row));
            }
            if self.distinct && !self.seen.insert(identity.clone()) {
                continue;
            }
            self.sum = self.sum.wrapping_add(fnv1a(FNV_OFFSET, &identity));
            self.saw_row = true;
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<datafusion::common::ScalarValue> {
        let value = if self.saw_row { avalanche(self.sum) } else { 0 };
        // Signed, so the value fits the declared `NUMBER(19,0)`; live's hash is
        // a signed 64-bit value too (ours is a different hash, which the page
        // allows — it documents the value as unstable).
        Ok(datafusion::common::ScalarValue::Decimal128(
            Some(i128::from(value as i64)),
            19,
            0,
        ))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
    }

    fn state(&mut self) -> Result<Vec<datafusion::common::ScalarValue>> {
        Ok(vec![
            datafusion::common::ScalarValue::Int64(Some(self.sum as i64)),
            datafusion::common::ScalarValue::Boolean(Some(self.saw_row)),
        ])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        if states.len() < 2 {
            return Ok(());
        }
        let state_rows = states[0].len();
        let sums = int_column(&states[0])?;
        let seen = states[1]
            .as_any()
            .downcast_ref::<datafusion::arrow::array::BooleanArray>()
            .ok_or_else(|| DataFusionError::Execution("hash_agg state is malformed".into()))?;
        for row in 0..state_rows {
            if let Some(sum) = sums.value(row) {
                self.sum = self.sum.wrapping_add(sum as u64);
            }
            if seen.value(row) {
                self.saw_row = true;
            }
        }
        Ok(())
    }
}

pub fn udafs() -> Vec<datafusion::logical_expr::AggregateUDF> {
    vec![datafusion::logical_expr::AggregateUDF::new_from_impl(
        HashAgg::new(),
    )]
}

pub fn udfs() -> Vec<ScalarUDF> {
    [
        CodecFunction::Base64Encode,
        CodecFunction::Base64DecodeBinary,
        CodecFunction::Base64DecodeString,
        CodecFunction::TryBase64DecodeBinary,
        CodecFunction::TryBase64DecodeString,
        CodecFunction::HexEncode,
        CodecFunction::HexDecodeBinary,
        CodecFunction::HexDecodeString,
        CodecFunction::TryHexDecodeBinary,
        CodecFunction::TryHexDecodeString,
        CodecFunction::Md5,
        CodecFunction::Md5Binary,
        CodecFunction::Md5NumberLower64,
        CodecFunction::Md5NumberUpper64,
        CodecFunction::Sha1,
        CodecFunction::Sha1Binary,
        CodecFunction::Sha2,
        CodecFunction::Sha2Binary,
        CodecFunction::Compress,
        CodecFunction::DecompressBinary,
        CodecFunction::DecompressString,
        CodecFunction::UuidString,
        CodecFunction::RandStr,
        CodecFunction::Hash,
        CodecFunction::HashVariant,
    ]
    .into_iter()
    .map(|function| ScalarUDF::new_from_impl(CodecUdf { function }))
    .collect()
}

pub fn function_type(name: &str) -> Option<SnowflakeType> {
    Some(match CodecFunction::from_name(name)? {
        CodecFunction::Md5NumberLower64 | CodecFunction::Md5NumberUpper64 => SnowflakeType::Integer,
        CodecFunction::Hash | CodecFunction::HashVariant => SnowflakeType::Number {
            precision: 19,
            scale: 0,
        },
        CodecFunction::Base64DecodeBinary
        | CodecFunction::TryBase64DecodeBinary
        | CodecFunction::HexDecodeBinary
        | CodecFunction::TryHexDecodeBinary
        | CodecFunction::Md5Binary
        | CodecFunction::Sha1Binary
        | CodecFunction::Sha2Binary
        | CodecFunction::Compress
        | CodecFunction::DecompressBinary => SnowflakeType::Binary { length: None },
        _ => SnowflakeType::Text { length: None },
    })
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::Field;
    use datafusion::logical_expr::ScalarFunctionArgs;

    use super::*;
    use crate::engine::str_udf::IntColumn;

    fn strings(values: Vec<Option<&str>>) -> Arc<dyn Array> {
        Arc::new(StringArray::from(values))
    }

    fn ints(values: Vec<Option<i64>>) -> Arc<dyn Array> {
        Arc::new(Int64Array::from(values))
    }

    fn run(function: CodecFunction, args: Vec<Arc<dyn Array>>) -> Result<ColumnarValue> {
        let number_rows = args.first().map_or(1, |array| array.len());
        let arg_fields = args
            .iter()
            .map(|array| Arc::new(Field::new("arg", array.data_type().clone(), true)))
            .collect();
        CodecUdf { function }.invoke_with_args(ScalarFunctionArgs {
            number_rows,
            arg_fields,
            args: args.into_iter().map(ColumnarValue::Array).collect(),
            return_field: Arc::new(Field::new("out", DataType::Utf8, true)),
            config_options: Arc::new(datafusion::common::config::ConfigOptions::default()),
        })
    }

    fn text(value: &ColumnarValue) -> Vec<Option<String>> {
        let ColumnarValue::Array(array) = value else {
            panic!("expected an array");
        };
        if let Some(array) = array.as_any().downcast_ref::<StringArray>() {
            return (0..array.len())
                .map(|row| (!array.is_null(row)).then(|| array.value(row).to_string()))
                .collect();
        }
        let array = array
            .as_any()
            .downcast_ref::<BinaryArray>()
            .expect("expected Utf8 or Binary");
        (0..array.len())
            .map(|row| {
                (!array.is_null(row)).then(|| String::from_utf8_lossy(array.value(row)).to_string())
            })
            .collect()
    }

    fn unsigned_numbers(value: &ColumnarValue) -> Vec<Option<u64>> {
        let ColumnarValue::Array(array) = value else {
            panic!("expected an array");
        };
        let array = array
            .as_any()
            .downcast_ref::<UInt64Array>()
            .expect("expected UInt64");
        (0..array.len())
            .map(|row| (!array.is_null(row)).then(|| array.value(row)))
            .collect()
    }

    fn numbers(value: &ColumnarValue) -> Vec<Option<i64>> {
        let ColumnarValue::Array(array) = value else {
            panic!("expected an array");
        };
        let array = array
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("expected Int64");
        (0..array.len())
            .map(|row| (!array.is_null(row)).then(|| array.value(row)))
            .collect()
    }

    #[test]
    fn base64_round_trips() {
        let encoded = run(
            CodecFunction::Base64Encode,
            vec![strings(vec![Some("hello")])],
        )
        .unwrap();
        assert_eq!(text(&encoded), vec![Some("aGVsbG8=".to_string())]);
        let decoded = run(
            CodecFunction::Base64DecodeString,
            vec![strings(vec![Some("aGVsbG8=")])],
        )
        .unwrap();
        assert_eq!(text(&decoded), vec![Some("hello".to_string())]);
    }

    #[test]
    fn base64_max_line_length_inserts_breaks() {
        let encoded = run(
            CodecFunction::Base64Encode,
            vec![strings(vec![Some("hello world")]), ints(vec![Some(4)])],
        )
        .unwrap();
        assert_eq!(
            text(&encoded),
            vec![Some("aGVs\nbG8g\nd29y\nbGQ=\n".to_string())]
        );
    }

    #[test]
    fn base64_custom_alphabet_round_trips() {
        // `-_` replaces `+/`, `.` replaces `=`.
        let encoded = run(
            CodecFunction::Base64Encode,
            vec![
                strings(vec![Some("subjects?_d")]),
                ints(vec![Some(0)]),
                strings(vec![Some("-_.")]),
            ],
        )
        .unwrap();
        let encoded_value = text(&encoded)[0].clone().expect("encoded");
        assert!(!encoded_value.contains('+'), "{encoded_value}");
        assert!(!encoded_value.contains('/'), "{encoded_value}");
        let decoded = run(
            CodecFunction::Base64DecodeString,
            vec![
                strings(vec![Some(&encoded_value)]),
                strings(vec![Some("-_.")]),
            ],
        )
        .unwrap();
        assert_eq!(text(&decoded), vec![Some("subjects?_d".to_string())]);
    }

    #[test]
    fn try_base64_returns_null_instead_of_raising() {
        assert!(
            run(
                CodecFunction::Base64DecodeString,
                vec![strings(vec![Some("!!not base64!!")])],
            )
            .is_err()
        );
        let tolerated = run(
            CodecFunction::TryBase64DecodeString,
            vec![strings(vec![Some("!!not base64!!")])],
        )
        .unwrap();
        assert_eq!(text(&tolerated), vec![None]);
    }

    #[test]
    fn hex_encode_case_argument() {
        // U+00AF is C2 AF, so the case of the hex letters is observable.
        let upper = run(CodecFunction::HexEncode, vec![strings(vec![Some("¯")])]).unwrap();
        assert_eq!(text(&upper), vec![Some("C2AF".to_string())]);
        let explicit_upper = run(
            CodecFunction::HexEncode,
            vec![strings(vec![Some("¯")]), ints(vec![Some(1)])],
        )
        .unwrap();
        assert_eq!(text(&explicit_upper), vec![Some("C2AF".to_string())]);
        let lower = run(
            CodecFunction::HexEncode,
            vec![strings(vec![Some("¯")]), ints(vec![Some(0)])],
        )
        .unwrap();
        assert_eq!(text(&lower), vec![Some("c2af".to_string())]);
        // Only 0 and 1 are legal.
        assert!(
            run(
                CodecFunction::HexEncode,
                vec![strings(vec![Some("¯")]), ints(vec![Some(2)])],
            )
            .is_err()
        );
    }

    #[test]
    fn hex_decode_variants() {
        let binary = run(
            CodecFunction::HexDecodeBinary,
            vec![strings(vec![Some("616263")])],
        )
        .unwrap();
        assert_eq!(text(&binary), vec![Some("abc".to_string())]);
        // A lone `e9` is an incomplete UTF-8 sequence: the STRING form raises
        // rather than substituting a replacement character.
        assert!(
            run(
                CodecFunction::HexDecodeString,
                vec![strings(vec![Some("e9")])],
            )
            .is_err()
        );
        let round_trip = run(
            CodecFunction::HexDecodeString,
            vec![strings(vec![Some("c3a9")])],
        )
        .unwrap();
        assert_eq!(text(&round_trip), vec![Some("é".to_string())]);
        assert!(
            run(
                CodecFunction::HexDecodeString,
                vec![strings(vec![Some("zz")])],
            )
            .is_err()
        );
        let tolerated = run(
            CodecFunction::TryHexDecodeString,
            vec![strings(vec![Some("zz")])],
        )
        .unwrap();
        assert_eq!(text(&tolerated), vec![None]);
    }

    #[test]
    fn decode_string_rejects_invalid_utf8() {
        // `ff` is not valid UTF-8; substituting U+FFFD would corrupt the value.
        assert!(
            run(
                CodecFunction::HexDecodeString,
                vec![strings(vec![Some("ff")])],
            )
            .is_err()
        );
        let tolerated = run(
            CodecFunction::TryHexDecodeString,
            vec![strings(vec![Some("ff")])],
        )
        .unwrap();
        assert_eq!(text(&tolerated), vec![None]);
        // The BINARY form is unaffected: any byte sequence is legal.
        let binary = run(
            CodecFunction::HexDecodeBinary,
            vec![strings(vec![Some("ff")])],
        )
        .unwrap();
        assert_eq!(text(&binary), vec![Some("\u{fffd}".to_string())]);
    }

    #[test]
    fn digests_are_hex_and_stable() {
        let md5 = run(CodecFunction::Md5, vec![strings(vec![Some("abc")])]).unwrap();
        assert_eq!(
            text(&md5),
            vec![Some("900150983cd24fb0d6963f7d28e17f72".to_string())]
        );
        let sha1 = run(CodecFunction::Sha1, vec![strings(vec![Some("abc")])]).unwrap();
        assert_eq!(
            text(&sha1),
            vec![Some("a9993e364706816aba3e25717850c26c9cd0d89d".to_string())]
        );
        let sha256 = run(CodecFunction::Sha2, vec![strings(vec![Some("abc")])]).unwrap();
        assert_eq!(
            text(&sha256),
            vec![Some(
                "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad".to_string()
            )]
        );
        // An unsupported digest size is an error, not a silent default.
        assert!(
            run(
                CodecFunction::Sha2,
                vec![strings(vec![Some("abc")]), ints(vec![Some(100)])],
            )
            .is_err()
        );
    }

    #[test]
    fn md5_number_uses_the_digest_bytes() {
        // MD5("abc") = 9001 5098 3cd2 4fb0 d696 3f7d 28e1 7f72
        let lower = run(
            CodecFunction::Md5NumberLower64,
            vec![strings(vec![Some("abc")])],
        )
        .unwrap();
        // Unsigned, so a digest half above 2^63-1 stays positive.
        assert_eq!(
            unsigned_numbers(&lower),
            vec![Some(u64::from_be_bytes([
                0xd6, 0x96, 0x3f, 0x7d, 0x28, 0xe1, 0x7f, 0x72
            ]))]
        );
        let upper = run(
            CodecFunction::Md5NumberUpper64,
            vec![strings(vec![Some("abc")])],
        )
        .unwrap();
        assert_eq!(
            unsigned_numbers(&upper),
            vec![Some(u64::from_be_bytes([
                0x90, 0x01, 0x50, 0x98, 0x3c, 0xd2, 0x4f, 0xb0
            ]))]
        );
    }

    #[test]
    fn compression_round_trips_every_method() {
        for method in [
            "SNAPPY", "ZLIB", "ZLIB(9)", "ZSTD", "ZSTD(3)", "BZ2", "snappy",
        ] {
            let compressed = run(
                CodecFunction::Compress,
                vec![
                    strings(vec![Some("hello hello hello")]),
                    strings(vec![Some(method)]),
                ],
            )
            .unwrap();
            let ColumnarValue::Array(array) = &compressed else {
                panic!("expected an array");
            };
            let binary = array
                .as_any()
                .downcast_ref::<BinaryArray>()
                .expect("binary");
            let decoded = run(
                CodecFunction::DecompressString,
                vec![
                    Arc::new(binary_array(vec![Some(binary.value(0).to_vec())])) as Arc<dyn Array>,
                    strings(vec![Some(method)]),
                ],
            )
            .unwrap();
            assert_eq!(
                text(&decoded),
                vec![Some("hello hello hello".to_string())],
                "method {method}"
            );
        }
        // An unknown method fails the query.
        assert!(
            run(
                CodecFunction::Compress,
                vec![strings(vec![Some("x")]), strings(vec![Some("LZ4")])],
            )
            .is_err()
        );
    }

    #[test]
    fn uuid_string_is_v4_or_v5() {
        let random = run(CodecFunction::UuidString, vec![]).unwrap();
        let value = text(&random)[0].clone().expect("uuid");
        assert_eq!(value.len(), 36);
        assert_eq!(value.as_bytes()[14], b'4', "{value}");

        let named = run(
            CodecFunction::UuidString,
            vec![
                strings(vec![Some("00000000-0000-0000-0000-000000000000")]),
                strings(vec![Some("abc")]),
            ],
        )
        .unwrap();
        let value = text(&named)[0].clone().expect("uuid");
        assert_eq!(value.as_bytes()[14], b'5', "{value}");
        // Deterministic for a given namespace + name.
        let again = run(
            CodecFunction::UuidString,
            vec![
                strings(vec![Some("00000000-0000-0000-0000-000000000000")]),
                strings(vec![Some("abc")]),
            ],
        )
        .unwrap();
        assert_eq!(text(&again), vec![Some(value)]);
    }

    #[test]
    fn randstr_is_deterministic_per_generator() {
        let first = run(
            CodecFunction::RandStr,
            vec![ints(vec![Some(8)]), ints(vec![Some(42)])],
        )
        .unwrap();
        let second = run(
            CodecFunction::RandStr,
            vec![ints(vec![Some(8)]), ints(vec![Some(42)])],
        )
        .unwrap();
        assert_eq!(text(&first), text(&second));
        let value = text(&first)[0].clone().expect("value");
        assert_eq!(value.chars().count(), 8);
        assert!(run(CodecFunction::RandStr, vec![ints(vec![Some(-1)])]).is_err());
    }

    #[test]
    fn hash_is_order_sensitive_and_never_returns_null() {
        let first = run(
            CodecFunction::Hash,
            vec![strings(vec![Some("a")]), strings(vec![None])],
        )
        .unwrap();
        assert!(numbers(&first)[0].is_some(), "HASH never returns NULL");
        let swapped = run(
            CodecFunction::Hash,
            vec![strings(vec![None]), strings(vec![Some("a")])],
        )
        .unwrap();
        assert_ne!(numbers(&first), numbers(&swapped));
        let different = run(CodecFunction::Hash, vec![strings(vec![Some("b")])]).unwrap();
        assert_ne!(numbers(&first), numbers(&different));
    }

    #[test]
    fn hash_normalizes_compatible_types() {
        let integer = run(CodecFunction::Hash, vec![ints(vec![Some(10)])]).unwrap();
        let text = run(CodecFunction::Hash, vec![strings(vec![Some("10")])]).unwrap();
        let text_again = run(CodecFunction::Hash, vec![strings(vec![Some("ab")])]).unwrap();
        assert_ne!(numbers(&integer), numbers(&text));
        assert_ne!(numbers(&text), numbers(&text_again));
        let null = run(CodecFunction::Hash, vec![strings(vec![None])]).unwrap();
        assert!(numbers(&null)[0].is_some());
        let boolean = run(
            CodecFunction::Hash,
            vec![Arc::new(BooleanArray::from(vec![Some(true)])) as Arc<dyn Array>],
        )
        .unwrap();
        let one = run(CodecFunction::Hash, vec![ints(vec![Some(1)])]).unwrap();
        assert_eq!(numbers(&boolean), numbers(&one));
    }

    #[test]
    fn nulls_propagate() {
        for function in [
            CodecFunction::Base64Encode,
            CodecFunction::HexEncode,
            CodecFunction::Md5,
            CodecFunction::Sha2,
        ] {
            let out = run(function, vec![strings(vec![None])]).unwrap();
            assert_eq!(text(&out), vec![None], "{function:?}");
        }
    }

    #[test]
    fn int_column_is_reachable_for_tests() {
        // Keep the shared helper honest: the codec module relies on it.
        let column: IntColumn = int_column(&ints(vec![Some(3)])).unwrap();
        assert_eq!(column.value(0), Some(3));
    }
}
