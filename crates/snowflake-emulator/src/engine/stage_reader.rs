//! Reading staged files back into rows.
//!
//! `COPY INTO` and `SELECT ... FROM @stage` share one reader so that a file
//! parses the same way wherever it is used. CSV and JSON files are read as text
//! (Snowflake stages them as `TEXT`/`VARIANT`), Parquet files keep their Arrow
//! schema.

use std::io::Read;
use std::path::Path;
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::execution::context::SessionContext;
use serde_json::Value;

use crate::catalog::{StageFileFormat, StageFileType};
use crate::error::EmulatorError;
use crate::model::json;

/// Rows parsed from one staged file, still as text.
#[derive(Debug, Clone, Default)]
pub(crate) struct StagedFile {
    /// Column names carried by the file itself (CSV header, `$1` for JSON).
    pub header: Option<Vec<String>>,
    pub rows: Vec<Vec<Option<String>>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Compression {
    None,
    Gzip,
    Bzip2,
    Zstd,
    Brotli,
    Deflate,
    RawDeflate,
}

impl Compression {
    /// Resolve `COMPRESSION` against the file name (`AUTO`, the default).
    pub(crate) fn resolve(format: &StageFileFormat, path: &Path) -> Result<Self, EmulatorError> {
        let declared = format
            .compression
            .as_deref()
            .map(|value| value.trim().trim_matches('\'').to_uppercase());
        let name = path
            .file_name()
            .map(|name| name.to_string_lossy().to_lowercase())
            .unwrap_or_default();
        let by_extension = if name.ends_with(".gz") {
            Self::Gzip
        } else if name.ends_with(".bz2") {
            Self::Bzip2
        } else if name.ends_with(".zst") {
            Self::Zstd
        } else if name.ends_with(".br") {
            Self::Brotli
        } else if name.ends_with(".deflate") {
            Self::Deflate
        } else {
            Self::None
        };
        match declared.as_deref() {
            None | Some("AUTO") => Ok(by_extension),
            Some("NONE") => Ok(Self::None),
            Some("GZIP") => Ok(Self::Gzip),
            Some("BZ2") => Ok(Self::Bzip2),
            Some("ZSTD") => Ok(Self::Zstd),
            Some("BROTLI") => Ok(Self::Brotli),
            Some("DEFLATE") => Ok(Self::Deflate),
            Some("RAW_DEFLATE") => Ok(Self::RawDeflate),
            Some(other) => Err(EmulatorError::Unsupported(format!(
                "stage COMPRESSION={other}"
            ))),
        }
    }

    /// `COMPRESSION` without looking at a file name; `AUTO` means `NONE`.
    pub(crate) fn declared(format: &StageFileFormat) -> Result<Self, EmulatorError> {
        match format.compression.as_deref() {
            None => Ok(Self::None),
            Some(value) => match value.trim().trim_matches('\'').to_uppercase().as_str() {
                "AUTO" | "NONE" => Ok(Self::None),
                "GZIP" => Ok(Self::Gzip),
                "BZ2" => Ok(Self::Bzip2),
                "ZSTD" => Ok(Self::Zstd),
                "BROTLI" => Ok(Self::Brotli),
                "DEFLATE" => Ok(Self::Deflate),
                "RAW_DEFLATE" => Ok(Self::RawDeflate),
                other => Err(EmulatorError::Unsupported(format!(
                    "stage COMPRESSION={other}"
                ))),
            },
        }
    }

    /// File suffix an unload should append for this compression.
    pub(crate) fn extension(self) -> &'static str {
        match self {
            Self::None => "",
            Self::Gzip => ".gz",
            Self::Bzip2 => ".bz2",
            Self::Zstd => ".zst",
            Self::Brotli => ".br",
            Self::Deflate | Self::RawDeflate => ".deflate",
        }
    }
}

/// Read a staged file, decompressing it and decoding its characters.
pub(crate) fn decode_file_bytes(
    path: &Path,
    format: &StageFileFormat,
) -> Result<Vec<u8>, EmulatorError> {
    let raw = std::fs::read(path)?;
    let compression = Compression::resolve(format, path)?;
    let mut bytes = match compression {
        Compression::None => raw,
        Compression::Gzip => read_all(flate2::read::MultiGzDecoder::new(raw.as_slice()))?,
        Compression::Deflate => read_all(flate2::read::ZlibDecoder::new(raw.as_slice()))?,
        Compression::RawDeflate => read_all(flate2::read::DeflateDecoder::new(raw.as_slice()))?,
        Compression::Bzip2 => read_all(bzip2::read::MultiBzDecoder::new(raw.as_slice()))?,
        Compression::Zstd => {
            let decoder = zstd::stream::read::Decoder::new(raw.as_slice())?;
            read_all(decoder)?
        }
        Compression::Brotli => read_all(brotli::Decompressor::new(raw.as_slice(), 8192))?,
    };
    // `\EF\BB\BF` marks a UTF-8 byte-order mark, which Snowflake strips.
    if bytes.starts_with(&[0xEF, 0xBB, 0xBF]) {
        bytes.drain(0..3);
    }
    if format.encoding.as_deref().is_some_and(|encoding| {
        !matches!(
            encoding.trim().to_uppercase().as_str(),
            "AUTO" | "UTF8" | "UTF-8"
        )
    }) {
        let encoding = format
            .encoding
            .as_deref()
            .unwrap_or_default()
            .to_uppercase();
        if !matches!(encoding.as_str(), "LATIN1" | "ISO-8859-1" | "ISO88591") {
            return Err(EmulatorError::Unsupported(format!(
                "stage ENCODING={encoding}"
            )));
        }
        let decoded: String = bytes.iter().map(|byte| *byte as char).collect();
        return Ok(decoded.into_bytes());
    }
    Ok(bytes)
}

fn read_all(mut reader: impl Read) -> Result<Vec<u8>, EmulatorError> {
    let mut buffer = Vec::new();
    reader.read_to_end(&mut buffer)?;
    Ok(buffer)
}

fn decode_text(
    bytes: Vec<u8>,
    format: &StageFileFormat,
    path: &Path,
) -> Result<String, EmulatorError> {
    match String::from_utf8(bytes) {
        Ok(text) => Ok(text),
        Err(error) if format.replace_invalid_characters || !format.validate_utf8 => {
            Ok(String::from_utf8_lossy(error.as_bytes()).to_string())
        }
        Err(_) => Err(EmulatorError::Sql(format!(
            "staged file {} is not valid UTF-8; set REPLACE_INVALID_CHARACTERS=TRUE to load it",
            path.display()
        ))),
    }
}

/// One parsed field, kept with the information Snowflake's options need:
/// whether it was enclosed (a quoted empty field is an empty string, not
/// `NULL`) and whether the record was an empty line.
#[derive(Debug, Clone, PartialEq, Eq)]
struct CsvField {
    /// Field text with escape sequences still in place; `NULL_IF` matches the
    /// value as written, exactly like Snowflake.
    raw: String,
    enclosed: bool,
}

impl CsvField {
    fn is_empty(&self) -> bool {
        self.raw.is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Record {
    fields: Vec<CsvField>,
    /// The record carried no characters at all (a blank line).
    blank: bool,
}

/// Parse a CSV/TSV file into text rows, honouring the format options.
pub(crate) fn read_delimited(
    path: &Path,
    format: &StageFileFormat,
) -> Result<StagedFile, EmulatorError> {
    let bytes = decode_file_bytes(path, format)?;
    let text = decode_text(bytes, format, path)?;
    let records = parse_records(&text, format, path)?;
    let null_sequences = format.null_sequences();
    let skip = usize::try_from(format.skip_header).unwrap_or(usize::MAX);

    let header = if format.has_header() {
        records.first().map(|record| {
            record
                .fields
                .iter()
                .map(|field| field.raw.trim().to_string())
                .collect::<Vec<_>>()
        })
    } else {
        None
    };
    let expected_width = records
        .get(skip.min(records.len()))
        .or_else(|| records.first())
        .map(|record| record.fields.len());

    let mut rows = Vec::new();
    for record in records.into_iter().skip(skip) {
        if format.skip_blank_lines && record.blank {
            continue;
        }
        let mut row = record
            .fields
            .iter()
            .map(|field| normalize_field(field, format, &null_sequences))
            .collect::<Vec<_>>();
        if let Some(width) = expected_width
            && row.len() != width
        {
            if format.error_on_column_count_mismatch {
                return Err(EmulatorError::Sql(format!(
                    "Number of columns in file ({}) does not match the expected count ({width})",
                    row.len()
                )));
            }
            row.resize(width, None);
        }
        rows.push(row);
    }
    Ok(StagedFile { header, rows })
}

/// Split a delimited file into records.
///
/// This is a hand-written scanner rather than a CSV library because Snowflake's
/// options need information that a conforming reader drops: whether a field was
/// enclosed, which line breaks count as blank, escape sequences in unenclosed
/// fields (`ESCAPE_UNENCLOSED_FIELD`), and multi-character record delimiters.
fn parse_records(
    text: &str,
    format: &StageFileFormat,
    path: &Path,
) -> Result<Vec<Record>, EmulatorError> {
    let characters: Vec<char> = text.chars().collect();
    let delimiter = format.delimiter();
    let enclosure = format.enclosure();
    let escape = format.escape();
    let escape_unenclosed = format.escape_unenclosed();
    let terminators = record_terminators(format);
    let mut records = Vec::new();
    let mut index = 0usize;

    while index < characters.len() {
        let mut fields = Vec::new();
        let mut raw = String::new();
        let mut enclosed = false;
        let mut in_quotes = false;
        let mut at_field_start = true;
        let mut blank = true;

        loop {
            if index >= characters.len() {
                fields.push(CsvField { raw, enclosed });
                break;
            }
            if !in_quotes
                && let Some(length) = terminators
                    .iter()
                    .find(|terminator| starts_with(&characters, index, terminator))
            {
                index += length.len();
                fields.push(CsvField { raw, enclosed });
                break;
            }
            let character = characters[index];
            blank = false;
            if in_quotes {
                if Some(character) == escape {
                    // Keep the escape sequence; it is resolved after `NULL_IF`
                    // has been matched on the raw text.
                    raw.push(character);
                    if let Some(next) = characters.get(index + 1).copied() {
                        raw.push(next);
                        index += 2;
                    } else {
                        index += 1;
                    }
                    continue;
                }
                if Some(character) == enclosure {
                    // A doubled enclosure is an escaped one; anything else
                    // closes the field.
                    if escape.is_none() && characters.get(index + 1).copied() == enclosure {
                        raw.push(character);
                        raw.push(character);
                        index += 2;
                        continue;
                    }
                    in_quotes = false;
                    index += 1;
                    continue;
                }
                raw.push(character);
                index += 1;
                continue;
            }
            if character == delimiter {
                fields.push(CsvField { raw, enclosed });
                raw = String::new();
                enclosed = false;
                at_field_start = true;
                index += 1;
                continue;
            }
            if Some(character) == escape_unenclosed {
                raw.push(character);
                if let Some(next) = characters.get(index + 1).copied() {
                    raw.push(next);
                    index += 2;
                } else {
                    index += 1;
                }
                at_field_start = false;
                continue;
            }
            if at_field_start && Some(character) == enclosure && raw.is_empty() {
                in_quotes = true;
                enclosed = true;
                at_field_start = false;
                index += 1;
                continue;
            }
            at_field_start = false;
            raw.push(character);
            index += 1;
        }
        // A record that consumed no characters is an empty line.
        let blank = blank && fields.len() == 1 && fields[0].is_empty();
        records.push(Record { fields, blank });
    }
    let _ = path;
    Ok(records)
}

fn starts_with(characters: &[char], index: usize, needle: &[char]) -> bool {
    index + needle.len() <= characters.len() && characters[index..index + needle.len()] == *needle
}

/// Accepted record terminators, longest first so `\r\n` wins over `\n`.
fn record_terminators(format: &StageFileFormat) -> Vec<Vec<char>> {
    let declared = format.record_delimiter();
    let mut terminators = Vec::new();
    // Snowflake's default terminator also accepts Windows line endings.
    if declared == "\n" || declared == "\r\n" || declared.is_empty() {
        terminators.push("\r\n".chars().collect::<Vec<char>>());
        terminators.push("\n".chars().collect::<Vec<char>>());
        terminators.push("\r".chars().collect::<Vec<char>>());
    } else {
        terminators.push(declared.chars().collect());
    }
    terminators
}

fn normalize_field(
    field: &CsvField,
    format: &StageFileFormat,
    null_sequences: &[String],
) -> Option<String> {
    let trimmed = field.raw.trim();
    let candidate = if format.trim_space {
        trimmed
    } else {
        field.raw.as_str()
    };
    let matched_null = null_sequences.iter().any(|null| null == candidate)
        || null_sequences.iter().any(|null| null == trimmed);
    if matched_null {
        return None;
    }
    // Only an *unenclosed* empty field is NULL; `""` is an empty string.
    if !field.enclosed && candidate.is_empty() && format.empty_field_as_null {
        return None;
    }
    let unescaped = if field.enclosed {
        unescape_enclosed(candidate, format.escape(), format.enclosure())
    } else {
        unescape_enclosed(candidate, format.escape_unenclosed(), None)
    };
    Some(unescaped)
}

/// Resolve `ESCAPE`/`ESCAPE_UNENCLOSED_FIELD` sequences, or doubled enclosures.
fn unescape_enclosed(value: &str, escape: Option<char>, enclosure: Option<char>) -> String {
    let Some(escape) = escape.or(enclosure) else {
        return value.to_string();
    };
    if !value.contains(escape) {
        return value.to_string();
    }
    let characters: Vec<char> = value.chars().collect();
    let mut output = String::with_capacity(value.len());
    let mut index = 0;
    while index < characters.len() {
        let character = characters[index];
        if character == escape && index + 1 < characters.len() {
            // A doubled enclosure only collapses when no explicit escape is set.
            if enclosure == Some(character) && escape == character {
                if characters[index + 1] == character {
                    output.push(character);
                    index += 2;
                    continue;
                }
                output.push(character);
                index += 1;
                continue;
            }
            output.push(characters[index + 1]);
            index += 2;
            continue;
        }
        output.push(character);
        index += 1;
    }
    output
}
/// Parse a JSON file into one row per top-level value.
///
/// `MULTI_LINE = FALSE` (the default) requires one value per line; `TRUE`
/// streams consecutive values so pretty-printed documents load as well.
pub(crate) fn read_json(
    path: &Path,
    format: &StageFileFormat,
) -> Result<StagedFile, EmulatorError> {
    let bytes = decode_file_bytes(path, format)?;
    let text = decode_text(bytes, format, path)?;
    let mut values = Vec::new();
    if format.multi_line {
        let stream = serde_json::Deserializer::from_str(&text).into_iter::<Value>();
        for value in stream {
            values.push(value.map_err(|error| {
                EmulatorError::Sql(format!(
                    "cannot parse staged JSON file {}: {error}",
                    path.display()
                ))
            })?);
        }
    } else {
        for line in text.lines() {
            if line.trim().is_empty() {
                continue;
            }
            let value: Value = serde_json::from_str(line).map_err(|error| {
                EmulatorError::Sql(format!(
                    "cannot parse staged JSON file {}: {error}",
                    path.display()
                ))
            })?;
            values.push(value);
        }
    }
    if format.strip_outer_array {
        let mut stripped = Vec::with_capacity(values.len());
        for value in values {
            match value {
                Value::Array(items) => stripped.extend(items),
                other => stripped.push(other),
            }
        }
        values = stripped;
    }
    let mut rows = Vec::with_capacity(values.len());
    for value in values {
        let value = if format.strip_null_values {
            strip_nulls(value)
        } else {
            value
        };
        let value = json::escape_user_value(&value);
        rows.push(vec![Some(json::canonical_checked(&value)?)]);
    }
    Ok(StagedFile {
        header: Some(vec!["$1".to_string()]),
        rows,
    })
}

fn strip_nulls(value: Value) -> Value {
    match value {
        Value::Object(entries) => Value::Object(
            entries
                .into_iter()
                .filter(|(_, value)| !value.is_null())
                .map(|(key, value)| (key, strip_nulls(value)))
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.into_iter().map(strip_nulls).collect()),
        other => other,
    }
}

/// Read every batch of one Parquet file.
pub(crate) async fn parquet_batches(
    context: &SessionContext,
    path: &Path,
) -> Result<Vec<RecordBatch>, EmulatorError> {
    let listing_options =
        ListingOptions::new(Arc::new(ParquetFormat::default())).with_file_extension("parquet");
    let url = ListingTableUrl::parse(path.to_string_lossy().as_ref())?;
    let state = context.state();
    let config = ListingTableConfig::new(url)
        .with_listing_options(listing_options)
        .infer_schema(&state)
        .await?;
    let table = ListingTable::try_new(config)?;
    let frame = context.read_table(Arc::new(table))?;
    Ok(frame.collect().await?)
}

/// Build a `Utf8` batch from text rows, so staged values reach the planner as
/// the `TEXT` columns Snowflake exposes for CSV and JSON files.
pub(crate) fn text_batch(
    names: &[String],
    rows: &[Vec<Option<String>>],
) -> Result<RecordBatch, EmulatorError> {
    let mut fields = Vec::with_capacity(names.len());
    let mut arrays = Vec::with_capacity(names.len());
    for (index, name) in names.iter().enumerate() {
        let values = rows
            .iter()
            .map(|row| row.get(index).cloned().flatten())
            .collect::<Vec<Option<String>>>();
        fields.push(Field::new(name.clone(), DataType::Utf8, true));
        arrays.push(Arc::new(StringArray::from(values)) as ArrayRef);
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?)
}

/// Rows of a staged file with `file_type`-appropriate naming.
pub(crate) fn load_file(
    path: &Path,
    format: &StageFileFormat,
) -> Result<StagedFile, EmulatorError> {
    match format.file_type {
        StageFileType::Csv => read_delimited(path, format),
        StageFileType::Json => read_json(path, format),
        StageFileType::Parquet => Err(EmulatorError::Unsupported(
            "Parquet files are read through DataFusion".to_string(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write(dir: &Path, name: &str, contents: &str) -> std::path::PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, contents).unwrap();
        path
    }

    #[test]
    fn reads_csv_with_enclosures_nulls_and_blank_lines() {
        let dir = tempfile::tempdir().unwrap();
        let path = write(
            &dir.path().join(""),
            "data.csv",
            "id,name,note\n1,\"alpha, a\",\\N\n\n2, spaced ,\"quoted \"\"text\"\"\"\n",
        );
        let format = StageFileFormat {
            skip_header: 1,
            skip_blank_lines: true,
            trim_space: true,
            ..StageFileFormat::default()
        };
        let file = read_delimited(&path, &format).unwrap();
        assert_eq!(
            file.header,
            Some(vec![
                "id".to_string(),
                "name".to_string(),
                "note".to_string()
            ])
        );
        assert_eq!(
            file.rows,
            vec![
                vec![Some("1".into()), Some("alpha, a".into()), None],
                vec![
                    Some("2".into()),
                    Some("spaced".into()),
                    Some("quoted \"text\"".into())
                ],
            ]
        );
    }

    #[test]
    fn reads_custom_delimiters_and_escaping() {
        let dir = tempfile::tempdir().unwrap();
        let path = write(dir.path(), "pipes.tsv", "a|b\n1|two\n");
        let format = StageFileFormat {
            field_delimiter: Some("|".to_string()),
            ..StageFileFormat::default()
        };
        let file = read_delimited(&path, &format).unwrap();
        assert_eq!(file.rows.len(), 2);
        assert_eq!(file.rows[1], vec![Some("1".into()), Some("two".into())]);
    }

    #[test]
    fn reads_json_lines_and_pretty_printed_documents() {
        let dir = tempfile::tempdir().unwrap();
        let lines = write(dir.path(), "a.json", "{\"b\":1,\"a\":[1,2]}\nnull\n");
        let format = StageFileFormat {
            file_type: StageFileType::Json,
            ..StageFileFormat::default()
        };
        let file = read_json(&lines, &format).unwrap();
        assert_eq!(
            file.rows,
            vec![
                vec![Some("{\"a\":[1,2],\"b\":1}".to_string())],
                vec![Some("null".to_string())],
            ]
        );

        let pretty = write(dir.path(), "b.json", "{\n  \"a\": 1\n}\n{\n  \"a\": 2\n}\n");
        let multi = StageFileFormat {
            file_type: StageFileType::Json,
            multi_line: true,
            ..StageFileFormat::default()
        };
        let file = read_json(&pretty, &multi).unwrap();
        assert_eq!(file.rows.len(), 2);
        assert!(read_json(&pretty, &format).is_err());
    }

    #[test]
    fn strips_outer_arrays_and_null_values() {
        let dir = tempfile::tempdir().unwrap();
        let path = write(
            dir.path(),
            "array.json",
            "[{\"a\":1,\"b\":null},{\"a\":2}]\n",
        );
        let format = StageFileFormat {
            file_type: StageFileType::Json,
            strip_outer_array: true,
            strip_null_values: true,
            ..StageFileFormat::default()
        };
        let file = read_json(&path, &format).unwrap();
        assert_eq!(
            file.rows,
            vec![
                vec![Some("{\"a\":1}".to_string())],
                vec![Some("{\"a\":2}".to_string())],
            ]
        );
    }

    #[test]
    fn decompresses_gzip_files() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("data.csv.gz");
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        std::io::Write::write_all(&mut encoder, b"a,b\n1,2\n").unwrap();
        std::fs::write(&path, encoder.finish().unwrap()).unwrap();
        let format = StageFileFormat::default();
        let file = read_delimited(&path, &format).unwrap();
        assert_eq!(file.rows.len(), 2);
    }

    #[test]
    fn quoted_empty_fields_are_empty_strings() {
        let dir = tempfile::tempdir().unwrap();
        let path = write(dir.path(), "quoted.csv", "\"\",,\"x\"\n");
        let format = StageFileFormat::default();
        let file = read_delimited(&path, &format).unwrap();
        // `""` is an empty string; the unenclosed field and the trimmed one are
        // NULL.
        assert_eq!(
            file.rows,
            vec![vec![Some(String::new()), None, Some("x".to_string())]]
        );

        let keep_empties = StageFileFormat {
            empty_field_as_null: false,
            ..StageFileFormat::default()
        };
        let file = read_delimited(&path, &keep_empties).unwrap();
        assert_eq!(
            file.rows[0],
            vec![Some(String::new()), Some(String::new()), Some("x".into())]
        );
    }

    #[test]
    fn blank_lines_are_not_empty_field_records() {
        let dir = tempfile::tempdir().unwrap();
        let path = write(dir.path(), "blank.csv", "x,y\n\n,\nz,w\n");
        let format = StageFileFormat {
            skip_blank_lines: true,
            ..StageFileFormat::default()
        };
        let file = read_delimited(&path, &format).unwrap();
        assert_eq!(
            file.rows,
            vec![
                vec![Some("x".into()), Some("y".into())],
                vec![None, None],
                vec![Some("z".into()), Some("w".into())],
            ]
        );

        // Without the option a blank line is an (empty) record.
        let path = write(dir.path(), "blank1.csv", "x\n\ny\n");
        let keep = StageFileFormat::default();
        let file = read_delimited(&path, &keep).unwrap();
        assert_eq!(
            file.rows,
            vec![vec![Some("x".into())], vec![None], vec![Some("y".into())],]
        );
    }

    #[test]
    fn supports_unicode_and_multi_character_delimiters() {
        let dir = tempfile::tempdir().unwrap();
        let path = write(dir.path(), "unicode.csv", "one\u{20ac}two\n");
        let format = StageFileFormat {
            field_delimiter: Some("\u{20ac}".to_string()),
            ..StageFileFormat::default()
        };
        let file = read_delimited(&path, &format).unwrap();
        assert_eq!(
            file.rows,
            vec![vec![Some("one".into()), Some("two".into())]]
        );

        let path = write(dir.path(), "records.csv", "a,b;;;c,d;;;");
        let format = StageFileFormat {
            record_delimiter: Some(";;;".to_string()),
            ..StageFileFormat::default()
        };
        let file = read_delimited(&path, &format).unwrap();
        assert_eq!(
            file.rows,
            vec![
                vec![Some("a".into()), Some("b".into())],
                vec![Some("c".into()), Some("d".into())],
            ]
        );
    }

    #[test]
    fn unenclosed_escapes_and_null_sequences() {
        let dir = tempfile::tempdir().unwrap();
        let path = write(dir.path(), "escaped.csv", "a\\,b,\\N,c\\\\d\n");
        let format = StageFileFormat::default();
        let file = read_delimited(&path, &format).unwrap();
        // `\,` keeps the delimiter inside the value, `\N` is the NULL sequence
        // before unescaping, and `\\` becomes a single backslash.
        assert_eq!(
            file.rows,
            vec![vec![
                Some("a,b".to_string()),
                None,
                Some("c\\d".to_string()),
            ]]
        );
    }

    #[test]
    fn rejects_column_count_mismatches_unless_told_otherwise() {
        let dir = tempfile::tempdir().unwrap();
        let path = write(dir.path(), "ragged.csv", "1,2\n3,4,5\n");
        let strict = StageFileFormat::default();
        assert!(read_delimited(&path, &strict).is_err());

        let lenient = StageFileFormat {
            error_on_column_count_mismatch: false,
            ..StageFileFormat::default()
        };
        let file = read_delimited(&path, &lenient).unwrap();
        assert_eq!(file.rows.len(), 2);
        assert_eq!(file.rows[1].len(), 2);
    }
}
