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

/// Parse a CSV/TSV file into text rows, honouring the format options.
pub(crate) fn read_delimited(
    path: &Path,
    format: &StageFileFormat,
) -> Result<StagedFile, EmulatorError> {
    let bytes = decode_file_bytes(path, format)?;
    let text = decode_text(bytes, format, path)?;
    let terminator = record_terminator(format)?;
    let mut builder = csv::ReaderBuilder::new();
    builder
        .has_headers(false)
        .flexible(true)
        .delimiter(format.delimiter() as u8)
        .quoting(format.enclosure().is_some())
        .quote(format.enclosure().unwrap_or('"') as u8)
        .escape(format.escape().map(|character| character as u8))
        .double_quote(format.escape().is_none())
        .terminator(terminator);
    let null_sequences = format.null_sequences();
    let mut reader = builder.from_reader(text.as_bytes());

    let mut records: Vec<Vec<String>> = Vec::new();
    for record in reader.records() {
        let record = record.map_err(|error| {
            EmulatorError::Sql(format!(
                "cannot parse staged file {}: {error}",
                path.display()
            ))
        })?;
        records.push(record.iter().map(str::to_string).collect());
    }

    let skip = usize::try_from(format.skip_header).unwrap_or(usize::MAX);
    let header = if skip > 0 {
        records.first().map(|record| {
            record
                .iter()
                .map(|name| name.trim().to_string())
                .collect::<Vec<_>>()
        })
    } else {
        None
    };
    let expected_width = records
        .get(skip.min(records.len()))
        .or_else(|| records.first())
        .map(Vec::len);

    let mut rows = Vec::new();
    for record in records.into_iter().skip(skip) {
        if format.skip_blank_lines && record.iter().all(|cell| cell.trim().is_empty()) {
            continue;
        }
        let mut row = record
            .into_iter()
            .map(|cell| normalize_cell(&cell, format, &null_sequences))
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

fn normalize_cell(
    cell: &str,
    format: &StageFileFormat,
    null_sequences: &[String],
) -> Option<String> {
    let trimmed = cell.trim();
    let candidate = if format.trim_space { trimmed } else { cell };
    if candidate.is_empty() && format.empty_field_as_null {
        return None;
    }
    // `NULL_IF` is compared after trimming so that `' \\N '` still matches.
    if null_sequences.iter().any(|null| null == candidate)
        || null_sequences.iter().any(|null| null == trimmed)
    {
        return None;
    }
    Some(candidate.to_string())
}

fn record_terminator(format: &StageFileFormat) -> Result<csv::Terminator, EmulatorError> {
    let delimiter = format.record_delimiter();
    match delimiter.as_str() {
        "\n" | "\r\n" | "\r" | "" => Ok(csv::Terminator::CRLF),
        other if other.chars().count() == 1 => {
            Ok(csv::Terminator::Any(other.chars().next().unwrap() as u8))
        }
        other => Err(EmulatorError::Unsupported(format!(
            "stage RECORD_DELIMITER={other:?}"
        ))),
    }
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
