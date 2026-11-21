use datafusion::arrow::error::ArrowError;
use datafusion::error::DataFusionError;
use datafusion::sql::sqlparser::parser::ParserError;
use serde_json::Error as JsonError;

#[derive(Debug, thiserror::Error)]
pub enum EmulatorError {
    #[error("{0}")]
    Sql(String),
    #[error("Object '{0}' does not exist or not authorized.")]
    ObjectNotFound(String),
    #[error("Table '{0}' already exists.")]
    TableExists(String),
    #[error("String '{value}' is too long and would be truncated")]
    TextTooLong { value: String },
    #[error("Unsupported feature: {0}")]
    Unsupported(String),
    #[error("Invalid identifier: {0}")]
    InvalidIdentifier(String),
    #[error("Cannot determine the current database or schema.")]
    NoNamespace,
    #[error(transparent)]
    DataFusion(DataFusionError),
    #[error(transparent)]
    Arrow(#[from] ArrowError),
    #[error(transparent)]
    Parser(#[from] ParserError),
    #[error(transparent)]
    Json(#[from] JsonError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Config(#[from] config::ConfigError),
    #[error(transparent)]
    Delta(deltalake::DeltaTableError),
}

/// Snowflake's message for a value that overflows its declared `VARCHAR(n)`.
const TOO_LONG: &str = "is too long and would be truncated";

/// Was this error produced by the length guard?
///
/// The guard is a UDF, so its error arrives as a `DataFusionError::External`
/// holding [`EmulatorError::TextTooLong`]; walking the `source()` chain recovers
/// the typed variant. `deltalake` stringifies some errors on the write path, and
/// only that case falls back to matching Snowflake's own message.
fn is_too_long(error: &DataFusionError) -> bool {
    let mut source: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(current) = source {
        if current
            .downcast_ref::<EmulatorError>()
            .is_some_and(|error| matches!(error, EmulatorError::TextTooLong { .. }))
        {
            return true;
        }
        source = current.source();
    }
    error.to_string().contains(TOO_LONG)
}

impl From<DataFusionError> for EmulatorError {
    fn from(error: DataFusionError) -> Self {
        Self::DataFusion(error)
    }
}

impl EmulatorError {
    /// The error to return from a UDF that found an oversized value.
    ///
    /// Wrapped in `DataFusionError::External` so the typed variant survives to
    /// [`EmulatorError::code`] instead of being flattened into a message.
    pub fn too_long_datafusion(value: &str) -> DataFusionError {
        DataFusionError::External(Box::new(EmulatorError::TextTooLong {
            value: value.to_string(),
        }))
    }
}

impl EmulatorError {
    pub fn sql_state(&self) -> &'static str {
        match self {
            Self::ObjectNotFound(_) => "42S02",
            Self::TextTooLong { .. } => "22001",
            Self::DataFusion(error) if is_too_long(error) => "22001",
            Self::TableExists(_) => "42S01",
            Self::Unsupported(_) => "0A000",
            Self::InvalidIdentifier(_) => "42000",
            Self::Parser(_) | Self::Sql(_) => "42000",
            Self::NoNamespace => "42000",
            _ => "42000",
        }
    }

    pub fn code(&self) -> &'static str {
        match self {
            Self::ObjectNotFound(_) => "002003",
            // Snowflake's "String is too long and would be truncated" code.
            Self::TextTooLong { .. } => "100078",
            // The limit is enforced inside a UDF, so the error arrives wrapped in
            // a DataFusion/Delta error; recognise it rather than losing the code.
            Self::DataFusion(error) if is_too_long(error) => "100078",
            Self::TableExists(_) => "002002",
            Self::Unsupported(_) => "001001",
            Self::InvalidIdentifier(_) => "001003",
            Self::Parser(_) | Self::Sql(_) => "001003",
            _ => "100132",
        }
    }
}

impl From<deltalake::DeltaTableError> for EmulatorError {
    fn from(error: deltalake::DeltaTableError) -> Self {
        Self::Sql(error.to_string())
    }
}
