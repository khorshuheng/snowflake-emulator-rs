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
    #[error("Unsupported feature: {0}")]
    Unsupported(String),
    #[error("Number out of representable range: {0}")]
    NumberOutOfRange(String),
    #[error("Division by zero")]
    DivisionByZero,
    #[error("Numeric value {0} is out of range")]
    NumericValueOutOfRange(String),
    #[error("Numeric value '{0}' is not recognized")]
    InvalidNumber(String),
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

impl EmulatorError {
    pub fn sql_state(&self) -> &'static str {
        match self {
            Self::ObjectNotFound(_) => "42S02",
            Self::TableExists(_) => "42S01",
            Self::Unsupported(_) => "0A000",
            Self::NumberOutOfRange(_) => "22003",
            Self::DivisionByZero => "22012",
            Self::NumericValueOutOfRange(_) => "22003",
            Self::InvalidNumber(_) => "22018",
            Self::InvalidIdentifier(_) => "42000",
            Self::Parser(_) | Self::Sql(_) => "42000",
            Self::NoNamespace => "42000",
            _ => "42000",
        }
    }

    pub fn code(&self) -> &'static str {
        match self {
            Self::ObjectNotFound(_) => "002003",
            Self::TableExists(_) => "002002",
            Self::Unsupported(_) => "001001",
            Self::NumberOutOfRange(_) => "100046",
            Self::DivisionByZero => "100051",
            Self::NumericValueOutOfRange(_) => "100039",
            Self::InvalidNumber(_) => "100038",
            Self::InvalidIdentifier(_) => "001003",
            Self::Parser(_) | Self::Sql(_) => "001003",
            _ => "100132",
        }
    }
}

impl From<DataFusionError> for EmulatorError {
    /// Keep emulator errors raised inside a UDF (`DataFusionError::External`
    /// carries them out of the execution engine), and keep the *cause* behind a
    /// wrapper such as "Optimizer rule 'simplify_expressions' failed" — the
    /// wrapper alone tells a user nothing about, say, an unparseable cast.
    fn from(error: DataFusionError) -> Self {
        match error {
            DataFusionError::External(inner) => match inner.downcast::<EmulatorError>() {
                Ok(inner) => *inner,
                Err(other) => Self::DataFusion(DataFusionError::External(other)),
            },
            DataFusionError::Context(message, inner) => {
                let inner = Self::from(*inner);
                match inner {
                    // An emulator error keeps its Snowflake code and message.
                    Self::NumberOutOfRange(_)
                    | Self::DivisionByZero
                    | Self::NumericValueOutOfRange(_)
                    | Self::InvalidNumber(_)
                    | Self::Unsupported(_) => inner,
                    // Otherwise keep the data-error code but show the cause.
                    other => {
                        Self::DataFusion(DataFusionError::Execution(format!("{message}: {other}")))
                    }
                }
            }
            other => Self::DataFusion(other),
        }
    }
}

impl From<EmulatorError> for DataFusionError {
    /// Carry an emulator error out of a UDF; `From<DataFusionError>` unwraps it
    /// again so the wire keeps Snowflake's error code.
    fn from(error: EmulatorError) -> Self {
        DataFusionError::External(Box::new(error))
    }
}

impl From<deltalake::DeltaTableError> for EmulatorError {
    fn from(error: deltalake::DeltaTableError) -> Self {
        Self::Sql(error.to_string())
    }
}
