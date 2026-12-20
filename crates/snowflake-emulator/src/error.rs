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
    /// A database or schema referenced by a spelling it was not created under.
    ///
    /// The same rule as [`EmulatorError::ObjectNotFound`], reported under the kind
    /// the name was written against: live answers `002003 (02000)` with
    /// `Database 'USER$SOLEMNPRIEST' does not exist or not authorized.` where a
    /// table or view asks with the object's own label and sqlstate `42S02`.
    /// The same rule under the label the *statement* uses: a live account
    /// answers `Table 'T'` for an `INSERT`/`TRUNCATE`/`DROP TABLE`/`ALTER TABLE`
    /// target, `View 'V'` for `DROP VIEW`, and `Object` for a projection, an
    /// `UPDATE`, a `DELETE` or a `MERGE`.
    #[error("Table '{0}' does not exist or not authorized.")]
    TableNotFound(String),
    #[error("View '{0}' does not exist or not authorized.")]
    ViewNotFound(String),
    /// A procedure named by `DROP`/`DESCRIBE`/`ALTER`.
    #[error("Procedure '{0}' does not exist or not authorized.")]
    ProcedureNotFound(String),
    /// `CALL` naming a procedure that does not match any overload.
    #[error("SQL compilation error:\nUnknown function {0}.")]
    UnknownProcedure(String),
    /// `CREATE PROCEDURE` whose overloads would be ambiguous.
    #[error("SQL compilation error: Cannot overload PROCEDURE '{0}' as it would cause ambiguous PROCEDURE overloading.")]
    ProcedureOverloadAmbiguous(String),
    /// `RETURN` from a procedure whose declared shape differs.
    #[error("SQL compilation error: Declared return type '{declared}' is incompatible with actual return type '{actual}'")]
    ProcedureReturnType { declared: String, actual: String },
    /// A table-returning procedure whose returned rows do not match the declaration.
    #[error("Stored procedure execution error: data type of returned table does not match expected returned table type")]
    ProcedureTableReturnMismatch,
    /// An `OUT` procedure parameter must be passed a variable.
    #[error("Invalid usage of OUT parameter '{0}' in a function call; a variable is expected.")]
    ProcedureOutParameter(String),
    /// `INTO` is only valid inside a Snowflake Scripting block.
    #[error("SQL compilation error: INTO clause is not allowed in this context")]
    IntoNotAllowed,
    /// A sequence reference whose sequence is gone or was never there:
    /// `002003 (02000)` with the label the sequence surface uses.
    #[error("SQL compilation error: Sequence '{0}' does not exist or not authorized.")]
    SequenceNotFound(String),
    #[error("Database '{0}' does not exist or not authorized.")]
    DatabaseNotFound(String),
    #[error("Schema '{0}' does not exist or not authorized.")]
    SchemaNotFound(String),
    /// `CREATE … OR REPLACE … IF NOT EXISTS`: the two options cannot be combined.
    /// Measured: `001004 (0A000) options IF NOT EXISTS and OR REPLACE are
    /// incompatible.`, answered before the object's existence is looked at.
    #[error("options IF NOT EXISTS and OR REPLACE are incompatible.")]
    IncompatibleCreateOptions,
    /// `USE` of a name that does not resolve under the spelling it was written
    /// with. Snowflake names no object here: live answers
    /// `002043 (02000) SQL compilation error: Object does not exist, or operation
    /// cannot be performed.`
    /// for `USE DATABASE "Snowflake"` (stored spelling `SNOWFLAKE`) as well as
    /// for a database that is not there at all.
    #[error("SQL compilation error: Object does not exist, or operation cannot be performed.")]
    ObjectMissing,
    #[error("Object '{0}' already exists.")]
    ObjectExists(String),
    /// A name held by a different kind of object: `CREATE VIEW t` where `t` is a
    /// table answers `001998 (42710)` and names the kind it found, where a name
    /// of the same kind answers `002002 (42710)` (see [`EmulatorError::ObjectExists`]).
    #[error("Object '{name}' already exists as {kind}")]
    ObjectExistsAs { name: String, kind: &'static str },
    #[error("Declared return type '{declared}' is incompatible with actual return type '{actual}'")]
    FunctionReturnType { declared: String, actual: String },
    #[error("String '{value}' is too long and would be truncated")]
    TextTooLong { value: String },
    /// `100115 (22000)`: a text value that is not a legal hex-encoded binary.
    #[error("The following string is not a legal hex-encoded value: '{0}'")]
    IllegalHexValue(String),
    /// `100145 (22000)`: a BINARY value longer than the target `BINARY(n)`.
    #[error("Binary value is too long. Maximum size is {0} bytes.")]
    BinaryTooLong(u64),
    #[error("Unsupported feature: {0}")]
    Unsupported(String),
    /// `100138 (22007)`: a numeric output format model that is malformed, too
    /// long, or uses an element the fixed-position `TO_CHAR` subset does not
    /// support. Live names the model and the `FIXED` category.
    #[error("Bad output format model '{mask}' for FIXED: {reason}")]
    OutputFormatModel { mask: String, reason: String },
    #[error("NULL result in a non-nullable column")]
    NullInNonNullableColumn,
    #[error("CHECK constraint '{0}' is violated.")]
    CheckViolation(String),
    #[error("Number out of representable range: {0}")]
    NumberOutOfRange(String),
    #[error("Integer literal is out of representable range: {0}")]
    IntegerLiteralOutOfRange(String),
    #[error("Division by zero")]
    DivisionByZero,
    #[error("Numeric value {0} is out of range")]
    NumericValueOutOfRange(String),
    /// Snowflake's `100045 (22003)` for a function argument outside its domain,
    /// e.g. `FACTORIAL(34)` ("34 is too large for factorial function").
    #[error("Numeric value is out of range: {0}")]
    NumericArgumentOutOfRange(String),
    #[error("Numeric value '{0}' is not recognized")]
    InvalidNumber(String),
    /// `100050 (22023)`: `RANDOM(NULL)` — the optional seed is not a NULL
    /// value; a supplied NULL is refused rather than propagated.
    #[error("Invalid parameter value: NULL. Reason: seed must not be NULL")]
    RandomSeedNull,
    /// `100071 (22000)`: a VARIANT value the target type cannot read, which is
    /// what live answers for `v:a::NUMBER` and for the same value written to a
    /// `NUMBER` column. `target` is Snowflake's own spelling (`FIXED`, `REAL`,
    /// `BOOLEAN`, `DATE`, `TIMESTAMP_NTZ`) and `value` the document text as it
    /// was written, quotes included.
    #[error("Failed to cast variant value {value} to {target}")]
    VariantCast { value: String, target: &'static str },
    #[error("Boolean value '{0}' is not recognized")]
    InvalidBoolean(String),
    /// `100037 (22018)`: a typed bind payload whose value cannot be read as that
    /// bind type (`sql-reference/bind-variables`, SQL API: `<bind type> value
    /// '<value>' is not recognized`).
    #[error("{bind_type} value '{value}' is not recognized")]
    BindValueNotRecognized { bind_type: String, value: String },
    /// `100035`/`100040`/`100108 (22007)`: a temporal text that does not parse.
    /// Snowflake names the type it read and the text as written, which is
    /// `Time '25:00:00' is not recognized`.
    #[error("{target} '{text}' is not recognized")]
    TemporalNotRecognized { target: &'static str, text: String },
    /// A text that reaches an explicit format model and does not match it:
    /// `100097` for a date, `100136` for a time, `100096` for a timestamp.
    #[error("Can't parse '{text}' as {target} with format '{format}'")]
    TemporalFormatParse {
        target: &'static str,
        text: String,
        format: String,
    },
    #[error("SQL compilation error: Invalid argument types for function '{function}': {types}")]
    InvalidArgumentTypes { function: String, types: String },
    /// `functions/object_construct`: a key argument that is not a VARIANT.
    #[error(
        "SQL compilation error: Function {function} does not support {data_type} argument type for keys"
    )]
    InvalidKeyType { function: String, data_type: String },
    /// `functions/object_construct`: the same key twice in one call.
    #[error("SQL compilation error: Duplicate field key '{0}'")]
    DuplicateFieldKey(String),
    /// A semi-structured constructor inside `INSERT … VALUES`, which Snowflake
    /// only allows in an `INSERT … SELECT`.
    #[error("SQL compilation error: Invalid expression [{0}] in VALUES clause")]
    InvalidValueExpression(String),
    #[error("SQL compilation error: Invalid data type [{data_type}] for predicate [{expression}]")]
    InvalidPredicate {
        data_type: String,
        expression: String,
    },
    #[error(
        "SQL compilation error: Can not convert parameter '{value}' of type [{data_type}] \
         into expected type [{expected}]"
    )]
    CannotConvertParameter {
        value: String,
        data_type: String,
        expected: String,
    },
    #[error("SQL compilation error: invalid type [{expression}] for parameter '{parameter}'")]
    InvalidTypeForParameter {
        expression: String,
        parameter: String,
    },
    #[error(
        "SQL compilation error: Function TRY_CAST cannot be used with arguments of types {from} and {to}"
    )]
    UnsupportedTryCast { from: String, to: String },
    /// A statement Snowflake rejects while compiling it, under one of its own
    /// codes and SQL states: a `CREATE TABLE … AS` or `CREATE VIEW` whose select
    /// list cannot name its columns is `002022 (42601)` or `002025 (42S21)`, and
    /// the generic `Sql` code would be wrong for both.
    #[error("SQL compilation error: {message}")]
    Compile {
        code: &'static str,
        sql_state: &'static str,
        message: String,
    },
    /// `ALTER TABLE ... RENAME COLUMN` naming a column no spelling reaches; live
    /// answers `002001 (02000)` with Snowflake's object-not-found sentence.
    #[error("SQL compilation error:\nObject '{0}' does not exist or not authorized.")]
    AlterColumnObjectNotFound(String),
    /// `ALTER TABLE ... DROP COLUMN` naming a column no spelling reaches:
    /// `001431 (42601) SQL compilation error:\ncolumn 'B' does not exist`.
    #[error("SQL compilation error:\ncolumn '{0}' does not exist")]
    AlterColumnNotFound(String),
    /// `ALTER TABLE ... ADD COLUMN` of a spelling the table already holds:
    /// `001430 (42601) SQL compilation error:\ncolumn 'A' already exists`.
    #[error("SQL compilation error:\ncolumn '{0}' already exists")]
    AlterColumnExists(String),
    /// `ALTER TABLE ... RENAME COLUMN` onto a spelling already present on a
    /// different column: `002002 (42710)` naming the qualified column.
    #[error("SQL compilation error:\nObject '{0}' already exists.")]
    AlterColumnRenameExists(String),
    #[error("Invalid identifier: {0}")]
    InvalidIdentifier(String),
    /// `000008 (0A000)`: the client's `MULTI_STATEMENT_COUNT` does not match the
    /// statements the request holds.
    #[error("Actual statement count {actual} did not match the desired statement count {desired}.")]
    StatementCount { actual: usize, desired: usize },
    #[error("Cannot determine the current database or schema.")]
    NoNamespace,
    /// `000624 (57014)`: a statement issued while the transaction is aborted.
    /// A live account ignores everything — including `SELECT` and `SHOW` —
    /// until a `ROLLBACK`, or a `COMMIT` that fails with its own error.
    #[error(
        "Your transaction was aborted. All statements will be ignored until you issue a COMMIT or \
         a ROLLBACK."
    )]
    TransactionAborted,
    /// `000670 (57014)`: `COMMIT` of a transaction that was already aborted.
    #[error("COMMIT failed. Your transaction '{name}', id '{id}', was already aborted.")]
    CommitAborted { name: String, id: i64 },
    #[error("Session token is invalid or expired.")]
    SessionExpired,
    #[error("Authentication required.")]
    AuthenticationRequired,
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

/// The value in an Arrow "Cannot cast string '<value>' to value of Decimal128(…)"
/// message, whatever prefix the optimizer added.
fn unparseable_numeric(message: &str) -> Option<String> {
    // Arrow's cast failure names the target type after "to value of":
    // `Decimal128(38, 10)` for a fixed-point target and `Float64` for a float
    // one, both of which live answers with `100038 Numeric value '…' is not
    // recognized` (`'abc'::FLOAT`, `'1e'::FLOAT`). A *temporal* target fails the
    // same way in Arrow but has its own error, so only the numeric types match.
    const PREFIX: &str = "Cannot cast string '";
    const MIDDLE: &str = "' to value of ";
    let start = message.find(PREFIX)? + PREFIX.len();
    let rest = &message[start..];
    let end = rest.find(MIDDLE)?;
    let target = &rest[end + MIDDLE.len()..];
    let name = target.split(['(', ' ']).next().unwrap_or_default();
    let numeric = matches!(
        name,
        "Decimal128"
            | "Decimal256"
            | "Float16"
            | "Float32"
            | "Float64"
            | "Int8"
            | "Int16"
            | "Int32"
            | "Int64"
            | "UInt8"
            | "UInt16"
            | "UInt32"
            | "UInt64"
    );
    numeric.then(|| rest[..end].to_string())
}

/// Snowflake's message for a value that overflows its declared `VARCHAR(n)`.
pub const TOO_LONG_MESSAGE: &str = "is too long and would be truncated";

/// The `100071` message, recognised the same way: a write reports it after the
/// value has crossed the Delta writer, which keeps only the rendered text.
pub const VARIANT_CAST_MESSAGE: &str = "Failed to cast variant value";

/// Was this error produced by the length guard?
///
/// Preferred path: the guard returns `DataFusionError::External(TextTooLong)`,
/// so the typed variant is found by walking the `source()` chain.
///
/// Fallback path: `deltalake` builds `DeltaTableError::Generic(String)` when its
/// writer fails, which keeps only the rendered message, so a type cannot survive
/// `INSERT … SELECT`. Only that path uses the text comparison, and
/// `tests/connector/test_string_functions.py::test_varchar_overflow_reports_snowflake_error_code`
/// pins the resulting code — if deltalake changes how it wraps errors, that test
/// fails instead of the code silently degrading.
/// Peel Delta's wrapper off a message it flattened an error into.
///
/// The write path runs a value rule inside Delta's writer, which reports the
/// cause as `Generic DeltaTable error: External error: <cause>`. Left as it is,
/// the same rejection reads differently depending on which path reached storage
/// (an `INSERT` reports the plain message, an `INSERT OVERWRITE … DELETING WHERE`
/// reported the wrapper too), and `DataFusionError::External` adds a second
/// `External error:` in front. Keeping the cause makes the two agree.
/// The temporal twin of [`unparseable_numeric`]: Arrow's cast failure for a
/// `Time`/`Date`/`Timestamp` target, which live answers as `100108`, `100040` or
/// `100035` with `<Type> '<text>' is not recognized`.
fn unparseable_temporal(message: &str) -> Option<(&'static str, String)> {
    const PREFIX: &str = "Cannot cast string '";
    const MIDDLE: &str = "' to value of ";
    let start = message.find(PREFIX)? + PREFIX.len();
    let rest = &message[start..];
    let end = rest.find(MIDDLE)?;
    let text = rest[..end].to_string();
    let name = rest[end + MIDDLE.len()..]
        .split(['(', ' '])
        .next()
        .unwrap_or_default();
    let target = match name {
        "Time32" | "Time64" => "Time",
        "Date32" | "Date64" => "Date",
        "Timestamp" => "Timestamp",
        _ => return None,
    };
    Some((target, text))
}

/// A rule's name is DataFusion's bookkeeping, not an answer for a client:
/// `Optimizer rule 'simplify_expressions' failed`.
fn is_optimizer_wrapper(message: &str) -> bool {
    message.starts_with("Optimizer rule '") && message.ends_with("' failed")
}

fn strip_delta_wrapper(message: &str) -> Option<&str> {
    let rest = message.strip_prefix("Generic DeltaTable error: ")?;
    Some(rest.strip_prefix("External error: ").unwrap_or(rest))
}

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
    error.to_string().contains(TOO_LONG_MESSAGE)
}

/// The plan's own refusal of a correlated subquery in a position it cannot
/// decorrelate into a join.
///
/// Live answers `002031 (42601)` "Unsupported subquery type cannot be evaluated"
/// for each of these: a correlated scalar that cannot be shown to return one row,
/// and a correlated subquery (scalar or set) that carries a `LIMIT`. The clauses
/// this engine *can* decorrelate are
/// lifted before planning, and a set subquery outside a filter is rewritten into a
/// counted scalar first (`engine/correlated_rewrite`), so what reaches the planner
/// is the set live refuses too — plus the few set bodies that rewrite declines
/// (listed in the README's correlated-subquery section).
fn unsupported_subquery(error: &DataFusionError) -> Option<&'static str> {
    const MESSAGES: &[&str] = &[
        "Correlated scalar subquery must be aggregated to return at most one row",
        "Correlated scalar subquery can only be used in Projection, Filter, Aggregate plan nodes",
        "Correlated scalar subquery in the GROUP BY clause must also be in the aggregate expressions",
    ];
    const EXPRESSIONS: &[&str] = &["ScalarSubquery", "InSubquery", "Exists("];
    let message = error.to_string();
    if MESSAGES.iter().any(|known| message.contains(known)) {
        return Some("Unsupported subquery type cannot be evaluated");
    }
    if message.contains("Physical plan does not support logical expression")
        && EXPRESSIONS.iter().any(|kind| message.contains(kind))
    {
        return Some("Unsupported subquery type cannot be evaluated");
    }
    None
}

impl EmulatorError {
    /// The error to return from a UDF that found an oversized value.
    ///
    /// Wrapped in `DataFusionError::External` so the typed variant survives to
    /// [`EmulatorError::code`] instead of being flattened into a message.
    /// The error to return from a UDF whose variant argument the target type
    /// cannot read. Wrapped like [`Self::too_long_datafusion`] so the Snowflake
    /// code survives the trip through DataFusion.
    pub fn variant_cast_datafusion(value: &str, target: &'static str) -> DataFusionError {
        DataFusionError::External(Box::new(Self::VariantCast {
            value: value.to_string(),
            target,
        }))
    }

    pub fn too_long_datafusion(value: &str) -> DataFusionError {
        DataFusionError::External(Box::new(EmulatorError::TextTooLong {
            value: value.to_string(),
        }))
    }
}

impl EmulatorError {
    /// The write path runs inside Delta's writer, which flattens a typed
    /// `EmulatorError` into a message, so the constraint errors are recognised
    /// by their text as well as by their variant.
    fn is_check_violation(&self) -> bool {
        let text = self.to_string();
        text.contains("CHECK constraint") && text.contains("is violated")
    }

    fn is_null_in_non_nullable(&self) -> bool {
        self.to_string()
            .contains("NULL result in a non-nullable column")
    }

    pub fn sql_state(&self) -> &'static str {
        if self.is_check_violation() || self.is_null_in_non_nullable() {
            return "22000";
        }
        if self.to_string().contains(TOO_LONG_MESSAGE) {
            // The limit is enforced inside a UDF, so the variant is lost and
            // only the message is left; live reports `100078 (22000)`.
            return "22000";
        }
        if self.to_string().contains(VARIANT_CAST_MESSAGE) {
            // The same for a variant the target type cannot read: `100071
            // (22000)` reaches the client as `22000`.
            return "22000";
        }
        match self {
            Self::ProcedureNotFound(_) | Self::UnknownProcedure(_) => "02000",
            Self::ProcedureOverloadAmbiguous(_) => "42723",
            Self::ProcedureReturnType { .. } => "P0000",
            Self::ProcedureTableReturnMismatch => "42804",
            Self::ProcedureOutParameter(_) | Self::IntoNotAllowed => "42601",
            Self::AlterColumnObjectNotFound(_) => "02000",
            Self::AlterColumnNotFound(_) | Self::AlterColumnExists(_) => "42601",
            Self::AlterColumnRenameExists(_) => "42710",
            Self::ObjectNotFound(_) | Self::TableNotFound(_) | Self::ViewNotFound(_) => "42S02",
            Self::SequenceNotFound(_) => "02000",
            // A namespace Snowflake cannot find reports `02000`, not the
            // `42S02` of an object.
            Self::DatabaseNotFound(_) | Self::SchemaNotFound(_) | Self::ObjectMissing => "02000",
            Self::IncompatibleCreateOptions => "0A000",
            // Every duplicate object Snowflake reports — table, view, stage,
            // sequence, function — is `42710`, not the `42S01` of a duplicate
            // base table.
            Self::ObjectExists(_) | Self::ObjectExistsAs { .. } => "42710",
            Self::FunctionReturnType { .. } => "42601",
            // Live Snowflake reports the length error as `100078 (22000)`.
            Self::TextTooLong { .. } => "22000",
            Self::IllegalHexValue(_) | Self::BinaryTooLong(_) => "22000",
            Self::DataFusion(error) if is_too_long(error) => "22000",
            Self::Unsupported(_) | Self::StatementCount { .. } => "0A000",
            Self::NumberOutOfRange(_) => "22003",
            Self::IntegerLiteralOutOfRange(_) => "42601",
            Self::NullInNonNullableColumn | Self::CheckViolation(_) => "22000",
            Self::DivisionByZero => "22012",
            Self::NumericValueOutOfRange(_) | Self::NumericArgumentOutOfRange(_) => "22003",
            Self::InvalidNumber(_)
            | Self::InvalidBoolean(_)
            | Self::BindValueNotRecognized { .. } => "22018",
            Self::TemporalNotRecognized { .. }
            | Self::TemporalFormatParse { .. }
            | Self::OutputFormatModel { .. } => "22007",
            Self::VariantCast { .. } => "22000",
            Self::InvalidArgumentTypes { .. } => "42P13",
            Self::InvalidKeyType { .. }
            | Self::DuplicateFieldKey(_)
            | Self::InvalidValueExpression(_) => "22000",
            Self::InvalidPredicate { .. } => "22000",
            Self::CannotConvertParameter { .. }
            | Self::InvalidTypeForParameter { .. }
            | Self::UnsupportedTryCast { .. }
            | Self::RandomSeedNull => "22023",
            Self::Compile { sql_state, .. } => sql_state,
            Self::InvalidIdentifier(_) => "42000",
            Self::TransactionAborted | Self::CommitAborted { .. } => "57014",
            Self::Parser(_) | Self::Sql(_) => "42000",
            Self::NoNamespace => "42000",
            Self::SessionExpired => "08001",
            Self::AuthenticationRequired => "28000",
            _ => "42000",
        }
    }

    pub fn code(&self) -> &'static str {
        if self.is_check_violation() {
            return "100069";
        }
        if self.is_null_in_non_nullable() {
            return "100072";
        }
        // The length limit is enforced inside a UDF or Delta's writer, so the
        // error can arrive as a message rather than as `TextTooLong`.
        if self.to_string().contains(TOO_LONG_MESSAGE) {
            return "100078";
        }
        if self.to_string().contains(VARIANT_CAST_MESSAGE) {
            return "100071";
        }
        match self {
            Self::AlterColumnObjectNotFound(_) => "002001",
            Self::AlterColumnNotFound(_) => "001431",
            Self::AlterColumnExists(_) => "001430",
            Self::AlterColumnRenameExists(_) => "002002",
            Self::ObjectNotFound(_) | Self::TableNotFound(_) | Self::ViewNotFound(_) => "002003",
            Self::ProcedureNotFound(_) => "002003",
            Self::UnknownProcedure(_) => "002139",
            Self::ProcedureOverloadAmbiguous(_) => "000949",
            Self::ProcedureReturnType { .. } => "092225",
            Self::ProcedureTableReturnMismatch => "092230",
            Self::ProcedureOutParameter(_) => "090229",
            Self::IntoNotAllowed => "001138",
            Self::SequenceNotFound(_) => "002003",
            Self::DatabaseNotFound(_) | Self::SchemaNotFound(_) => "002003",
            Self::ObjectMissing => "002043",
            Self::IncompatibleCreateOptions => "001004",
            Self::ObjectExists(_) => "002002",
            Self::FunctionReturnType { .. } => "090207",
            // Snowflake's "String is too long and would be truncated" code.
            Self::TextTooLong { .. } => "100078",
            // Snowflake's illegal-hex and overlong-BINARY codes.
            Self::IllegalHexValue(_) => "100115",
            Self::BinaryTooLong(_) => "100145",
            // The limit is enforced inside a UDF, so the error arrives wrapped in
            // a DataFusion/Delta error; recognise it rather than losing the code.
            Self::DataFusion(error) if is_too_long(error) => "100078",
            Self::ObjectExistsAs { .. } => "001998",
            Self::Unsupported(_) => "001001",
            Self::OutputFormatModel { .. } => "100138",
            Self::StatementCount { .. } => "000008",
            Self::NumberOutOfRange(_) => "100046",
            Self::IntegerLiteralOutOfRange(_) => "001067",
            // Snowflake's "NULL result in a non-nullable column" and
            // "CHECK constraint is violated" codes.
            Self::NullInNonNullableColumn => "100072",
            Self::CheckViolation(_) => "100069",
            Self::DivisionByZero => "100051",
            Self::NumericValueOutOfRange(_) => "100039",
            Self::NumericArgumentOutOfRange(_) => "100045",
            Self::InvalidNumber(_) => "100038",
            Self::RandomSeedNull => "100050",
            Self::VariantCast { .. } => "100071",
            // Snowflake's "Boolean value … is not recognized", and the SQL API's
            // typed bind-value error.
            Self::InvalidBoolean(_) | Self::BindValueNotRecognized { .. } => "100037",
            // "Time/Date/Timestamp '…' is not recognized", one code per type.
            Self::TemporalNotRecognized { target, .. } => match *target {
                "Time" => "100108",
                "Date" => "100040",
                _ => "100035",
            },
            // "Can't parse '…' as date/time/timestamp with format '…'".
            Self::TemporalFormatParse { target, .. } => match *target {
                "time" => "100136",
                "timestamp" => "100096",
                _ => "100097",
            },
            // Snowflake's "Invalid argument types for function …".
            Self::InvalidArgumentTypes { .. } => "001044",
            // Snowflake's "Invalid data type … for predicate …".
            Self::InvalidPredicate { .. } => "002034",
            // Snowflake's semi-structured constructor errors.
            Self::InvalidKeyType { .. } => "002270",
            Self::DuplicateFieldKey(_) => "100103",
            Self::InvalidValueExpression(_) => "002014",
            // Snowflake's "Can not convert parameter … into expected type …".
            Self::CannotConvertParameter { .. } => "001038",
            // Snowflake's "invalid type … for parameter …".
            Self::InvalidTypeForParameter { .. } => "001007",
            // Snowflake's "Function TRY_CAST cannot be used with arguments …".
            Self::UnsupportedTryCast { .. } => "001065",
            Self::Compile { code, .. } => code,
            Self::InvalidIdentifier(_) => "001003",
            Self::TransactionAborted => "000624",
            Self::CommitAborted { .. } => "000670",
            Self::Parser(_) | Self::Sql(_) => "001003",
            Self::SessionExpired => "390112",
            Self::AuthenticationRequired => "390100",
            _ => "100132",
        }
    }
}

/// DataFusion's `ORDER BY` planning errors that live reports as Snowflake's
/// `002024 (42601)` `[…] is not a valid order by expression`: a `DISTINCT` sort
/// key missing from the select list, and an ungrouped sort key in an aggregating
/// query. The expression is folded the way live echoes the resolved name.
fn datafusion_order_by_error(error: &DataFusionError) -> Option<EmulatorError> {
    let text = error.to_string();
    let invalid = |expression: &str| EmulatorError::Compile {
        code: "002024",
        sql_state: "42601",
        message: format!(
            "[{}] is not a valid order by expression",
            expression.to_uppercase()
        ),
    };
    let distinct = "For SELECT DISTINCT, ORDER BY expressions ";
    if let Some(start) = text.find(distinct) {
        let rest = &text[start + distinct.len()..];
        if let Some(end) = rest.find(" must appear in select list") {
            let expression = rest[..end].trim();
            if !expression.is_empty() {
                return Some(invalid(expression));
            }
        }
    }
    let grouped = "Column in ORDER BY must be in GROUP BY or an aggregate function";
    if let Some(start) = text.find(grouped) {
        let rest = &text[start + grouped.len()..];
        if let Some(open) = rest.find("column \"") {
            let after = &rest[open + "column \"".len()..];
            if let Some(end) = after.find('"') {
                let expression = after[..end].trim();
                if !expression.is_empty() {
                    return Some(invalid(expression));
                }
            }
        }
    }
    None
}

impl From<DataFusionError> for EmulatorError {
    /// Keep emulator errors raised inside a UDF (`DataFusionError::External`
    /// carries them out of the execution engine), and keep the *cause* behind a
    /// wrapper such as "Optimizer rule 'simplify_expressions' failed" — the
    /// wrapper alone tells a user nothing about, say, an unparseable cast.
    fn from(error: DataFusionError) -> Self {
        // A string that is not a number is `100038 (22018) Numeric value '…' is
        // not recognized`, however deep the cast failure was wrapped (a
        // `simplify_expressions` fold reports Arrow's "Cannot cast string … to
        // value of Decimal128(…)"). Live answers that for `'abc'::NUMBER(10,2)`
        // and for an out-of-range exponent such as `'1e40'::NUMBER(38,0)`.
        if let Some(text) = unparseable_numeric(&error.to_string()) {
            return Self::InvalidNumber(text);
        }
        // The temporal twin of the same Arrow cast failure: live names the type
        // and the text as written.
        if let Some((target, text)) = unparseable_temporal(&error.to_string()) {
            return Self::TemporalNotRecognized { target, text };
        }
        if let Some(message) = unsupported_subquery(&error) {
            return Self::Compile {
                code: "002031",
                sql_state: "42601",
                message: message.to_string(),
            };
        }
        if let Some(error) = datafusion_order_by_error(&error) {
            return error;
        }
        match error {
            DataFusionError::External(inner) => match inner.downcast::<EmulatorError>() {
                Ok(inner) => *inner,
                Err(other) => {
                    let message = other.to_string();
                    match strip_delta_wrapper(&message) {
                        // Keep the variant (so `code`/`sql_state` still recognise
                        // the value rule) but drop the wrapper from the message.
                        Some(cause) => Self::Sql(cause.to_string()),
                        None => Self::DataFusion(DataFusionError::External(other)),
                    }
                }
            },
            DataFusionError::Context(message, inner) => {
                // A rule's name says nothing about the value, so a cause that
                // fails during optimization (`simplify_expressions` folding a
                // cast) is answered without it.
                if is_optimizer_wrapper(&message) {
                    return Self::from(*inner);
                }
                let inner = Self::from(*inner);
                match inner {
                    // An emulator error keeps its Snowflake code and message.
                    Self::NumberOutOfRange(_)
                    | Self::DivisionByZero
                    | Self::NumericValueOutOfRange(_)
                    | Self::NumericArgumentOutOfRange(_)
                    | Self::InvalidNumber(_)
                    | Self::RandomSeedNull
                    | Self::InvalidBoolean(_)
                    | Self::TemporalNotRecognized { .. }
                    | Self::TemporalFormatParse { .. }
                    | Self::InvalidArgumentTypes { .. }
                    | Self::InvalidKeyType { .. }
                    | Self::DuplicateFieldKey(_)
                    | Self::InvalidValueExpression(_)
                    | Self::InvalidPredicate { .. }
                    | Self::CannotConvertParameter { .. }
                    | Self::InvalidTypeForParameter { .. }
                    | Self::UnsupportedTryCast { .. }
                    | Self::VariantCast { .. }
                    | Self::SequenceNotFound(_)
                    | Self::TextTooLong { .. }
                    | Self::IllegalHexValue(_)
                    | Self::BinaryTooLong(_)
                    | Self::NullInNonNullableColumn
                    | Self::CheckViolation(_)
                    | Self::OutputFormatModel { .. }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constraint_errors_keep_their_snowflake_codes_through_delta() {
        let wrapped = EmulatorError::Sql(format!(
            "Generic DeltaTable error: External error: {}",
            EmulatorError::CheckViolation("CK".to_string())
        ));
        assert_eq!(wrapped.code(), "100069");
        assert_eq!(wrapped.sql_state(), "22000");

        let wrapped = EmulatorError::Sql(format!(
            "Generic DeltaTable error: {}",
            EmulatorError::NullInNonNullableColumn
        ));
        assert_eq!(wrapped.code(), "100072");
        assert_eq!(wrapped.sql_state(), "22000");
    }

    /// The same rejection has to read the same whichever path reached storage.
    #[test]
    fn a_delta_wrapped_value_rule_keeps_the_cause_and_the_code() {
        let too_long = EmulatorError::TextTooLong {
            value: "new1".to_string(),
        };
        // What Delta's writer reports: its own prefix around the cause.
        let wrapped = DataFusionError::External(Box::new(OpaqueDelta(format!(
            "Generic DeltaTable error: External error: {too_long}"
        ))));
        let error = EmulatorError::from(wrapped);
        assert_eq!(
            error.to_string(),
            "String 'new1' is too long and would be truncated"
        );
        assert_eq!(error.code(), "100078");
        // Live reports the length error as `100078 (22000)`.
        assert_eq!(error.sql_state(), "22000");
    }

    /// A Delta error that is not one of ours keeps its message unchanged.
    #[test]
    fn a_plain_delta_error_is_not_rewritten() {
        let wrapped = DataFusionError::External(Box::new(OpaqueDelta(
            "Generic DeltaTable error: Object Store error: disk full".to_string(),
        )));
        let error = EmulatorError::from(wrapped);
        assert_eq!(error.to_string(), "Object Store error: disk full");
    }

    /// The typed path must work with a message that does *not* contain
    /// Snowflake's phrase, otherwise it would be indistinguishable from the
    /// text fallback and would prove nothing.
    /// A message Delta flattened an error into, as the writer reports it.
    #[derive(Debug)]
    struct OpaqueDelta(String);
    impl std::fmt::Display for OpaqueDelta {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "{}", self.0)
        }
    }
    impl std::error::Error for OpaqueDelta {}

    #[test]
    fn the_length_error_is_recognised_by_type() {
        #[derive(Debug)]
        struct Opaque;
        impl std::fmt::Display for Opaque {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("value rejected")
            }
        }
        impl std::error::Error for Opaque {}

        let error = EmulatorError::from(DataFusionError::External(Box::new(Opaque)));
        assert_eq!(
            error.code(),
            "100132",
            "an unrelated error keeps the default"
        );
        assert!(!TOO_LONG_MESSAGE.to_string().contains("value rejected"));

        let typed = EmulatorError::from(EmulatorError::too_long_datafusion("abcd"));
        assert_eq!(typed.code(), "100078");
        assert_eq!(typed.sql_state(), "22000");
        assert!(typed.to_string().contains(TOO_LONG_MESSAGE));
    }

    #[test]
    fn a_third_party_wrapper_that_keeps_the_source_is_walked() {
        let inner = EmulatorError::too_long_datafusion("abcd");
        let wrapped = DataFusionError::Context("during write".to_string(), Box::new(inner));
        let error = EmulatorError::from(wrapped);
        assert_eq!(error.code(), "100078", "{error}");
    }

    /// The fallback exists only for wrappers that flatten the error to a string
    /// (deltalake does this on the `INSERT … SELECT` write path).
    #[test]
    fn a_stringified_error_still_reports_the_snowflake_code() {
        let flattened = format!(
            "Generic DeltaTable error: {}",
            EmulatorError::TextTooLong {
                value: "abcd".to_string()
            }
        );
        let error = EmulatorError::from(DataFusionError::Execution(flattened));
        assert_eq!(error.code(), "100078");
        // Live reports the length error as `100078 (22000)`.
        assert_eq!(error.sql_state(), "22000");
    }

    /// A string that is not a number is `100038 (22018)`, whatever wrapper the
    /// constant-folding optimizer put around Arrow's cast failure.
    #[test]
    fn an_unparseable_numeric_cast_reports_the_conversion_code() {
        let error = EmulatorError::from(DataFusionError::Context(
            "Execution error: Optimizer rule 'simplify_expressions' failed".to_string(),
            Box::new(DataFusionError::ArrowError(
                Box::new(ArrowError::CastError(
                    "Cannot cast string '1e40' to value of Decimal128(38, 10) type".to_string(),
                )),
                None,
            )),
        ));
        assert_eq!(error.code(), "100038", "{error}");
        assert_eq!(error.sql_state(), "22018");
        assert_eq!(error.to_string(), "Numeric value '1e40' is not recognized");
        // A value that merely *looks* like the pattern is untouched.
        assert_eq!(
            EmulatorError::from(DataFusionError::Execution(
                "Cannot cast column to value of Decimal128(38, 10) type".to_string()
            ))
            .code(),
            "100132"
        );
    }
}
