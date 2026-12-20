use std::collections::HashMap;

use datafusion::arrow::array::{ArrayRef, RecordBatch, StringArray, UInt64Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::sql::sqlparser::ast::Statement;

use crate::model::types::ResultColumn;

pub const TYPE_UNKNOWN: i64 = 0x0000;
pub const TYPE_SELECT: i64 = 0x1000;
pub const TYPE_DML: i64 = 0x3000;
pub const TYPE_INSERT: i64 = 0x3100;
pub const TYPE_UPDATE: i64 = 0x3200;
pub const TYPE_DELETE: i64 = 0x3300;
pub const TYPE_MERGE: i64 = 0x3400;
pub const TYPE_USE: i64 = 0x4300;
pub const TYPE_SHOW: i64 = 0x4400;
pub const TYPE_DESCRIBE: i64 = 0x4500;
pub const TYPE_TCL: i64 = 0x5000;
pub const TYPE_DDL: i64 = 0x6000;
pub const TYPE_COPY: i64 = 0x7100;

pub const DML_TYPE_IDS: [i64; 5] = [TYPE_DML, TYPE_INSERT, TYPE_UPDATE, TYPE_DELETE, TYPE_MERGE];

pub const INSERT_COLUMN: &str = "number of rows inserted";
pub const UPDATE_COLUMN: &str = "number of rows updated";
pub const MULTI_JOINED_COLUMN: &str = "number of multi-joined rows updated";
pub const DELETE_COLUMN: &str = "number of rows deleted";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatementKind {
    Select,
    Insert,
    Update,
    Delete,
    Merge,
    CreateTable,
    CreateTableAs,
    CreateDatabase,
    CreateSchema,
    CreateStage,
    CreateFileFormat,
    DropFileFormat,
    CreateSequence,
    DropSequence,
    CreateView,
    DropView,
    CreateFunction,
    DropFunction,
    ShowFunctions,
    DescribeFunction,
    AlterFunction,
    CreateProcedure,
    DropProcedure,
    ShowProcedures,
    DescribeProcedure,
    AlterProcedure,
    Call,
    DropDatabase,
    DropSchema,
    DropStage,
    DropTable,
    ListStage,
    RemoveStage,
    PutStage,
    GetStage,
    CopyInto,
    AlterTable,
    AlterStage,
    Truncate,
    Use,
    Show,
    Describe,
    Tcl,
    Unknown,
}

impl StatementKind {
    pub fn from_statement(statement: &Statement) -> Self {
        match statement {
            Statement::Query(_) => Self::Select,
            Statement::Insert(_) => Self::Insert,
            Statement::Update { .. } => Self::Update,
            Statement::Delete(_) => Self::Delete,
            Statement::Merge { .. } => Self::Merge,
            Statement::CreateTable(create) => {
                if create.query.is_some() {
                    Self::CreateTableAs
                } else {
                    Self::CreateTable
                }
            }
            Statement::CreateDatabase { .. } => Self::CreateDatabase,
            Statement::CreateSchema { .. } => Self::CreateSchema,
            Statement::CreateStage { .. } => Self::CreateStage,
            Statement::CreateView(_) => Self::CreateView,
            // The function statements are scanned from the text, so they never
            // reach this matcher; `execute_function_command` names their kind.
            Statement::Call(_) => Self::Call,
            Statement::List(_) => Self::ListStage,
            Statement::Remove(_) => Self::RemoveStage,
            Statement::CopyIntoSnowflake { .. } => Self::CopyInto,
            Statement::Drop { object_type, .. } => match object_type {
                datafusion::sql::sqlparser::ast::ObjectType::Database => Self::DropDatabase,
                datafusion::sql::sqlparser::ast::ObjectType::Schema => Self::DropSchema,
                datafusion::sql::sqlparser::ast::ObjectType::Stage => Self::DropStage,
                datafusion::sql::sqlparser::ast::ObjectType::View => Self::DropView,
                _ => Self::DropTable,
            },
            Statement::AlterTable { .. } => Self::AlterTable,
            Statement::Truncate(_) => Self::Truncate,
            Statement::Use(_) => Self::Use,
            Statement::ShowTables { .. }
            | Statement::ShowDatabases { .. }
            | Statement::ShowSchemas { .. }
            | Statement::ShowColumns { .. } => Self::Show,
            Statement::ExplainTable { .. } => Self::Describe,
            Statement::StartTransaction { .. }
            | Statement::Commit { .. }
            | Statement::Rollback { .. } => Self::Tcl,
            _ => Self::Unknown,
        }
    }

    pub fn type_id(self) -> i64 {
        match self {
            Self::Select | Self::Call => TYPE_SELECT,
            Self::Insert => TYPE_INSERT,
            Self::Update => TYPE_UPDATE,
            Self::Delete => TYPE_DELETE,
            Self::Merge => TYPE_MERGE,
            Self::Use => TYPE_USE,
            Self::Show => TYPE_SHOW,
            Self::ShowFunctions => TYPE_SHOW,
            Self::ShowProcedures => TYPE_SHOW,
            Self::Describe => TYPE_DESCRIBE,
            Self::DescribeFunction | Self::DescribeProcedure => TYPE_DESCRIBE,
            Self::Tcl => TYPE_TCL,
            Self::CreateTable
            | Self::CreateTableAs
            | Self::CreateDatabase
            | Self::CreateSchema
            | Self::CreateStage
            | Self::CreateFileFormat
            | Self::DropFileFormat
            | Self::CreateSequence
            | Self::DropSequence
            | Self::CreateView
            | Self::DropView
            | Self::CreateFunction
            | Self::DropFunction
            | Self::AlterFunction
            | Self::CreateProcedure
            | Self::DropProcedure
            | Self::AlterProcedure
            | Self::DropDatabase
            | Self::DropSchema
            | Self::DropStage
            | Self::DropTable
            | Self::AlterTable
            | Self::AlterStage
            | Self::Truncate => TYPE_DDL,
            Self::ListStage | Self::RemoveStage => TYPE_SHOW,
            Self::CopyInto => TYPE_COPY,
            Self::PutStage | Self::GetStage => TYPE_UNKNOWN,
            Self::Unknown => TYPE_UNKNOWN,
        }
    }

    pub fn dml_columns(self) -> Option<Vec<&'static str>> {
        match self {
            Self::Insert => Some(vec![INSERT_COLUMN]),
            Self::Update => Some(vec![UPDATE_COLUMN, MULTI_JOINED_COLUMN]),
            Self::Delete => Some(vec![DELETE_COLUMN]),
            Self::Merge => Some(vec![INSERT_COLUMN, UPDATE_COLUMN, DELETE_COLUMN]),
            _ => None,
        }
    }

    pub fn is_dml(self) -> bool {
        self.dml_columns().is_some()
    }
}

#[derive(Debug, Clone)]
pub struct QueryResult {
    pub handle: String,
    pub created_on: i64,
    pub kind: StatementKind,
    pub columns: Vec<ResultColumn>,
    pub batches: Vec<RecordBatch>,
    pub message: String,
    pub number_of_binds: usize,
    /// Whether the statement supports array (`executemany`) bindings.
    pub array_bind_supported: bool,
    pub tz_offsets: HashMap<usize, ArrayRef>,
    pub timezone: Option<String>,
    /// The session's date/time format parameters, applied when formatting.
    pub date_time: Option<crate::engine::dt_format::DateTimeSettings>,
    /// Extra `data` fields merged into the wire response (file transfer
    /// metadata for `PUT`/`GET`, for example).
    pub extra: Option<serde_json::Value>,
}

impl QueryResult {
    pub fn new(
        handle: String,
        kind: StatementKind,
        columns: Vec<ResultColumn>,
        batches: Vec<RecordBatch>,
    ) -> Self {
        Self {
            handle,
            created_on: chrono::Utc::now().timestamp_millis(),
            kind,
            columns,
            batches,
            message: "Statement executed successfully.".to_string(),
            number_of_binds: 0,
            array_bind_supported: false,
            tz_offsets: HashMap::new(),
            timezone: None,
            date_time: None,
            extra: None,
        }
    }

    /// Attach extra wire fields merged into the response `data` object.
    pub fn with_extra(mut self, extra: serde_json::Value) -> Self {
        self.extra = Some(extra);
        self
    }

    pub fn empty(handle: String, kind: StatementKind) -> Self {
        Self::new(handle, kind, Vec::new(), Vec::new())
    }

    pub fn status(handle: String, kind: StatementKind, message: &str) -> Self {
        // Snowflake's own status column is lower-case and nullable; `status` is
        // the name a client sees, not an unquoted identifier to normalise.
        let schema = Schema::new(vec![Field::new("status", DataType::Utf8, true)]);
        let array: ArrayRef = std::sync::Arc::new(StringArray::from(vec![message.to_string()]));
        let batch = RecordBatch::try_new(std::sync::Arc::new(schema), vec![array])
            .expect("status batch is valid");
        // `status` is Snowflake's own label, lower-case (`sql-reference/sql/set`
        // and every other statement-status example prints `| status |`).
        let column = ResultColumn::from_arrow_verbatim("status", &DataType::Utf8, false);
        Self::new(handle, kind, vec![column], vec![batch])
    }

    pub fn dml(handle: String, kind: StatementKind, counts: Vec<u64>) -> Self {
        let names = kind.dml_columns().unwrap_or_default();
        let mut fields = Vec::with_capacity(names.len());
        let mut arrays = Vec::with_capacity(names.len());
        let mut columns = Vec::with_capacity(names.len());
        for (name, count) in names.iter().zip(counts) {
            fields.push(Field::new(*name, DataType::UInt64, false));
            arrays.push(std::sync::Arc::new(UInt64Array::from(vec![count])) as ArrayRef);
            columns.push(ResultColumn::dml_column(name));
        }
        let batches = if fields.is_empty() {
            Vec::new()
        } else {
            let schema = std::sync::Arc::new(Schema::new(fields));
            vec![RecordBatch::try_new(schema, arrays).expect("dml batch is valid")]
        };
        Self::new(handle, kind, columns, batches)
    }

    pub fn num_rows(&self) -> usize {
        self.batches.iter().map(RecordBatch::num_rows).sum()
    }

    pub fn schema(&self) -> SchemaRef {
        std::sync::Arc::new(Schema::new(
            self.columns
                .iter()
                .map(|column| Field::new(&column.name, column.arrow_type.clone(), column.nullable))
                .collect::<Vec<_>>(),
        ))
    }

    /// The first number of a DML result, i.e. `number of rows inserted`.
    ///
    /// [`Self::count_value`] reads the internal `count` column a planned write
    /// produces; a result built by [`Self::dml`] carries a Snowflake-named
    /// column instead.
    pub fn dml_first_count(&self) -> u64 {
        self.batches
            .first()
            .and_then(|batch| batch.column(0).as_any().downcast_ref::<UInt64Array>())
            .and_then(|values| values.iter().flatten().next())
            .unwrap_or(0)
    }

    pub fn count_value(&self) -> u64 {
        let Some(batch) = self.batches.first() else {
            return 0;
        };
        let Some(column) = batch.column_by_name("count") else {
            return batch.num_rows() as u64;
        };
        let Some(values) = column.as_any().downcast_ref::<UInt64Array>() else {
            return batch.num_rows() as u64;
        };
        values.iter().flatten().next().unwrap_or(0)
    }
}
