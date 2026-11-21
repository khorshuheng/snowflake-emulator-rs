use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::EmulatorError;
use crate::model::result::QueryResult;
use crate::service::encoding::sql_api_data;

#[derive(Debug, Deserialize)]
pub struct StatementRequest {
    pub statement: String,
    #[serde(default)]
    pub database: Option<String>,
    #[serde(default, rename = "schema")]
    pub schema: Option<String>,
    #[serde(default)]
    pub warehouse: Option<String>,
    #[serde(default)]
    pub role: Option<String>,
    #[serde(default)]
    pub timeout: Option<i64>,
    #[serde(default)]
    pub bindings: Option<Value>,
    #[serde(default)]
    pub parameters: Option<Value>,
}

#[derive(Debug, Serialize)]
pub struct RowType {
    pub name: String,
    #[serde(rename = "type")]
    pub type_name: String,
    pub nullable: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub length: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub precision: Option<u8>,
    pub scale: u8,
}

#[derive(Debug, Serialize)]
pub struct PartitionInfo {
    #[serde(rename = "rowCount")]
    pub row_count: usize,
    #[serde(rename = "uncompressedSize")]
    pub uncompressed_size: usize,
}

#[derive(Debug, Serialize)]
pub struct ResultSetMetaData {
    #[serde(rename = "numRows")]
    pub num_rows: usize,
    pub format: String,
    #[serde(rename = "rowType")]
    pub row_type: Vec<RowType>,
    #[serde(rename = "partitionInfo")]
    pub partition_info: Vec<PartitionInfo>,
}

#[derive(Debug, Serialize)]
pub struct StatementResponse {
    #[serde(rename = "statementHandle")]
    pub statement_handle: String,
    #[serde(rename = "statementStatusUrl")]
    pub statement_status_url: String,
    pub message: String,
    #[serde(rename = "sqlState")]
    pub sql_state: String,
    pub code: String,
    #[serde(rename = "createdOn")]
    pub created_on: i64,
    #[serde(rename = "resultSetMetaData")]
    pub result_set_meta_data: ResultSetMetaData,
    pub data: Vec<Vec<Value>>,
}

impl StatementResponse {
    pub fn from_result(result: &QueryResult) -> Result<Self, EmulatorError> {
        if let Some(data) = &result.extra
            && data.get("command").is_some()
        {
            return Err(EmulatorError::Unsupported(format!(
                "{} is not supported by the SQL API; use a Snowflake driver or the SnowSQL CLI",
                if data.get("command").and_then(Value::as_str) == Some("DOWNLOAD") {
                    "GET"
                } else {
                    "PUT"
                }
            )));
        }
        let rows = sql_api_data(result)?;
        Ok(Self {
            statement_handle: result.handle.clone(),
            statement_status_url: format!("/api/v2/statements/{}", result.handle),
            message: result.message.clone(),
            sql_state: "00000".to_string(),
            code: "090001".to_string(),
            created_on: result.created_on,
            result_set_meta_data: ResultSetMetaData {
                num_rows: rows.len(),
                format: "jsonv2".to_string(),
                row_type: result
                    .columns
                    .iter()
                    .map(|column| RowType {
                        name: column.name.clone(),
                        type_name: column.wire_type.clone(),
                        nullable: column.nullable,
                        length: column.length,
                        precision: column.precision,
                        scale: column.scale,
                    })
                    .collect(),
                partition_info: vec![PartitionInfo {
                    row_count: rows.len(),
                    uncompressed_size: 0,
                }],
            },
            data: rows,
        })
    }
}

#[derive(Debug, Serialize)]
pub struct ErrorResponse {
    pub message: String,
    #[serde(rename = "sqlState")]
    pub sql_state: String,
    pub code: String,
    #[serde(rename = "statementHandle", skip_serializing_if = "Option::is_none")]
    pub statement_handle: Option<String>,
}
