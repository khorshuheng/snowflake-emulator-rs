use serde_json::{Value, json};

use crate::error::EmulatorError;
use crate::model::result::QueryResult;
use crate::model::types::ResultColumn;
use crate::service::encoding::wire_rowset;

pub fn row_type_json(columns: &[ResultColumn]) -> Vec<Value> {
    columns
        .iter()
        .map(|column| {
            json!({
                "name": column.name,
                "type": column.wire_type,
                "length": column.length,
                "precision": column.precision,
                "scale": column.scale,
                "nullable": column.nullable,
            })
        })
        .collect()
}

pub fn query_response(
    result: &QueryResult,
    database: &str,
    schema: &str,
    warehouse: &str,
    role: &str,
    describe_only: bool,
) -> Result<Value, EmulatorError> {
    let rowtype = row_type_json(&result.columns);
    let is_dml = result.kind.is_dml();
    let mut data = json!({
        "parameters": [],
        "rowtype": rowtype,
        "total": result.num_rows(),
        "returned": result.num_rows(),
        "queryId": result.handle,
        "sqlState": "00000",
        "statementTypeId": result.kind.type_id(),
        "numberOfBinds": result.number_of_binds,
        "arrayBindSupported": matches!(result.kind, crate::model::result::StatementKind::Insert),
        "finalDatabaseName": database,
        "finalSchemaName": schema,
        "finalWarehouseName": warehouse,
        "finalRoleName": role,
    });

    if describe_only {
        data["queryResultFormat"] = json!("json");
        data["rowset"] = json!([]);
        return Ok(json!({"success": true, "message": Value::Null, "data": data}));
    }

    if let Some(Value::Object(extra)) = &result.extra {
        for (key, value) in extra {
            data[key] = value.clone();
        }
    }

    // A statement with no columns (`USE`, `SET`, …) has no reader payload at all;
    // advertising an arrow format without a stream makes the driver fail with
    // "must either specify a row count or at least one column". A result that has
    // columns but no rows keeps the arrow stream, because the driver builds the
    // result schema from it.
    if result.columns.is_empty() || is_dml {
        data["queryResultFormat"] = json!("json");
        data["rowset"] = json!(wire_rowset(result)?);
    } else {
        data["queryResultFormat"] = json!("arrow");
        data["rowsetBase64"] = json!(crate::service::encoding::encode_arrow(result)?);
    }

    Ok(json!({"success": true, "message": Value::Null, "data": data}))
}

pub fn error_response(error: &EmulatorError) -> Value {
    json!({
        "success": false,
        "message": error.to_string(),
        "code": error.code(),
        "data": {
            "errorCode": error.code(),
            "sqlState": error.sql_state(),
            "queryId": uuid::Uuid::new_v4().to_string(),
        }
    })
}
