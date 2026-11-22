use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::dto::statements::{ErrorResponse, StatementRequest, StatementResponse};
use crate::engine::ExecuteRequest;
use crate::handler::sql_api_authorized;
use crate::state::AppState;

#[derive(Debug, Deserialize, Default)]
pub struct SubmitQuery {
    #[serde(rename = "async", default)]
    pub async_: Option<bool>,
}

#[derive(Debug, Deserialize, Default)]
pub struct PartitionQuery {
    #[serde(default)]
    pub partition: Option<usize>,
}

pub async fn submit_statement(
    State(state): State<AppState>,
    Query(query): Query<SubmitQuery>,
    headers: HeaderMap,
    Json(body): Json<StatementRequest>,
) -> Response {
    if !sql_api_authorized(&state, &headers).await {
        return unauthorized();
    }
    if let Ok(Some(name)) = crate::engine::file_transfer_statement(&body.statement) {
        return error_status(
            format!(
                "{name} is not supported by the SQL API; use a Snowflake driver or the SnowSQL CLI"
            ),
            "0A000",
            "001001",
        );
    }
    // The SQL API has no session continuation in Snowflake: each request runs
    // in its own session. Temporary tables and SET state therefore die with the
    // request instead of leaking through the Authorization value.
    let mut session = match state.sessions.ephemeral().await {
        Ok(session) => session,
        Err(error) => {
            return error_status(error.to_string(), error.sql_state(), error.code());
        }
    };
    if let Some(database) = &body.database {
        session.database = database.to_uppercase();
    }
    if let Some(schema) = &body.schema {
        session.schema = schema.to_uppercase();
    }
    if let Some(warehouse) = &body.warehouse {
        session.warehouse = warehouse.clone();
    }
    if let Some(role) = &body.role {
        session.role = role.clone();
    }
    if let Err(error) = session.rebuild_context() {
        return error_status(error.to_string(), error.sql_state(), error.code());
    }

    let (multi_statement_count, timezone) = request_parameters(body.parameters.as_ref());
    let request = ExecuteRequest {
        sql: &body.statement,
        bindings: body.bindings.as_ref(),
        describe_only: false,
        multi_statement_count,
        timezone,
    };
    let outcome = state.engine.execute(&mut session, request).await;
    session.touch();
    session.drop_temp_objects();
    match outcome {
        Ok(result) => {
            session.last_query_id = Some(result.handle.clone());
            state.statements.put(result.clone(), None);
            if query.async_.unwrap_or(false) {
                let value = json!({
                    "statementHandle": result.handle,
                    "statementStatusUrl": format!("/api/v2/statements/{}", result.handle),
                    "message": result.message,
                    "sqlState": "00000",
                    "code": "090001",
                    "createdOn": result.created_on,
                });
                return (StatusCode::ACCEPTED, Json(value)).into_response();
            }
            match StatementResponse::from_result(&result) {
                Ok(response) => Json(response).into_response(),
                Err(error) => error_status(error.to_string(), error.sql_state(), error.code()),
            }
        }
        Err(error) => error_status(error.to_string(), error.sql_state(), error.code()),
    }
}

pub async fn get_statement(
    State(state): State<AppState>,
    Path(handle): Path<String>,
    Query(query): Query<PartitionQuery>,
    headers: HeaderMap,
) -> Response {
    if !sql_api_authorized(&state, &headers).await {
        return unauthorized();
    }
    let Some(result) = state.statements.get(&handle) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({
                "message": format!("Statement handle not found: {handle}"),
                "sqlState": "02000",
            })),
        )
            .into_response();
    };
    if query.partition.unwrap_or(0) > 0 {
        let mut result = result;
        let original_rows = result.num_rows();
        result.batches.clear();
        match StatementResponse::from_result(&result) {
            Ok(mut response) => {
                if let Some(partition) = response.result_set_meta_data.partition_info.first_mut() {
                    partition.row_count = original_rows;
                }
                Json(response).into_response()
            }
            Err(error) => error_status(error.to_string(), error.sql_state(), error.code()),
        }
    } else {
        match StatementResponse::from_result(&result) {
            Ok(response) => Json(response).into_response(),
            Err(error) => error_status(error.to_string(), error.sql_state(), error.code()),
        }
    }
}

pub async fn cancel_statement(
    State(state): State<AppState>,
    Path(handle): Path<String>,
    headers: HeaderMap,
) -> Response {
    if !sql_api_authorized(&state, &headers).await {
        return unauthorized();
    }
    Json(json!({"success": true, "message": format!("Statement {handle} is already complete.")}))
        .into_response()
}

fn unauthorized() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        Json(json!({
            "success": false,
            "message": "Authentication failed.",
            "code": "390100",
            "sqlState": "28000",
            "data": {
                "errorCode": "390100",
                "sqlState": "28000"
            }
        })),
    )
        .into_response()
}

fn error_status(message: String, sql_state: &str, code: &str) -> Response {
    (
        StatusCode::UNPROCESSABLE_ENTITY,
        Json(ErrorResponse {
            message,
            sql_state: sql_state.to_string(),
            code: code.to_string(),
            statement_handle: None,
        }),
    )
        .into_response()
}

fn request_parameters(parameters: Option<&Value>) -> (Option<usize>, Option<String>) {
    let Some(Value::Object(parameters)) = parameters else {
        return (None, None);
    };
    let mut count = None;
    let mut timezone = None;
    for (key, value) in parameters {
        match key.to_uppercase().as_str() {
            "MULTI_STATEMENT_COUNT" => {
                count = value
                    .as_u64()
                    .map(|value| value as usize)
                    .or_else(|| value.as_str().and_then(|value| value.parse().ok()));
            }
            "TIMEZONE" => {
                timezone = value.as_str().map(str::to_string);
            }
            _ => {}
        }
    }
    (count, timezone)
}
