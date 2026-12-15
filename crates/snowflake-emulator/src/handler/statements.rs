use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::dto::statements::{ErrorResponse, StatementRequest, StatementResponse};
use crate::engine::ExecuteRequest;
use crate::engine::dt_format::BinaryOutput;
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
    if let Some(role) = body
        .role
        .as_deref()
        .filter(|value| !value.trim().is_empty())
    {
        session.role = role.to_string();
    }
    if let Err(error) = session.rebuild_context() {
        return error_status(error.to_string(), error.sql_state(), error.code());
    }

    let parameters = match request_parameters(body.parameters.as_ref()) {
        Ok(parameters) => parameters,
        Err(message) => return parameter_error(message),
    };
    // The request formats are applied to this request's session, which is
    // discarded when the request finishes: the next request without them renders
    // the documented defaults again. The picture itself is validated by the same
    // engine `ALTER SESSION SET` uses.
    for (name, value) in &parameters.date_time {
        if let Err(error) = session.set_date_time_format(name, value, false) {
            return parameter_error(error.to_string());
        }
    }
    if let Some(binary_output) = parameters.binary_output {
        session.date_time.binary_output = binary_output;
    }
    let request = ExecuteRequest {
        sql: &body.statement,
        bindings: body.bindings.as_ref(),
        describe_only: false,
        multi_statement_count: parameters.multi_statement_count,
        timezone: parameters.timezone.clone(),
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

/// A `parameters` entry the emulator cannot honour.
///
/// Snowflake answers an invalid parameter with SQL state `22023`; the message
/// names the parameter, so a client never has to guess which one it got wrong.
fn parameter_error(message: String) -> Response {
    error_status(message, "22023", "100177")
}

fn request_parameters(parameters: Option<&Value>) -> Result<RequestParameters, String> {
    let Some(Value::Object(parameters)) = parameters else {
        return Ok(RequestParameters::default());
    };
    let mut decoded = RequestParameters::default();
    for (key, value) in parameters {
        let name = key.to_uppercase();
        match name.as_str() {
            "MULTI_STATEMENT_COUNT" => {
                decoded.multi_statement_count = Some(multi_statement_count(value)?);
            }
            "TIMEZONE" => {
                let timezone = value.as_str().ok_or_else(|| {
                    format!("TIMEZONE must be a string, got {}", type_name(value))
                })?;
                // A zone the emulator cannot resolve would fall back to UTC and
                // render a different wallclock than the caller asked for, so it
                // is refused by name instead.
                timezone.parse::<chrono_tz::Tz>().map_err(|_| {
                    format!("Invalid TIMEZONE '{timezone}'. The value must be a time zone name such as America/Los_Angeles.")
                })?;
                decoded.timezone = Some(timezone.to_string());
            }
            "BINARY_OUTPUT_FORMAT" => {
                let setting = value.as_str().ok_or_else(|| {
                    format!(
                        "BINARY_OUTPUT_FORMAT must be a string, got {}",
                        type_name(value)
                    )
                })?;
                decoded.binary_output = Some(BinaryOutput::parse(setting).ok_or_else(|| {
                    format!(
                        "Invalid BINARY_OUTPUT_FORMAT '{setting}'. The value must be HEX or BASE64."
                    )
                })?);
            }
            // Every other date/time format parameter is a picture, validated by
            // the same engine `ALTER SESSION SET` drives - a request and a
            // session must not render one value two ways.
            name if crate::engine::date_time_format_parameter(name).is_some() => {
                let setting = value
                    .as_str()
                    .ok_or_else(|| format!("{name} must be a string, got {}", type_name(value)))?;
                decoded
                    .date_time
                    .push((name.to_string(), setting.to_string()));
            }
            // A parameter this emulator does not implement is ignored, the way
            // an unimplemented client parameter is ignored at login: clients
            // send many that only concern the client.
            _ => {}
        }
    }
    Ok(decoded)
}

/// The parameters a SQL API request may carry, decoded and validated.
#[derive(Debug, Default)]
struct RequestParameters {
    multi_statement_count: Option<usize>,
    timezone: Option<String>,
    date_time: Vec<(String, String)>,
    binary_output: Option<BinaryOutput>,
}

/// `MULTI_STATEMENT_COUNT` must be a non-negative integer, as a JSON number or
/// a numeric string.
fn multi_statement_count(value: &Value) -> Result<usize, String> {
    match value {
        Value::Number(number) => number.as_u64().map(|count| count as usize).ok_or_else(|| {
            format!("MULTI_STATEMENT_COUNT must be a non-negative integer, got {number}")
        }),
        Value::String(text) => text.trim().parse::<usize>().map_err(|_| {
            format!(
                "Invalid MULTI_STATEMENT_COUNT '{text}'. The value must be a non-negative integer."
            )
        }),
        other => Err(format!(
            "MULTI_STATEMENT_COUNT must be a non-negative integer, got {}",
            type_name(other)
        )),
    }
}

/// The JSON type of a parameter value, for an error that names what arrived.
fn type_name(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "a boolean",
        Value::Number(_) => "a number",
        Value::String(_) => "a string",
        Value::Array(_) => "an array",
        Value::Object(_) => "an object",
    }
}
