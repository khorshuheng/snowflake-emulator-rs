use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::HeaderMap;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::dto::query::{error_response, query_response};
use crate::engine::ExecuteRequest;
use crate::handler::extract_token;
use crate::service::encoding::wire_rowset;
use crate::state::AppState;

#[derive(Debug, Deserialize, Default)]
pub struct RequestIdQuery {
    #[serde(rename = "requestId", default)]
    pub request_id: Option<String>,
}

pub async fn query_request(
    State(state): State<AppState>,
    _query: Query<RequestIdQuery>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Json<Value> {
    let token = extract_token(&headers);
    let ephemeral = token.is_none();
    let session = match token {
        Some(token) => state.sessions.acquire(&token).await,
        None => state.sessions.ephemeral().await,
    };
    let mut session = match session {
        Ok(session) => session,
        Err(error) => return Json(error_response(&error)),
    };
    let sql = body.get("sqlText").and_then(Value::as_str).unwrap_or("");
    let describe_only = body
        .get("describeOnly")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let bindings = body.get("bindings");
    let request = ExecuteRequest {
        sql,
        bindings,
        describe_only,
        multi_statement_count: None,
        timezone: None,
    };
    let outcome = state.engine.execute(&mut session, request).await;
    session.touch();
    if ephemeral {
        // An unauthenticated request gets a throwaway session: nothing it
        // creates (including temporary tables) survives this call.
        session.drop_temp_tables();
    }
    match outcome {
        Ok(result) => {
            session.last_query_id = Some(result.handle.clone());
            state.statements.put(result.clone());
            Json(
                query_response(
                    &result,
                    &session.database,
                    &session.schema,
                    &session.warehouse,
                    &session.role,
                    describe_only,
                )
                .unwrap_or_else(|error| error_response(&error)),
            )
        }
        Err(error) => Json(error_response(&error)),
    }
}

pub async fn abort_request(Json(_body): Json<Value>) -> Json<Value> {
    Json(json!({"success": true, "data": {}}))
}

pub async fn monitoring_query(
    State(state): State<AppState>,
    Path(query_id): Path<String>,
) -> Json<Value> {
    let known = state.statements.get(&query_id).is_some();
    Json(json!({
        "data": {
            "queries": if known { vec![json!({"status": "SUCCESS"})] } else { Vec::<Value>::new() }
        },
        "success": true
    }))
}

pub async fn get_query_result(
    State(state): State<AppState>,
    Path(query_id): Path<String>,
) -> Json<Value> {
    let Some(result) = state.statements.get(&query_id) else {
        return Json(
            json!({"success": false, "message": format!("Query not found: {query_id}"), "data": {}}),
        );
    };
    let rowset = wire_rowset(&result).unwrap_or_default();
    Json(json!({
        "success": true,
        "message": Value::Null,
        "data": {
            "rowtype": crate::dto::query::row_type_json(&result.columns),
            "rowset": rowset,
            "total": rowset.len(),
            "returned": rowset.len(),
            "queryId": result.handle,
            "sqlState": "00000",
            "queryResultFormat": "json",
        }
    }))
}
