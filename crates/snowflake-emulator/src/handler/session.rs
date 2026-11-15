use axum::Json;
use axum::extract::{Query, State};
use axum::http::HeaderMap;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::dto::session::login_response;
use crate::handler::extract_token;
use crate::state::AppState;

#[derive(Debug, Deserialize, Default)]
pub struct LoginQuery {
    #[serde(rename = "databaseName")]
    pub database_name: Option<String>,
    #[serde(rename = "schemaName")]
    pub schema_name: Option<String>,
    #[serde(default)]
    pub warehouse: Option<String>,
    #[serde(rename = "roleName")]
    pub role_name: Option<String>,
    #[serde(default)]
    pub user: Option<String>,
}

#[derive(Debug, Deserialize, Default)]
pub struct CloseQuery {
    #[serde(default)]
    pub delete: bool,
}

#[derive(Debug, Deserialize, Default)]
pub struct LogoutQuery {
    #[serde(default)]
    pub token: Option<String>,
}

pub async fn login(
    State(state): State<AppState>,
    Query(query): Query<LoginQuery>,
    Json(body): Json<Value>,
) -> Json<Value> {
    let session = match state.sessions.create().await {
        Ok(session) => session,
        Err(error) => {
            return Json(json!({"success": false, "message": error.to_string()}));
        }
    };
    let token = session.lock().await.token.clone();
    {
        let mut session = session.lock().await;
        // Clients send empty `databaseName`/`schemaName` when they do not pin a
        // namespace; an empty value must not wipe the configured default.
        if let Some(database) = query
            .database_name
            .as_deref()
            .filter(|value| !value.trim().is_empty())
        {
            session.database = database.to_uppercase();
        }
        if let Some(schema) = query
            .schema_name
            .as_deref()
            .filter(|value| !value.trim().is_empty())
        {
            session.schema = schema.to_uppercase();
        }
        if let Some(warehouse) = &query.warehouse {
            session.warehouse = warehouse.clone();
        }
        if let Some(role) = &query.role_name {
            session.role = role.clone();
        }
        let login_data = body.get("data");
        let login_name = query
            .user
            .clone()
            .or_else(|| {
                login_data
                    .and_then(|data| data.get("LOGIN_NAME"))
                    .and_then(Value::as_str)
                    .map(str::to_string)
            })
            .or_else(|| {
                login_data
                    .and_then(|data| data.get("loginName"))
                    .and_then(Value::as_str)
                    .map(str::to_string)
            });
        if let Some(login_name) = login_name {
            session.user = login_name;
        }
        let _ = session.rebuild_context();
        Json(login_response(&token, &session))
    }
}

pub async fn close_session(
    State(state): State<AppState>,
    Query(query): Query<CloseQuery>,
    headers: HeaderMap,
) -> Json<Value> {
    let closed = if query.delete {
        match extract_token(&headers) {
            Some(token) => state.sessions.close(&token).await,
            None => false,
        }
    } else {
        false
    };
    Json(json!({"success": true, "data": {"closed": closed}}))
}

pub async fn logout(
    State(state): State<AppState>,
    Query(query): Query<LogoutQuery>,
    headers: HeaderMap,
) -> Json<Value> {
    let token = query.token.or_else(|| extract_token(&headers));
    let closed = match token {
        Some(token) => state.sessions.close(&token).await,
        None => false,
    };
    Json(json!({"success": closed}))
}

pub async fn issue_token(State(state): State<AppState>) -> Json<Value> {
    match state.sessions.create().await {
        Ok(session) => {
            let token = session.lock().await.token.clone();
            Json(json!({
                "token": token,
                "createdOn": chrono::Utc::now().timestamp_millis(),
            }))
        }
        Err(error) => Json(json!({"success": false, "message": error.to_string()})),
    }
}
