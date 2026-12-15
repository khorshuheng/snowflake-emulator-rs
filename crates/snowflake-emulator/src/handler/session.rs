use axum::Json;
use axum::extract::{Query, State};
use axum::http::HeaderMap;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::catalog::validate_path_identifier;
use crate::dto::session::{login_response, token_response};
use crate::engine::session::Session;
use crate::handler::extract_token;
use crate::service::session::SessionLease;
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

#[derive(Debug, Deserialize, Default)]
#[serde(default)]
pub struct TokenRequestBody {
    #[serde(rename = "oldSessionToken")]
    pub old_session_token: Option<String>,
    #[serde(rename = "requestType")]
    pub request_type: Option<String>,
}

fn validity(config: &crate::config::SessionsConfig) -> (u64, u64) {
    // A zero timeout disables expiry; report a conservative one-year validity
    // rather than advertising an already-expired token.
    const DISABLED_VALIDITY: u64 = 365 * 24 * 3600;
    let session = if config.idle_timeout_secs == 0 {
        DISABLED_VALIDITY
    } else {
        config.idle_timeout_secs
    };
    let master = if config.max_lifetime_secs == 0 {
        DISABLED_VALIDITY
    } else {
        config.max_lifetime_secs
    };
    (session, master)
}

fn login_failure() -> Json<Value> {
    Json(json!({
        "success": false,
        "message": "Incorrect username or password was specified.",
        "code": "390100",
        "data": {
            "errorCode": "390100",
            "sqlState": "28000"
        }
    }))
}

/// Apply the session parameters a client sends in the login body.
///
/// The connector sends the parameters it was configured with as
/// `data.SESSION_PARAMETERS` rather than as `ALTER SESSION` afterwards, so the
/// value has to be applied before the login response reports it: otherwise a
/// client that asked for `AUTOCOMMIT = FALSE` is told autocommit is on.
///
/// Parameters the engine does not model are ignored, the way an unknown
/// `ALTER SESSION` parameter is, and an unparsable value leaves the default in
/// place rather than failing a login over a parameter that is only recorded.
fn apply_login_session_parameters(session: &mut Session, login_data: Option<&Value>) {
    let Some(parameters) = login_data
        .and_then(|data| {
            data.get("SESSION_PARAMETERS")
                .or_else(|| data.get("sessionParameters"))
        })
        .and_then(Value::as_object)
    else {
        return;
    };
    for (name, value) in parameters {
        if !name.eq_ignore_ascii_case("AUTOCOMMIT") {
            continue;
        }
        let Some(value) = (match value {
            Value::Bool(flag) => Some(flag.to_string()),
            Value::String(text) => Some(text.clone()),
            _ => None,
        }) else {
            continue;
        };
        let _ = session.set_autocommit(&value);
    }
}

pub async fn login(
    State(state): State<AppState>,
    Query(query): Query<LoginQuery>,
    Json(body): Json<Value>,
) -> Json<Value> {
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
        })
        .unwrap_or_else(|| "EMULATOR_USER".to_string());
    // The login name becomes the `@~` user-stage directory, so it must be a
    // safe path component.
    if validate_path_identifier("user", &login_name).is_err() {
        return login_failure();
    }
    let password = login_data.and_then(|data| {
        data.get("PASSWORD")
            .or_else(|| data.get("password"))
            .and_then(Value::as_str)
    });
    if !state.config.auth.accepts(&login_name, password) {
        return login_failure();
    }

    let mut session = match state.sessions.create().await {
        Ok(session) => session,
        Err(error) => {
            return Json(json!({"success": false, "message": error.to_string()}));
        }
    };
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
    if let Some(role) = query
        .role_name
        .as_deref()
        .filter(|value| !value.trim().is_empty())
    {
        session.role = role.to_string();
    }
    // The connector sends the parameters it was configured with in the login
    // body (`data.SESSION_PARAMETERS`), not as `ALTER SESSION` afterwards. The
    // value has to be applied before the login response reports it, or a client
    // that asked for `AUTOCOMMIT = FALSE` is told autocommit is on.
    apply_login_session_parameters(&mut session, login_data);
    session.user = login_name;
    // A client's session parameters arrive in the login body, not as
    // `ALTER SESSION` statements: the Python connector sends its
    // `session_parameters={…}` argument as `data.SESSION_PARAMETERS`.
    //
    // A name this emulator does not implement is ignored — clients send plenty we
    // have no use for (`CLIENT_COMPILER`, `QUERY_TAG`, …) — but an invalid value
    // for a parameter we do implement fails the login, as it does in Snowflake.
    let parameters = login_data.and_then(|data| {
        data.get("SESSION_PARAMETERS")
            .or_else(|| data.get("sessionParameters"))
    });
    if let Some(Value::Object(parameters)) = parameters {
        for (name, value) in parameters {
            let value = match value {
                Value::String(text) => text.clone(),
                Value::Bool(flag) => flag.to_string(),
                Value::Number(number) => number.to_string(),
                _ => continue,
            };
            if let Err(error) = session.apply_parameter(name, &value) {
                return failed_login(&state, session, &error.to_string()).await;
            }
        }
    }
    if let Err(error) = session.rebuild_context() {
        return failed_login(&state, session, &error.to_string()).await;
    }
    Json(login_response(&session))
}

/// Answer a login that failed after its session was created.
///
/// `Sessions::create` registers the session before returning it, and a lease has
/// no `Drop` that unregisters, so returning without closing would leave a session
/// nobody can reach holding a slot until the idle reaper takes it (4 hours at the
/// default). A client retrying a bad `session_parameters` value must not be able
/// to fill the store that way.
async fn failed_login(state: &AppState, session: SessionLease, message: &str) -> Json<Value> {
    let token = session.token.clone();
    drop(session);
    state.sessions.close(&token).await;
    Json(json!({"success": false, "message": message}))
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

/// `POST /session/token` — issue a new session without a request body.
pub async fn issue_token(State(state): State<AppState>) -> Json<Value> {
    if state.config.auth.requires_credentials() {
        return login_failure();
    }
    match state.sessions.create().await {
        Ok(session) => {
            let (session_validity, master_validity) = validity(&state.config.sessions);
            Json(token_response(&session, session_validity, master_validity))
        }
        Err(error) => Json(json!({"success": false, "message": error.to_string()})),
    }
}

/// `POST /session/token-request` — ISSUE (new session) or RENEW (rotate the
/// session token while keeping the session and its temporary tables).
pub async fn token_request(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<TokenRequestBody>,
) -> Json<Value> {
    let request_type = body
        .request_type
        .as_deref()
        .unwrap_or("ISSUE")
        .to_uppercase();
    if request_type == "RENEW" {
        let presented = extract_token(&headers)
            .or_else(|| body.old_session_token.clone())
            .unwrap_or_default();
        match state
            .sessions
            .renew(&presented, body.old_session_token.as_deref())
            .await
        {
            Ok((_, session)) => {
                let (session_validity, master_validity) = validity(&state.config.sessions);
                Json(token_response(&session, session_validity, master_validity))
            }
            Err(_) => Json(json!({
                "success": false,
                "message": "Session token is invalid or expired.",
                "code": "390114",
                "data": {
                    "errorCode": "390114",
                    "sqlState": "08001"
                }
            })),
        }
    } else {
        // When credentials are configured, a session may only be minted by
        // `login-request`; ISSUE must not become an authentication bypass.
        if state.config.auth.requires_credentials() {
            return login_failure();
        }
        match state.sessions.create().await {
            Ok(session) => {
                let (session_validity, master_validity) = validity(&state.config.sessions);
                Json(token_response(&session, session_validity, master_validity))
            }
            Err(error) => Json(json!({"success": false, "message": error.to_string()})),
        }
    }
}
