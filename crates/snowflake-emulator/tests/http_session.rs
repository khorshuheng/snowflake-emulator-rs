//! HTTP-level checks for the optional basic authentication and for the
//! per-request semantics of the SQL API.

use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use serde_json::{Value, json};
use snowflake_emulator::config::{AppConfig, AuthConfig};
use snowflake_emulator::routes;
use snowflake_emulator::state::AppState;
use tempfile::TempDir;
use tower::ServiceExt;

struct Server {
    _dir: TempDir,
    app: Router,
    state: AppState,
}

async fn server(auth: AuthConfig) -> Server {
    let dir = tempfile::tempdir().unwrap();
    let mut config = AppConfig::default();
    config.storage.path = dir.path().to_string_lossy().into_owned();
    config.auth = auth;
    config.sessions.idle_timeout_secs = 0;
    let state = AppState::new(config).await.unwrap();
    Server {
        _dir: dir,
        app: routes::router(state.clone()),
        state,
    }
}

async fn call(
    app: &Router,
    method: Method,
    uri: &str,
    authorization: Option<String>,
    body: Value,
) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json");
    if let Some(authorization) = authorization {
        builder = builder.header("authorization", authorization);
    }
    let response = app
        .clone()
        .oneshot(builder.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 8 * 1024 * 1024)
        .await
        .unwrap();
    let value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or(Value::Null)
    };
    (status, value)
}

fn snowflake_token(token: &str) -> String {
    format!("Snowflake Token=\"{token}\"")
}

async fn login(app: &Router, user: &str, password: &str) -> Value {
    let (status, value) = call(
        app,
        Method::POST,
        "/session/v1/login-request",
        None,
        json!({"data": {"LOGIN_NAME": user, "PASSWORD": password}}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    value
}

#[tokio::test]
async fn login_checks_configured_credentials() {
    let server = server(AuthConfig {
        username: Some("alice".to_string()),
        password: Some("s3cret".to_string()),
        api_token: None,
    })
    .await;

    let value = login(&server.app, "alice", "wrong").await;
    assert_eq!(value["success"], false);
    assert_eq!(value["code"], "390100");
    assert_eq!(value["data"]["sqlState"], "28000");

    let value = login(&server.app, "alice", "s3cret").await;
    assert_eq!(value["success"], true);
    let token = value["data"]["token"].as_str().unwrap();
    let master = value["data"]["masterToken"].as_str().unwrap();
    assert!(!token.is_empty());
    assert_ne!(token, master);

    // A configured credential check cannot be bypassed by omitting the token.
    let (status, value) = call(
        &server.app,
        Method::POST,
        "/queries/v1/query-request",
        None,
        json!({"sqlText": "SELECT 1"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["success"], false);
    assert_eq!(value["code"], "390100");

    // The SQL API is also closed when credentials are configured, even without
    // a separate api_token.
    let (status, _) = call(
        &server.app,
        Method::POST,
        "/api/v2/statements",
        None,
        json!({"statement": "SELECT 1"}),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // A login-issued session token is accepted as SQL API authentication.
    let (status, value) = call(
        &server.app,
        Method::POST,
        "/api/v2/statements",
        Some(snowflake_token(token)),
        json!({"statement": "SELECT 1"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let handle = value["statementHandle"].as_str().unwrap();

    let (status, _) = call(
        &server.app,
        Method::GET,
        &format!("/api/v2/statements/{handle}"),
        None,
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, _) = call(
        &server.app,
        Method::GET,
        &format!("/api/v2/statements/{handle}"),
        Some(snowflake_token(token)),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // ISSUE cannot mint a session without the login credentials.
    let (status, value) = call(
        &server.app,
        Method::POST,
        "/session/token",
        None,
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["success"], false);
    assert_eq!(value["code"], "390100");
}

#[tokio::test]
async fn session_tokens_gate_queries_and_renewal() {
    let server = server(AuthConfig {
        username: Some("alice".to_string()),
        password: Some("s3cret".to_string()),
        api_token: None,
    })
    .await;
    let value = login(&server.app, "alice", "s3cret").await;
    let token = value["data"]["token"].as_str().unwrap().to_string();
    let master = value["data"]["masterToken"].as_str().unwrap().to_string();

    let (status, value) = call(
        &server.app,
        Method::POST,
        "/queries/v1/query-request",
        Some(snowflake_token(&token)),
        json!({"sqlText": "CREATE TEMPORARY TABLE kept (a INT)"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["success"], true, "{value}");

    // Results are bound to the creating session.
    let (_, value) = call(
        &server.app,
        Method::POST,
        "/queries/v1/query-request",
        Some(snowflake_token(&token)),
        json!({"sqlText": "SELECT * FROM kept"}),
    )
    .await;
    let handle = value["data"]["queryId"].as_str().unwrap().to_string();
    let (_, value) = call(
        &server.app,
        Method::GET,
        &format!("/queries/{handle}/result"),
        None,
        Value::Null,
    )
    .await;
    assert_eq!(value["success"], false);
    assert_eq!(value["code"], "390100");
    let (_, value) = call(
        &server.app,
        Method::GET,
        &format!("/queries/{handle}/result"),
        Some(snowflake_token(&token)),
        Value::Null,
    )
    .await;
    assert_eq!(value["success"], true, "{value}");

    let (_, value) = call(
        &server.app,
        Method::POST,
        "/queries/v1/query-request",
        Some(snowflake_token("bogus")),
        json!({"sqlText": "SELECT 1"}),
    )
    .await;
    assert_eq!(value["success"], false);
    assert_eq!(value["code"], "390112");

    let (status, value) = call(
        &server.app,
        Method::POST,
        "/session/token-request",
        Some(snowflake_token(&master)),
        json!({"oldSessionToken": token, "requestType": "RENEW"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["success"], true, "{value}");
    let renewed = value["data"]["sessionToken"].as_str().unwrap().to_string();
    assert_ne!(renewed, token);
    assert_eq!(value["data"]["masterToken"], master);

    // The old session token is dead; the renewed one still sees the temp table.
    let (_, value) = call(
        &server.app,
        Method::POST,
        "/queries/v1/query-request",
        Some(snowflake_token(&token)),
        json!({"sqlText": "SELECT * FROM kept"}),
    )
    .await;
    assert_eq!(value["code"], "390112");

    let (_, value) = call(
        &server.app,
        Method::POST,
        "/queries/v1/query-request",
        Some(snowflake_token(&renewed)),
        json!({"sqlText": "SELECT * FROM kept"}),
    )
    .await;
    assert_eq!(value["success"], true, "{value}");

    let (_, value) = call(
        &server.app,
        Method::GET,
        &format!("/queries/{handle}/result"),
        Some(snowflake_token(&renewed)),
        Value::Null,
    )
    .await;
    assert_eq!(value["success"], true, "{value}");
}

#[tokio::test]
async fn sql_api_requires_its_token_and_runs_each_request_in_a_new_session() {
    let server = server(AuthConfig {
        username: None,
        password: None,
        api_token: Some("api-secret".to_string()),
    })
    .await;

    let (status, _) = call(
        &server.app,
        Method::POST,
        "/api/v2/statements",
        None,
        json!({"statement": "SELECT 1"}),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let bearer = Some("Bearer api-secret".to_string());
    let (status, value) = call(
        &server.app,
        Method::POST,
        "/api/v2/statements",
        bearer.clone(),
        json!({"statement": "CREATE TEMPORARY TABLE request_only (a INT)"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["code"], "090001", "{value}");

    // Temporary tables do not survive the request.
    let (status, _) = call(
        &server.app,
        Method::POST,
        "/api/v2/statements",
        bearer.clone(),
        json!({"statement": "SELECT * FROM request_only"}),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);

    // The body database/schema/role are per-request, not sticky.
    let (_, value) = call(
        &server.app,
        Method::POST,
        "/api/v2/statements",
        bearer.clone(),
        json!({
            "statement": "SELECT CURRENT_DATABASE()",
            "database": "override_db",
            "schema": "override_schema"
        }),
    )
    .await;
    assert_eq!(value["data"][0][0], "OVERRIDE_DB", "{value}");

    let (_, value) = call(
        &server.app,
        Method::POST,
        "/api/v2/statements",
        bearer,
        json!({"statement": "SELECT CURRENT_DATABASE()"}),
    )
    .await;
    assert_eq!(value["data"][0][0], "EMULATOR_DB", "{value}");
}

#[tokio::test]
async fn unauthenticated_queries_are_isolated_per_request() {
    let server = server(AuthConfig::default()).await;

    let (start, value) = call(
        &server.app,
        Method::POST,
        "/queries/v1/query-request",
        None,
        json!({"sqlText": "CREATE TEMPORARY TABLE anon (a INT)"}),
    )
    .await;
    assert!(start.is_success());
    assert_eq!(value["success"], true, "{value}");

    let (_, value) = call(
        &server.app,
        Method::POST,
        "/queries/v1/query-request",
        None,
        json!({"sqlText": "SELECT * FROM anon"}),
    )
    .await;
    assert_eq!(value["success"], false, "{value}");
    let message = value["message"].as_str().unwrap_or_default();
    assert!(
        message.contains("anon") || message.to_lowercase().contains("not found"),
        "unexpected error: {value}"
    );
}

#[tokio::test]
async fn a_login_that_fails_after_creating_its_session_leaves_nothing_behind() {
    let server = server(AuthConfig::default()).await;
    assert_eq!(server.state.sessions.count().await, 0);

    // An invalid value for a parameter the emulator implements fails the login
    // *after* the session has been created and registered.
    let (status, value) = call(
        &server.app,
        Method::POST,
        "/session/v1/login-request",
        None,
        json!({"data": {"LOGIN_NAME": "someone", "SESSION_PARAMETERS": {"WEEK_START": "99"}}}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["success"], false);
    // The failed attempt must not hold a session slot until the idle reaper.
    assert_eq!(server.state.sessions.count().await, 0);

    let value = login(&server.app, "someone", "anything").await;
    assert_eq!(value["success"], true);
    assert_eq!(server.state.sessions.count().await, 1);
}

/// The connector sends the parameters it was configured with in the login body,
/// not as `ALTER SESSION` afterwards, so the login response has to report the
/// value that was asked for — a client that requested `AUTOCOMMIT = FALSE` must
/// not be told autocommit is on.
#[tokio::test]
async fn login_reports_the_autocommit_the_client_asked_for() {
    let server = server(AuthConfig::default()).await;

    let (status, value) = call(
        &server.app,
        Method::POST,
        "/session/v1/login-request",
        None,
        json!({
            "data": {
                "LOGIN_NAME": "someone",
                "PASSWORD": "",
                "SESSION_PARAMETERS": {"AUTOCOMMIT": "false"}
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["success"], true, "{value}");
    assert_eq!(login_parameter(&value, "AUTOCOMMIT"), json!(false));

    // Without the parameter the documented default applies.
    let value = login(&server.app, "someone", "").await;
    assert_eq!(login_parameter(&value, "AUTOCOMMIT"), json!(true));
}

/// One entry of the `parameters` list of a login response.
fn login_parameter(response: &Value, name: &str) -> Value {
    response["data"]["parameters"]
        .as_array()
        .unwrap_or_else(|| panic!("no parameters in {response}"))
        .iter()
        .find(|parameter| parameter["name"] == name)
        .unwrap_or_else(|| panic!("no {name} parameter in {response}"))["value"]
        .clone()
}
