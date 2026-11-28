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

/// The `parameters` object is per request: the SQL API session is thrown away,
/// so a format applies to this response only. Before this, every parameter
/// except `MULTI_STATEMENT_COUNT`/`TIMEZONE` was silently ignored and the caller
/// got ISO text (or hex binary) back with no error.
#[tokio::test]
async fn request_parameters_render_values_without_changing_row_types() {
    let server = server(AuthConfig::default()).await;

    // The default rendering, which the reformatted requests below are checked
    // against: a shape assertion alone would pass for a wrong wallclock.
    let (status, default_date) = call(
        &server.app,
        Method::POST,
        "/api/v2/statements",
        None,
        json!({"statement": "SELECT CURRENT_DATE() AS d"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let iso = default_date["data"][0][0].as_str().unwrap().to_string();
    assert_eq!(iso.len(), 10, "YYYY-MM-DD");

    let (status, response) = call(
        &server.app,
        Method::POST,
        "/api/v2/statements",
        None,
        json!({
            "statement": "SELECT CURRENT_DATE() AS d",
            "parameters": {"DATE_OUTPUT_FORMAT": "DD.MM.YYYY"}
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (year, month, day) = (&iso[0..4], &iso[5..7], &iso[8..10]);
    assert_eq!(
        response["data"][0][0].as_str().unwrap(),
        format!("{day}.{month}.{year}"),
        "the same day, in the requested picture"
    );
    // Only `data[]` changes: the row type stays the declared `date`.
    assert_eq!(response["resultSetMetaData"]["rowType"][0]["type"], "date");
    assert_eq!(
        default_date["resultSetMetaData"]["rowType"][0]["type"],
        "date"
    );

    // A `TIME` picture with nine fraction digits, and `FF0` truncating a
    // timestamp's fraction: the fraction element is the part a client notices.
    let (status, response) = call(
        &server.app,
        Method::POST,
        "/api/v2/statements",
        None,
        json!({
            "statement": "SELECT TO_TIME('12:34:56.987654321') AS t",
            "parameters": {"TIME_OUTPUT_FORMAT": "HH24:MI:SS.FF9"}
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(response["data"][0][0], "12:34:56.987654321");

    let (status, response) = call(
        &server.app,
        Method::POST,
        "/api/v2/statements",
        None,
        json!({
            "statement": "SELECT CAST('2024-03-04 05:06:07.123' AS TIMESTAMP_NTZ) AS ts",
            "parameters": {"TIMESTAMP_NTZ_OUTPUT_FORMAT": "YYYY/MM/DD HH24:MI:SS.FF0"}
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(response["data"][0][0], "2024/03/04 05:06:07");

    // `TIMESTAMP_OUTPUT_FORMAT` is the fallback for the types that have no
    // picture of their own: `TIMESTAMP_LTZ` has none by default, `TIMESTAMP_NTZ`
    // has its own default, which wins - the same fallback `ALTER SESSION` uses.
    let (status, response) = call(
        &server.app,
        Method::POST,
        "/api/v2/statements",
        None,
        json!({
            "statement": "SELECT CAST('2024-03-04 05:06:07.123' AS TIMESTAMP_LTZ) AS ts",
            "parameters": {"TIMESTAMP_OUTPUT_FORMAT": "YYYY/MM/DD HH24:MI:SS.FF0"}
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(response["data"][0][0], "2024/03/04 05:06:07");

    // `BINARY_OUTPUT_FORMAT` is a request parameter too; `HEX` stays the default.
    let (status, _) = call(
        &server.app,
        Method::POST,
        "/api/v2/statements",
        None,
        json!({"statement": "CREATE OR REPLACE TABLE bin_params (b BINARY)"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = call(
        &server.app,
        Method::POST,
        "/api/v2/statements",
        None,
        json!({"statement": "INSERT INTO bin_params VALUES (TO_BINARY('AB', 'HEX'))"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, hex) = call(
        &server.app,
        Method::POST,
        "/api/v2/statements",
        None,
        json!({"statement": "SELECT b FROM bin_params"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(hex["data"][0][0], "AB");
    let (status, base64) = call(
        &server.app,
        Method::POST,
        "/api/v2/statements",
        None,
        json!({
            "statement": "SELECT b FROM bin_params",
            "parameters": {"BINARY_OUTPUT_FORMAT": "BASE64"}
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(base64["data"][0][0], "qw==");
    assert_eq!(
        base64["resultSetMetaData"]["rowType"][0]["type"], "binary",
        "the row type does not follow the picture"
    );
}

/// A parameter must not outlive its request, and two requests in flight at once
/// must not observe each other's pictures.
#[tokio::test]
async fn request_parameters_are_scoped_to_their_request() {
    let server = server(AuthConfig::default()).await;
    let statement = json!({"statement": "SELECT CURRENT_DATE() AS d"});

    let (_, default_response) = call(
        &server.app,
        Method::POST,
        "/api/v2/statements",
        None,
        statement.clone(),
    )
    .await;
    let iso = default_response["data"][0][0].as_str().unwrap().to_string();

    let with_picture = |picture: &str| {
        json!({
            "statement": "SELECT CURRENT_DATE() AS d",
            "parameters": {"DATE_OUTPUT_FORMAT": picture}
        })
    };
    let dotted = call(
        &server.app,
        Method::POST,
        "/api/v2/statements",
        None,
        with_picture("DD.MM.YYYY"),
    );
    let compact = call(
        &server.app,
        Method::POST,
        "/api/v2/statements",
        None,
        with_picture("YYYYMMDD"),
    );
    let ((_, dotted), (_, compact)) = tokio::join!(dotted, compact);
    let (year, month, day) = (&iso[0..4], &iso[5..7], &iso[8..10]);
    assert_eq!(
        dotted["data"][0][0].as_str().unwrap(),
        format!("{day}.{month}.{year}")
    );
    assert_eq!(
        compact["data"][0][0].as_str().unwrap(),
        format!("{year}{month}{day}")
    );

    // The next request without the parameter is back on the documented default.
    let (_, after) = call(
        &server.app,
        Method::POST,
        "/api/v2/statements",
        None,
        statement,
    )
    .await;
    assert_eq!(after["data"][0][0].as_str().unwrap(), iso);
}

/// A parameter the emulator cannot honour fails the request by name: returning
/// text Snowflake never produces (or a silently defaulted picture) is worse than
/// an error the caller can act on.
#[tokio::test]
async fn an_unusable_request_parameter_is_rejected_by_name() {
    let server = server(AuthConfig::default()).await;
    let cases = [
        (json!({"DATE_OUTPUT_FORMAT": 7}), "DATE_OUTPUT_FORMAT"),
        (json!({"DATE_OUTPUT_FORMAT": "QQ"}), "DATE_OUTPUT_FORMAT"),
        (json!({"DATE_OUTPUT_FORMAT": ""}), "DATE_OUTPUT_FORMAT"),
        (
            json!({"TIME_OUTPUT_FORMAT": "YYYY-MM-DD"}),
            "TIME_OUTPUT_FORMAT",
        ),
        (
            json!({"BINARY_OUTPUT_FORMAT": "OCTAL"}),
            "BINARY_OUTPUT_FORMAT",
        ),
        (json!({"TIMEZONE": "Not/AZone"}), "TIMEZONE"),
        (
            json!({"MULTI_STATEMENT_COUNT": -1}),
            "MULTI_STATEMENT_COUNT",
        ),
        (
            json!({"MULTI_STATEMENT_COUNT": 1.5}),
            "MULTI_STATEMENT_COUNT",
        ),
    ];
    for (parameters, name) in cases {
        let (status, value) = call(
            &server.app,
            Method::POST,
            "/api/v2/statements",
            None,
            json!({"statement": "SELECT CURRENT_DATE() AS d", "parameters": parameters}),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{parameters}");
        let message = value["message"].as_str().unwrap_or_default();
        assert!(
            message.contains(name),
            "the error must name {name}, got {message:?}"
        );
        assert_eq!(value["sqlState"], "22023");
        assert_eq!(value["code"], "100177");
    }

    // An unimplemented parameter is still ignored: clients send many that only
    // concern the client, and rejecting them would break every driver.
    let (status, _) = call(
        &server.app,
        Method::POST,
        "/api/v2/statements",
        None,
        json!({
            "statement": "SELECT 1 AS one",
            "parameters": {"QUERY_TAG": "a-tag", "UNKNOWN_PARAMETER": true}
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // A documented value still works in a different casing, as Snowflake folds it.
    let (status, value) = call(
        &server.app,
        Method::POST,
        "/api/v2/statements",
        None,
        json!({
            "statement": "SELECT CURRENT_DATE() AS d",
            "parameters": {"date_output_format": "DD-MON-YYYY"}
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["resultSetMetaData"]["rowType"][0]["type"], "date");
    assert!(
        value["data"][0][0].as_str().unwrap().contains('-'),
        "{} is a DD-MON-YYYY day",
        value["data"][0][0]
    );
}

/// Two input classes the parameter decoder still has to survive: a picture with
/// non-ASCII literal text (a client formatting for a non-English locale) and a
/// value far larger than any picture a person would write.
#[tokio::test]
async fn a_unicode_or_oversized_parameter_is_answered_not_fatal() {
    let server = server(AuthConfig::default()).await;
    let statement = json!({"statement": "SELECT CURRENT_DATE() AS d"});

    // Non-ASCII characters are literal text, not tokens: the day renders inside
    // them instead of the request failing or the server panicking on a byte
    // boundary.
    let (status, value) = call(
        &server.app,
        Method::POST,
        "/api/v2/statements",
        None,
        json!({
            "statement": "SELECT CURRENT_DATE() AS d",
            "parameters": {"DATE_OUTPUT_FORMAT": "YYYY年MM月DD日"}
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let rendered = value["data"][0][0].as_str().unwrap();
    assert!(rendered.ends_with('日'), "{rendered}");
    assert!(rendered.chars().any(|c| c == '年'), "{rendered}");

    // A 100-character picture that names no element is refused by name, and a
    // 400-digit MULTI_STATEMENT_COUNT is not a count.
    let long_picture = "x".repeat(100);
    let (status, value) = call(
        &server.app,
        Method::POST,
        "/api/v2/statements",
        None,
        json!({
            "statement": "SELECT CURRENT_DATE() AS d",
            "parameters": {"DATE_OUTPUT_FORMAT": long_picture}
        }),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(
        value["message"]
            .as_str()
            .unwrap_or_default()
            .contains("DATE_OUTPUT_FORMAT")
    );

    let (status, value) = call(
        &server.app,
        Method::POST,
        "/api/v2/statements",
        None,
        json!({
            "statement": "SELECT 1 AS one",
            "parameters": {"MULTI_STATEMENT_COUNT": "9".repeat(400)}
        }),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(
        value["message"]
            .as_str()
            .unwrap_or_default()
            .contains("MULTI_STATEMENT_COUNT")
    );

    // Neither refusal left the server unable to answer.
    let (status, _) = call(
        &server.app,
        Method::POST,
        "/api/v2/statements",
        None,
        statement,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
}

/// A binary *expression* used to be declared `text` and then rendered by the
/// text branch, so the cell came out as the array's `Debug` output
/// (`BinaryArray[…]`) under a `text` column type. Only a `BINARY` column worked.
#[tokio::test]
async fn a_binary_expression_reports_its_type_and_renders_as_a_binary_cell() {
    let server = server(AuthConfig::default()).await;

    let (status, value) = call(
        &server.app,
        Method::POST,
        "/api/v2/statements",
        None,
        json!({"statement": "SELECT TO_BINARY('AB', 'HEX') AS b"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        value["resultSetMetaData"]["rowType"][0]["type"], "binary",
        "a BINARY value must not be reported as text"
    );
    assert_eq!(value["data"][0][0], "AB");

    let (status, value) = call(
        &server.app,
        Method::POST,
        "/api/v2/statements",
        None,
        json!({
            "statement": "SELECT TO_BINARY('AB', 'HEX') AS b, TRY_TO_BINARY('AB', 'HEX') AS t",
            "parameters": {"BINARY_OUTPUT_FORMAT": "BASE64"}
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let row_type = value["resultSetMetaData"]["rowType"].as_array().unwrap();
    assert_eq!(row_type[0]["type"], "binary");
    assert_eq!(row_type[1]["type"], "binary");
    assert_eq!(value["data"][0][0], "qw==");
    assert_eq!(value["data"][0][1], "qw==");

    // The codec family that already reported `binary` keeps working, so the fix
    // did not key on one function name.
    let (status, value) = call(
        &server.app,
        Method::POST,
        "/api/v2/statements",
        None,
        json!({"statement": "SELECT HEX_DECODE_BINARY('AB') AS b"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["resultSetMetaData"]["rowType"][0]["type"], "binary");
    assert_eq!(value["data"][0][0], "AB");
}
