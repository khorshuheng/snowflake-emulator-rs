use serde_json::{Value, json};

use crate::engine::session::Session;

pub fn login_response(session: &Session) -> Value {
    json!({
        "success": true,
        "message": Value::Null,
        "data": {
            "token": session.token,
            "masterToken": session.master_token,
            "sessionId": session.session_id,
            "serverVersion": "snowflake-emulator",
            "sessionInfo": {
                "databaseName": session.database,
                "schemaName": session.schema,
                "warehouseName": session.warehouse,
                "roleName": session.role,
            },
            "parameters": session_parameters(session)
        }
    })
}

/// The `parameters` array of the login response: the session's live values, so a
/// client caches what this session actually has (the Python connector renders
/// `TIMESTAMP_LTZ` with the `TIMEZONE` it read here).
///
/// A parameter is listed only when it has a value: `TIMESTAMP_LTZ_OUTPUT_FORMAT`
/// and its siblings are "not set" by default, and sending `null` for them would
/// hand a client a value it cannot parse.
fn session_parameters(session: &Session) -> Value {
    let mut parameters = vec![
        json!({"name": "AUTOCOMMIT", "value": session.autocommit}),
        json!({"name": "TIMEZONE", "value": session.timezone}),
        json!({
            "name": "TIMESTAMP_TYPE_MAPPING",
            "value": session.timestamp_type_mapping.as_str(),
        }),
        json!({"name": "WEEK_START", "value": session.week_start}),
        json!({"name": "WEEK_OF_YEAR_POLICY", "value": session.week_of_year_policy}),
        json!({
            "name": "TWO_DIGIT_CENTURY_START",
            "value": session.date_time.two_digit_century_start,
        }),
        json!({
            "name": "ERROR_ON_NONDETERMINISTIC_MERGE",
            "value": session.error_on_nondeterministic_merge,
        }),
        json!({
            "name": "ERROR_ON_NONDETERMINISTIC_UPDATE",
            "value": session.error_on_nondeterministic_update,
        }),
        json!({"name": "DATE_OUTPUT_FORMAT", "value": session.date_time.date_output}),
        json!({"name": "TIME_OUTPUT_FORMAT", "value": session.date_time.time_output}),
        json!({
            "name": "TIMESTAMP_OUTPUT_FORMAT",
            "value": session.date_time.timestamp_output,
        }),
        json!({"name": "DATE_INPUT_FORMAT", "value": session.date_time.date_input}),
        json!({"name": "TIME_INPUT_FORMAT", "value": session.date_time.time_input}),
        json!({
            "name": "TIMESTAMP_INPUT_FORMAT",
            "value": session.date_time.timestamp_input,
        }),
        json!({"name": "CLIENT_PREFETCH_THREADS", "value": 4}),
        json!({"name": "CLIENT_STAGE_ARRAY_BINDING_THRESHOLD", "value": 0}),
    ];
    for (name, value) in [
        (
            "TIMESTAMP_NTZ_OUTPUT_FORMAT",
            session.date_time.timestamp_ntz_output.clone(),
        ),
        (
            "TIMESTAMP_LTZ_OUTPUT_FORMAT",
            session.date_time.timestamp_ltz_output.clone(),
        ),
        (
            "TIMESTAMP_TZ_OUTPUT_FORMAT",
            session.date_time.timestamp_tz_output.clone(),
        ),
    ] {
        if let Some(value) = value {
            parameters.push(json!({"name": name, "value": value}));
        }
    }
    Value::Array(parameters)
}

/// Response for `POST /session/token-request` (ISSUE or RENEW).
pub fn token_response(
    session: &Session,
    session_validity_secs: u64,
    master_validity_secs: u64,
) -> Value {
    json!({
        "success": true,
        "token": session.token,
        "createdOn": chrono::Utc::now().timestamp_millis(),
        "data": {
            "sessionToken": session.token,
            "masterToken": session.master_token,
            "sessionId": session.session_id,
            "validityInSeconds": session_validity_secs,
            "masterValidityInSeconds": master_validity_secs,
        }
    })
}
