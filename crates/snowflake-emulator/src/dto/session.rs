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
            "parameters": [
                {"name": "AUTOCOMMIT", "value": session.autocommit},
                {"name": "TIMEZONE", "value": session.timezone},
                {"name": "CLIENT_PREFETCH_THREADS", "value": 4},
                {"name": "CLIENT_STAGE_ARRAY_BINDING_THRESHOLD", "value": 0}
            ]
        }
    })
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
