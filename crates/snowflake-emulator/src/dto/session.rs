use serde_json::{Value, json};

use crate::engine::session::Session;

pub fn login_response(token: &str, session: &Session) -> Value {
    json!({
        "success": true,
        "message": Value::Null,
        "data": {
            "token": token,
            "masterToken": token,
            "sessionId": (uuid::Uuid::new_v4().as_u128() % 10_000_000) as u64,
            "serverVersion": "snowflake-emulator",
            "sessionInfo": {
                "databaseName": session.database,
                "schemaName": session.schema,
                "warehouseName": session.warehouse,
                "roleName": session.role,
            },
            "parameters": [
                {"name": "AUTOCOMMIT", "value": true},
                {"name": "TIMEZONE", "value": session.timezone},
                {"name": "CLIENT_PREFETCH_THREADS", "value": 4},
                {"name": "CLIENT_STAGE_ARRAY_BINDING_THRESHOLD", "value": 0}
            ]
        }
    })
}
