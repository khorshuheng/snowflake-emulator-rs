pub mod query;
pub mod session;
pub mod statements;

use axum::http::HeaderMap;

use crate::config::constant_time_eq;
use crate::state::AppState;

pub fn extract_token(headers: &HeaderMap) -> Option<String> {
    let value = headers.get(axum::http::header::AUTHORIZATION)?;
    let raw = value.to_str().ok()?.trim();
    if let Some(rest) = raw.strip_prefix("Bearer ") {
        return Some(rest.trim().to_string());
    }
    if let Some(rest) = raw.strip_prefix("Snowflake Token=") {
        return Some(rest.trim().trim_matches('"').to_string());
    }
    Some(raw.to_string())
}

/// SQL API authorization. A configured `api_token` is checked directly; when
/// only login credentials are configured, a valid session token is accepted so
/// the SQL API cannot be used to bypass the login requirement.
pub async fn sql_api_authorized(state: &AppState, headers: &HeaderMap) -> bool {
    if let Some(expected) = state.config.auth.api_token() {
        return extract_token(headers).is_some_and(|token| constant_time_eq(&token, expected));
    }
    if state.config.auth.requires_credentials() {
        return match extract_token(headers) {
            Some(token) => state.sessions.acquire(&token).await.is_ok(),
            None => false,
        };
    }
    true
}

/// Check that a prepared statement belongs to the session presenting `headers`.
/// `owner` is the stable master token captured when the result was stored, so a
/// session-token renewal does not break result retrieval.
pub async fn result_authorized(state: &AppState, headers: &HeaderMap, owner: Option<&str>) -> bool {
    let Some(owner) = owner else {
        return !state.config.auth.requires_credentials();
    };
    let Some(token) = extract_token(headers) else {
        return false;
    };
    match state.sessions.acquire(&token).await {
        Ok(lease) => lease.master_token == owner,
        Err(_) => false,
    }
}
