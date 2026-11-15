pub mod query;
pub mod session;
pub mod statements;

use axum::http::HeaderMap;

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
