pub mod query;
pub mod session;
pub mod statements;

use axum::http::HeaderMap;

use crate::config::AppConfig;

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

/// Validate the optional static token guarding the SQL API. With no configured
/// `auth.api_token`, every request is allowed (local development default).
pub fn api_token_valid(config: &AppConfig, headers: &HeaderMap) -> bool {
    match config.auth.api_token() {
        None => true,
        Some(expected) => extract_token(headers).as_deref() == Some(expected),
    }
}
