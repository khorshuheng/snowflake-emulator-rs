use axum::Router;
use axum::extract::DefaultBodyLimit;
use axum::routing::{get, post};
use tower_http::decompression::RequestDecompressionLayer;
use tower_http::trace::TraceLayer;

use crate::handler;
use crate::state::AppState;

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/session/v1/login-request", post(handler::session::login))
        .route("/session", post(handler::session::close_session))
        .route("/session/logout-request", post(handler::session::logout))
        .route("/session/token", post(handler::session::issue_token))
        .route(
            "/session/token-request",
            post(handler::session::token_request),
        )
        .route(
            "/queries/v1/query-request",
            post(handler::query::query_request),
        )
        .route(
            "/queries/v1/abort-request",
            post(handler::query::abort_request),
        )
        .route(
            "/queries/{query_id}/result",
            get(handler::query::get_query_result),
        )
        .route(
            "/monitoring/queries/{query_id}",
            get(handler::query::monitoring_query),
        )
        .route(
            "/api/v2/statements",
            post(handler::statements::submit_statement),
        )
        .route(
            "/api/v2/statements/{handle}",
            get(handler::statements::get_statement),
        )
        .route(
            "/api/v2/statements/{handle}/cancel",
            post(handler::statements::cancel_statement),
        )
        .layer(DefaultBodyLimit::max(64 * 1024 * 1024))
        .layer(RequestDecompressionLayer::new())
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

async fn health() -> axum::Json<serde_json::Value> {
    axum::Json(serde_json::json!({"status": "ok"}))
}
