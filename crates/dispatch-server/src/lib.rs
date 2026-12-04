//! Dispatch Axum HTTP server scaffold.
//!
//! Subsequent phases layer PostgreSQL/SQLx persistence, OIDC + PKCE middleware,
//! `object_store` artifact storage, OpenAPI (`utoipa`) generation, and Linear/GitHub
//! sync adapters onto this router.

use std::sync::Arc;

use axum::extract::State;
use axum::http::{HeaderValue, Method};
use axum::routing::get;
use axum::{Json, Router};
use dispatch_core::{
    ExecutionGuardrails, GoalGuardrails, ObjectStoreBackend, RuntimeKind, ServerConfig, TicketStage,
};
use serde::Serialize;
use tower_http::cors::{Any, CorsLayer};
use tower_http::trace::TraceLayer;

#[derive(Clone)]
pub struct AppState {
    pub config: Arc<ServerConfig>,
}

impl AppState {
    pub fn new(config: ServerConfig) -> Self {
        Self {
            config: Arc::new(config),
        }
    }
}

#[derive(Debug, Serialize)]
pub struct HealthResponse {
    pub status: &'static str,
    pub service: &'static str,
    pub version: &'static str,
}

#[derive(Debug, Serialize)]
pub struct MetaResponse {
    pub service: &'static str,
    pub version: &'static str,
    pub stages: Vec<TicketStage>,
    pub runtimes: Vec<RuntimeKind>,
    pub oidc_configured: bool,
    pub object_store_backend: ObjectStoreBackend,
    pub log_retention_days: u32,
    pub execution_guardrails: ExecutionGuardrails,
    pub goal_guardrails: GoalGuardrails,
}

pub fn build_router(state: AppState) -> Router {
    let cors = match HeaderValue::from_str(&state.config.web_origin) {
        Ok(origin) => CorsLayer::new()
            .allow_origin(origin)
            .allow_methods([
                Method::GET,
                Method::POST,
                Method::PUT,
                Method::PATCH,
                Method::DELETE,
            ])
            .allow_headers(Any),
        Err(_) => CorsLayer::permissive(),
    };

    Router::new()
        .route("/healthz", get(healthz))
        .route("/api/v1/meta", get(meta))
        .layer(TraceLayer::new_for_http())
        .layer(cors)
        .with_state(state)
}

async fn healthz() -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok",
        service: "dispatch-server",
        version: env!("CARGO_PKG_VERSION"),
    })
}

async fn meta(State(state): State<AppState>) -> Json<MetaResponse> {
    let cfg = &state.config;
    Json(MetaResponse {
        service: "dispatch-server",
        version: env!("CARGO_PKG_VERSION"),
        stages: TicketStage::ALL.to_vec(),
        runtimes: RuntimeKind::ALL.to_vec(),
        oidc_configured: cfg.oidc.issuer_url.is_some() && cfg.oidc.client_id.is_some(),
        object_store_backend: cfg.object_store.backend,
        log_retention_days: cfg.object_store.log_retention_days,
        execution_guardrails: cfg.execution_guardrails,
        goal_guardrails: cfg.goal_guardrails,
    })
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use axum::body::{Body, to_bytes};
    use axum::http::{Request, StatusCode};
    use serde_json::Value;
    use tower::ServiceExt;

    use super::*;

    fn test_router() -> Router {
        let mut env = HashMap::new();
        env.insert("OBJECT_STORE_BACKEND".into(), "s3".into());
        env.insert(
            "OBJECT_STORE_SECRET_ACCESS_KEY".into(),
            "super-secret-key".into(),
        );
        env.insert(
            "OIDC_ISSUER_URL".into(),
            "https://id.example.internal".into(),
        );
        env.insert("OIDC_CLIENT_ID".into(), "dispatch-web".into());

        let config = ServerConfig::from_map(&env).expect("valid test config");
        build_router(AppState::new(config))
    }

    #[tokio::test]
    async fn healthz_returns_ok() {
        let app = test_router();
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/healthz")
                    .body(Body::empty())
                    .expect("build request"),
            )
            .await
            .expect("serve request");

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read body");
        let parsed: Value = serde_json::from_slice(&body).expect("parse json");
        assert_eq!(parsed["status"], "ok");
        assert_eq!(parsed["service"], "dispatch-server");
    }

    #[tokio::test]
    async fn meta_returns_architecture_defaults_without_secrets() {
        let app = test_router();
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/meta")
                    .body(Body::empty())
                    .expect("build request"),
            )
            .await
            .expect("serve request");

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read body");
        let body_str = std::str::from_utf8(&body).expect("utf-8 body");
        assert!(!body_str.contains("super-secret-key"));

        let parsed: Value = serde_json::from_str(body_str).expect("parse json");
        assert_eq!(parsed["oidc_configured"], true);
        assert_eq!(parsed["object_store_backend"], "s3");
        assert_eq!(parsed["stages"].as_array().map(Vec::len), Some(6));
        assert_eq!(parsed["runtimes"].as_array().map(Vec::len), Some(4));
    }
}
