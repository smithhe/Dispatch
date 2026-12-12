//! Authenticated worker API service, authorization boundary, and persistence abstractions.

pub mod backend;
pub mod handlers;
pub mod memory;
pub mod postgres;
pub mod service;
pub mod types;
mod validation;

use axum::Json;
use axum::http::header::{CACHE_CONTROL, PRAGMA};
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use thiserror::Error;

use crate::auth::ErrorResponse;

pub use backend::{ActiveExecutionSnapshot, StoredReviewGate, WorkerBackend, WorkerProgressEntry};
pub use memory::InMemoryWorkerBackend;
pub use postgres::PostgresWorkerBackend;
pub use service::WorkerService;
pub use types::*;

/// Maximum allowed raw payload size accepted on `POST /api/v1/worker/tasks/{ticket_id}/artifacts` (1 MiB).
pub const MAX_WORKER_ARTIFACT_BODY_BYTES: usize = 1024 * 1024;

/// Uniform conflict message returned for cross-org, unbound, or wrong-ticket PR review gates so
/// callers cannot distinguish cross-org PR registration from same-org ticket binding conflicts.
pub(super) const REVIEW_GATE_CONFLICT_MSG: &str =
    "pull request review gate is unavailable or bound to a different ticket";

/// Secret-free errors produced by worker API handlers and [`WorkerService`].
#[derive(Debug, Error)]
pub enum WorkerError {
    #[error("{0}")]
    BadRequest(&'static str),
    #[error("{0}")]
    Forbidden(&'static str),
    #[error("{0}")]
    ScopeViolation(&'static str),
    #[error("{0}")]
    DelegationRejected(&'static str),
    #[error("ticket or resource not found")]
    NotFound,
    #[error("{0}")]
    TicketStopped(&'static str),
    #[error("{0}")]
    Conflict(&'static str),
    #[error("artifact payload exceeds maximum allowed size")]
    PayloadTooLarge,
    #[error("unsupported artifact content type")]
    UnsupportedMediaType,
    #[error("artifact storage is not available")]
    StorageUnavailable,
    #[error("internal worker API error")]
    Internal,
}

impl IntoResponse for WorkerError {
    fn into_response(self) -> Response {
        let (status, code, message) = match self {
            Self::BadRequest(msg) => (StatusCode::BAD_REQUEST, "bad_request", msg),
            Self::Forbidden(msg) => (StatusCode::FORBIDDEN, "forbidden", msg),
            Self::ScopeViolation(msg) => (StatusCode::FORBIDDEN, "scope_violation", msg),
            Self::DelegationRejected(msg) => (StatusCode::FORBIDDEN, "delegation_rejected", msg),
            Self::NotFound => (
                StatusCode::NOT_FOUND,
                "not_found",
                "Requested task resource was not found.",
            ),
            Self::TicketStopped(msg) => (StatusCode::CONFLICT, "ticket_stopped", msg),
            Self::Conflict(msg) => (StatusCode::CONFLICT, "conflict", msg),
            Self::PayloadTooLarge => (
                StatusCode::PAYLOAD_TOO_LARGE,
                "payload_too_large",
                "Artifact payload exceeds maximum allowed size.",
            ),
            Self::UnsupportedMediaType => (
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "unsupported_media_type",
                "Unsupported artifact content type or category combination.",
            ),
            Self::StorageUnavailable => (
                StatusCode::SERVICE_UNAVAILABLE,
                "storage_unavailable",
                "Artifact storage backend is unavailable.",
            ),
            Self::Internal => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal_error",
                "An internal error occurred while processing the worker request.",
            ),
        };

        let mut response = (
            status,
            Json(ErrorResponse {
                error: code,
                message,
            }),
        )
            .into_response();
        let headers = response.headers_mut();
        headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
        headers.insert(PRAGMA, HeaderValue::from_static("no-cache"));
        response
    }
}
