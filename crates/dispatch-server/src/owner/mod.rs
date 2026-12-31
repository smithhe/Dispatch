//! Authenticated owner workspace API service, persistence abstractions, and HTTP handlers.
//!
//! Covers Dashboard summaries, Kanban board ticket CRUD & stage transitions, stop controls,
//! global workspace search, and persisted saved board views.

pub mod ai;
pub mod backend;
pub mod chat_engine;
pub mod comms_engine;
pub mod comms_handlers;
pub mod comms_types;
pub mod handlers;
pub mod memory;
pub mod postgres;
pub mod providers;
pub mod questions;
pub mod service;
pub mod skills;
pub mod types;
pub mod workspace_ops;
pub mod worktree;

use axum::Json;
use axum::http::header::{CACHE_CONTROL, PRAGMA};
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use thiserror::Error;

use crate::auth::ErrorResponse;

pub use ai::{
    AcpWorkspaceAiHarness, AgentChatPersona, MockWorkspaceAiHarness,
    UnconfiguredWorkspaceAiHarness, WorkspaceAiHarness, WorkspaceAiHarnessError,
    WorkspaceAiPromptRequest, WorkspaceAiPromptResponse, WorkspaceAiService,
};
pub use backend::OwnerBackend;
pub use chat_engine::ChatRuntimeEngine;
pub use comms_engine::CommsRuntimeEngine;
pub use comms_types::*;
pub use memory::InMemoryOwnerBackend;
pub use postgres::PostgresOwnerBackend;
pub use providers::{
    MODE_CLOUD_API, MODE_EXTERNAL_WS, MODE_LOCAL_ACP, MODE_MANAGED_LOCAL,
    ProviderAuthStatusResponse, ProviderSetupService, RuntimeProviderCapabilities,
    RuntimeProviderItem, RuntimeProviderStatus, RuntimeProvidersListResponse,
    SubmitProviderAuthCodeRequest, UpdateRuntimeProviderRequest, capabilities_for_mode,
    default_binary_for, default_mode_for, display_name_for,
};
pub use service::OwnerService;
pub use types::*;
pub use worktree::{
    ChatWorktreeConfig, ChatWorktreeManager, CheckpointDiff, CheckpointSnapshot,
    DEFAULT_MAX_CHECKPOINT_DIFF_BYTES, GitChatWorktreeManager, NoopChatWorktreeManager,
    WorktreeError,
};

/// Secret-free errors produced by owner workspace API handlers and [`OwnerService`].
#[derive(Debug, Error)]
pub enum OwnerError {
    #[error("{0}")]
    Unauthorized(&'static str),
    #[error("{0}")]
    BadRequest(&'static str),
    #[error("{0}")]
    Forbidden(&'static str),
    #[error("{0}")]
    NotFound(&'static str),
    #[error("{0}")]
    Conflict(&'static str),
    #[error("{0}")]
    ServiceUnavailable(&'static str),
    #[error("internal owner API error")]
    Internal,
}

/// Validates that a requested [`dispatch_core::ChatAutonomyMode`] is supported by the target
/// [`dispatch_core::RuntimeKind`] harness. Fails closed with `400 BadRequest` when
/// `auto_approve` is requested on a harness that does not support it.
pub(crate) fn validate_runtime_chat_autonomy(
    runtime: dispatch_core::RuntimeKind,
    mode: dispatch_core::ChatAutonomyMode,
) -> Result<(), OwnerError> {
    if mode == dispatch_core::ChatAutonomyMode::AutoApprove && !runtime.supports_auto_approve() {
        return Err(OwnerError::BadRequest(match runtime {
            dispatch_core::RuntimeKind::Antigravity => {
                "auto_approve autonomy mode is not supported by antigravity"
            }
            dispatch_core::RuntimeKind::CursorCloud => {
                "auto_approve autonomy mode is not supported by cursor_cloud"
            }
            dispatch_core::RuntimeKind::Codex => {
                "auto_approve autonomy mode is not supported by codex"
            }
        }));
    }
    Ok(())
}

impl IntoResponse for OwnerError {
    fn into_response(self) -> Response {
        let (status, code, message) = match self {
            Self::Unauthorized(msg) => (StatusCode::UNAUTHORIZED, "unauthorized", msg),
            Self::BadRequest(msg) => (StatusCode::BAD_REQUEST, "bad_request", msg),
            Self::Forbidden(msg) => (StatusCode::FORBIDDEN, "forbidden", msg),
            Self::NotFound(msg) => (StatusCode::NOT_FOUND, "not_found", msg),
            Self::Conflict(msg) => (StatusCode::CONFLICT, "conflict", msg),
            Self::ServiceUnavailable(msg) => {
                (StatusCode::SERVICE_UNAVAILABLE, "service_unavailable", msg)
            }
            Self::Internal => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal_error",
                "An internal error occurred while processing the owner request.",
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
