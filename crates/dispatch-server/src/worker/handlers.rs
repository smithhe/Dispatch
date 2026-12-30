//! Axum HTTP handlers for `/api/v1/worker/tasks/{ticket_id}/*`.

use axum::Json;
use axum::extract::rejection::{JsonRejection, PathRejection};
use axum::extract::{Path, State};
use axum::http::header::{CACHE_CONTROL, PRAGMA};
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use dispatch_core::TicketId;
use serde::Serialize;

use crate::AppState;
use crate::auth::{ErrorResponse, WorkerPrincipal};

use super::WorkerError;
use super::types::{
    WorkerAskQuestionRequest, WorkerAskQuestionResponse, WorkerConsultAgentRequest,
    WorkerConsultAgentResponse, WorkerCreateChildTicketRequest, WorkerCreateChildTicketResponse,
    WorkerProgressRequest, WorkerProgressResponse, WorkerReportPullRequestRequest,
    WorkerReportPullRequestResponse, WorkerTaskContextResponse, WorkerUploadArtifactRequest,
    WorkerUploadArtifactResponse,
};

fn parse_ticket_id(path: Result<Path<String>, PathRejection>) -> Result<TicketId, WorkerError> {
    let Path(raw) =
        path.map_err(|_| WorkerError::BadRequest("invalid ticket_id path parameter"))?;
    TicketId::new(raw).map_err(|_| WorkerError::BadRequest("invalid ticket_id format"))
}

fn parse_json<T>(payload: Result<Json<T>, JsonRejection>) -> Result<T, WorkerError> {
    match payload {
        Ok(Json(body)) => Ok(body),
        Err(JsonRejection::BytesRejection(_)) => Err(WorkerError::PayloadTooLarge),
        Err(_) => Err(WorkerError::BadRequest("invalid JSON request body")),
    }
}

fn no_store_json<T: Serialize>(status: StatusCode, body: T) -> Response {
    let mut response = (status, Json(body)).into_response();
    let headers = response.headers_mut();
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(PRAGMA, HeaderValue::from_static("no-cache"));
    response
}

/// `GET /api/v1/worker/tasks/{ticket_id}/context` — returns ticket context, effective policy scope,
/// active execution metadata, current stop/hold directives, and pending questions.
#[utoipa::path(
    get,
    path = "/api/v1/worker/tasks/{ticket_id}/context",
    tag = "worker",
    security(
        ("worker_bearer" = [])
    ),
    params(
        ("ticket_id" = TicketId, Path, description = "Ticket identifier assigned to the authenticated worker")
    ),
    responses(
        (status = 200, description = "Authorized worker task context", body = WorkerTaskContextResponse),
        (status = 400, description = "Invalid ticket identifier", body = ErrorResponse),
        (status = 401, description = "Worker bearer authentication required", body = ErrorResponse),
        (status = 403, description = "Worker is not authorized to access this ticket", body = ErrorResponse),
        (status = 404, description = "Ticket not found within worker organization", body = ErrorResponse)
    )
)]
pub async fn get_task_context(
    State(state): State<AppState>,
    worker: WorkerPrincipal,
    path: Result<Path<String>, PathRejection>,
) -> Result<Response, WorkerError> {
    if worker.is_comms_room_scoped() {
        return Err(WorkerError::Forbidden(
            "comms room token cannot read ticket task context",
        ));
    }
    let ticket_id = parse_ticket_id(path)?;
    let response = state.worker.get_task_context(&worker, &ticket_id).await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `POST /api/v1/worker/tasks/{ticket_id}/progress` — records a worker heartbeat, progress note,
/// and non-negative elapsed delta, returning immediate stop/hold/checkpoint directives.
#[utoipa::path(
    post,
    path = "/api/v1/worker/tasks/{ticket_id}/progress",
    tag = "worker",
    security(
        ("worker_bearer" = [])
    ),
    params(
        ("ticket_id" = TicketId, Path, description = "Ticket identifier assigned to the authenticated worker")
    ),
    request_body = WorkerProgressRequest,
    responses(
        (status = 200, description = "Progress recorded with current stop/hold/checkpoint directives", body = WorkerProgressResponse),
        (status = 400, description = "Invalid progress payload or negative elapsed delta", body = ErrorResponse),
        (status = 401, description = "Worker bearer authentication required", body = ErrorResponse),
        (status = 403, description = "Worker is not authorized to update this ticket", body = ErrorResponse),
        (status = 404, description = "Ticket not found within worker organization", body = ErrorResponse)
    )
)]
pub async fn report_progress(
    State(state): State<AppState>,
    worker: WorkerPrincipal,
    path: Result<Path<String>, PathRejection>,
    payload: Result<Json<WorkerProgressRequest>, JsonRejection>,
) -> Result<Response, WorkerError> {
    if worker.is_comms_room_scoped() {
        return Err(WorkerError::Forbidden(
            "comms room token cannot report ticket execution progress",
        ));
    }
    let ticket_id = parse_ticket_id(path)?;
    let body = parse_json(payload)?;
    let response = state
        .worker
        .report_progress(&worker, &ticket_id, body)
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `POST /api/v1/worker/tasks/{ticket_id}/questions` — opens a pending clarification question and
/// Decision Inbox card bound to the ticket and worker agent.
#[utoipa::path(
    post,
    path = "/api/v1/worker/tasks/{ticket_id}/questions",
    tag = "worker",
    security(
        ("worker_bearer" = [])
    ),
    params(
        ("ticket_id" = TicketId, Path, description = "Ticket identifier assigned to the authenticated worker")
    ),
    request_body = WorkerAskQuestionRequest,
    responses(
        (status = 201, description = "Clarification question and decision card created", body = WorkerAskQuestionResponse),
        (status = 400, description = "Invalid clarification question payload", body = ErrorResponse),
        (status = 401, description = "Worker bearer authentication required", body = ErrorResponse),
        (status = 403, description = "Worker is not authorized for this ticket", body = ErrorResponse),
        (status = 404, description = "Ticket not found within worker organization", body = ErrorResponse)
    )
)]
pub async fn ask_question(
    State(state): State<AppState>,
    worker: WorkerPrincipal,
    path: Result<Path<String>, PathRejection>,
    payload: Result<Json<WorkerAskQuestionRequest>, JsonRejection>,
) -> Result<Response, WorkerError> {
    if worker.is_comms_room_scoped() {
        return Err(WorkerError::Forbidden(
            "comms room token cannot submit ticket clarification questions; use room escalation",
        ));
    }
    let ticket_id = parse_ticket_id(path)?;
    let body = parse_json(payload)?;
    let response = state.worker.ask_question(&worker, &ticket_id, body).await?;
    Ok(no_store_json(StatusCode::CREATED, response))
}

/// `POST /api/v1/worker/tasks/{ticket_id}/consultations` — validates an addressable target agent
/// in the organization roster and records a structured consultation request.
#[utoipa::path(
    post,
    path = "/api/v1/worker/tasks/{ticket_id}/consultations",
    tag = "worker",
    security(
        ("worker_bearer" = [])
    ),
    params(
        ("ticket_id" = TicketId, Path, description = "Ticket identifier assigned to the authenticated worker")
    ),
    request_body = WorkerConsultAgentRequest,
    responses(
        (status = 201, description = "Structured agent consultation recorded", body = WorkerConsultAgentResponse),
        (status = 400, description = "Invalid consultation request payload", body = ErrorResponse),
        (status = 401, description = "Worker bearer authentication required", body = ErrorResponse),
        (status = 403, description = "Target agent is disabled, cross-org, or violates delegation rules", body = ErrorResponse),
        (status = 404, description = "Ticket not found within worker organization", body = ErrorResponse),
        (status = 409, description = "Project or ticket stop control is active", body = ErrorResponse)
    )
)]
pub async fn consult_agent(
    State(state): State<AppState>,
    worker: WorkerPrincipal,
    path: Result<Path<String>, PathRejection>,
    payload: Result<Json<WorkerConsultAgentRequest>, JsonRejection>,
) -> Result<Response, WorkerError> {
    if worker.is_comms_room_scoped() {
        return Err(WorkerError::Forbidden(
            "comms room token cannot create ticket consultations",
        ));
    }
    let ticket_id = parse_ticket_id(path)?;
    let body = parse_json(payload)?;
    let response = state
        .worker
        .consult_agent(&worker, &ticket_id, body)
        .await?;
    Ok(no_store_json(StatusCode::CREATED, response))
}

/// `POST /api/v1/worker/tasks/{ticket_id}/child-tickets` — creates a bounded child ticket under
/// the same organization, product, and project while enforcing monotonic scope attenuation.
#[utoipa::path(
    post,
    path = "/api/v1/worker/tasks/{ticket_id}/child-tickets",
    tag = "worker",
    security(
        ("worker_bearer" = [])
    ),
    params(
        ("ticket_id" = TicketId, Path, description = "Parent ticket identifier assigned to the authenticated worker")
    ),
    request_body = WorkerCreateChildTicketRequest,
    responses(
        (status = 201, description = "Bounded child ticket created", body = WorkerCreateChildTicketResponse),
        (status = 400, description = "Invalid child ticket payload", body = ErrorResponse),
        (status = 401, description = "Worker bearer authentication required", body = ErrorResponse),
        (status = 403, description = "Requested child scope widens beyond parent ceiling or assignee violates delegation rules", body = ErrorResponse),
        (status = 404, description = "Parent ticket not found within worker organization", body = ErrorResponse),
        (status = 409, description = "Project or parent ticket is currently stopped", body = ErrorResponse)
    )
)]
pub async fn create_child_ticket(
    State(state): State<AppState>,
    worker: WorkerPrincipal,
    path: Result<Path<String>, PathRejection>,
    payload: Result<Json<WorkerCreateChildTicketRequest>, JsonRejection>,
) -> Result<Response, WorkerError> {
    if worker.is_comms_room_scoped() {
        return Err(WorkerError::Forbidden(
            "comms room token cannot create child tickets",
        ));
    }
    let ticket_id = parse_ticket_id(path)?;
    let body = parse_json(payload)?;
    let response = state
        .worker
        .create_child_ticket(&worker, &ticket_id, body)
        .await?;
    Ok(no_store_json(StatusCode::CREATED, response))
}

/// `POST /api/v1/worker/tasks/{ticket_id}/artifacts` — accepts a bounded worker artifact payload,
/// runs it strictly through server-side secret redaction and object storage, and persists metadata.
#[utoipa::path(
    post,
    path = "/api/v1/worker/tasks/{ticket_id}/artifacts",
    tag = "worker",
    security(
        ("worker_bearer" = [])
    ),
    params(
        ("ticket_id" = TicketId, Path, description = "Ticket identifier assigned to the authenticated worker")
    ),
    request_body = WorkerUploadArtifactRequest,
    responses(
        (status = 201, description = "Redacted artifact stored and metadata persisted", body = WorkerUploadArtifactResponse),
        (status = 400, description = "Invalid artifact payload, file name, or encoding", body = ErrorResponse),
        (status = 401, description = "Worker bearer authentication required", body = ErrorResponse),
        (status = 403, description = "Worker is not authorized for this ticket", body = ErrorResponse),
        (status = 404, description = "Ticket not found within worker organization", body = ErrorResponse),
        (status = 413, description = "Artifact payload exceeds maximum allowed size", body = ErrorResponse),
        (status = 415, description = "Unsupported artifact content type", body = ErrorResponse),
        (status = 503, description = "Artifact storage backend unavailable", body = ErrorResponse)
    )
)]
pub async fn upload_artifact(
    State(state): State<AppState>,
    worker: WorkerPrincipal,
    path: Result<Path<String>, PathRejection>,
    payload: Result<Json<WorkerUploadArtifactRequest>, JsonRejection>,
) -> Result<Response, WorkerError> {
    if worker.is_comms_room_scoped() {
        return Err(WorkerError::Forbidden(
            "comms room token cannot upload execution artifacts",
        ));
    }
    let ticket_id = parse_ticket_id(path)?;
    let body = parse_json(payload)?;
    let response = state
        .worker
        .upload_artifact(&worker, &ticket_id, body)
        .await?;
    Ok(no_store_json(StatusCode::CREATED, response))
}

/// `POST /api/v1/worker/tasks/{ticket_id}/pull-requests` — validates repository policy scope and
/// creates or advances the ticket's SHA-bound pull-request review gate.
#[utoipa::path(
    post,
    path = "/api/v1/worker/tasks/{ticket_id}/pull-requests",
    tag = "worker",
    security(
        ("worker_bearer" = [])
    ),
    params(
        ("ticket_id" = TicketId, Path, description = "Ticket identifier assigned to the authenticated worker")
    ),
    request_body = WorkerReportPullRequestRequest,
    responses(
        (status = 200, description = "Pull request review gate created or advanced", body = WorkerReportPullRequestResponse),
        (status = 400, description = "Invalid pull request metadata, SHA, branch, or URL", body = ErrorResponse),
        (status = 401, description = "Worker bearer authentication required", body = ErrorResponse),
        (status = 403, description = "Repository or open_pull_request permission is outside policy scope", body = ErrorResponse),
        (status = 404, description = "Ticket not found within worker organization", body = ErrorResponse),
        (status = 409, description = "Project/ticket is stopped or pull request gate is unbound or bound to another ticket", body = ErrorResponse)
    )
)]
pub async fn report_pull_request(
    State(state): State<AppState>,
    worker: WorkerPrincipal,
    path: Result<Path<String>, PathRejection>,
    payload: Result<Json<WorkerReportPullRequestRequest>, JsonRejection>,
) -> Result<Response, WorkerError> {
    if worker.is_comms_room_scoped() {
        return Err(WorkerError::Forbidden(
            "comms room token cannot report pull requests",
        ));
    }
    let ticket_id = parse_ticket_id(path)?;
    let body = parse_json(payload)?;
    let response = state
        .worker
        .report_pull_request(&worker, &ticket_id, body)
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}
