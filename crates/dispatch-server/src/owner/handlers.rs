//! Axum HTTP handlers for authenticated owner workspace endpoints (`/api/v1/dashboard`,
//! `/api/v1/tickets`, `/api/v1/search`, `/api/v1/saved-views`).

use axum::Json;
use axum::extract::rejection::{JsonRejection, PathRejection, QueryRejection};
use axum::extract::{Path, Query, State};
use axum::http::header::{CACHE_CONTROL, PRAGMA};
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use dispatch_core::TicketId;
use serde::Serialize;

use crate::AppState;
use crate::auth::{ErrorResponse, OwnerPrincipal};

use super::OwnerError;
use super::types::{
    CreateSavedViewRequest, CreateTicketRequest, DashboardResponse, DeleteSavedViewResponse,
    OrgScopeQuery, OwnerTicketDetailResponse, OwnerTicketSummary, SavedViewItem,
    SavedViewListResponse, StopTicketRequest, StopTicketResponse, TicketListQuery,
    TicketListResponse, TransitionTicketStageRequest, UpdateTicketRequest, WorkspaceSearchQuery,
    WorkspaceSearchResponse,
};

fn parse_ticket_id(path: Result<Path<String>, PathRejection>) -> Result<TicketId, OwnerError> {
    let Path(raw) = path.map_err(|_| OwnerError::BadRequest("invalid ticket_id path parameter"))?;
    TicketId::new(raw).map_err(|_| OwnerError::BadRequest("invalid ticket_id format"))
}

fn parse_view_id(path: Result<Path<String>, PathRejection>) -> Result<String, OwnerError> {
    let Path(raw) = path.map_err(|_| OwnerError::BadRequest("invalid view_id path parameter"))?;
    Ok(raw)
}

fn parse_query<T>(query: Result<Query<T>, QueryRejection>) -> Result<T, OwnerError> {
    query
        .map(|Query(q)| q)
        .map_err(|_| OwnerError::BadRequest("invalid query parameters"))
}

fn parse_json<T>(payload: Result<Json<T>, JsonRejection>) -> Result<T, OwnerError> {
    payload
        .map(|Json(body)| body)
        .map_err(|_| OwnerError::BadRequest("invalid JSON request body"))
}

fn no_store_json<T: Serialize>(status: StatusCode, body: T) -> Response {
    let mut response = (status, Json(body)).into_response();
    let headers = response.headers_mut();
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(PRAGMA, HeaderValue::from_static("no-cache"));
    response
}

/// `GET /api/v1/dashboard` — returns Attention Required counts & top items, Agent Pulse across
/// Dispatch's three runtimes, Active Goals with guardrail usage, and stage counts across the org.
#[utoipa::path(
    get,
    path = "/api/v1/dashboard",
    tag = "owner",
    security(
        ("owner_cookie" = []),
        ("owner_bearer" = [])
    ),
    params(OrgScopeQuery),
    responses(
        (status = 200, description = "Owner workspace dashboard summary", body = DashboardResponse),
        (status = 400, description = "Invalid organization query parameter", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 404, description = "Requested organization not found", body = ErrorResponse)
    )
)]
pub async fn get_dashboard(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let query = parse_query(query)?;
    let response = state.owner.get_dashboard(query.org_id.as_deref()).await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `GET /api/v1/tickets` — lists tickets org-wide by default with optional board filters.
#[utoipa::path(
    get,
    path = "/api/v1/tickets",
    tag = "owner",
    security(
        ("owner_cookie" = []),
        ("owner_bearer" = [])
    ),
    params(TicketListQuery),
    responses(
        (status = 200, description = "Filtered organization ticket list and stage counts", body = TicketListResponse),
        (status = 400, description = "Invalid filter query parameters", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 404, description = "Requested organization not found", body = ErrorResponse)
    )
)]
pub async fn list_tickets(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    query: Result<Query<TicketListQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let query = parse_query(query)?;
    let response = state.owner.list_tickets(query).await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `POST /api/v1/tickets` — quick-creates a ticket in `backlog` or `ready` stage.
#[utoipa::path(
    post,
    path = "/api/v1/tickets",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    request_body = CreateTicketRequest,
    responses(
        (status = 201, description = "Ticket created", body = OwnerTicketSummary),
        (status = 400, description = "Invalid ticket payload or unsupported initial stage", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Organization, project, goal, or parent ticket not found", body = ErrorResponse),
        (status = 409, description = "Target goal is completed or cancelled", body = ErrorResponse)
    )
)]
pub async fn create_ticket(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    payload: Result<Json<CreateTicketRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let body = parse_json(payload)?;
    let response = state.owner.create_ticket(body).await?;
    Ok(no_store_json(StatusCode::CREATED, response))
}

/// `GET /api/v1/tickets/{ticket_id}` — returns full ticket detail including blocker metadata,
/// executions, pending questions, review gate status, stop controls, and child tickets.
#[utoipa::path(
    get,
    path = "/api/v1/tickets/{ticket_id}",
    tag = "owner",
    security(
        ("owner_cookie" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("ticket_id" = TicketId, Path, description = "Ticket identifier to inspect"),
        OrgScopeQuery
    ),
    responses(
        (status = 200, description = "Detailed ticket view", body = OwnerTicketDetailResponse),
        (status = 400, description = "Invalid ticket or organization identifier", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 404, description = "Ticket or organization not found", body = ErrorResponse)
    )
)]
pub async fn get_ticket_detail(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let ticket_id = parse_ticket_id(path)?;
    let query = parse_query(query)?;
    let response = state
        .owner
        .get_ticket_detail(query.org_id.as_deref(), &ticket_id)
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `PATCH /api/v1/tickets/{ticket_id}` — updates ticket title, description, assignee, stage, or
/// blocker metadata while preserving workflow invariants.
#[utoipa::path(
    patch,
    path = "/api/v1/tickets/{ticket_id}",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("ticket_id" = TicketId, Path, description = "Ticket identifier to update"),
        OrgScopeQuery
    ),
    request_body = UpdateTicketRequest,
    responses(
        (status = 200, description = "Updated ticket summary", body = OwnerTicketSummary),
        (status = 400, description = "Invalid update payload or blocker metadata", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Ticket or organization not found", body = ErrorResponse),
        (status = 409, description = "Requested workflow transition violates domain rules", body = ErrorResponse)
    )
)]
pub async fn update_ticket(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
    payload: Result<Json<UpdateTicketRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let ticket_id = parse_ticket_id(path)?;
    let query = parse_query(query)?;
    let body = parse_json(payload)?;
    let response = state
        .owner
        .update_ticket(query.org_id.as_deref(), &ticket_id, body)
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `POST /api/v1/tickets/{ticket_id}/stage` — performs an explicit Kanban stage transition
/// enforcing `TicketWorkflow` rules, `Blocked` metadata capture, and `prior_stage` restoration.
#[utoipa::path(
    post,
    path = "/api/v1/tickets/{ticket_id}/stage",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("ticket_id" = TicketId, Path, description = "Ticket identifier to transition"),
        OrgScopeQuery
    ),
    request_body = TransitionTicketStageRequest,
    responses(
        (status = 200, description = "Ticket transitioned to target stage", body = OwnerTicketSummary),
        (status = 400, description = "Invalid stage transition payload or missing blocker metadata", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Ticket or organization not found", body = ErrorResponse),
        (status = 409, description = "Workflow transition or completion gate rejected", body = ErrorResponse)
    )
)]
pub async fn transition_ticket_stage(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
    payload: Result<Json<TransitionTicketStageRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let ticket_id = parse_ticket_id(path)?;
    let query = parse_query(query)?;
    let body = parse_json(payload)?;
    let response = state
        .owner
        .transition_ticket_stage(query.org_id.as_deref(), &ticket_id, body)
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `POST /api/v1/tickets/{ticket_id}/stop` — records a durable `StopScope::Ticket` control and
/// propagates cancellation to active executions on the ticket and its descendant subtree.
#[utoipa::path(
    post,
    path = "/api/v1/tickets/{ticket_id}/stop",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("ticket_id" = TicketId, Path, description = "Ticket identifier to stop"),
        OrgScopeQuery
    ),
    request_body = StopTicketRequest,
    responses(
        (status = 200, description = "Ticket stop control recorded", body = StopTicketResponse),
        (status = 400, description = "Invalid ticket identifier or stop reason", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Ticket or organization not found", body = ErrorResponse)
    )
)]
pub async fn stop_ticket(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
    payload: Result<Json<StopTicketRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let ticket_id = parse_ticket_id(path)?;
    let query = parse_query(query)?;
    let body = parse_json(payload)?;
    let response = state
        .owner
        .stop_ticket(query.org_id.as_deref(), &ticket_id, body)
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `GET /api/v1/search` — searches tickets, goals, projects, and agents within the organization.
#[utoipa::path(
    get,
    path = "/api/v1/search",
    tag = "owner",
    security(
        ("owner_cookie" = []),
        ("owner_bearer" = [])
    ),
    params(WorkspaceSearchQuery),
    responses(
        (status = 200, description = "Global workspace search results", body = WorkspaceSearchResponse),
        (status = 400, description = "Missing or invalid search query parameters", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 404, description = "Requested organization not found", body = ErrorResponse)
    )
)]
pub async fn search_workspace(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    query: Result<Query<WorkspaceSearchQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let query = parse_query(query)?;
    let response = state.owner.search_workspace(query).await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `GET /api/v1/saved-views` — lists persisted saved board views for the organization.
#[utoipa::path(
    get,
    path = "/api/v1/saved-views",
    tag = "owner",
    security(
        ("owner_cookie" = []),
        ("owner_bearer" = [])
    ),
    params(OrgScopeQuery),
    responses(
        (status = 200, description = "Saved board views for the organization", body = SavedViewListResponse),
        (status = 400, description = "Invalid organization query parameter", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 404, description = "Requested organization not found", body = ErrorResponse)
    )
)]
pub async fn list_saved_views(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let query = parse_query(query)?;
    let response = state
        .owner
        .list_saved_views(query.org_id.as_deref())
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `POST /api/v1/saved-views` — persists a new saved board view (filters + layout mode).
#[utoipa::path(
    post,
    path = "/api/v1/saved-views",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    request_body = CreateSavedViewRequest,
    responses(
        (status = 201, description = "Saved board view created", body = SavedViewItem),
        (status = 400, description = "Invalid saved view payload", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Organization not found", body = ErrorResponse)
    )
)]
pub async fn create_saved_view(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    payload: Result<Json<CreateSavedViewRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let body = parse_json(payload)?;
    let response = state.owner.create_saved_view(body).await?;
    Ok(no_store_json(StatusCode::CREATED, response))
}

/// `DELETE /api/v1/saved-views/{view_id}` — deletes a persisted saved board view.
#[utoipa::path(
    delete,
    path = "/api/v1/saved-views/{view_id}",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("view_id" = String, Path, description = "Saved view identifier to delete"),
        OrgScopeQuery
    ),
    responses(
        (status = 200, description = "Saved board view deleted", body = DeleteSavedViewResponse),
        (status = 400, description = "Invalid saved view or organization identifier", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Saved view or organization not found", body = ErrorResponse)
    )
)]
pub async fn delete_saved_view(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let view_id = parse_view_id(path)?;
    let query = parse_query(query)?;
    let response = state
        .owner
        .delete_saved_view(query.org_id.as_deref(), &view_id)
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}
