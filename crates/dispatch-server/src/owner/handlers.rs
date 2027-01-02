//! Axum HTTP handlers for authenticated owner workspace endpoints (`/api/v1/dashboard`,
//! `/api/v1/tickets`, `/api/v1/search`, `/api/v1/saved-views`).

use std::convert::Infallible;
use std::time::Duration;

use axum::Json;
use axum::body::Bytes;
use axum::extract::rejection::{JsonRejection, PathRejection, QueryRejection};
use axum::extract::ws::{Message as WsMessage, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Query, State};
use axum::http::header::{CACHE_CONTROL, ORIGIN, PRAGMA};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use dispatch_core::config::canonicalize_strict_origin;
use dispatch_core::{
    AgentId, ChatSessionId, ChatTurnId, DecisionCardId, OrgId, ProductId, ProjectId, RuntimeKind,
    TeamId, TicketId,
};
use futures_util::stream;
use serde::Serialize;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::mpsc;

use crate::AppState;
use crate::auth::{ErrorResponse, OwnerPrincipal, SecretToken, SessionKind};
use crate::db::runtime_kind_from_str;
use crate::runtime::ProviderAuthSessionSnapshot;

use super::OwnerError;
use super::chat_engine::{
    SessionBusSubscription, format_chat_event, org_event_from_session_with_turns,
};
use super::providers::{
    ProviderAuthStatusResponse, RuntimeProviderItem, RuntimeProvidersListResponse,
    SubmitProviderAuthCodeRequest, UpdateRuntimeProviderRequest,
};
use super::types::{
    AgentChatSessionDetailResponse, AgentChatSessionSummary, AgentsTeamsResponse,
    CancelProviderAuthQuery, ChatEventsListQuery, ChatEventsListResponse, ChatEventsQuery,
    ChatProvidersResponse, ChatSessionDetailQuery, ChatSessionListQuery, ChatSessionListResponse,
    ChatSkillsCatalogResponse, ChatSkillsQuery, ChatTurnDiffResponse, ChatTurnListQuery,
    ChatTurnListResponse, CompactChatSessionResponse, CreateAgentRequest, CreateChatSessionRequest,
    CreateChatTurnRequest, CreateChatTurnResponse, CreateProductRequest, CreateProjectRequest,
    CreateRosterRequest, CreateRosterRequestResponse, CreateRoutineRequest, CreateSavedViewRequest,
    CreateTicketRequest, DashboardResponse, DeleteSavedViewResponse, InboxListQuery,
    InboxListResponse, InterruptChatTurnRequest, InterruptChatTurnResponse,
    MarkChatSessionReadRequest, MarkChatSessionReadResponse, OrgScopeQuery, OwnerAgentDetail,
    OwnerProductDetail, OwnerProjectDetail, OwnerRoutineItem, OwnerSettingsResponse,
    OwnerTicketDetailResponse, OwnerTicketSummary, PostChatMessageRequest, PostChatMessageResponse,
    ProductListResponse, ProjectListQuery, ProjectListResponse, ResolveChatApprovalRequest,
    ResolveChatApprovalResponse, ResolveInboxCardRequest, ResolveInboxCardResponse,
    ResumeProjectResponse, ResumeTicketResponse, RollbackChatCheckpointResponse,
    RotateAgentTokenRequest, RotateAgentTokenResponse, RoutineListResponse, SavedViewItem,
    SavedViewListResponse, SteerChatTurnRequest, SteerChatTurnResponse, StopProjectRequest,
    StopProjectResponse, StopTicketRequest, StopTicketResponse, TeamLinearMappingsItem,
    TicketListQuery, TicketListResponse, TransitionTicketStageRequest, UpdateAgentConfigRequest,
    UpdateChatSessionRequest, UpdateLinearMappingsRequest, UpdateProductPolicyRequest,
    UpdateProductRequest, UpdateRoutineRequest, UpdateTicketRequest, WorkspaceAiChatRequest,
    WorkspaceAiChatResponse, WorkspaceSearchQuery, WorkspaceSearchResponse,
};

fn parse_ticket_id(path: Result<Path<String>, PathRejection>) -> Result<TicketId, OwnerError> {
    let Path(raw) = path.map_err(|_| OwnerError::BadRequest("invalid ticket_id path parameter"))?;
    TicketId::new(raw).map_err(|_| OwnerError::BadRequest("invalid ticket_id format"))
}

fn parse_card_id(path: Result<Path<String>, PathRejection>) -> Result<DecisionCardId, OwnerError> {
    let Path(raw) = path.map_err(|_| OwnerError::BadRequest("invalid card_id path parameter"))?;
    DecisionCardId::new(raw).map_err(|_| OwnerError::BadRequest("invalid card_id format"))
}

fn parse_agent_id(path: Result<Path<String>, PathRejection>) -> Result<AgentId, OwnerError> {
    let Path(raw) = path.map_err(|_| OwnerError::BadRequest("invalid agent_id path parameter"))?;
    AgentId::new(raw).map_err(|_| OwnerError::BadRequest("invalid agent_id format"))
}

fn parse_project_id(path: Result<Path<String>, PathRejection>) -> Result<ProjectId, OwnerError> {
    let Path(raw) =
        path.map_err(|_| OwnerError::BadRequest("invalid project_id path parameter"))?;
    ProjectId::new(raw).map_err(|_| OwnerError::BadRequest("invalid project_id format"))
}

fn parse_product_id(path: Result<Path<String>, PathRejection>) -> Result<ProductId, OwnerError> {
    let Path(raw) =
        path.map_err(|_| OwnerError::BadRequest("invalid product_id path parameter"))?;
    ProductId::new(raw).map_err(|_| OwnerError::BadRequest("invalid product_id format"))
}

fn parse_team_id(path: Result<Path<String>, PathRejection>) -> Result<TeamId, OwnerError> {
    let Path(raw) = path.map_err(|_| OwnerError::BadRequest("invalid team_id path parameter"))?;
    TeamId::new(raw).map_err(|_| OwnerError::BadRequest("invalid team_id format"))
}

fn parse_routine_id(path: Result<Path<String>, PathRejection>) -> Result<String, OwnerError> {
    let Path(raw) =
        path.map_err(|_| OwnerError::BadRequest("invalid routine_id path parameter"))?;
    Ok(raw)
}

fn parse_view_id(path: Result<Path<String>, PathRejection>) -> Result<String, OwnerError> {
    let Path(raw) = path.map_err(|_| OwnerError::BadRequest("invalid view_id path parameter"))?;
    Ok(raw)
}

fn parse_chat_session_id(
    path: Result<Path<String>, PathRejection>,
) -> Result<ChatSessionId, OwnerError> {
    let Path(raw) =
        path.map_err(|_| OwnerError::BadRequest("invalid session_id path parameter"))?;
    ChatSessionId::new(raw).map_err(|_| OwnerError::BadRequest("invalid session_id format"))
}

fn parse_runtime_kind(
    path: Result<Path<String>, PathRejection>,
) -> Result<RuntimeKind, OwnerError> {
    let Path(raw) =
        path.map_err(|_| OwnerError::BadRequest("invalid runtime_kind path parameter"))?;
    runtime_kind_from_str(raw.trim()).map_err(|_| {
        OwnerError::BadRequest(
            "invalid runtime_kind (expected codex, antigravity, or cursor_cloud)",
        )
    })
}

fn parse_chat_session_and_turn_id(
    path: Result<Path<(String, String)>, PathRejection>,
) -> Result<(ChatSessionId, ChatTurnId), OwnerError> {
    let Path((raw_session, raw_turn)) =
        path.map_err(|_| OwnerError::BadRequest("invalid session_id or turn_id path parameter"))?;
    let session_id = ChatSessionId::new(raw_session)
        .map_err(|_| OwnerError::BadRequest("invalid session_id format"))?;
    let turn_id =
        ChatTurnId::new(raw_turn).map_err(|_| OwnerError::BadRequest("invalid turn_id format"))?;
    Ok((session_id, turn_id))
}

fn parse_chat_session_and_card_id(
    path: Result<Path<(String, String)>, PathRejection>,
) -> Result<(ChatSessionId, DecisionCardId), OwnerError> {
    let Path((raw_session, raw_card)) = path.map_err(|_| {
        OwnerError::BadRequest("invalid session_id or decision_card_id path parameter")
    })?;
    let session_id = ChatSessionId::new(raw_session)
        .map_err(|_| OwnerError::BadRequest("invalid session_id format"))?;
    let card_id = DecisionCardId::new(raw_card)
        .map_err(|_| OwnerError::BadRequest("invalid decision_card_id format"))?;
    Ok((session_id, card_id))
}

fn parse_optional_json_bytes<T: Default + serde::de::DeserializeOwned>(
    body: &Bytes,
) -> Result<T, OwnerError> {
    if body.iter().all(u8::is_ascii_whitespace) {
        return Ok(T::default());
    }
    let parsed: Option<T> = serde_json::from_slice(body)
        .map_err(|_| OwnerError::BadRequest("invalid JSON request body"))?;
    Ok(parsed.unwrap_or_default())
}

fn parse_last_event_id_header(headers: &HeaderMap) -> Result<Option<i64>, OwnerError> {
    let mut values = headers.get_all("last-event-id").iter();
    let Some(first) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(OwnerError::BadRequest(
            "multiple Last-Event-ID headers are not allowed",
        ));
    }
    let raw = first
        .to_str()
        .map_err(|_| OwnerError::BadRequest("invalid Last-Event-ID header"))?
        .trim();
    if raw.is_empty() {
        return Ok(None);
    }
    let parsed = raw
        .parse::<i64>()
        .map_err(|_| OwnerError::BadRequest("Last-Event-ID must be a non-negative integer"))?;
    if parsed < 0 {
        return Err(OwnerError::BadRequest(
            "Last-Event-ID must be a non-negative integer",
        ));
    }
    Ok(Some(parsed))
}

fn verify_cookie_ws_origin(
    headers: &HeaderMap,
    allowed_origins: &[String],
) -> Result<(), OwnerError> {
    let mut origins = headers.get_all(ORIGIN).iter();
    let Some(first) = origins.next() else {
        return Err(OwnerError::Forbidden(
            "cookie-authenticated WebSocket requires a valid Origin header",
        ));
    };
    if origins.next().is_some() {
        return Err(OwnerError::Forbidden(
            "multiple Origin headers are not permitted on WebSocket upgrade",
        ));
    }
    let raw_origin = first
        .to_str()
        .map_err(|_| OwnerError::Forbidden("invalid WebSocket Origin header"))?;
    let canonical = canonicalize_strict_origin(raw_origin)
        .ok_or(OwnerError::Forbidden("invalid WebSocket Origin header"))?;
    let permitted = allowed_origins
        .iter()
        .filter_map(|configured| canonicalize_strict_origin(configured))
        .any(|allowed| allowed == canonical);
    if !permitted {
        return Err(OwnerError::Forbidden(
            "WebSocket Origin is not permitted by server CORS policy",
        ));
    }
    Ok(())
}

fn no_store_sse(
    sse: Sse<impl futures_util::Stream<Item = Result<SseEvent, Infallible>> + Send + 'static>,
) -> Response {
    let mut response = sse
        .keep_alive(
            KeepAlive::new()
                .interval(Duration::from_secs(15))
                .text("keepalive"),
        )
        .into_response();
    let headers = response.headers_mut();
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(PRAGMA, HeaderValue::from_static("no-cache"));
    headers.insert(
        HeaderName::from_static("x-accel-buffering"),
        HeaderValue::from_static("no"),
    );
    response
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
/// Dispatch's three runtimes, Active Projects with guardrail usage, and stage counts across the org.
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
        (status = 404, description = "Organization, product, project, or parent ticket not found", body = ErrorResponse),
        (status = 409, description = "Target product is archived or target project is completed or cancelled", body = ErrorResponse)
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
        (status = 409, description = "Parent product is archived or requested workflow transition violates domain rules", body = ErrorResponse)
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
        (status = 409, description = "Parent product is archived or workflow transition or completion gate rejected", body = ErrorResponse)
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

/// `DELETE /api/v1/tickets/{ticket_id}/stop` — clears a ticket halt control so new runs may start.
#[utoipa::path(
    delete,
    path = "/api/v1/tickets/{ticket_id}/stop",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("ticket_id" = TicketId, Path, description = "Target ticket identifier"),
        OrgScopeQuery
    ),
    responses(
        (status = 200, description = "Ticket halt control cleared", body = ResumeTicketResponse),
        (status = 400, description = "Invalid ticket identifier", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Ticket or organization not found", body = ErrorResponse),
        (status = 409, description = "Parent product is archived", body = ErrorResponse)
    )
)]
pub async fn resume_ticket(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let ticket_id = parse_ticket_id(path)?;
    let query = parse_query(query)?;
    let response = state
        .owner
        .resume_ticket(query.org_id.as_deref(), &ticket_id)
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `GET /api/v1/search` — searches tickets, projects, products, and agents within the organization.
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

// ---------------------------------------------------------------------------
// Decision Inbox Handlers (`/api/v1/inbox/*`)
// ---------------------------------------------------------------------------

/// `GET /api/v1/inbox` — lists human-action-only Decision Cards with structured metadata.
#[utoipa::path(
    get,
    path = "/api/v1/inbox",
    tag = "owner",
    security(
        ("owner_cookie" = []),
        ("owner_bearer" = [])
    ),
    params(InboxListQuery),
    responses(
        (status = 200, description = "Filtered Decision Inbox cards", body = InboxListResponse),
        (status = 400, description = "Invalid inbox filter parameters", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 404, description = "Requested organization not found", body = ErrorResponse)
    )
)]
pub async fn list_inbox(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    query: Result<Query<InboxListQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let query = parse_query(query)?;
    let response = state.owner.list_inbox(query).await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `POST /api/v1/inbox/{card_id}/resolve` — resolves a pending Decision Card atomically with
/// linked pending questions and blocked tickets (`409` if already resolved).
#[utoipa::path(
    post,
    path = "/api/v1/inbox/{card_id}/resolve",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("card_id" = DecisionCardId, Path, description = "Decision card identifier to resolve"),
        OrgScopeQuery
    ),
    request_body = ResolveInboxCardRequest,
    responses(
        (status = 200, description = "Decision card resolved atomically", body = ResolveInboxCardResponse),
        (status = 400, description = "Invalid resolution payload or unselected alternative option", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Decision card or organization not found", body = ErrorResponse),
        (status = 409, description = "Decision card is already resolved", body = ErrorResponse)
    )
)]
pub async fn resolve_inbox_card(
    State(state): State<AppState>,
    owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
    payload: Result<Json<ResolveInboxCardRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let card_id = parse_card_id(path)?;
    let query = parse_query(query)?;
    let body = parse_json(payload)?;
    let mut response = state
        .owner
        .resolve_inbox_card(&owner, query.org_id.as_deref(), &card_id, body)
        .await?;
    match state
        .owner
        .backend()
        .get_decision_card_record(&response.card.org_id, &card_id)
        .await
    {
        Ok(Some(resolved_record)) => {
            if !resolved_record.card.is_pending() {
                let operator_id = owner
                    .email
                    .as_deref()
                    .unwrap_or(owner.subject.as_str())
                    .trim();
                super::questions::sync_question_on_decision_card_resolved(
                    &state.owner,
                    &state.comms_runtime,
                    if operator_id.is_empty() {
                        "owner"
                    } else {
                        operator_id
                    },
                    &resolved_record,
                )
                .await;
            }
            state
                .chat_runtime
                .on_decision_card_resolved(&state.owner, &resolved_record)
                .await;
            let delivered = state
                .comms_runtime
                .on_decision_card_resolved(
                    &state.owner,
                    &state.auth,
                    &state.ai_chat,
                    &state.chat_runtime,
                    &state.hosts,
                    &resolved_record,
                )
                .await;
            response.comms_room_delivered = delivered;
        }
        Ok(None) | Err(_) => {
            if response.card.comms_room_id.is_some() {
                response.comms_room_delivered = Some(false);
            }
        }
    }
    Ok(no_store_json(StatusCode::OK, response))
}

// ---------------------------------------------------------------------------
// Agents & Teams Handlers (`/api/v1/agents*`)
// ---------------------------------------------------------------------------

async fn enrich_agent_details_with_hosts(
    state: &AppState,
    org_id: &OrgId,
    agents: &mut [OwnerAgentDetail],
) {
    if agents.is_empty() {
        return;
    }
    let Ok(domain_agents) = state.owner.backend().list_agents_for_org(org_id).await else {
        return;
    };
    let summaries = state
        .hosts
        .build_agent_host_and_auth_summaries(&state.owner, org_id, &domain_agents)
        .await;
    for detail in agents.iter_mut() {
        if let Some(summary) = summaries.get(&detail.id) {
            detail.host_id = Some(summary.host_id.clone());
            detail.host_name = Some(summary.host_name.clone());
            detail.host_kind = Some(summary.host_kind);
            detail.host_status = Some(summary.host_status);
            detail.harness_auth_status = Some(summary.harness_auth_status);
            detail.harness_account_hint = summary.harness_account_hint.clone();
        }
    }
}

/// `GET /api/v1/agents` — returns org team hierarchy, persistent agent roster across the three
/// supported runtimes, active execution pulse, and non-secret worker token metadata.
#[utoipa::path(
    get,
    path = "/api/v1/agents",
    tag = "owner",
    security(
        ("owner_cookie" = []),
        ("owner_bearer" = [])
    ),
    params(OrgScopeQuery),
    responses(
        (status = 200, description = "Organization teams and persistent agent roster", body = AgentsTeamsResponse),
        (status = 400, description = "Invalid organization query parameter", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 404, description = "Requested organization not found", body = ErrorResponse)
    )
)]
pub async fn list_agents_and_teams(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let query = parse_query(query)?;
    let mut response = state
        .owner
        .list_agents_and_teams(&state.auth, query.org_id.as_deref())
        .await?;
    if let Some(ref org_id) = response.org_id {
        enrich_agent_details_with_hosts(&state, org_id, &mut response.agents).await;
    }
    Ok(no_store_json(StatusCode::OK, response))
}

/// `POST /api/v1/agents` — creates a persistent agent in the organization roster with an explicit
/// hire-time `chat_autonomy_mode` ceiling (`plan_read_only`, `approval_required`, or `auto_edit`).
#[utoipa::path(
    post,
    path = "/api/v1/agents",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    request_body = CreateAgentRequest,
    responses(
        (status = 201, description = "Created persistent agent roster entry", body = OwnerAgentDetail),
        (status = 400, description = "Invalid agent attributes or request body", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Organization, team, or reporting manager not found", body = ErrorResponse),
        (status = 409, description = "Agent conflict or roster invariant violation", body = ErrorResponse)
    )
)]
pub async fn create_agent(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    payload: Result<Json<CreateAgentRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let body = parse_json(payload)?;
    let mut response = state.owner.create_agent(&state.auth, body).await?;
    let org_id = response.org_id.clone();
    enrich_agent_details_with_hosts(&state, &org_id, std::slice::from_mut(&mut response)).await;
    Ok(no_store_json(StatusCode::CREATED, response))
}

/// `PATCH /api/v1/agents/{agent_id}` — updates an agent's runtime kind (`codex`, `cursor_cloud`,
/// or `antigravity`), optional host binding, availability status, and model/profile metadata.
#[utoipa::path(
    patch,
    path = "/api/v1/agents/{agent_id}",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("agent_id" = AgentId, Path, description = "Agent identifier to update"),
        OrgScopeQuery
    ),
    request_body = UpdateAgentConfigRequest,
    responses(
        (status = 200, description = "Updated agent roster record", body = OwnerAgentDetail),
        (status = 400, description = "Invalid agent configuration payload", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Agent or organization not found", body = ErrorResponse),
        (status = 409, description = "Cannot change runtime or host while agent holds an active execution", body = ErrorResponse)
    )
)]
pub async fn update_agent_config(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
    payload: Result<Json<UpdateAgentConfigRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let agent_id = parse_agent_id(path)?;
    let query = parse_query(query)?;
    let body = parse_json(payload)?;
    let may_change_binding =
        body.runtime_kind.is_some() || body.host_id.is_some() || body.clear_host_id;
    let _agent_lock_guard = if may_change_binding {
        let lock = state.hosts.lock_for_agent(&agent_id);
        Some(lock.lock_owned().await)
    } else {
        None
    };
    let prev_binding: Option<(
        dispatch_core::RuntimeKind,
        dispatch_core::HostId,
        dispatch_core::AgentStatus,
    )> = if let Ok(Some((resolved_org, _))) = state.owner.resolve_org(query.org_id.as_deref()).await
    {
        state
            .owner
            .backend()
            .get_agent(&resolved_org, &agent_id)
            .await
            .ok()
            .flatten()
            .map(|a| {
                (
                    a.runtime(),
                    crate::hosts::effective_agent_host_id(&a),
                    a.status(),
                )
            })
    } else {
        None
    };
    let mut response = state
        .owner
        .update_agent_config(&state.auth, query.org_id.as_deref(), &agent_id, body)
        .await?;
    let next_host_id = response
        .host_id
        .clone()
        .unwrap_or_else(dispatch_core::HostId::local);
    let runtime_changed = prev_binding
        .as_ref()
        .is_some_and(|(prev_rt, _, _)| *prev_rt != response.runtime);
    let host_changed = prev_binding
        .as_ref()
        .is_some_and(|(_, prev_host, _)| *prev_host != next_host_id);
    let binding_changed = runtime_changed || host_changed;
    let host_or_status_changed = prev_binding.is_some_and(|(_, prev_host, prev_status)| {
        prev_host != next_host_id || prev_status != response.status.into()
    });
    if binding_changed {
        if _agent_lock_guard.is_some() {
            state.hosts.cleanup_agent_runtime_locked(&agent_id).await;
        } else {
            state.hosts.cleanup_agent_runtime(&agent_id).await;
        }
    } else if dispatch_core::AgentStatus::from(response.status)
        == dispatch_core::AgentStatus::Disabled
    {
        state
            .hosts
            .evict_local_acp_providers_for_agent(&agent_id)
            .await;
    }
    drop(_agent_lock_guard);
    let org_id = response.org_id.clone();
    if host_changed && !runtime_changed {
        // Best-effort read-only auth probe on the newly assigned host's isolated home (identical
        // to `POST /api/v1/agents/{agent_id}/auth/test`) so moving back to a host where this
        // agent already has valid local CLI credentials restores `Connected` automatically
        // without copying or sharing credentials across hosts or agents.
        // Spawn onto a background task and wait up to 5s via oneshot without aborting on timeout
        // so slower remote probes still finish persisting `Connected` (stale writes are already
        // guarded inside `test_agent_auth` via `mutation_epoch` / `probe_epoch`).
        let hosts = state.hosts.clone();
        let owner = state.owner.clone();
        let probe_org = org_id.as_str().to_string();
        let probe_agent = agent_id.clone();
        let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
        tokio::spawn(async move {
            let _ = hosts
                .test_agent_auth(&owner, Some(probe_org.as_str()), &probe_agent)
                .await;
            let _ = done_tx.send(());
        });
        let _ = tokio::time::timeout(std::time::Duration::from_secs(5), done_rx).await;
    }
    if host_or_status_changed {
        state
            .chat_runtime
            .notify_waiting_sessions_for_agent(&org_id, &agent_id);
    }
    enrich_agent_details_with_hosts(&state, &org_id, std::slice::from_mut(&mut response)).await;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `POST /api/v1/agents/{agent_id}/tokens/rotate` — revokes active worker tokens for the agent
/// and issues a fresh short-lived worker bearer token returned once with `Cache-Control: no-store`.
#[utoipa::path(
    post,
    path = "/api/v1/agents/{agent_id}/tokens/rotate",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("agent_id" = AgentId, Path, description = "Agent identifier whose worker token will be rotated"),
        OrgScopeQuery
    ),
    request_body = RotateAgentTokenRequest,
    responses(
        (status = 200, description = "Fresh worker bearer token issued once after revoking active tokens", body = RotateAgentTokenResponse),
        (status = 400, description = "Invalid token rotation parameters", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Agent or organization not found", body = ErrorResponse)
    )
)]
pub async fn rotate_agent_token(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
    payload: Result<Json<RotateAgentTokenRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let agent_id = parse_agent_id(path)?;
    let query = parse_query(query)?;
    let body = parse_json(payload)?;
    let response = state
        .owner
        .rotate_agent_token(&state.auth, query.org_id.as_deref(), &agent_id, body)
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `POST /api/v1/agents/roster-requests` — submits a roster change request (hire/promote/reassign/
/// retire) that surfaces as a human-action Decision Card in the Decision Inbox.
#[utoipa::path(
    post,
    path = "/api/v1/agents/roster-requests",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    request_body = CreateRosterRequest,
    responses(
        (status = 201, description = "Roster change Decision Card created in Inbox", body = CreateRosterRequestResponse),
        (status = 400, description = "Invalid roster change request payload", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Organization, product, team, or target agent not found", body = ErrorResponse),
        (status = 409, description = "Target product is archived or all organization products are archived", body = ErrorResponse)
    )
)]
pub async fn create_roster_request(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    payload: Result<Json<CreateRosterRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let body = parse_json(payload)?;
    let response = state.owner.create_roster_request(body).await?;
    Ok(no_store_json(StatusCode::CREATED, response))
}

// ---------------------------------------------------------------------------
// Projects & Routines Handlers (`/api/v1/projects*`, `/api/v1/routines*`)
// ---------------------------------------------------------------------------

/// `GET /api/v1/projects` — lists projects with scope inheritance, guardrail usage, ticket counts,
/// and active stop controls.
#[utoipa::path(
    get,
    path = "/api/v1/projects",
    tag = "owner",
    security(
        ("owner_cookie" = []),
        ("owner_bearer" = [])
    ),
    params(ProjectListQuery),
    responses(
        (status = 200, description = "Organization projects with scope inheritance and guardrail usage", body = ProjectListResponse),
        (status = 400, description = "Invalid project filter parameters", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 404, description = "Requested organization not found", body = ErrorResponse)
    )
)]
pub async fn list_projects(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    query: Result<Query<ProjectListQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let query = parse_query(query)?;
    let response = state.owner.list_projects(query).await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `POST /api/v1/projects` — creates a manual project validating scope narrowing and guardrail ceilings
/// against the parent product policy.
#[utoipa::path(
    post,
    path = "/api/v1/projects",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    request_body = CreateProjectRequest,
    responses(
        (status = 201, description = "Project created with validated policy scope", body = OwnerProjectDetail),
        (status = 400, description = "Invalid project payload or scope widening rejected", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Organization or product not found", body = ErrorResponse),
        (status = 409, description = "Target product is archived", body = ErrorResponse)
    )
)]
pub async fn create_project(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    payload: Result<Json<CreateProjectRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let body = parse_json(payload)?;
    let response = state.owner.create_project(body).await?;
    Ok(no_store_json(StatusCode::CREATED, response))
}

/// `POST /api/v1/projects/{project_id}/stop` — triggers `Stop Project` (`StopScope::Project`), propagating
/// cancellation atomically across all active executions under the project.
#[utoipa::path(
    post,
    path = "/api/v1/projects/{project_id}/stop",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("project_id" = ProjectId, Path, description = "Project identifier to stop"),
        OrgScopeQuery
    ),
    request_body = StopProjectRequest,
    responses(
        (status = 200, description = "Project stop control recorded and propagated", body = StopProjectResponse),
        (status = 400, description = "Invalid project identifier or stop reason", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Project or organization not found", body = ErrorResponse)
    )
)]
pub async fn stop_project(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
    payload: Result<Json<StopProjectRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let project_id = parse_project_id(path)?;
    let query = parse_query(query)?;
    let body = parse_json(payload)?;
    let response = state
        .owner
        .stop_project(query.org_id.as_deref(), &project_id, body)
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `DELETE /api/v1/projects/{project_id}/stop` — clears a project halt control so new runs may start.
#[utoipa::path(
    delete,
    path = "/api/v1/projects/{project_id}/stop",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("project_id" = ProjectId, Path, description = "Target project identifier"),
        OrgScopeQuery
    ),
    responses(
        (status = 200, description = "Project halt control cleared", body = ResumeProjectResponse),
        (status = 400, description = "Invalid project identifier", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Project or organization not found", body = ErrorResponse),
        (status = 409, description = "Parent product is archived", body = ErrorResponse)
    )
)]
pub async fn resume_project(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let project_id = parse_project_id(path)?;
    let query = parse_query(query)?;
    let response = state
        .owner
        .resume_project(query.org_id.as_deref(), &project_id)
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `GET /api/v1/routines` — lists recurring schedule routines for the organization.
#[utoipa::path(
    get,
    path = "/api/v1/routines",
    tag = "owner",
    security(
        ("owner_cookie" = []),
        ("owner_bearer" = [])
    ),
    params(OrgScopeQuery),
    responses(
        (status = 200, description = "Recurring schedule routines", body = RoutineListResponse),
        (status = 400, description = "Invalid organization query parameter", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 404, description = "Requested organization not found", body = ErrorResponse)
    )
)]
pub async fn list_routines(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let query = parse_query(query)?;
    let response = state.owner.list_routines(query.org_id.as_deref()).await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `POST /api/v1/routines` — creates a recurring schedule routine validating cron expression and
/// organization-scoped references.
#[utoipa::path(
    post,
    path = "/api/v1/routines",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    request_body = CreateRoutineRequest,
    responses(
        (status = 201, description = "Recurring routine created", body = OwnerRoutineItem),
        (status = 400, description = "Invalid cron expression or routine payload", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Organization, product, or project not found", body = ErrorResponse),
        (status = 409, description = "Target product is archived or routine references a completed or cancelled project", body = ErrorResponse)
    )
)]
pub async fn create_routine(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    payload: Result<Json<CreateRoutineRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let body = parse_json(payload)?;
    let response = state.owner.create_routine(body).await?;
    Ok(no_store_json(StatusCode::CREATED, response))
}

/// `PATCH /api/v1/routines/{routine_id}` — updates or pauses/resumes a recurring routine.
#[utoipa::path(
    patch,
    path = "/api/v1/routines/{routine_id}",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("routine_id" = String, Path, description = "Routine identifier to update"),
        OrgScopeQuery
    ),
    request_body = UpdateRoutineRequest,
    responses(
        (status = 200, description = "Updated routine", body = OwnerRoutineItem),
        (status = 400, description = "Invalid cron expression or update payload", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Routine, project, or organization not found", body = ErrorResponse),
        (status = 409, description = "Parent product is archived or routine references a completed or cancelled project", body = ErrorResponse)
    )
)]
pub async fn update_routine(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
    payload: Result<Json<UpdateRoutineRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let routine_id = parse_routine_id(path)?;
    let query = parse_query(query)?;
    let body = parse_json(payload)?;
    let response = state
        .owner
        .update_routine(query.org_id.as_deref(), &routine_id, body)
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

// ---------------------------------------------------------------------------
// Products & Settings Handlers (`/api/v1/products*`, `/api/v1/settings*`)
// ---------------------------------------------------------------------------

/// `GET /api/v1/products` — lists first-class products with identity, work rollups, and attached
/// safety policy settings.
#[utoipa::path(
    get,
    path = "/api/v1/products",
    tag = "owner",
    security(
        ("owner_cookie" = []),
        ("owner_bearer" = [])
    ),
    params(OrgScopeQuery),
    responses(
        (status = 200, description = "Organization products with rollups and attached safety policies", body = ProductListResponse),
        (status = 400, description = "Invalid organization query parameter", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 404, description = "Requested organization not found", body = ErrorResponse)
    )
)]
pub async fn list_products(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let query = parse_query(query)?;
    let response = state.owner.list_products(query.org_id.as_deref()).await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `POST /api/v1/products` — creates a first-class product with optional initial safety policy
/// overrides (defaulting to an empty policy scope and server default guardrails).
#[utoipa::path(
    post,
    path = "/api/v1/products",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    request_body = CreateProductRequest,
    responses(
        (status = 201, description = "Product created with initial attached safety policy", body = OwnerProductDetail),
        (status = 400, description = "Invalid product name, slug, description, or initial policy payload", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Organization not found", body = ErrorResponse),
        (status = 409, description = "A product with the same slug already exists in the organization", body = ErrorResponse)
    )
)]
pub async fn create_product(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    payload: Result<Json<CreateProductRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let body = parse_json(payload)?;
    let response = state.owner.create_product(body).await?;
    Ok(no_store_json(StatusCode::CREATED, response))
}

/// `PATCH /api/v1/products/{product_id}` — updates a product's identity (`name`, `description`)
/// and lifecycle `status` (`active`, `paused`, `archived`), refusing archive while projects or
/// tickets have active or held executions.
#[utoipa::path(
    patch,
    path = "/api/v1/products/{product_id}",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("product_id" = ProductId, Path, description = "Product identifier to update"),
        OrgScopeQuery
    ),
    request_body = UpdateProductRequest,
    responses(
        (status = 200, description = "Updated product", body = OwnerProductDetail),
        (status = 400, description = "Invalid product name or description", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Product or organization not found", body = ErrorResponse),
        (status = 409, description = "Cannot archive a product while active or held executions exist", body = ErrorResponse)
    )
)]
pub async fn update_product(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
    payload: Result<Json<UpdateProductRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let product_id = parse_product_id(path)?;
    let query = parse_query(query)?;
    let body = parse_json(payload)?;
    let response = state
        .owner
        .update_product(query.org_id.as_deref(), &product_id, body)
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `PATCH /api/v1/products/{product_id}/policy` — updates a product's safety policy, guardrails,
/// and generic per-repo auto-merge opt-in flags without stranding child project scopes.
#[utoipa::path(
    patch,
    path = "/api/v1/products/{product_id}/policy",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("product_id" = ProductId, Path, description = "Product identifier whose policy will be updated"),
        OrgScopeQuery
    ),
    request_body = UpdateProductPolicyRequest,
    responses(
        (status = 200, description = "Updated product scope policy", body = OwnerProductDetail),
        (status = 400, description = "Invalid policy repositories, environments, or auto-merge subset", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Product or organization not found", body = ErrorResponse),
        (status = 409, description = "Product is archived or policy narrowing would invalidate existing child project scopes", body = ErrorResponse)
    )
)]
pub async fn update_product_policy(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
    payload: Result<Json<UpdateProductPolicyRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let product_id = parse_product_id(path)?;
    let query = parse_query(query)?;
    let body = parse_json(payload)?;
    let response = state
        .owner
        .update_product_policy(query.org_id.as_deref(), &product_id, body)
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `GET /api/v1/settings` — returns secret-free OIDC status, default guardrails, writing pipeline
/// status, and per-Linear-team 6-stage mappings.
#[utoipa::path(
    get,
    path = "/api/v1/settings",
    tag = "owner",
    security(
        ("owner_cookie" = []),
        ("owner_bearer" = [])
    ),
    params(OrgScopeQuery),
    responses(
        (status = 200, description = "Owner workspace settings and Linear status mappings", body = OwnerSettingsResponse),
        (status = 400, description = "Invalid organization query parameter", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 404, description = "Requested organization not found", body = ErrorResponse)
    )
)]
pub async fn get_settings(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let query = parse_query(query)?;
    let response = state
        .owner
        .get_settings(state.writing_pipeline.as_deref(), query.org_id.as_deref())
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `PATCH /api/v1/settings/linear-mappings/{team_id}` — atomically replaces a team's canonical
/// 6-stage Linear workflow state mappings.
#[utoipa::path(
    patch,
    path = "/api/v1/settings/linear-mappings/{team_id}",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("team_id" = TeamId, Path, description = "Team identifier whose Linear status mappings will be updated"),
        OrgScopeQuery
    ),
    request_body = UpdateLinearMappingsRequest,
    responses(
        (status = 200, description = "Updated team Linear workflow state mappings", body = TeamLinearMappingsItem),
        (status = 400, description = "Invalid or duplicate Linear status mappings", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Team or organization not found", body = ErrorResponse)
    )
)]
pub async fn update_linear_mappings(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
    payload: Result<Json<UpdateLinearMappingsRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let team_id = parse_team_id(path)?;
    let query = parse_query(query)?;
    let body = parse_json(payload)?;
    let response = state
        .owner
        .update_linear_mappings(query.org_id.as_deref(), &team_id, body)
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

// ---------------------------------------------------------------------------
// Workspace AI Assistant Handler (`/api/v1/ai/chat`)
// ---------------------------------------------------------------------------

/// `POST /api/v1/ai/chat` — owner-authenticated contextual workspace assistant backed by a
/// sandboxed pluggable harness with secret redaction and honest fail-open status.
#[utoipa::path(
    post,
    path = "/api/v1/ai/chat",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    request_body = WorkspaceAiChatRequest,
    responses(
        (status = 200, description = "Grounded secret-free AI assistant response or honest unconfigured/unavailable status", body = WorkspaceAiChatResponse),
        (status = 400, description = "Invalid chat message or history payload", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Requested organization not found", body = ErrorResponse)
    )
)]
pub async fn workspace_ai_chat(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    payload: Result<Json<WorkspaceAiChatRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let body = parse_json(payload)?;
    let response = state.owner.workspace_ai_chat(&state.ai_chat, body).await?;
    Ok(no_store_json(StatusCode::OK, response))
}

// ---------------------------------------------------------------------------
// Interactive Agent Chat Session Handlers (`/api/v1/chat/sessions*`)
// ---------------------------------------------------------------------------

/// `GET /api/v1/chat/sessions` — lists persistent interactive agent chat sessions ordered by
/// pinned first, then most recently active.
#[utoipa::path(
    get,
    path = "/api/v1/chat/sessions",
    tag = "owner",
    security(
        ("owner_cookie" = []),
        ("owner_bearer" = [])
    ),
    params(ChatSessionListQuery),
    responses(
        (status = 200, description = "Filtered interactive agent chat sessions", body = ChatSessionListResponse),
        (status = 400, description = "Invalid filter query parameters", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 404, description = "Requested organization not found", body = ErrorResponse)
    )
)]
pub async fn list_chat_sessions(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    query: Result<Query<ChatSessionListQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let query = parse_query(query)?;
    let mut response = state.owner.list_chat_sessions(query).await?;
    for session in &mut response.sessions {
        state.chat_runtime.enrich_session_summary(session);
    }
    Ok(no_store_json(StatusCode::OK, response))
}

/// `POST /api/v1/chat/sessions` — creates a persistent interactive chat session targeting an
/// attached roster agent with optional entity scoping and pinning.
#[utoipa::path(
    post,
    path = "/api/v1/chat/sessions",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    request_body = CreateChatSessionRequest,
    responses(
        (status = 201, description = "Created interactive agent chat session", body = AgentChatSessionDetailResponse),
        (status = 400, description = "Invalid scope binding, title, or request body", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed, autonomy escalation rejected, or repository disallowed by policy", body = ErrorResponse),
        (status = 404, description = "Organization, agent, or scoped entity not found", body = ErrorResponse),
        (status = 409, description = "Target product is archived, target agent is disabled, or entity hierarchy mismatches", body = ErrorResponse)
    )
)]
pub async fn create_chat_session(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    payload: Result<Json<CreateChatSessionRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let body = parse_json(payload)?;
    let response = state.owner.create_chat_session(body).await?;
    if let Ok(Some(rec)) = state
        .owner
        .backend()
        .get_chat_session(&response.session.org_id, &response.session.id)
        .await
    {
        state
            .chat_runtime
            .publish_session_lifecycle_event(&rec, "session_created");
    }
    Ok(no_store_json(StatusCode::CREATED, response))
}

/// `GET /api/v1/chat/sessions/{session_id}` — fetches a chat session's metadata and ordered
/// message transcript (`seq ASC`).
#[utoipa::path(
    get,
    path = "/api/v1/chat/sessions/{session_id}",
    tag = "owner",
    security(
        ("owner_cookie" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("session_id" = ChatSessionId, Path, description = "Interactive chat session identifier"),
        ChatSessionDetailQuery
    ),
    responses(
        (status = 200, description = "Interactive chat session detail and message transcript", body = AgentChatSessionDetailResponse),
        (status = 400, description = "Invalid session_id, org_id, or pagination parameter", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 404, description = "Chat session or organization not found", body = ErrorResponse)
    )
)]
pub async fn get_chat_session(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<ChatSessionDetailQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let session_id = parse_chat_session_id(path)?;
    let query = parse_query(query)?;
    let mut response = state
        .owner
        .get_chat_session(
            query.org_id.as_deref(),
            &session_id,
            query.limit,
            query.before_seq,
        )
        .await?;
    state
        .chat_runtime
        .enrich_session_summary(&mut response.session);
    Ok(no_store_json(StatusCode::OK, response))
}

/// `PATCH /api/v1/chat/sessions/{session_id}` — updates title, pinned state, and/or archived status
/// of an interactive agent chat session.
#[utoipa::path(
    patch,
    path = "/api/v1/chat/sessions/{session_id}",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("session_id" = ChatSessionId, Path, description = "Interactive chat session identifier"),
        OrgScopeQuery
    ),
    request_body = UpdateChatSessionRequest,
    responses(
        (status = 200, description = "Updated chat session summary", body = AgentChatSessionSummary),
        (status = 400, description = "Invalid session_id, title, or empty update payload", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed or autonomy override escalation rejected", body = ErrorResponse),
        (status = 404, description = "Chat session or organization not found", body = ErrorResponse),
        (status = 409, description = "Parent product is archived (only defensive archiving is permitted)", body = ErrorResponse)
    )
)]
pub async fn update_chat_session(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
    payload: Result<Json<UpdateChatSessionRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let session_id = parse_chat_session_id(path)?;
    let query = parse_query(query)?;
    let body = parse_json(payload)?;
    let autonomy_changed = body.autonomy_override.is_some() || body.clear_autonomy_override;
    let mut response = state
        .owner
        .update_chat_session(query.org_id.as_deref(), &session_id, body)
        .await?;
    if let Ok(Some(rec)) = state
        .owner
        .backend()
        .get_chat_session(&response.org_id, &response.id)
        .await
    {
        if rec.status.is_archived() || autonomy_changed {
            if rec.status.is_archived() {
                state
                    .chat_runtime
                    .notify_waiting_session(&rec.org_id, &rec.id);
            }
            state
                .chat_runtime
                .evict_session_runtime(&rec.org_id, &rec.id)
                .await;
            state
                .hosts
                .evict_session_for_agent(&state.owner, &rec.org_id, &rec.agent_id, &rec.id)
                .await;
        }
        state
            .chat_runtime
            .publish_session_lifecycle_event(&rec, "session_updated");
    }
    state.chat_runtime.enrich_session_summary(&mut response);
    Ok(no_store_json(StatusCode::OK, response))
}

/// `POST /api/v1/chat/sessions/{session_id}/messages` — durably appends an owner message, invokes
/// the sandboxed agent chat harness with grounded agent and entity context, and persists the
/// resulting agent reply or honest unavailable/error status.
#[utoipa::path(
    post,
    path = "/api/v1/chat/sessions/{session_id}/messages",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("session_id" = ChatSessionId, Path, description = "Interactive chat session identifier"),
        OrgScopeQuery
    ),
    request_body = PostChatMessageRequest,
    responses(
        (status = 200, description = "Persisted owner message, agent reply/status, and updated session summary", body = PostChatMessageResponse),
        (status = 400, description = "Invalid session_id or empty/oversized message content", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Chat session or organization not found", body = ErrorResponse),
        (status = 409, description = "Chat session is archived, parent product is archived, or target agent is disabled", body = ErrorResponse)
    )
)]
pub async fn post_chat_message(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
    payload: Result<Json<PostChatMessageRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let session_id = parse_chat_session_id(path)?;
    let query = parse_query(query)?;
    let body = parse_json(payload)?;
    let response = state
        .owner
        .post_chat_message(
            &state.ai_chat,
            &state.chat_runtime,
            query.org_id.as_deref(),
            &session_id,
            body,
        )
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

// ---------------------------------------------------------------------------
// Live Harness-Backed Chat Turn Runtime Handlers (`/api/v1/chat/*`)
// ---------------------------------------------------------------------------

/// `GET /api/v1/chat/providers` — lists registered chat `HarnessProvider` runtimes, configuration
/// status, model catalogs, and declared `HarnessCapabilities`.
#[utoipa::path(
    get,
    path = "/api/v1/chat/providers",
    tag = "owner",
    security(
        ("owner_cookie" = []),
        ("owner_bearer" = [])
    ),
    params(OrgScopeQuery),
    responses(
        (status = 200, description = "Registered chat harness providers and declared capabilities", body = ChatProvidersResponse),
        (status = 400, description = "Invalid org_id parameter", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 404, description = "Requested organization not found", body = ErrorResponse)
    )
)]
pub async fn list_chat_providers(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let query = parse_query(query)?;
    let response =
        if let Some((org_id, _)) = state.owner.resolve_org(query.org_id.as_deref()).await? {
            state.chat_runtime.list_providers_for_org(&org_id)
        } else if query.org_id.is_some() {
            return Err(OwnerError::NotFound("organization not found"));
        } else {
            state.chat_runtime.list_providers()
        };
    Ok(no_store_json(StatusCode::OK, response))
}

/// `POST /api/v1/chat/sessions/{session_id}/turns` — durably enqueues a `send` turn (or delivers
/// mid-turn `steer` guidance) and returns `202 Accepted` while server-owned workers execute turns
/// serially per session.
#[utoipa::path(
    post,
    path = "/api/v1/chat/sessions/{session_id}/turns",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("session_id" = ChatSessionId, Path, description = "Interactive chat session identifier"),
        OrgScopeQuery
    ),
    request_body = CreateChatTurnRequest,
    responses(
        (status = 202, description = "Durable chat turn accepted for execution", body = CreateChatTurnResponse),
        (status = 400, description = "Invalid session_id or message content", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Chat session or organization not found", body = ErrorResponse),
        (status = 409, description = "Archived session/product, disabled agent, or unsupported steer capability", body = ErrorResponse)
    )
)]
pub async fn create_chat_turn(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
    payload: Result<Json<CreateChatTurnRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let session_id = parse_chat_session_id(path)?;
    let query = parse_query(query)?;
    let body = parse_json(payload)?;
    let response = state
        .chat_runtime
        .submit_turn(
            &state.owner,
            &state.auth,
            &state.ai_chat,
            query.org_id.as_deref(),
            &session_id,
            body,
        )
        .await?;
    Ok(no_store_json(StatusCode::ACCEPTED, response))
}

/// `GET /api/v1/chat/sessions/{session_id}/turns` — lists durable turns (`turn_seq ASC`) with
/// lifecycle status and recorded Git checkpoint refs.
#[utoipa::path(
    get,
    path = "/api/v1/chat/sessions/{session_id}/turns",
    tag = "owner",
    security(
        ("owner_cookie" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("session_id" = ChatSessionId, Path, description = "Interactive chat session identifier"),
        ChatTurnListQuery
    ),
    responses(
        (status = 200, description = "Ordered durable chat turns for the session", body = ChatTurnListResponse),
        (status = 400, description = "Invalid session_id, org_id, or pagination parameter", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 404, description = "Chat session or organization not found", body = ErrorResponse)
    )
)]
pub async fn list_chat_turns(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<ChatTurnListQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let session_id = parse_chat_session_id(path)?;
    let query = parse_query(query)?;
    let response = state
        .chat_runtime
        .list_turns(
            &state.owner,
            query.org_id.as_deref(),
            &session_id,
            query.limit,
            query.before_turn_seq,
        )
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `POST /api/v1/chat/sessions/{session_id}/turns/{turn_id}/interrupt` — gracefully interrupts a
/// `queued` or `running` turn, preserving any redacted partial output and advancing the queue.
#[utoipa::path(
    post,
    path = "/api/v1/chat/sessions/{session_id}/turns/{turn_id}/interrupt",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("session_id" = ChatSessionId, Path, description = "Interactive chat session identifier"),
        ("turn_id" = ChatTurnId, Path, description = "Chat turn identifier to interrupt"),
        OrgScopeQuery
    ),
    request_body(content = Option<InterruptChatTurnRequest>, description = "Optional interrupt reason"),
    responses(
        (status = 200, description = "Chat turn interrupted or interrupt requested", body = InterruptChatTurnResponse),
        (status = 400, description = "Invalid path or body payload", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Chat session, turn, or organization not found", body = ErrorResponse),
        (status = 409, description = "Chat turn is already terminal", body = ErrorResponse)
    )
)]
pub async fn interrupt_chat_turn(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<(String, String)>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
    body: Bytes,
) -> Result<Response, OwnerError> {
    let (session_id, turn_id) = parse_chat_session_and_turn_id(path)?;
    let query = parse_query(query)?;
    let body: InterruptChatTurnRequest = parse_optional_json_bytes(&body)?;
    let response = state
        .chat_runtime
        .interrupt_turn(
            &state.owner,
            &state.ai_chat,
            query.org_id.as_deref(),
            &session_id,
            &turn_id,
            body,
        )
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `POST /api/v1/chat/sessions/{session_id}/turns/{turn_id}/steer` — delivers mid-turn guidance to
/// an actively running turn when the runtime provider declares `supports_steer`.
#[utoipa::path(
    post,
    path = "/api/v1/chat/sessions/{session_id}/turns/{turn_id}/steer",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("session_id" = ChatSessionId, Path, description = "Interactive chat session identifier"),
        ("turn_id" = ChatTurnId, Path, description = "Running chat turn identifier to steer"),
        OrgScopeQuery
    ),
    request_body = SteerChatTurnRequest,
    responses(
        (status = 200, description = "Mid-turn steering guidance delivered", body = SteerChatTurnResponse),
        (status = 400, description = "Invalid steer content or parameters", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Chat session, turn, or organization not found", body = ErrorResponse),
        (status = 409, description = "Turn is not running or provider does not support mid-turn steer", body = ErrorResponse)
    )
)]
pub async fn steer_chat_turn(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<(String, String)>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
    payload: Result<Json<SteerChatTurnRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let (session_id, turn_id) = parse_chat_session_and_turn_id(path)?;
    let query = parse_query(query)?;
    let body = parse_json(payload)?;
    let response = state
        .chat_runtime
        .steer_turn(
            &state.owner,
            &state.ai_chat,
            query.org_id.as_deref(),
            &session_id,
            &turn_id,
            body,
        )
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `POST /api/v1/chat/sessions/{session_id}/approvals/{decision_card_id}/resolve` — resolves a
/// live chat approval request (either session-scoped workspace approval or Decision Inbox card
/// linked to the session), waking any paused harness turn.
#[utoipa::path(
    post,
    path = "/api/v1/chat/sessions/{session_id}/approvals/{decision_card_id}/resolve",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("session_id" = ChatSessionId, Path, description = "Interactive chat session identifier"),
        ("decision_card_id" = DecisionCardId, Path, description = "Pending approval or decision card identifier"),
        OrgScopeQuery
    ),
    request_body = ResolveChatApprovalRequest,
    responses(
        (status = 200, description = "Chat approval resolved", body = ResolveChatApprovalResponse),
        (status = 400, description = "Invalid path, query, or request body", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Chat session, approval request, or organization not found", body = ErrorResponse),
        (status = 409, description = "Approval request has already been resolved", body = ErrorResponse)
    )
)]
pub async fn resolve_chat_approval(
    State(state): State<AppState>,
    owner: OwnerPrincipal,
    path: Result<Path<(String, String)>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
    payload: Result<Json<ResolveChatApprovalRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let (session_id, decision_card_id) = parse_chat_session_and_card_id(path)?;
    let query = parse_query(query)?;
    let body = parse_json(payload)?;
    let response = state
        .chat_runtime
        .resolve_chat_approval(
            &state.owner,
            &state.ai_chat,
            &owner,
            query.org_id.as_deref(),
            &session_id,
            &decision_card_id,
            body,
        )
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `GET /api/v1/chat/sessions/{session_id}/events` — returns persisted ordered chat events with
/// `seq > since_seq` for JSON catch-up replay.
#[utoipa::path(
    get,
    path = "/api/v1/chat/sessions/{session_id}/events",
    tag = "owner",
    security(
        ("owner_cookie" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("session_id" = ChatSessionId, Path, description = "Interactive chat session identifier"),
        ChatEventsListQuery
    ),
    responses(
        (status = 200, description = "Ordered chat events since the requested sequence", body = ChatEventsListResponse),
        (status = 400, description = "Invalid session_id or since_seq parameter", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 404, description = "Chat session or organization not found", body = ErrorResponse)
    )
)]
pub async fn list_chat_events(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<ChatEventsListQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let session_id = parse_chat_session_id(path)?;
    let query = parse_query(query)?;
    let since_seq = query.since_seq.unwrap_or(0);
    let exclude_deltas = query.exclude_deltas.unwrap_or(false);
    let response = state
        .chat_runtime
        .list_events(
            &state.owner,
            query.org_id.as_deref(),
            &session_id,
            since_seq,
            exclude_deltas,
        )
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `GET /api/v1/chat/sessions/{session_id}/stream` — live Server-Sent Events (SSE) stream replaying
/// persisted events with `seq > since_seq` and tailing live turn events with keepalive heartbeats.
#[utoipa::path(
    get,
    path = "/api/v1/chat/sessions/{session_id}/stream",
    tag = "owner",
    security(
        ("owner_cookie" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("session_id" = ChatSessionId, Path, description = "Interactive chat session identifier"),
        ChatEventsQuery
    ),
    responses(
        (status = 200, description = "Live SSE stream of ordered AgentChatEventItem payloads", content_type = "text/event-stream"),
        (status = 400, description = "Invalid session_id, since_seq, or Last-Event-ID parameter", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 404, description = "Chat session or organization not found", body = ErrorResponse),
        (status = 503, description = "Live chat stream capacity exceeded", body = ErrorResponse)
    )
)]
pub async fn stream_chat_session_events(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    headers: HeaderMap,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<ChatEventsQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let session_id = parse_chat_session_id(path)?;
    let query = parse_query(query)?;
    let query_since = query.since_seq.unwrap_or(0);
    if query_since < 0 {
        return Err(OwnerError::BadRequest("since_seq must be non-negative"));
    }
    let header_since = parse_last_event_id_header(&headers)?;
    let since_seq = match header_since {
        Some(h) => query_since.max(h),
        None => query_since,
    };
    let Some((org_id, _)) = state.owner.resolve_org(query.org_id.as_deref()).await? else {
        return Err(OwnerError::NotFound("chat session not found"));
    };
    if state
        .owner
        .backend()
        .get_chat_session(&org_id, &session_id)
        .await?
        .is_none()
    {
        return Err(OwnerError::NotFound("chat session not found"));
    }

    let stream_permit = state.chat_runtime.try_acquire_stream_permit()?;
    // Subscribe BEFORE loading backlog to guarantee zero missed events during handoff.
    let mut live_rx = state.chat_runtime.subscribe_session(&org_id, &session_id);
    let backlog = state
        .owner
        .backend()
        .list_chat_events_since(&org_id, &session_id, since_seq)
        .await?;

    let (tx, rx) = mpsc::channel::<Result<SseEvent, Infallible>>(64);
    let backend = std::sync::Arc::clone(state.owner.backend());
    let task_org = org_id.clone();
    let task_sid = session_id.clone();

    state.spawn_sse(async move {
        let _permit = stream_permit;
        let mut last_sent = since_seq;
        for rec in backlog {
            let item = format_chat_event(rec);
            if item.seq > last_sent {
                last_sent = item.seq;
                if let Ok(ev) = SseEvent::default()
                    .id(item.seq.to_string())
                    .event(item.event_type.clone())
                    .json_data(&item)
                    && tx.send(Ok(ev)).await.is_err()
                {
                    return;
                }
            }
        }
        loop {
            let recv = tokio::select! {
                _ = tx.closed() => break,
                res = live_rx.recv() => res,
            };
            match recv {
                Ok(item) => {
                    if item.seq <= last_sent {
                        continue;
                    }
                    // If a concurrent publisher delivered a higher seq first, catch up any
                    // missing lower-seq rows from DB before advancing `last_sent`.
                    if item.seq > last_sent + 1 {
                        let Ok(catchup) = backend
                            .list_chat_events_since(&task_org, &task_sid, last_sent)
                            .await
                        else {
                            break;
                        };
                        for rec in catchup {
                            let ev_item = format_chat_event(rec);
                            if ev_item.seq > last_sent {
                                last_sent = ev_item.seq;
                                if let Ok(ev) = SseEvent::default()
                                    .id(ev_item.seq.to_string())
                                    .event(ev_item.event_type.clone())
                                    .json_data(&ev_item)
                                    && tx.send(Ok(ev)).await.is_err()
                                {
                                    return;
                                }
                            }
                        }
                        if item.seq <= last_sent {
                            continue;
                        }
                    }
                    last_sent = item.seq;
                    if let Ok(ev) = SseEvent::default()
                        .id(item.seq.to_string())
                        .event(item.event_type.clone())
                        .json_data(&item)
                        && tx.send(Ok(ev)).await.is_err()
                    {
                        return;
                    }
                }
                Err(RecvError::Lagged(_)) => {
                    let Ok(catchup) = backend
                        .list_chat_events_since(&task_org, &task_sid, last_sent)
                        .await
                    else {
                        break;
                    };
                    for rec in catchup {
                        let item = format_chat_event(rec);
                        if item.seq > last_sent {
                            last_sent = item.seq;
                            if let Ok(ev) = SseEvent::default()
                                .id(item.seq.to_string())
                                .event(item.event_type.clone())
                                .json_data(&item)
                                && tx.send(Ok(ev)).await.is_err()
                            {
                                return;
                            }
                        }
                    }
                }
                Err(RecvError::Closed) => break,
            }
        }
    });

    let sse_stream = stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    });
    Ok(no_store_sse(Sse::new(sse_stream)))
}

/// `GET /api/v1/chat/sessions/{session_id}/ws` — authenticated WebSocket stream with identical
/// `since_seq` replay and live event frames as the SSE stream.
#[utoipa::path(
    get,
    path = "/api/v1/chat/sessions/{session_id}/ws",
    tag = "owner",
    security(
        ("owner_cookie" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("session_id" = ChatSessionId, Path, description = "Interactive chat session identifier"),
        ChatEventsQuery
    ),
    responses(
        (status = 101, description = "Switching Protocols to authenticated live chat WebSocket stream"),
        (status = 400, description = "Invalid session_id or since_seq parameter", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "Missing or disallowed Origin header on cookie-authenticated WebSocket upgrade", body = ErrorResponse),
        (status = 404, description = "Chat session or organization not found", body = ErrorResponse),
        (status = 503, description = "Live chat stream capacity exceeded", body = ErrorResponse)
    )
)]
pub async fn ws_chat_session_events(
    State(state): State<AppState>,
    owner: OwnerPrincipal,
    headers: HeaderMap,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<ChatEventsQuery>, QueryRejection>,
    ws: WebSocketUpgrade,
) -> Result<Response, OwnerError> {
    if owner.kind == SessionKind::WebCookie {
        let allowed_origins = state.auth.allowed_csrf_origins();
        verify_cookie_ws_origin(&headers, &allowed_origins)?;
    }

    let session_id = parse_chat_session_id(path)?;
    let query = parse_query(query)?;
    let since_seq = query.since_seq.unwrap_or(0);
    if since_seq < 0 {
        return Err(OwnerError::BadRequest("since_seq must be non-negative"));
    }
    let Some((org_id, _)) = state.owner.resolve_org(query.org_id.as_deref()).await? else {
        return Err(OwnerError::NotFound("chat session not found"));
    };
    if state
        .owner
        .backend()
        .get_chat_session(&org_id, &session_id)
        .await?
        .is_none()
    {
        return Err(OwnerError::NotFound("chat session not found"));
    }

    let stream_permit = state.chat_runtime.try_acquire_stream_permit()?;
    let live_rx = state.chat_runtime.subscribe_session(&org_id, &session_id);
    let backlog = state
        .owner
        .backend()
        .list_chat_events_since(&org_id, &session_id, since_seq)
        .await?;
    let backend = std::sync::Arc::clone(state.owner.backend());

    let mut shutdown = state.shutdown_tx.subscribe();
    let mut response = ws
        .max_message_size(4096)
        .on_upgrade(move |mut socket| async move {
            tokio::select! {
                biased;
                _ = shutdown.wait_for(|stop| *stop) => {}
                () = serve_chat_ws(
                    &mut socket,
                    backend,
                    org_id,
                    session_id,
                    since_seq,
                    backlog,
                    live_rx,
                    stream_permit,
                ) => return,
            }
            let _ =
                tokio::time::timeout(Duration::from_secs(3), socket.send(WsMessage::Close(None)))
                    .await;
        });
    let resp_headers = response.headers_mut();
    resp_headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp_headers.insert(PRAGMA, HeaderValue::from_static("no-cache"));
    Ok(response)
}

#[allow(clippy::too_many_arguments)]
async fn serve_chat_ws(
    socket: &mut WebSocket,
    backend: std::sync::Arc<dyn super::OwnerBackend>,
    org_id: OrgId,
    session_id: ChatSessionId,
    since_seq: i64,
    backlog: Vec<super::backend::AgentChatEventRecord>,
    mut live_rx: SessionBusSubscription,
    _permit: OwnedSemaphorePermit,
) {
    let mut last_sent = since_seq;
    for rec in backlog {
        let item = format_chat_event(rec);
        if item.seq > last_sent {
            last_sent = item.seq;
            if let Ok(json_str) = serde_json::to_string(&item)
                && socket.send(WsMessage::Text(json_str.into())).await.is_err()
            {
                return;
            }
        }
    }

    let mut ping_interval = tokio::time::interval(Duration::from_secs(20));
    ping_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Consume immediate initial tick so the first ping fires after 20 seconds.
    ping_interval.tick().await;

    loop {
        tokio::select! {
            _ = ping_interval.tick() => {
                if socket.send(WsMessage::Ping(Vec::new().into())).await.is_err() {
                    break;
                }
            }
            recv = live_rx.recv() => {
                match recv {
                    Ok(item) => {
                        if item.seq <= last_sent {
                            continue;
                        }
                        if item.seq > last_sent + 1 {
                            let Ok(catchup) = backend
                                .list_chat_events_since(&org_id, &session_id, last_sent)
                                .await
                            else {
                                break;
                            };
                            for rec in catchup {
                                let ev_item = format_chat_event(rec);
                                if ev_item.seq > last_sent {
                                    last_sent = ev_item.seq;
                                    if let Ok(json_str) = serde_json::to_string(&ev_item)
                                        && socket.send(WsMessage::Text(json_str.into())).await.is_err()
                                    {
                                        return;
                                    }
                                }
                            }
                            if item.seq <= last_sent {
                                continue;
                            }
                        }
                        last_sent = item.seq;
                        if let Ok(json_str) = serde_json::to_string(&item)
                            && socket.send(WsMessage::Text(json_str.into())).await.is_err()
                        {
                            return;
                        }
                    }
                    Err(RecvError::Lagged(_)) => {
                        let Ok(catchup) = backend
                            .list_chat_events_since(&org_id, &session_id, last_sent)
                            .await
                        else {
                            break;
                        };
                        for rec in catchup {
                            let item = format_chat_event(rec);
                            if item.seq > last_sent {
                                last_sent = item.seq;
                                if let Ok(json_str) = serde_json::to_string(&item)
                                    && socket.send(WsMessage::Text(json_str.into())).await.is_err()
                                {
                                    return;
                                }
                            }
                        }
                    }
                    Err(RecvError::Closed) => break,
                }
            }
            incoming = socket.recv() => {
                match incoming {
                    Some(Ok(WsMessage::Ping(payload))) => {
                        if socket.send(WsMessage::Pong(payload)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(WsMessage::Close(_))) | None => break,
                    Some(Err(_)) => break,
                    _ => {}
                }
            }
        }
    }
}

/// `GET /api/v1/chat/stream` — org-level live SSE feed emitting thread status, attention, and
/// unread sequence updates across the organization's chat sessions.
#[utoipa::path(
    get,
    path = "/api/v1/chat/stream",
    tag = "owner",
    security(
        ("owner_cookie" = []),
        ("owner_bearer" = [])
    ),
    params(OrgScopeQuery),
    responses(
        (status = 200, description = "Org-level live SSE feed of OrgChatStreamEvent updates", content_type = "text/event-stream"),
        (status = 400, description = "Invalid org_id parameter", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 404, description = "Requested organization not found", body = ErrorResponse),
        (status = 503, description = "Live chat stream capacity exceeded", body = ErrorResponse)
    )
)]
pub async fn stream_org_chat_events(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let query = parse_query(query)?;
    let Some((org_id, _)) = state.owner.resolve_org(query.org_id.as_deref()).await? else {
        return Err(OwnerError::NotFound("organization not found"));
    };

    let stream_permit = state.chat_runtime.try_acquire_stream_permit()?;
    let mut live_rx = state.chat_runtime.subscribe_org();
    let initial_sessions = state
        .owner
        .backend()
        .list_chat_sessions_for_org(&org_id)
        .await?;
    let initial_active_turns = state.owner.backend().list_active_chat_turns().await?;
    let backend = std::sync::Arc::clone(state.owner.backend());

    fn active_turns_by_session(
        org_id: &dispatch_core::OrgId,
        turns: &[super::backend::AgentChatTurnRecord],
    ) -> std::collections::HashMap<
        ChatSessionId,
        (
            dispatch_core::ChatTurnId,
            dispatch_core::ChatTurnStatus,
            Vec<dispatch_core::ChatTurnId>,
        ),
    > {
        let mut map: std::collections::HashMap<
            ChatSessionId,
            (
                dispatch_core::ChatTurnId,
                dispatch_core::ChatTurnStatus,
                Vec<dispatch_core::ChatTurnId>,
            ),
        > = std::collections::HashMap::new();
        for turn in turns {
            if turn.org_id != *org_id || !turn.status.is_active() {
                continue;
            }
            match map.get_mut(&turn.session_id) {
                Some((primary_id, primary_status, all_ids)) => {
                    all_ids.push(turn.id.clone());
                    // Prefer an actively Running turn as the primary turn_id/turn_status.
                    if *primary_status != dispatch_core::ChatTurnStatus::Running
                        && turn.status == dispatch_core::ChatTurnStatus::Running
                    {
                        *primary_id = turn.id.clone();
                        *primary_status = turn.status;
                    }
                }
                None => {
                    map.insert(
                        turn.session_id.clone(),
                        (turn.id.clone(), turn.status, vec![turn.id.clone()]),
                    );
                }
            }
        }
        map
    }

    let (tx, rx) = mpsc::channel::<Result<SseEvent, Infallible>>(64);
    let target_org = org_id.clone();
    state.spawn_sse(async move {
        let _permit = stream_permit;
        let initial_active_map = active_turns_by_session(&target_org, &initial_active_turns);
        for rec in initial_sessions {
            let (turn_id, turn_status, active_turn_ids) = initial_active_map
                .get(&rec.id)
                .map(|(tid, status, all)| (Some(tid.clone()), Some(*status), all.clone()))
                .unwrap_or((None, None, Vec::new()));
            let ev_payload = org_event_from_session_with_turns(
                &rec,
                "session_snapshot",
                turn_id,
                turn_status,
                active_turn_ids,
            );
            if let Ok(ev) = SseEvent::default()
                .event("session_snapshot")
                .json_data(&ev_payload)
                && tx.send(Ok(ev)).await.is_err()
            {
                return;
            }
        }
        loop {
            let recv = tokio::select! {
                _ = tx.closed() => break,
                res = live_rx.recv() => res,
            };
            match recv {
                Ok(update) => {
                    if update.org_id != target_org {
                        continue;
                    }
                    if let Ok(ev) = SseEvent::default()
                        .event(update.kind.clone())
                        .json_data(&update)
                        && tx.send(Ok(ev)).await.is_err()
                    {
                        return;
                    }
                }
                Err(RecvError::Lagged(_)) => {
                    let Ok(refreshed) = backend.list_chat_sessions_for_org(&target_org).await
                    else {
                        break;
                    };
                    let Ok(refreshed_turns) = backend.list_active_chat_turns().await else {
                        break;
                    };
                    let active_map = active_turns_by_session(&target_org, &refreshed_turns);
                    for rec in refreshed {
                        let (turn_id, turn_status, active_turn_ids) = active_map
                            .get(&rec.id)
                            .map(|(tid, status, all)| {
                                (Some(tid.clone()), Some(*status), all.clone())
                            })
                            .unwrap_or((None, None, Vec::new()));
                        let ev_payload = org_event_from_session_with_turns(
                            &rec,
                            "session_snapshot",
                            turn_id,
                            turn_status,
                            active_turn_ids,
                        );
                        if let Ok(ev) = SseEvent::default()
                            .event("session_snapshot")
                            .json_data(&ev_payload)
                            && tx.send(Ok(ev)).await.is_err()
                        {
                            return;
                        }
                    }
                }
                Err(RecvError::Closed) => break,
            }
        }
    });

    let sse_stream = stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    });
    Ok(no_store_sse(Sse::new(sse_stream)))
}

/// `POST /api/v1/chat/sessions/{session_id}/read` — advances `last_read_seq` monotonically and
/// clears `needs_attention` when caught up.
#[utoipa::path(
    post,
    path = "/api/v1/chat/sessions/{session_id}/read",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("session_id" = ChatSessionId, Path, description = "Interactive chat session identifier"),
        OrgScopeQuery
    ),
    request_body(content = Option<MarkChatSessionReadRequest>, description = "Optional explicit read_seq cursor"),
    responses(
        (status = 200, description = "Updated chat session read cursor and attention state", body = MarkChatSessionReadResponse),
        (status = 400, description = "Invalid session_id or read_seq parameter", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Chat session or organization not found", body = ErrorResponse)
    )
)]
pub async fn mark_chat_session_read(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
    body: Bytes,
) -> Result<Response, OwnerError> {
    let session_id = parse_chat_session_id(path)?;
    let query = parse_query(query)?;
    let body: MarkChatSessionReadRequest = parse_optional_json_bytes(&body)?;
    let response = state
        .chat_runtime
        .mark_session_read(&state.owner, query.org_id.as_deref(), &session_id, body)
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `GET /api/v1/chat/skills` — returns built-in chat slash commands and secret-free read-only
/// metadata discovered from installed `SKILL.md` frontmatter (prioritizing an active session's
/// isolated worktree when `session_id` is supplied).
#[utoipa::path(
    get,
    path = "/api/v1/chat/skills",
    tag = "owner",
    security(
        ("owner_cookie" = []),
        ("owner_bearer" = [])
    ),
    params(ChatSkillsQuery),
    responses(
        (status = 200, description = "Available chat slash commands and discovered skills", body = ChatSkillsCatalogResponse),
        (status = 400, description = "Invalid session_id or org_id parameter", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 404, description = "Chat session or organization not found", body = ErrorResponse)
    )
)]
pub async fn list_chat_skills(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    query: Result<Query<ChatSkillsQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let query = parse_query(query)?;
    let mut remote_target: Option<(dispatch_core::HostId, dispatch_core::AgentId)> = None;
    let mut local_agent_home: Option<std::path::PathBuf> = None;
    let session_worktree: Option<std::path::PathBuf> =
        if let Some(raw_sid) = query.session_id.as_deref() {
            let sid = ChatSessionId::new(raw_sid)
                .map_err(|_| OwnerError::BadRequest("invalid chat session_id"))?;
            let Some((org_id, _)) = state.owner.resolve_org(query.org_id.as_deref()).await? else {
                return Err(OwnerError::NotFound("chat session not found"));
            };
            let Some(session_rec) = state
                .owner
                .backend()
                .get_chat_session(&org_id, &sid)
                .await?
            else {
                return Err(OwnerError::NotFound("chat session not found"));
            };
            if let Ok(Some(agent)) = state
                .owner
                .backend()
                .get_agent(&org_id, &session_rec.agent_id)
                .await
            {
                let host_id = crate::hosts::effective_agent_host_id(&agent);
                if !host_id.is_local() {
                    remote_target = Some((host_id, agent.id().clone()));
                } else if let Ok(home) =
                    crate::hosts::agent_isolated_home_dir(state.hosts.data_dir(), agent.id())
                {
                    local_agent_home = Some(home);
                }
            }
            session_rec.worktree_path.map(std::path::PathBuf::from)
        } else {
            None
        };

    if let Some((host_id, agent_id)) = remote_target {
        let catalog = state
            .hosts
            .list_remote_skills(&host_id, &agent_id)
            .await
            .unwrap_or_else(super::skills::builtin_chat_skills_catalog);
        return Ok(no_store_json(StatusCode::OK, catalog));
    }

    let catalog = tokio::task::spawn_blocking(move || {
        super::skills::discover_chat_skills_catalog_for_agent_workspace(
            session_worktree.as_deref(),
            local_agent_home.as_deref(),
        )
    })
    .await
    .map_err(|_| OwnerError::Internal)?;
    Ok(no_store_json(StatusCode::OK, catalog))
}

/// `POST /api/v1/chat/sessions/{session_id}/compact` — compacts conversation context on an idle
/// active chat session and emits a durable `context_compacted` event.
#[utoipa::path(
    post,
    path = "/api/v1/chat/sessions/{session_id}/compact",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("session_id" = ChatSessionId, Path, description = "Interactive chat session identifier"),
        OrgScopeQuery
    ),
    responses(
        (status = 200, description = "Chat session context compacted", body = CompactChatSessionResponse),
        (status = 400, description = "Invalid session_id or org_id parameter", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Chat session or organization not found", body = ErrorResponse),
        (status = 409, description = "Session is archived or has an active running/queued turn", body = ErrorResponse)
    )
)]
pub async fn compact_chat_session(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let session_id = parse_chat_session_id(path)?;
    let query = parse_query(query)?;
    let response = state
        .chat_runtime
        .compact_session(&state.owner, query.org_id.as_deref(), &session_id)
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `GET /api/v1/chat/sessions/{session_id}/turns/{turn_id}/diff` — returns a bounded,
/// secret-redacted unified diff for a turn's hidden Git checkpoint vs its parent checkpoint/base.
#[utoipa::path(
    get,
    path = "/api/v1/chat/sessions/{session_id}/turns/{turn_id}/diff",
    tag = "owner",
    security(
        ("owner_cookie" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("session_id" = ChatSessionId, Path, description = "Interactive chat session identifier"),
        ("turn_id" = ChatTurnId, Path, description = "Chat turn identifier"),
        OrgScopeQuery
    ),
    responses(
        (status = 200, description = "Bounded, secret-redacted unified diff for the turn checkpoint", body = ChatTurnDiffResponse),
        (status = 400, description = "Invalid session_id or turn_id parameter", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 404, description = "Chat session, turn, or organization not found", body = ErrorResponse),
        (status = 409, description = "Session has no isolated worktree or turn has no recorded checkpoint", body = ErrorResponse)
    )
)]
pub async fn get_chat_turn_diff(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<(String, String)>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let (session_id, turn_id) = parse_chat_session_and_turn_id(path)?;
    let query = parse_query(query)?;
    let response = state
        .chat_runtime
        .get_turn_diff(
            &state.owner,
            &state.ai_chat,
            query.org_id.as_deref(),
            &session_id,
            &turn_id,
        )
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `POST /api/v1/chat/sessions/{session_id}/checkpoints/{turn_id}/rollback` — safely restores the
/// session's isolated Git worktree to the turn's hidden checkpoint ref, rejecting archived
/// products/sessions or active running turns with `409`, and persists an audit event.
#[utoipa::path(
    post,
    path = "/api/v1/chat/sessions/{session_id}/checkpoints/{turn_id}/rollback",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("session_id" = ChatSessionId, Path, description = "Interactive chat session identifier"),
        ("turn_id" = ChatTurnId, Path, description = "Chat turn identifier whose checkpoint will be restored"),
        OrgScopeQuery
    ),
    responses(
        (status = 200, description = "Session worktree rolled back to target checkpoint ref", body = RollbackChatCheckpointResponse),
        (status = 400, description = "Invalid session_id or turn_id parameter", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Chat session, turn, or organization not found", body = ErrorResponse),
        (status = 409, description = "Archived session/product, active running turn, or missing checkpoint", body = ErrorResponse)
    )
)]
pub async fn rollback_chat_checkpoint(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<(String, String)>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let (session_id, turn_id) = parse_chat_session_and_turn_id(path)?;
    let query = parse_query(query)?;
    let response = state
        .chat_runtime
        .rollback_checkpoint(&state.owner, query.org_id.as_deref(), &session_id, &turn_id)
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

// ---------------------------------------------------------------------------
// Runtime Provider Setup & Official Browser-OAuth Handlers (`/api/v1/providers*`)
// ---------------------------------------------------------------------------

/// `GET /api/v1/providers` — returns status, capabilities, and secret-free configuration for all
/// first-class runtimes (`codex`, `antigravity`, `cursor_cloud` / display name `Cursor`).
#[utoipa::path(
    get,
    path = "/api/v1/providers",
    tag = "owner",
    security(
        ("owner_cookie" = []),
        ("owner_bearer" = [])
    ),
    params(OrgScopeQuery),
    responses(
        (status = 200, description = "Secret-free runtime provider statuses and capabilities", body = RuntimeProvidersListResponse),
        (status = 400, description = "Invalid org_id parameter", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 404, description = "Organization not found", body = ErrorResponse)
    )
)]
pub async fn list_providers(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let query = parse_query(query)?;
    let response = state
        .providers
        .list_providers(&state.owner, &state.chat_runtime, query.org_id.as_deref())
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `PUT /api/v1/providers/{runtime_kind}` — updates runtime provider mode, non-secret settings,
/// and optional encrypted secret material, hot-reloading the live chat provider registry.
#[utoipa::path(
    put,
    path = "/api/v1/providers/{runtime_kind}",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("runtime_kind" = RuntimeKind, Path, description = "Runtime provider kind (codex, antigravity, or cursor_cloud)"),
        OrgScopeQuery
    ),
    request_body = UpdateRuntimeProviderRequest,
    responses(
        (status = 200, description = "Updated secret-free runtime provider configuration and status", body = RuntimeProviderItem),
        (status = 400, description = "Invalid provider configuration payload", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Organization not found", body = ErrorResponse)
    )
)]
pub async fn update_provider(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
    payload: Result<Json<UpdateRuntimeProviderRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let runtime_kind = parse_runtime_kind(path)?;
    let query = parse_query(query)?;
    let body = parse_json(payload)?;
    let response = state
        .providers
        .update_provider(
            &state.owner,
            &state.chat_runtime,
            query.org_id.as_deref(),
            runtime_kind,
            body,
        )
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `POST /api/v1/providers/{runtime_kind}/auth/start` — initiates an official CLI browser-OAuth
/// sign-in session and returns the official HTTPS sign-in URL and optional device code.
#[utoipa::path(
    post,
    path = "/api/v1/providers/{runtime_kind}/auth/start",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("runtime_kind" = RuntimeKind, Path, description = "Runtime provider kind"),
        OrgScopeQuery
    ),
    responses(
        (status = 200, description = "Active browser-OAuth sign-in session details", body = ProviderAuthSessionSnapshot),
        (status = 400, description = "Browser OAuth not supported in active mode", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Organization not found", body = ErrorResponse),
        (status = 409, description = "CLI binary missing or sign-in session already active", body = ErrorResponse)
    )
)]
pub async fn start_provider_auth(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let runtime_kind = parse_runtime_kind(path)?;
    let query = parse_query(query)?;
    let response = state
        .providers
        .start_auth(
            &state.owner,
            &state.chat_runtime,
            query.org_id.as_deref(),
            runtime_kind,
        )
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `GET /api/v1/providers/{runtime_kind}/auth/status` — polls live browser-OAuth sign-in session
/// state (`starting`, `awaiting_browser`, `awaiting_code`, `completed`, `failed`, `cancelled`).
#[utoipa::path(
    get,
    path = "/api/v1/providers/{runtime_kind}/auth/status",
    tag = "owner",
    security(
        ("owner_cookie" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("runtime_kind" = RuntimeKind, Path, description = "Runtime provider kind"),
        OrgScopeQuery
    ),
    responses(
        (status = 200, description = "Current or most recent browser-OAuth sign-in session state", body = ProviderAuthStatusResponse),
        (status = 400, description = "Invalid runtime_kind or org_id parameter", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 404, description = "Organization not found", body = ErrorResponse)
    )
)]
pub async fn get_provider_auth_status(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let runtime_kind = parse_runtime_kind(path)?;
    let query = parse_query(query)?;
    let response = state
        .providers
        .get_auth_status(&state.owner, query.org_id.as_deref(), runtime_kind)
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `POST /api/v1/providers/{runtime_kind}/auth/submit-code` — pipes a user-pasted OAuth
/// authorization code to the active login session's stdin (bounded, never logged or stored).
#[utoipa::path(
    post,
    path = "/api/v1/providers/{runtime_kind}/auth/submit-code",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("runtime_kind" = RuntimeKind, Path, description = "Runtime provider kind"),
        OrgScopeQuery
    ),
    request_body = SubmitProviderAuthCodeRequest,
    responses(
        (status = 200, description = "Updated sign-in session state after submitting authorization code", body = ProviderAuthSessionSnapshot),
        (status = 400, description = "Invalid authorization code or provider does not accept pasted codes", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Organization or active sign-in session not found", body = ErrorResponse)
    )
)]
pub async fn submit_provider_auth_code(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
    payload: Result<Json<SubmitProviderAuthCodeRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let runtime_kind = parse_runtime_kind(path)?;
    let query = parse_query(query)?;
    let body = parse_json(payload)?;
    let response = state
        .providers
        .submit_auth_code(
            &state.owner,
            query.org_id.as_deref(),
            runtime_kind,
            SecretToken::new(body.code),
        )
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `POST /api/v1/providers/{runtime_kind}/auth/cancel` — cleanly terminates an active
/// browser-OAuth CLI sign-in session.
#[utoipa::path(
    post,
    path = "/api/v1/providers/{runtime_kind}/auth/cancel",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("runtime_kind" = RuntimeKind, Path, description = "Runtime provider kind"),
        CancelProviderAuthQuery
    ),
    responses(
        (status = 200, description = "Cancelled sign-in session snapshot", body = ProviderAuthSessionSnapshot),
        (status = 400, description = "Invalid runtime_kind or org_id parameter", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Organization or active sign-in session not found", body = ErrorResponse)
    )
)]
pub async fn cancel_provider_auth(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<CancelProviderAuthQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let runtime_kind = parse_runtime_kind(path)?;
    let query = parse_query(query)?;
    let response = state
        .providers
        .cancel_auth(
            &state.owner,
            query.org_id.as_deref(),
            runtime_kind,
            query.session_id.as_deref(),
        )
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `POST /api/v1/providers/{runtime_kind}/test` — runs a fast, non-destructive connectivity/auth
/// probe, persists `last_verified_at` and `last_status`, and hot-reloads the live provider registry.
#[utoipa::path(
    post,
    path = "/api/v1/providers/{runtime_kind}/test",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("runtime_kind" = RuntimeKind, Path, description = "Runtime provider kind"),
        OrgScopeQuery
    ),
    responses(
        (status = 200, description = "Verified runtime provider status item", body = RuntimeProviderItem),
        (status = 400, description = "Invalid runtime_kind or org_id parameter", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Organization not found", body = ErrorResponse)
    )
)]
pub async fn test_provider(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let runtime_kind = parse_runtime_kind(path)?;
    let query = parse_query(query)?;
    let response = state
        .providers
        .test_provider(
            &state.owner,
            &state.chat_runtime,
            query.org_id.as_deref(),
            runtime_kind,
        )
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `DELETE /api/v1/providers/{runtime_kind}/credentials` — clears stored encrypted credentials,
/// invokes official CLI logout when applicable, shuts down managed harnesses, and hot-reloads the
/// live provider registry.
#[utoipa::path(
    delete,
    path = "/api/v1/providers/{runtime_kind}/credentials",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("runtime_kind" = RuntimeKind, Path, description = "Runtime provider kind"),
        OrgScopeQuery
    ),
    responses(
        (status = 200, description = "Updated disconnected runtime provider status item", body = RuntimeProviderItem),
        (status = 400, description = "Invalid runtime_kind or org_id parameter", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Organization not found", body = ErrorResponse)
    )
)]
pub async fn delete_provider_credentials(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let runtime_kind = parse_runtime_kind(path)?;
    let query = parse_query(query)?;
    let response = state
        .providers
        .delete_credentials(
            &state.owner,
            &state.chat_runtime,
            query.org_id.as_deref(),
            runtime_kind,
        )
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}
