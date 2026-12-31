//! Axum HTTP handlers for `/api/v1/teams/{team_id}`, `/api/v1/comms/*` (owner),
//! and `/api/v1/worker/comms/*` (worker bearer-authenticated agent endpoints).

use std::convert::Infallible;
use std::time::Duration;

use axum::Json;
use axum::body::Bytes;
use axum::extract::rejection::{JsonRejection, PathRejection, QueryRejection};
use axum::extract::{Path, Query, State};
use axum::http::header::{CACHE_CONTROL, PRAGMA};
use axum::http::{HeaderValue, StatusCode};
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use chrono::Utc;
use dispatch_core::{CommsRoomStatus, DecisionCardId, RoomId, TeamId};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::mpsc;
use utoipa::IntoParams;

use crate::AppState;
use crate::auth::{ErrorResponse, OwnerPrincipal, WorkerPrincipal};

use super::OwnerError;
use super::comms_types::{
    CommsParticipantItem, CommsRoomActionResponse, CommsRoomDetailResponse, CommsRoomListResponse,
    CommsStreamEvent, CreateCommsRoomRequest, InviteCommsParticipantRequest, PauseCommsRoomRequest,
    PostCommsMessageRequest, PostCommsMessageResponse, ResolveCommsApprovalRequest,
    ResolveCommsApprovalResponse, UpdateTeamRequest, WorkerCloseCommsRoomRequest,
    WorkerEscalateCommsRoomRequest, WorkerEscalateCommsRoomResponse, WorkerOpenCommsRoomRequest,
    WorkerOpenCommsRoomResponse, WorkerReachableAgentsResponse,
};
use super::types::OwnerTeamItem;

#[derive(Debug, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct CommsOrgQuery {
    #[serde(default)]
    pub org_id: Option<String>,
}

#[derive(Debug, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct CommsRoomListQuery {
    #[serde(default)]
    pub org_id: Option<String>,
    #[serde(default)]
    pub status: Option<CommsRoomStatus>,
    #[serde(default)]
    pub limit: Option<usize>,
}

fn parse_query<T>(query: Result<Query<T>, QueryRejection>) -> Result<T, OwnerError> {
    query
        .map(|Query(inner)| inner)
        .map_err(|_| OwnerError::BadRequest("invalid query parameters"))
}

fn parse_json<T>(payload: Result<Json<T>, JsonRejection>) -> Result<T, OwnerError> {
    payload
        .map(|Json(inner)| inner)
        .map_err(|_| OwnerError::BadRequest("invalid JSON request body"))
}

fn parse_optional_json<T: Default + serde::de::DeserializeOwned>(
    body: Bytes,
) -> Result<T, OwnerError> {
    if body.iter().all(|b| b.is_ascii_whitespace()) {
        return Ok(T::default());
    }
    serde_json::from_slice(&body).map_err(|_| OwnerError::BadRequest("invalid JSON request body"))
}

fn parse_room_id(path: Result<Path<String>, PathRejection>) -> Result<RoomId, OwnerError> {
    let Path(raw) = path.map_err(|_| OwnerError::BadRequest("invalid room_id path parameter"))?;
    RoomId::new(raw).map_err(|_| OwnerError::BadRequest("invalid room_id format"))
}

fn parse_room_and_card_id(
    path: Result<Path<(String, String)>, PathRejection>,
) -> Result<(RoomId, DecisionCardId), OwnerError> {
    let Path((raw_room, raw_card)) =
        path.map_err(|_| OwnerError::BadRequest("invalid room_id or card_id path parameter"))?;
    let room_id =
        RoomId::new(raw_room).map_err(|_| OwnerError::BadRequest("invalid room_id format"))?;
    let card_id = DecisionCardId::new(raw_card)
        .map_err(|_| OwnerError::BadRequest("invalid card_id format"))?;
    Ok((room_id, card_id))
}

fn parse_team_id(path: Result<Path<String>, PathRejection>) -> Result<TeamId, OwnerError> {
    let Path(raw) = path.map_err(|_| OwnerError::BadRequest("invalid team_id path parameter"))?;
    TeamId::new(raw).map_err(|_| OwnerError::BadRequest("invalid team_id format"))
}

fn no_store_json<T: Serialize>(status: StatusCode, body: T) -> Response {
    let mut response = (status, Json(body)).into_response();
    let headers = response.headers_mut();
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(PRAGMA, HeaderValue::from_static("no-cache"));
    response
}

// ---------------------------------------------------------------------------
// Org Hierarchy: Team Lead Management (`PATCH /api/v1/teams/{team_id}`)
// ---------------------------------------------------------------------------

/// `PATCH /api/v1/teams/{team_id}` — updates a team's display name or assigned `lead_agent_id`
/// (validated to belong to the same organization and team and be active).
#[utoipa::path(
    patch,
    path = "/api/v1/teams/{team_id}",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("team_id" = TeamId, Path, description = "Team identifier to update"),
        CommsOrgQuery
    ),
    request_body = UpdateTeamRequest,
    responses(
        (status = 200, description = "Updated team summary", body = OwnerTeamItem),
        (status = 400, description = "Invalid team update payload or invalid team lead", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Team, organization, or lead agent not found", body = ErrorResponse)
    )
)]
pub async fn update_team(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<CommsOrgQuery>, QueryRejection>,
    payload: Result<Json<UpdateTeamRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let team_id = parse_team_id(path)?;
    let query = parse_query(query)?;
    let body = parse_json(payload)?;
    let updated = state
        .owner
        .update_team(query.org_id.as_deref(), &team_id, body)
        .await?;
    Ok(no_store_json(StatusCode::OK, updated))
}

// ---------------------------------------------------------------------------
// Owner Comms Room Handlers (`/api/v1/comms/*`)
// ---------------------------------------------------------------------------

/// `GET /api/v1/comms/rooms` — lists multi-agent communication rooms for the organization with
/// participant summaries, latest message previews, status, and turn budget counters.
#[utoipa::path(
    get,
    path = "/api/v1/comms/rooms",
    tag = "owner",
    security(
        ("owner_cookie" = []),
        ("owner_bearer" = [])
    ),
    params(CommsRoomListQuery),
    responses(
        (status = 200, description = "Organization multi-agent communication rooms", body = CommsRoomListResponse),
        (status = 400, description = "Invalid query parameters", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 404, description = "Requested organization not found", body = ErrorResponse)
    )
)]
pub async fn list_comms_rooms(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    query: Result<Query<CommsRoomListQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let query = parse_query(query)?;
    let response = state
        .comms_runtime
        .list_rooms(
            &state.owner,
            query.org_id.as_deref(),
            query.status,
            query.limit,
        )
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `POST /api/v1/comms/rooms` — creates a new multi-agent communication room directly as the
/// organization owner, optionally posting an initial message with up to 3 `@mentions`.
#[utoipa::path(
    post,
    path = "/api/v1/comms/rooms",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    request_body = CreateCommsRoomRequest,
    responses(
        (status = 201, description = "Created multi-agent communication room", body = CommsRoomDetailResponse),
        (status = 400, description = "Invalid room attributes, participants, or >3 mentions", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Organization or participant agent not found", body = ErrorResponse)
    )
)]
pub async fn create_comms_room(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    payload: Result<Json<CreateCommsRoomRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let body = parse_json(payload)?;
    let response = state
        .comms_runtime
        .create_room_as_owner(
            &state.owner,
            &state.auth,
            &state.ai_chat,
            &state.chat_runtime,
            &state.hosts,
            body,
        )
        .await?;
    Ok(no_store_json(StatusCode::CREATED, response))
}

/// `GET /api/v1/comms/rooms/{room_id}` — returns full room detail including participants with
/// invite provenance, ordered messages, active/historical turns, and recent events.
#[utoipa::path(
    get,
    path = "/api/v1/comms/rooms/{room_id}",
    tag = "owner",
    security(
        ("owner_cookie" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("room_id" = RoomId, Path, description = "Communication room identifier"),
        CommsOrgQuery
    ),
    responses(
        (status = 200, description = "Full communication room detail", body = CommsRoomDetailResponse),
        (status = 400, description = "Invalid room_id or query parameters", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 404, description = "Room or organization not found", body = ErrorResponse)
    )
)]
pub async fn get_comms_room(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<CommsOrgQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let room_id = parse_room_id(path)?;
    let query = parse_query(query)?;
    let response = state
        .comms_runtime
        .get_room_detail(&state.owner, query.org_id.as_deref(), &room_id)
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `GET /api/v1/comms/events/stream` — org-scoped SSE stream delivering live room lifecycle
/// updates, messages, streaming text deltas, tool cards, turn transitions, pauses, and escalations.
#[utoipa::path(
    get,
    path = "/api/v1/comms/events/stream",
    tag = "owner",
    security(
        ("owner_cookie" = []),
        ("owner_bearer" = [])
    ),
    params(CommsOrgQuery),
    responses(
        (status = 200, description = "Org-level live SSE feed of CommsStreamEvent updates", content_type = "text/event-stream"),
        (status = 400, description = "Invalid org_id parameter", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 404, description = "Requested organization not found", body = ErrorResponse),
        (status = 503, description = "Live comms stream capacity exceeded", body = ErrorResponse)
    )
)]
pub async fn stream_comms_events(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    query: Result<Query<CommsOrgQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let query = parse_query(query)?;
    let Some((org_id, _)) = state.owner.resolve_org(query.org_id.as_deref()).await? else {
        return Err(OwnerError::NotFound("organization not found"));
    };

    let permit = state.comms_runtime.try_acquire_stream_permit()?;
    let mut live_rx = state.comms_runtime.subscribe_org(&org_id);
    let initial_rooms = state
        .comms_runtime
        .list_rooms(&state.owner, Some(org_id.as_str()), None, Some(100))
        .await?
        .rooms;

    let (tx, rx) = mpsc::channel::<Result<SseEvent, Infallible>>(64);
    let target_org = org_id.clone();
    let lag_owner = state.owner.clone();
    let lag_comms_runtime = state.comms_runtime.clone();
    tokio::spawn(async move {
        let _permit = permit;
        for summary in initial_rooms {
            let snapshot = CommsStreamEvent {
                org_id: target_org.clone(),
                room_id: summary.id.clone(),
                seq: None,
                turn_id: None,
                event_type: "room_snapshot".to_string(),
                payload_json: json!({ "room": summary }),
                created_at: Utc::now(),
            };
            if let Ok(ev) = SseEvent::default()
                .event("room_snapshot")
                .json_data(&snapshot)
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
                    let mut sse_ev = SseEvent::default().event(&update.event_type);
                    if let Some(seq) = update.seq {
                        sse_ev = sse_ev.id(seq.to_string());
                    }
                    if let Ok(ev) = sse_ev.json_data(&update)
                        && tx.send(Ok(ev)).await.is_err()
                    {
                        break;
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                    if let Ok(resp) = lag_comms_runtime
                        .list_rooms(&lag_owner, Some(target_org.as_str()), None, Some(100))
                        .await
                    {
                        let mut closed = false;
                        for summary in resp.rooms {
                            let snapshot = CommsStreamEvent {
                                org_id: target_org.clone(),
                                room_id: summary.id.clone(),
                                seq: None,
                                turn_id: None,
                                event_type: "room_snapshot".to_string(),
                                payload_json: json!({ "room": summary }),
                                created_at: Utc::now(),
                            };
                            if let Ok(ev) = SseEvent::default()
                                .event("room_snapshot")
                                .json_data(&snapshot)
                                && tx.send(Ok(ev)).await.is_err()
                            {
                                closed = true;
                                break;
                            }
                        }
                        if closed {
                            break;
                        }
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            }
        }
    });

    let stream = futures_util::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    });
    let sse = Sse::new(stream).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(15))
            .text("keep-alive"),
    );
    let mut response = sse.into_response();
    let headers = response.headers_mut();
    headers.insert(
        CACHE_CONTROL,
        HeaderValue::from_static("no-cache, no-store"),
    );
    headers.insert(
        axum::http::header::HeaderName::from_static("x-accel-buffering"),
        HeaderValue::from_static("no"),
    );
    Ok(response)
}

/// `POST /api/v1/comms/rooms/{room_id}/messages` — posts an owner chime-in message with up to
/// 3 `@mentions`, automatically resuming a `needs_owner_input` room and triggering async turns.
#[utoipa::path(
    post,
    path = "/api/v1/comms/rooms/{room_id}/messages",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("room_id" = RoomId, Path, description = "Communication room identifier"),
        CommsOrgQuery
    ),
    request_body = PostCommsMessageRequest,
    responses(
        (status = 201, description = "Owner message persisted and mentioned turns enqueued", body = PostCommsMessageResponse),
        (status = 400, description = "Invalid message body, >3 mentions, or non-participant mention", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Room not found", body = ErrorResponse),
        (status = 409, description = "Room is closed or paused, or mentioned participant is inactive", body = ErrorResponse)
    )
)]
pub async fn post_owner_comms_message(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<CommsOrgQuery>, QueryRejection>,
    payload: Result<Json<PostCommsMessageRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let room_id = parse_room_id(path)?;
    let query = parse_query(query)?;
    let body = parse_json(payload)?;
    let response = state
        .comms_runtime
        .post_message_as_owner(
            &state.owner,
            &state.auth,
            &state.ai_chat,
            &state.chat_runtime,
            &state.hosts,
            query.org_id.as_deref(),
            &room_id,
            body,
        )
        .await?;
    Ok(no_store_json(StatusCode::CREATED, response))
}

/// `POST /api/v1/comms/rooms/{room_id}/pause` — interrupts any active turn and pauses the room.
#[utoipa::path(
    post,
    path = "/api/v1/comms/rooms/{room_id}/pause",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("room_id" = RoomId, Path, description = "Communication room identifier"),
        CommsOrgQuery
    ),
    request_body(content = Option<PauseCommsRoomRequest>, description = "Optional pause reason"),
    responses(
        (status = 200, description = "Room paused and active turn interrupted if running", body = CommsRoomActionResponse),
        (status = 400, description = "Invalid request", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Room not found", body = ErrorResponse),
        (status = 409, description = "Closed room cannot be paused", body = ErrorResponse)
    )
)]
pub async fn pause_comms_room(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<CommsOrgQuery>, QueryRejection>,
    body: Bytes,
) -> Result<Response, OwnerError> {
    let room_id = parse_room_id(path)?;
    let query = parse_query(query)?;
    let body: PauseCommsRoomRequest = parse_optional_json(body)?;
    let response = state
        .comms_runtime
        .pause_room_as_owner(
            &state.owner,
            &state.ai_chat,
            query.org_id.as_deref(),
            &room_id,
            body,
        )
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `POST /api/v1/comms/rooms/{room_id}/continue` — extends `turn_limit` by `+20` if at limit,
/// sets status to `active`, and resumes queued turns.
#[utoipa::path(
    post,
    path = "/api/v1/comms/rooms/{room_id}/continue",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("room_id" = RoomId, Path, description = "Communication room identifier"),
        CommsOrgQuery
    ),
    responses(
        (status = 200, description = "Room continued and queued turns resumed", body = CommsRoomActionResponse),
        (status = 400, description = "Invalid room_id or query parameters", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Room not found", body = ErrorResponse),
        (status = 409, description = "Closed room or maximum turn limit reached", body = ErrorResponse)
    )
)]
pub async fn continue_comms_room(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<CommsOrgQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let room_id = parse_room_id(path)?;
    let query = parse_query(query)?;
    let response = state
        .comms_runtime
        .continue_room_as_owner(
            &state.owner,
            &state.auth,
            &state.ai_chat,
            &state.chat_runtime,
            &state.hosts,
            query.org_id.as_deref(),
            &room_id,
        )
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `POST /api/v1/comms/rooms/{room_id}/close` — interrupts any active turn, cancels queued turns,
/// and permanently closes the room.
#[utoipa::path(
    post,
    path = "/api/v1/comms/rooms/{room_id}/close",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("room_id" = RoomId, Path, description = "Communication room identifier"),
        CommsOrgQuery
    ),
    responses(
        (status = 200, description = "Room closed", body = CommsRoomActionResponse),
        (status = 400, description = "Invalid room_id or query parameters", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Room not found", body = ErrorResponse)
    )
)]
pub async fn close_comms_room(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<CommsOrgQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let room_id = parse_room_id(path)?;
    let query = parse_query(query)?;
    let response = state
        .comms_runtime
        .close_room_as_owner(
            &state.owner,
            &state.chat_runtime,
            query.org_id.as_deref(),
            &room_id,
        )
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `POST /api/v1/comms/rooms/{room_id}/approvals/{card_id}/resolve` — resolves a live mid-turn
/// approval request (either room-scoped or backed by a Decision Inbox card) and wakes the paused
/// room turn.
#[utoipa::path(
    post,
    path = "/api/v1/comms/rooms/{room_id}/approvals/{card_id}/resolve",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("room_id" = RoomId, Path, description = "Communication room identifier"),
        ("card_id" = DecisionCardId, Path, description = "Pending approval or decision card identifier"),
        CommsOrgQuery
    ),
    request_body = ResolveCommsApprovalRequest,
    responses(
        (status = 200, description = "Room approval resolved", body = ResolveCommsApprovalResponse),
        (status = 400, description = "Invalid path, query, or request body", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Room, approval request, or organization not found", body = ErrorResponse),
        (status = 409, description = "Approval request has already been resolved", body = ErrorResponse)
    )
)]
pub async fn resolve_comms_approval(
    State(state): State<AppState>,
    owner: OwnerPrincipal,
    path: Result<Path<(String, String)>, PathRejection>,
    query: Result<Query<CommsOrgQuery>, QueryRejection>,
    payload: Result<Json<ResolveCommsApprovalRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let (room_id, card_id) = parse_room_and_card_id(path)?;
    let query = parse_query(query)?;
    let body = parse_json(payload)?;
    let response = state
        .comms_runtime
        .resolve_room_approval(
            &state.owner,
            &state.auth,
            &state.ai_chat,
            &state.chat_runtime,
            &state.hosts,
            &owner,
            query.org_id.as_deref(),
            &room_id,
            &card_id,
            body,
        )
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `POST /api/v1/comms/rooms/{room_id}/participants` — invites any active organization agent
/// into the room as the human owner.
#[utoipa::path(
    post,
    path = "/api/v1/comms/rooms/{room_id}/participants",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("room_id" = RoomId, Path, description = "Communication room identifier"),
        CommsOrgQuery
    ),
    request_body = InviteCommsParticipantRequest,
    responses(
        (status = 201, description = "Participant added to room", body = CommsParticipantItem),
        (status = 400, description = "Invalid invite request or inactive agent", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Room or agent not found", body = ErrorResponse),
        (status = 409, description = "Room is closed or agent is already a participant", body = ErrorResponse)
    )
)]
pub async fn invite_owner_comms_participant(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<CommsOrgQuery>, QueryRejection>,
    payload: Result<Json<InviteCommsParticipantRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let room_id = parse_room_id(path)?;
    let query = parse_query(query)?;
    let body = parse_json(payload)?;
    let response = state
        .comms_runtime
        .invite_participant_as_owner(&state.owner, query.org_id.as_deref(), &room_id, body)
        .await?;
    Ok(no_store_json(StatusCode::CREATED, response))
}

// ---------------------------------------------------------------------------
// Worker Comms Handlers (`/api/v1/worker/comms/*`)
// ---------------------------------------------------------------------------

/// `GET /api/v1/worker/comms/reachable-agents` — returns the active same-organization agents
/// reachable by the authenticated worker under the fail-closed communication topology.
#[utoipa::path(
    get,
    path = "/api/v1/worker/comms/reachable-agents",
    tag = "worker",
    security(
        ("worker_bearer" = [])
    ),
    responses(
        (status = 200, description = "Topology-authorized reachable contacts for the worker", body = WorkerReachableAgentsResponse),
        (status = 401, description = "Worker bearer authentication required", body = ErrorResponse),
        (status = 403, description = "Authenticated worker is inactive or not in roster", body = ErrorResponse)
    )
)]
pub async fn worker_list_reachable_agents(
    State(state): State<AppState>,
    worker: WorkerPrincipal,
) -> Result<Response, OwnerError> {
    let response = state
        .comms_runtime
        .list_reachable_agents_for_worker(&state.owner, &worker)
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `POST /api/v1/worker/comms/rooms` — opens a topology-authorized multi-agent communication room
/// (optionally linked to a parent `/chat` session), posts the initial message, and enqueues
/// `@mention` turns.
#[utoipa::path(
    post,
    path = "/api/v1/worker/comms/rooms",
    tag = "worker",
    security(
        ("worker_bearer" = [])
    ),
    request_body = WorkerOpenCommsRoomRequest,
    responses(
        (status = 201, description = "Multi-agent room created and initial message posted", body = WorkerOpenCommsRoomResponse),
        (status = 400, description = "Invalid room attributes, empty participants, or >3 mentions", body = ErrorResponse),
        (status = 401, description = "Worker bearer authentication required", body = ErrorResponse),
        (status = 403, description = "Participants violate communication topology or cross-team rules", body = ErrorResponse),
        (status = 404, description = "Referenced agent or parent chat session not found", body = ErrorResponse)
    )
)]
pub async fn worker_open_comms_room(
    State(state): State<AppState>,
    worker: WorkerPrincipal,
    payload: Result<Json<WorkerOpenCommsRoomRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let body = parse_json(payload)?;
    let response = state
        .comms_runtime
        .open_room_as_worker(
            &state.owner,
            &state.auth,
            &state.ai_chat,
            &state.chat_runtime,
            &state.hosts,
            &worker,
            body,
        )
        .await?;
    Ok(no_store_json(StatusCode::CREATED, response))
}

/// `POST /api/v1/worker/comms/rooms/{room_id}/messages` — posts an agent message to an active
/// room with up to 3 `@mentions`, triggering async turns or auto-pausing at the turn limit.
#[utoipa::path(
    post,
    path = "/api/v1/worker/comms/rooms/{room_id}/messages",
    tag = "worker",
    security(
        ("worker_bearer" = [])
    ),
    params(
        ("room_id" = RoomId, Path, description = "Communication room identifier")
    ),
    request_body = PostCommsMessageRequest,
    responses(
        (status = 201, description = "Agent room message persisted and mentioned turns enqueued", body = PostCommsMessageResponse),
        (status = 400, description = "Invalid message body, >3 mentions, or non-participant mention", body = ErrorResponse),
        (status = 401, description = "Worker bearer authentication required", body = ErrorResponse),
        (status = 403, description = "Agent is inactive or not a participant in this room", body = ErrorResponse),
        (status = 404, description = "Room not found", body = ErrorResponse),
        (status = 409, description = "Room is not active or mentioned participant is inactive", body = ErrorResponse)
    )
)]
pub async fn worker_post_comms_message(
    State(state): State<AppState>,
    worker: WorkerPrincipal,
    path: Result<Path<String>, PathRejection>,
    payload: Result<Json<PostCommsMessageRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let room_id = parse_room_id(path)?;
    let body = parse_json(payload)?;
    let response = state
        .comms_runtime
        .post_message_as_worker(
            &state.owner,
            &state.auth,
            &state.ai_chat,
            &state.chat_runtime,
            &state.hosts,
            &worker,
            &room_id,
            body,
        )
        .await?;
    Ok(no_store_json(StatusCode::CREATED, response))
}

/// `POST /api/v1/worker/comms/rooms/{room_id}/invite` — Lead/Executive-only invite adding an
/// active agent from the inviter's own team or reporting subtree into the room.
#[utoipa::path(
    post,
    path = "/api/v1/worker/comms/rooms/{room_id}/invite",
    tag = "worker",
    security(
        ("worker_bearer" = [])
    ),
    params(
        ("room_id" = RoomId, Path, description = "Communication room identifier")
    ),
    request_body = InviteCommsParticipantRequest,
    responses(
        (status = 201, description = "Invitee added to communication room", body = CommsParticipantItem),
        (status = 400, description = "Invalid invite payload", body = ErrorResponse),
        (status = 401, description = "Worker bearer authentication required", body = ErrorResponse),
        (status = 403, description = "Inviter lacks Lead/Executive role or invitee is outside own team/subtree", body = ErrorResponse),
        (status = 404, description = "Room or invitee agent not found", body = ErrorResponse),
        (status = 409, description = "Room is closed or invitee is already in the room", body = ErrorResponse)
    )
)]
pub async fn worker_invite_comms_participant(
    State(state): State<AppState>,
    worker: WorkerPrincipal,
    path: Result<Path<String>, PathRejection>,
    payload: Result<Json<InviteCommsParticipantRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let room_id = parse_room_id(path)?;
    let body = parse_json(payload)?;
    let response = state
        .comms_runtime
        .invite_participant_as_worker(&state.owner, &worker, &room_id, body)
        .await?;
    Ok(no_store_json(StatusCode::CREATED, response))
}

/// `POST /api/v1/worker/comms/rooms/{room_id}/escalate` — pauses the room as `needs_owner_input`,
/// creates a linked Decision Inbox card pointing to `/comms?room=<id>`, and broadcasts `room_escalated`.
#[utoipa::path(
    post,
    path = "/api/v1/worker/comms/rooms/{room_id}/escalate",
    tag = "worker",
    security(
        ("worker_bearer" = [])
    ),
    params(
        ("room_id" = RoomId, Path, description = "Communication room identifier")
    ),
    request_body = WorkerEscalateCommsRoomRequest,
    responses(
        (status = 200, description = "Room escalated to Decision Inbox and paused for owner input", body = WorkerEscalateCommsRoomResponse),
        (status = 400, description = "Invalid escalation payload", body = ErrorResponse),
        (status = 401, description = "Worker bearer authentication required", body = ErrorResponse),
        (status = 403, description = "Agent is not a participant in this room", body = ErrorResponse),
        (status = 404, description = "Room not found", body = ErrorResponse),
        (status = 409, description = "Closed room cannot be escalated", body = ErrorResponse)
    )
)]
pub async fn worker_escalate_comms_room(
    State(state): State<AppState>,
    worker: WorkerPrincipal,
    path: Result<Path<String>, PathRejection>,
    payload: Result<Json<WorkerEscalateCommsRoomRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let room_id = parse_room_id(path)?;
    let body = parse_json(payload)?;
    let response = state
        .comms_runtime
        .escalate_room_as_worker(
            &state.owner,
            &state.ai_chat,
            &state.chat_runtime,
            &worker,
            &room_id,
            body,
        )
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}

/// `POST /api/v1/worker/comms/rooms/{room_id}/close` — closes a room as an active participant,
/// optionally appending a closing summary message and cancelling queued turns.
#[utoipa::path(
    post,
    path = "/api/v1/worker/comms/rooms/{room_id}/close",
    tag = "worker",
    security(
        ("worker_bearer" = [])
    ),
    params(
        ("room_id" = RoomId, Path, description = "Communication room identifier")
    ),
    request_body(content = Option<WorkerCloseCommsRoomRequest>, description = "Optional closing summary"),
    responses(
        (status = 200, description = "Room closed", body = CommsRoomActionResponse),
        (status = 400, description = "Invalid close request", body = ErrorResponse),
        (status = 401, description = "Worker bearer authentication required", body = ErrorResponse),
        (status = 403, description = "Agent is not a participant in this room", body = ErrorResponse),
        (status = 404, description = "Room not found", body = ErrorResponse)
    )
)]
pub async fn worker_close_comms_room(
    State(state): State<AppState>,
    worker: WorkerPrincipal,
    path: Result<Path<String>, PathRejection>,
    body: Bytes,
) -> Result<Response, OwnerError> {
    let room_id = parse_room_id(path)?;
    let body: WorkerCloseCommsRoomRequest = parse_optional_json(body)?;
    let response = state
        .comms_runtime
        .close_room_as_worker(
            &state.owner,
            &state.auth,
            &state.ai_chat,
            &state.chat_runtime,
            &state.hosts,
            &worker,
            &room_id,
            body,
        )
        .await?;
    Ok(no_store_json(StatusCode::OK, response))
}
