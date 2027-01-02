//! First-class Linked Remote Hosts (`dispatch-host`), authenticated outbound WebSocket tunnel
//! protocol, live connection registry, and per-agent single-harness authentication.

pub mod models;
pub mod protocol;
pub mod registry;
pub mod remote_provider;
pub mod scheduler;
pub mod service;

use std::fmt;
use std::time::Duration;

use axum::Json;
use axum::extract::rejection::{JsonRejection, PathRejection, QueryRejection};
use axum::extract::ws::{Message as WsMessage, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Query, State};
use axum::http::header::{CACHE_CONTROL, PRAGMA};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use chrono::{DateTime, Utc};
use dispatch_core::{AgentId, HostId, OrgId, RuntimeKind};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use utoipa::ToSchema;

use crate::AppState;
use crate::auth::{ErrorResponse, OwnerPrincipal, SecretToken};
use crate::owner::OwnerError;
use crate::owner::providers::{RuntimeProviderCapabilities, SubmitProviderAuthCodeRequest};
use crate::owner::types::{CancelProviderAuthQuery, OrgScopeQuery};
use crate::runtime::ProviderAuthSessionSnapshot;

pub use dispatch_core::LOCAL_HOST_ID;
pub use models::{
    MAX_DISCOVERED_MODELS, MAX_MODEL_ID_LEN, MODEL_DISCOVERY_TIMEOUT, ModelDiscoveryContext,
    canonical_model_param_dimension, canonical_model_param_value, codex_ws_list_models,
    discover_agent_models, is_reserved_model_param_key, is_supported_model_param_key,
    model_allowed_by_policy, parse_acp_session_new_models, parse_agy_models_output,
    parse_codex_model_list_response, parse_cursor_list_available_models,
    parse_cursor_models_output, parse_models_json_value, parse_parameterized_model_id,
    probe_acp_available_models, strip_ansi_codes, validate_parameterized_model_params,
};
pub use protocol::{
    AgentModelCapabilityOption, AgentModelOption, AgentModelOptionChoice, AgentModelsStatus,
    DEFAULT_HEARTBEAT_INTERVAL_SECS, HostRpcErrorCode, HostRpcRequest, HostRpcResponse,
    HostRpcResult, InstalledRuntimesSummary, MAX_TUNNEL_MESSAGE_BYTES, RemoteCancelApprovalOutcome,
    RemoteMcpBridgePayload, RemoteModelsListResult, RemoteTurnOutput, RemoteTurnStartPayload,
    TunnelFrame, decode_tunnel_frame, encode_tunnel_frame,
};
pub use registry::{
    HostNativeCompactSupport, HostRegistry, HostRegistryError, InboundTurnApprovalMessage,
    LiveHostMetadata, RegisteredHostConnection, TurnChannelGuard,
};
pub use remote_provider::{RemoteHostHarnessProvider, RemoteHostProviderConfig};
pub use scheduler::{
    HostConcurrencyScheduler, HostConcurrencySnapshot, HostSlotAcquireOutcome, HostSlotPermit,
    MAX_HOST_CONCURRENT_RUNS,
};
pub use service::{
    AgentHostAuthSummary, DEFAULT_PAIRING_TOKEN_TTL_SECS, HOST_BEARER_TOKEN_PREFIX,
    HOST_PAIRING_TOKEN_PREFIX, HostService, ResolvedAgentHarness, StoredAgentHarnessConfigJson,
    agent_auth_scope_key, agent_isolated_home_dir, clear_isolated_home_contents,
    detect_machine_hostname, effective_agent_host_id, hash_host_bearer_token, hash_pairing_token,
    run_isolated_cli_logout,
};

/// Whether a host is the control plane's built-in Local Host or a linked Remote Host.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum HostKind {
    Local,
    Remote,
}

/// Live tunnel connectivity state for a host.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum HostConnectionStatus {
    Online,
    Offline,
}

/// Host summary returned by `GET /api/v1/hosts` and `PATCH /api/v1/hosts/{host_id}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct HostItem {
    pub id: HostId,
    pub org_id: OrgId,
    pub name: String,
    pub kind: HostKind,
    pub connection_status: HostConnectionStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub hostname: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub os: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub arch: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub daemon_version: Option<String>,
    pub installed_runtimes: InstalledRuntimesSummary,
    pub assigned_agent_count: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub max_concurrent_runs: Option<u32>,
    #[serde(default)]
    pub active_runs: u32,
    #[serde(default)]
    pub queued_runs: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub last_seen_at: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub created_at: Option<DateTime<Utc>>,
}

/// Response returned by `GET /api/v1/hosts`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct HostsListResponse {
    pub org_id: OrgId,
    pub hosts: Vec<HostItem>,
}

/// Request payload for `POST /api/v1/hosts/pairing-tokens`.
#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
pub struct CreateHostPairingTokenRequest {
    #[serde(default)]
    pub org_id: Option<OrgId>,
    #[serde(default)]
    pub label: Option<String>,
}

/// One-time response returned by `POST /api/v1/hosts/pairing-tokens`.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct CreateHostPairingTokenResponse {
    pub pairing_id: String,
    pub token: String,
    pub expires_at: DateTime<Utc>,
    pub command: String,
}

impl fmt::Debug for CreateHostPairingTokenResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CreateHostPairingTokenResponse")
            .field("pairing_id", &self.pairing_id)
            .field("token", &"[REDACTED]")
            .field("expires_at", &self.expires_at)
            .field("command", &"[REDACTED]")
            .finish()
    }
}

/// Request payload sent by `dispatch-host link` to `POST /api/v1/hosts/link`.
#[derive(Clone, Serialize, Deserialize, ToSchema)]
pub struct LinkHostRequest {
    pub token: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub hostname: Option<String>,
    #[serde(default)]
    pub os: Option<String>,
    #[serde(default)]
    pub arch: Option<String>,
    #[serde(default)]
    pub daemon_version: Option<String>,
    #[serde(default)]
    pub installed_runtimes: InstalledRuntimesSummary,
}

impl zeroize::Zeroize for LinkHostRequest {
    fn zeroize(&mut self) {
        self.token.zeroize();
    }
}

impl fmt::Debug for LinkHostRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LinkHostRequest")
            .field("token", &"[REDACTED]")
            .field("name", &self.name)
            .field("hostname", &self.hostname)
            .field("os", &self.os)
            .field("arch", &self.arch)
            .field("daemon_version", &self.daemon_version)
            .field("installed_runtimes", &self.installed_runtimes)
            .finish()
    }
}

/// One-time response returned by `POST /api/v1/hosts/link` with durable host credentials.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct LinkHostResponse {
    pub host_id: HostId,
    pub org_id: OrgId,
    pub name: String,
    pub host_token: String,
}

impl fmt::Debug for LinkHostResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LinkHostResponse")
            .field("host_id", &self.host_id)
            .field("org_id", &self.org_id)
            .field("name", &self.name)
            .field("host_token", &"[REDACTED]")
            .finish()
    }
}

/// Request payload for `PATCH /api/v1/hosts/{host_id}`.
#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
pub struct UpdateHostRequest {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub max_concurrent_runs: Option<u32>,
    #[serde(default)]
    pub clear_max_concurrent_runs: Option<bool>,
}

/// Backward-compatible alias for [`UpdateHostRequest`].
pub type RenameHostRequest = UpdateHostRequest;

/// Response payload for `DELETE /api/v1/hosts/{host_id}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct UnlinkHostResponse {
    pub host_id: HostId,
    pub unlinked: bool,
}

/// High-level readiness status for a single agent's assigned harness on its assigned host.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum AgentHarnessAuthStatus {
    Connected,
    AuthRequired,
    BinaryMissing,
    HostOffline,
    Unconfigured,
    Error,
}

impl AgentHarnessAuthStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Connected => "connected",
            Self::AuthRequired => "auth_required",
            Self::BinaryMissing => "binary_missing",
            Self::HostOffline => "host_offline",
            Self::Unconfigured => "unconfigured",
            Self::Error => "error",
        }
    }

    pub fn from_db_str(raw: &str) -> Option<Self> {
        match raw.trim() {
            "connected" => Some(Self::Connected),
            "auth_required" => Some(Self::AuthRequired),
            "binary_missing" => Some(Self::BinaryMissing),
            "host_offline" => Some(Self::HostOffline),
            "unconfigured" => Some(Self::Unconfigured),
            "error" => Some(Self::Error),
            _ => None,
        }
    }
}

/// Secret-free per-agent single-harness authentication view returned by `/api/v1/agents/{agent_id}/auth*`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct AgentHarnessAuthItem {
    pub agent_id: AgentId,
    pub org_id: OrgId,
    pub host_id: HostId,
    pub host_name: String,
    pub host_kind: HostKind,
    pub host_status: HostConnectionStatus,
    pub runtime_kind: RuntimeKind,
    pub display_name: String,
    pub status: AgentHarnessAuthStatus,
    pub mode: String,
    pub available_modes: Vec<String>,
    pub binary_found: bool,
    pub has_saved_secret: bool,
    pub supports_browser_auth: bool,
    pub capabilities: RuntimeProviderCapabilities,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub binary_path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub ws_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub api_base_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub account_hint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub last_verified_at: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub last_error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub active_auth_session: Option<ProviderAuthSessionSnapshot>,
}

/// Request payload for `PUT /api/v1/agents/{agent_id}/auth`.
#[derive(Clone, Default, Deserialize, ToSchema)]
pub struct UpdateAgentHarnessAuthRequest {
    #[serde(default)]
    pub mode: Option<String>,
    #[serde(default)]
    pub binary_path: Option<String>,
    #[serde(default)]
    pub clear_binary_path: bool,
    #[serde(default)]
    pub ws_url: Option<String>,
    #[serde(default)]
    pub clear_ws_url: bool,
    #[serde(default)]
    pub api_base_url: Option<String>,
    #[serde(default)]
    pub clear_api_base_url: bool,
    #[serde(default)]
    pub secret: Option<String>,
    #[serde(default)]
    pub clear_secret: bool,
}

impl fmt::Debug for UpdateAgentHarnessAuthRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UpdateAgentHarnessAuthRequest")
            .field("mode", &self.mode)
            .field("binary_path", &self.binary_path)
            .field("ws_url", &self.ws_url)
            .field("api_base_url", &self.api_base_url)
            .field("has_secret", &self.secret.is_some())
            .field("clear_secret", &self.clear_secret)
            .finish()
    }
}

/// Response payload for `GET /api/v1/agents/{agent_id}/auth/status`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct AgentAuthStatusResponse {
    pub agent_id: AgentId,
    pub runtime_kind: RuntimeKind,
    pub host_id: HostId,
    pub host_status: HostConnectionStatus,
    pub status: AgentHarnessAuthStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub account_hint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub session: Option<ProviderAuthSessionSnapshot>,
}

/// Live per-agent model discovery response returned by `GET /api/v1/agents/{agent_id}/models`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct AgentModelsResponse {
    pub agent_id: AgentId,
    pub runtime_kind: RuntimeKind,
    pub host_id: HostId,
    pub host_name: String,
    pub host_status: HostConnectionStatus,
    pub status: AgentModelsStatus,
    pub models: Vec<AgentModelOption>,
    pub allowlist_active: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub current_model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub error: Option<String>,
}

/// Per-runtime organization allowed-models policy entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct OrgRuntimeModelPolicyItem {
    pub runtime_kind: RuntimeKind,
    pub allowed_models: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub updated_at: Option<DateTime<Utc>>,
}

/// Response returned by `GET /api/v1/settings/model-policy` and `PUT /api/v1/settings/model-policy`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ModelPolicyResponse {
    pub org_id: OrgId,
    pub policies: Vec<OrgRuntimeModelPolicyItem>,
}

/// Request payload for `PUT /api/v1/settings/model-policy`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct UpdateModelPolicyRequest {
    pub runtime_kind: RuntimeKind,
    pub allowed_models: Vec<String>,
}

// ---------------------------------------------------------------------------
// Axum HTTP & WebSocket Handlers (`/api/v1/hosts*`, `/api/v1/agents/{agent_id}/auth*`)
// ---------------------------------------------------------------------------

fn no_store_json<T: Serialize>(status: StatusCode, body: T) -> Response {
    let mut response = (status, Json(body)).into_response();
    let headers = response.headers_mut();
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(PRAGMA, HeaderValue::from_static("no-cache"));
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

fn parse_host_id(path: Result<Path<String>, PathRejection>) -> Result<HostId, OwnerError> {
    let Path(raw) = path.map_err(|_| OwnerError::BadRequest("invalid host_id path parameter"))?;
    HostId::new(raw).map_err(|_| OwnerError::BadRequest("invalid host_id format"))
}

fn parse_agent_id(path: Result<Path<String>, PathRejection>) -> Result<AgentId, OwnerError> {
    let Path(raw) = path.map_err(|_| OwnerError::BadRequest("invalid agent_id path parameter"))?;
    AgentId::new(raw).map_err(|_| OwnerError::BadRequest("invalid agent_id format"))
}

/// `GET /api/v1/hosts` — returns built-in Local Host and all active linked remote hosts.
#[utoipa::path(
    get,
    path = "/api/v1/hosts",
    tag = "hosts",
    security(("owner_cookie" = []), ("owner_bearer" = [])),
    params(OrgScopeQuery),
    responses(
        (status = 200, description = "Local and linked remote hosts", body = HostsListResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 404, description = "Organization not found", body = ErrorResponse)
    )
)]
pub async fn list_hosts(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let query = parse_query(query)?;
    let resp = state
        .hosts
        .list_hosts(&state.owner, query.org_id.as_deref())
        .await?;
    Ok(no_store_json(StatusCode::OK, resp))
}

/// `POST /api/v1/hosts/pairing-tokens` — mints a short-lived single-use pairing token.
#[utoipa::path(
    post,
    path = "/api/v1/hosts/pairing-tokens",
    tag = "hosts",
    security(("owner_cookie" = [], "csrf_token" = []), ("owner_bearer" = [])),
    params(OrgScopeQuery),
    request_body = CreateHostPairingTokenRequest,
    responses(
        (status = 201, description = "One-time host pairing token created", body = CreateHostPairingTokenResponse),
        (status = 400, description = "Invalid pairing request", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse)
    )
)]
pub async fn create_host_pairing_token(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
    payload: Result<Json<CreateHostPairingTokenRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let query = parse_query(query)?;
    let body = parse_json(payload)?;
    let resp = state
        .hosts
        .create_pairing_token(&state.owner, query.org_id.as_deref(), body)
        .await?;
    Ok(no_store_json(StatusCode::CREATED, resp))
}

/// `POST /api/v1/hosts/link` — exchanges a one-time pairing token for durable host credentials.
#[utoipa::path(
    post,
    path = "/api/v1/hosts/link",
    tag = "hosts",
    request_body = LinkHostRequest,
    responses(
        (status = 201, description = "Remote host linked and durable token issued", body = LinkHostResponse),
        (status = 400, description = "Invalid link payload", body = ErrorResponse),
        (status = 401, description = "Invalid, expired, or already-used pairing token", body = ErrorResponse)
    )
)]
pub async fn link_host(
    State(state): State<AppState>,
    payload: Result<Json<LinkHostRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let body = parse_json(payload)?;
    let resp = state.hosts.link_host(&state.owner, body).await?;
    Ok(no_store_json(StatusCode::CREATED, resp))
}

/// `GET /api/v1/hosts/ws` — authenticated outbound WebSocket tunnel endpoint for `dispatch-host`.
#[utoipa::path(
    get,
    path = "/api/v1/hosts/ws",
    tag = "hosts",
    security(("host_bearer" = [])),
    responses(
        (status = 101, description = "Upgraded to authenticated host tunnel WebSocket"),
        (status = 401, description = "Invalid or revoked host bearer token", body = ErrorResponse)
    )
)]
pub async fn ws_host_tunnel(
    State(state): State<AppState>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Result<Response, OwnerError> {
    let bearer = crate::auth::extractors::extract_single_bearer_token(&headers)
        .map_err(|_| OwnerError::Unauthorized("missing or invalid Bearer Authorization header"))?;

    let host_record = state
        .hosts
        .authenticate_host_ws_token(&state.owner, &bearer)
        .await?;
    let host_id = host_record.id.clone();
    let org_id = host_record.org_id.clone();
    let initial_meta = LiveHostMetadata {
        org_id: org_id.clone(),
        hostname: host_record.hostname.clone(),
        os: host_record.os.clone(),
        arch: host_record.arch.clone(),
        daemon_version: host_record.daemon_version.clone(),
        installed_runtimes: InstalledRuntimesSummary::from_json_value(
            &host_record.installed_runtimes_json,
        ),
        supports_native_compact_rpc: None,
        connected_at: Utc::now(),
        last_seen_at: Utc::now(),
    };

    let shutdown = state.shutdown_tx.subscribe();
    Ok(ws
        .max_message_size(MAX_TUNNEL_MESSAGE_BYTES)
        .max_frame_size(MAX_TUNNEL_MESSAGE_BYTES)
        .on_upgrade(move |socket| {
            run_host_tunnel_connection(state, org_id, host_id, initial_meta, socket, shutdown)
        }))
}

async fn run_host_tunnel_connection(
    state: AppState,
    org_id: OrgId,
    host_id: HostId,
    initial_meta: LiveHostMetadata,
    socket: WebSocket,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    let registered = state
        .hosts
        .registry()
        .register_connection(host_id.clone(), initial_meta);
    let connection_id = registered.connection_id;
    let mut outbound_rx = registered.outbound_rx;
    let mut shutdown_rx = registered.shutdown_rx;

    const WS_WRITE_TIMEOUT: Duration = Duration::from_secs(10);
    const WS_CLOSE_TIMEOUT: Duration = Duration::from_secs(3);
    const WRITER_JOIN_TIMEOUT: Duration = Duration::from_secs(5);

    // Close the WS-upgrade vs host-revocation TOCTOU window: re-verify `status == 'active'`
    // immediately after registering so a concurrent `DELETE /api/v1/hosts/{id}` can never leave
    // a newly upgraded socket registered.
    // An upgrade may have raced disconnect_all and registered after the registry drained.
    let still_active = tokio::select! {
        biased;
        _ = shutdown.wait_for(|stop| *stop) => false,
        result = state.owner.backend().get_linked_host(&org_id, &host_id) => {
            matches!(result, Ok(Some(rec)) if rec.status == "active" && rec.kind == "remote")
        }
    };
    if !still_active {
        state
            .hosts
            .registry()
            .unregister_connection(&host_id, connection_id);
        let (mut ws_tx, _) = socket.split();
        let _ = tokio::time::timeout(WS_CLOSE_TIMEOUT, ws_tx.send(WsMessage::Close(None))).await;
        let _ = tokio::time::timeout(WS_CLOSE_TIMEOUT, ws_tx.close()).await;
        return;
    }

    let (mut ws_tx, mut ws_rx) = socket.split();
    let (ws_pong_tx, mut ws_pong_rx) = mpsc::channel::<axum::body::Bytes>(16);
    let (writer_stop_tx, mut writer_stop_rx) = tokio::sync::oneshot::channel::<()>();
    let (reader_stop_tx, mut reader_stop_rx) = tokio::sync::oneshot::channel::<()>();

    // Dedicated writer task decouples outbound backpressure from inbound WebSocket reads.
    // Signals `reader_stop_tx` BEFORE the close handshake on every exit path (revocation via
    // `shutdown_rx`, `writer_stop_rx`, `outbound_rx` close, or write error/timeout) so a stalled
    // peer can never block reader cancellation.
    let writer_host_id = host_id.clone();
    let mut writer_task = tokio::spawn(async move {
        let mut reader_stop_tx = Some(reader_stop_tx);
        let mut send_close = true;
        loop {
            tokio::select! {
                biased;
                _ = &mut shutdown_rx => {
                    break;
                }
                _ = &mut writer_stop_rx => {
                    break;
                }
                maybe_pong = ws_pong_rx.recv() => {
                    if let Some(payload) = maybe_pong
                        && !matches!(
                            tokio::time::timeout(
                                WS_WRITE_TIMEOUT,
                                ws_tx.send(WsMessage::Pong(payload)),
                            )
                            .await,
                            Ok(Ok(()))
                        )
                    {
                        send_close = false;
                        break;
                    }
                }
                maybe_out = outbound_rx.recv() => {
                    let Some(frame) = maybe_out else {
                        break;
                    };
                    match encode_tunnel_frame(&frame) {
                        Ok(text) => {
                            if !matches!(
                                tokio::time::timeout(
                                    WS_WRITE_TIMEOUT,
                                    ws_tx.send(WsMessage::Text(text.into())),
                                )
                                .await,
                                Ok(Ok(()))
                            ) {
                                send_close = false;
                                break;
                            }
                        }
                        Err(err) => {
                            tracing::warn!(
                                host_id = %writer_host_id,
                                error = %err,
                                "dropping oversized outbound host tunnel frame"
                            );
                        }
                    }
                }
            }
        }
        // Wake the reader loop immediately BEFORE sending the close frame so a stalled peer
        // cannot delay reader shutdown.
        if let Some(tx) = reader_stop_tx.take() {
            let _ = tx.send(());
        }
        if send_close {
            let _ =
                tokio::time::timeout(WS_CLOSE_TIMEOUT, ws_tx.send(WsMessage::Close(None))).await;
            let _ = tokio::time::timeout(WS_CLOSE_TIMEOUT, ws_tx.close()).await;
        }
    });

    // Enforce bounded inbound liveness (~2.5x heartbeat interval) so half-open TCP drops fail
    // fast instead of leaving ghost online hosts.
    let liveness_timeout =
        Duration::from_secs(DEFAULT_HEARTBEAT_INTERVAL_SECS.saturating_mul(5) / 2)
            .max(Duration::from_secs(30));

    loop {
        let maybe_in = tokio::select! {
            biased;
            _ = &mut reader_stop_rx => {
                break;
            }
            next_in = tokio::time::timeout(liveness_timeout, ws_rx.next()) => {
                match next_in {
                    Ok(item) => item,
                    Err(_) => {
                        tracing::warn!(
                            host_id = %host_id,
                            "host tunnel inbound liveness timeout exceeded; closing connection"
                        );
                        break;
                    }
                }
            }
        };
        match maybe_in {
            Some(Ok(WsMessage::Text(txt))) => match decode_tunnel_frame(txt.as_str()) {
                Ok(TunnelFrame::Hello {
                    host_id: claimed_id,
                    hostname,
                    os,
                    arch,
                    daemon_version,
                    installed_runtimes,
                    supports_native_compact_rpc,
                }) => {
                    if claimed_id != host_id {
                        tracing::warn!(
                            authenticated_host_id = %host_id,
                            claimed_host_id = %claimed_id,
                            "host tunnel Hello host_id mismatch; closing connection"
                        );
                        break;
                    }
                    let presence = registry::HostPresenceUpdate {
                        hostname,
                        os,
                        arch,
                        daemon_version,
                        installed_runtimes,
                        supports_native_compact_rpc,
                    };
                    state.hosts.registry().update_metadata(
                        &host_id,
                        connection_id,
                        presence.clone(),
                    );
                    if !state
                        .hosts
                        .persist_host_presence(&state.owner, &host_id, presence)
                        .await
                    {
                        tracing::warn!(
                            host_id = %host_id,
                            "host revoked while handling Hello; closing tunnel"
                        );
                        break;
                    }
                    let ack = TunnelFrame::HelloAck {
                        server_version: env!("CARGO_PKG_VERSION").to_string(),
                        heartbeat_interval_secs: DEFAULT_HEARTBEAT_INTERVAL_SECS,
                    };
                    if state
                        .hosts
                        .registry()
                        .try_send_frame_on_connection(&host_id, connection_id, ack)
                        .is_err()
                    {
                        break;
                    }
                }
                Ok(frame) => {
                    state
                        .hosts
                        .registry()
                        .handle_inbound_frame(&host_id, connection_id, frame)
                        .await;
                }
                Err(err) => {
                    tracing::warn!(host_id = %host_id, error = %err, "ignoring invalid host tunnel frame");
                }
            },
            Some(Ok(WsMessage::Ping(payload))) => {
                state
                    .hosts
                    .registry()
                    .touch_heartbeat(&host_id, connection_id);
                let _ = ws_pong_tx.try_send(payload);
            }
            Some(Ok(WsMessage::Pong(_))) => {
                state
                    .hosts
                    .registry()
                    .touch_heartbeat(&host_id, connection_id);
            }
            Some(Ok(WsMessage::Close(_))) | None | Some(Err(_)) => {
                break;
            }
            Some(Ok(WsMessage::Binary(_))) => {}
        }
    }

    let _ = writer_stop_tx.send(());
    state
        .hosts
        .registry()
        .unregister_connection(&host_id, connection_id);
    if tokio::time::timeout(WRITER_JOIN_TIMEOUT, &mut writer_task)
        .await
        .is_err()
    {
        writer_task.abort();
    }
}

/// `PATCH /api/v1/hosts/{host_id}` — updates a host's name (remote hosts) and/or per-host
/// concurrency limit (`max_concurrent_runs`, supported on both remote hosts and `host_local`).
#[utoipa::path(
    patch,
    path = "/api/v1/hosts/{host_id}",
    tag = "hosts",
    security(("owner_cookie" = [], "csrf_token" = []), ("owner_bearer" = [])),
    params(("host_id" = HostId, Path, description = "Host identifier (`host_local` or linked remote host id)"), OrgScopeQuery),
    request_body = UpdateHostRequest,
    responses(
        (status = 200, description = "Updated host", body = HostItem),
        (status = 400, description = "Invalid host name or concurrency limit", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Linked host not found", body = ErrorResponse)
    )
)]
pub async fn rename_host(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
    payload: Result<Json<UpdateHostRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let host_id = parse_host_id(path)?;
    let query = parse_query(query)?;
    let body = parse_json(payload)?;
    let resp = state
        .hosts
        .update_host(&state.owner, query.org_id.as_deref(), &host_id, body)
        .await?;
    Ok(no_store_json(StatusCode::OK, resp))
}

/// `DELETE /api/v1/hosts/{host_id}` — revokes & unlinks a linked remote host.
#[utoipa::path(
    delete,
    path = "/api/v1/hosts/{host_id}",
    tag = "hosts",
    security(("owner_cookie" = [], "csrf_token" = []), ("owner_bearer" = [])),
    params(("host_id" = HostId, Path, description = "Linked host identifier"), OrgScopeQuery),
    responses(
        (status = 200, description = "Host revoked and unlinked", body = UnlinkHostResponse),
        (status = 400, description = "Cannot unlink built-in host_local", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Linked host not found", body = ErrorResponse),
        (status = 409, description = "Active or paused agents are still assigned to this host", body = ErrorResponse)
    )
)]
pub async fn unlink_host(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let host_id = parse_host_id(path)?;
    let query = parse_query(query)?;
    let resp = state
        .hosts
        .unlink_host(&state.owner, query.org_id.as_deref(), &host_id)
        .await?;
    Ok(no_store_json(StatusCode::OK, resp))
}

/// `GET /api/v1/agents/{agent_id}/auth` — returns live per-agent single-harness auth status.
#[utoipa::path(
    get,
    path = "/api/v1/agents/{agent_id}/auth",
    tag = "hosts",
    security(("owner_cookie" = []), ("owner_bearer" = [])),
    params(("agent_id" = AgentId, Path, description = "Agent identifier"), OrgScopeQuery),
    responses(
        (status = 200, description = "Per-agent single-harness auth status", body = AgentHarnessAuthItem),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 404, description = "Agent not found", body = ErrorResponse)
    )
)]
pub async fn get_agent_auth(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let agent_id = parse_agent_id(path)?;
    let query = parse_query(query)?;
    let resp = state
        .hosts
        .get_agent_auth(&state.owner, query.org_id.as_deref(), &agent_id)
        .await?;
    Ok(no_store_json(StatusCode::OK, resp))
}

/// `PUT /api/v1/agents/{agent_id}/auth` — updates per-agent harness mode, overrides, or API key.
#[utoipa::path(
    put,
    path = "/api/v1/agents/{agent_id}/auth",
    tag = "hosts",
    security(("owner_cookie" = [], "csrf_token" = []), ("owner_bearer" = [])),
    params(("agent_id" = AgentId, Path, description = "Agent identifier"), OrgScopeQuery),
    request_body = UpdateAgentHarnessAuthRequest,
    responses(
        (status = 200, description = "Updated per-agent harness auth settings", body = AgentHarnessAuthItem),
        (status = 400, description = "Invalid harness auth configuration", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Agent not found", body = ErrorResponse)
    )
)]
pub async fn update_agent_auth(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
    payload: Result<Json<UpdateAgentHarnessAuthRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let agent_id = parse_agent_id(path)?;
    let query = parse_query(query)?;
    let body = parse_json(payload)?;
    let resp = state
        .hosts
        .update_agent_auth(&state.owner, query.org_id.as_deref(), &agent_id, body)
        .await?;
    Ok(no_store_json(StatusCode::OK, resp))
}

/// `POST /api/v1/agents/{agent_id}/auth/start` — initiates official CLI browser-OAuth login on the agent's host.
#[utoipa::path(
    post,
    path = "/api/v1/agents/{agent_id}/auth/start",
    tag = "hosts",
    security(("owner_cookie" = [], "csrf_token" = []), ("owner_bearer" = [])),
    params(("agent_id" = AgentId, Path, description = "Agent identifier"), OrgScopeQuery),
    responses(
        (status = 200, description = "Browser OAuth sign-in session started", body = ProviderAuthSessionSnapshot),
        (status = 400, description = "Mode does not support browser OAuth", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Agent not found", body = ErrorResponse),
        (status = 409, description = "Host offline, CLI missing, or auth session already active", body = ErrorResponse)
    )
)]
pub async fn start_agent_auth(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let agent_id = parse_agent_id(path)?;
    let query = parse_query(query)?;
    let resp = state
        .hosts
        .start_agent_auth(&state.owner, query.org_id.as_deref(), &agent_id)
        .await?;
    Ok(no_store_json(StatusCode::OK, resp))
}

/// `GET /api/v1/agents/{agent_id}/auth/status` — polls live browser-OAuth session status from the agent's host.
#[utoipa::path(
    get,
    path = "/api/v1/agents/{agent_id}/auth/status",
    tag = "hosts",
    security(("owner_cookie" = []), ("owner_bearer" = [])),
    params(("agent_id" = AgentId, Path, description = "Agent identifier"), OrgScopeQuery),
    responses(
        (status = 200, description = "Live browser OAuth session snapshot", body = AgentAuthStatusResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 404, description = "Agent not found", body = ErrorResponse)
    )
)]
pub async fn get_agent_auth_status(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let agent_id = parse_agent_id(path)?;
    let query = parse_query(query)?;
    let resp = state
        .hosts
        .get_agent_auth_status(&state.owner, query.org_id.as_deref(), &agent_id)
        .await?;
    Ok(no_store_json(StatusCode::OK, resp))
}

/// `POST /api/v1/agents/{agent_id}/auth/submit-code` — pipes user-pasted Antigravity OAuth code to the agent's host.
#[utoipa::path(
    post,
    path = "/api/v1/agents/{agent_id}/auth/submit-code",
    tag = "hosts",
    security(("owner_cookie" = [], "csrf_token" = []), ("owner_bearer" = [])),
    params(("agent_id" = AgentId, Path, description = "Agent identifier"), OrgScopeQuery),
    request_body = SubmitProviderAuthCodeRequest,
    responses(
        (status = 200, description = "Authorization code submitted", body = ProviderAuthSessionSnapshot),
        (status = 400, description = "Invalid code or flow does not accept codes", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Agent or active auth session not found", body = ErrorResponse),
        (status = 409, description = "Assigned remote host is offline", body = ErrorResponse)
    )
)]
pub async fn submit_agent_auth_code(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
    payload: Result<Json<SubmitProviderAuthCodeRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let agent_id = parse_agent_id(path)?;
    let query = parse_query(query)?;
    let body = parse_json(payload)?;
    let resp = state
        .hosts
        .submit_agent_auth_code(
            &state.owner,
            query.org_id.as_deref(),
            &agent_id,
            SecretToken::new(body.code),
        )
        .await?;
    Ok(no_store_json(StatusCode::OK, resp))
}

/// `POST /api/v1/agents/{agent_id}/auth/cancel` — cancels an active browser-OAuth session on the agent's host.
#[utoipa::path(
    post,
    path = "/api/v1/agents/{agent_id}/auth/cancel",
    tag = "hosts",
    security(("owner_cookie" = [], "csrf_token" = []), ("owner_bearer" = [])),
    params(("agent_id" = AgentId, Path, description = "Agent identifier"), CancelProviderAuthQuery),
    responses(
        (status = 200, description = "Auth session cancelled", body = ProviderAuthSessionSnapshot),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Agent or active auth session not found", body = ErrorResponse),
        (status = 409, description = "Assigned remote host is offline", body = ErrorResponse)
    )
)]
pub async fn cancel_agent_auth(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<CancelProviderAuthQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let agent_id = parse_agent_id(path)?;
    let query = parse_query(query)?;
    let resp = state
        .hosts
        .cancel_agent_auth(
            &state.owner,
            query.org_id.as_deref(),
            &agent_id,
            query.session_id.as_deref(),
        )
        .await?;
    Ok(no_store_json(StatusCode::OK, resp))
}

/// `POST /api/v1/agents/{agent_id}/auth/test` — runs non-destructive connectivity/auth probe on the agent's host.
#[utoipa::path(
    post,
    path = "/api/v1/agents/{agent_id}/auth/test",
    tag = "hosts",
    security(("owner_cookie" = [], "csrf_token" = []), ("owner_bearer" = [])),
    params(("agent_id" = AgentId, Path, description = "Agent identifier"), OrgScopeQuery),
    responses(
        (status = 200, description = "Updated per-agent auth status after probe", body = AgentHarnessAuthItem),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Agent not found", body = ErrorResponse)
    )
)]
pub async fn test_agent_auth(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let agent_id = parse_agent_id(path)?;
    let query = parse_query(query)?;
    let resp = state
        .hosts
        .test_agent_auth(&state.owner, query.org_id.as_deref(), &agent_id)
        .await?;
    Ok(no_store_json(StatusCode::OK, resp))
}

/// `DELETE /api/v1/agents/{agent_id}/auth` — signs out of the agent's harness on its assigned host.
#[utoipa::path(
    delete,
    path = "/api/v1/agents/{agent_id}/auth",
    tag = "hosts",
    security(("owner_cookie" = [], "csrf_token" = []), ("owner_bearer" = [])),
    params(("agent_id" = AgentId, Path, description = "Agent identifier"), OrgScopeQuery),
    responses(
        (status = 200, description = "Signed out and cleared per-agent credentials", body = AgentHarnessAuthItem),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Agent not found", body = ErrorResponse),
        (status = 409, description = "Assigned remote host is offline", body = ErrorResponse)
    )
)]
pub async fn sign_out_agent_auth(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let agent_id = parse_agent_id(path)?;
    let query = parse_query(query)?;
    let resp = state
        .hosts
        .sign_out_agent_auth(&state.owner, query.org_id.as_deref(), &agent_id)
        .await?;
    Ok(no_store_json(StatusCode::OK, resp))
}

/// Query parameters for `GET /api/v1/agents/{agent_id}/models`.
#[derive(Debug, Default, Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub struct AgentModelsQuery {
    /// Optional organization ID override (defaults to the caller's default org).
    #[serde(default)]
    pub org_id: Option<String>,
    /// When `true`, returns the full live harness model catalog before applying any org-level
    /// `allowed_models` allowlist filter (used by the owner Settings → Models policy picker).
    #[serde(default)]
    pub include_disallowed: bool,
}

/// `GET /api/v1/agents/{agent_id}/models` — discovers live available models for a single agent
/// strictly from its assigned harness on its assigned host (`Local Host` or linked `dispatch-host`).
#[utoipa::path(
    get,
    path = "/api/v1/agents/{agent_id}/models",
    tag = "hosts",
    security(("owner_cookie" = []), ("owner_bearer" = [])),
    params(("agent_id" = AgentId, Path, description = "Agent identifier"), AgentModelsQuery),
    responses(
        (status = 200, description = "Live discovered models for the agent's harness", body = AgentModelsResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 404, description = "Agent not found", body = ErrorResponse)
    )
)]
pub async fn list_agent_models(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<AgentModelsQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let agent_id = parse_agent_id(path)?;
    let query = parse_query(query)?;
    let resp = state
        .hosts
        .list_agent_models(
            &state.owner,
            query.org_id.as_deref(),
            &agent_id,
            query.include_disallowed,
        )
        .await?;
    Ok(no_store_json(StatusCode::OK, resp))
}

/// `GET /api/v1/settings/model-policy` — returns organization-wide allowed-models policies per runtime.
#[utoipa::path(
    get,
    path = "/api/v1/settings/model-policy",
    tag = "hosts",
    security(("owner_cookie" = []), ("owner_bearer" = [])),
    params(OrgScopeQuery),
    responses(
        (status = 200, description = "Organization runtime model policies", body = ModelPolicyResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 404, description = "Organization not found", body = ErrorResponse)
    )
)]
pub async fn get_model_policy(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let query = parse_query(query)?;
    let resp = state
        .hosts
        .get_model_policy(&state.owner, query.org_id.as_deref())
        .await?;
    Ok(no_store_json(StatusCode::OK, resp))
}

/// `PUT /api/v1/settings/model-policy` — updates the organization-wide allowed-models policy for one runtime.
#[utoipa::path(
    put,
    path = "/api/v1/settings/model-policy",
    tag = "hosts",
    security(("owner_cookie" = [], "csrf_token" = []), ("owner_bearer" = [])),
    params(OrgScopeQuery),
    request_body = UpdateModelPolicyRequest,
    responses(
        (status = 200, description = "Updated organization runtime model policies", body = ModelPolicyResponse),
        (status = 400, description = "Invalid model policy payload", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Organization not found", body = ErrorResponse)
    )
)]
pub async fn update_model_policy(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    query: Result<Query<OrgScopeQuery>, QueryRejection>,
    payload: Result<Json<UpdateModelPolicyRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let query = parse_query(query)?;
    let body = parse_json(payload)?;
    let resp = state
        .hosts
        .update_model_policy(&state.owner, query.org_id.as_deref(), body)
        .await?;
    Ok(no_store_json(StatusCode::OK, resp))
}
