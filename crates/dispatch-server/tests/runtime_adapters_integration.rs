//! Deterministic offline integration tests for all four runtime adapters (`Codex`, `Hermes`,
//! `CursorCloud`, `Antigravity`), execution & goal guardrails, disconnect recovery, startup
//! rehydration, honest `Stop Ticket` / `Stop Goal` + `UnknownHold` reconciliation, and secret
//! redaction / TLS enforcement.

use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use dispatch_core::{
    ActionType, Agent, AgentId, ExecutionGuardrailStatus, ExecutionId, ExecutionOutcome, GoalId,
    GoalLimitExceeded, GoalScope, GoalUsage, HostId, OrgId, OrgRoster, Organization, PolicyScope,
    ProjectId, ProjectPolicy, RepoIdentifier, RuntimeKind, StopControl, StopScope, SubtaskScope,
    Team, TeamId, TerminalOutcome, TicketId,
};
use dispatch_server::runtime::{
    AntigravityAdapter, AntigravityAdapterConfig, CheckpointAck, CodexAdapter, CodexAdapterConfig,
    CursorCloudAdapter, CursorCloudAdapterConfig, ExecutionRuntimeStore, ExecutionSupervisor,
    ForceKillResult, HermesAdapter, HermesAdapterConfig, InMemoryExecutionRuntimeStore,
    ManualClock, McpBridgeConfig, MockAcpProcessTransport, MockProcessBehavior, ProcessProbeState,
    RuntimeAdapter, RuntimeError, RuntimeLaunchRequest, RuntimeRegistry, RuntimeSecret,
    RuntimeSessionStatus, RuntimeStopVerification, SupervisorConfig, SupervisorError,
    SupervisorEvent,
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tokio_tungstenite::accept_hdr_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{
    ErrorResponse, Request as WsRequest, Response as WsResponse,
};

// ---------------------------------------------------------------------------
// Test domain fixture builders
// ---------------------------------------------------------------------------

struct TestDomain {
    org_id: OrgId,
    goal_id: GoalId,
    goal_scope: GoalScope,
    roster: OrgRoster,
    host_shared: HostId,
    agent_codex: AgentId,
    agent_hermes_a: AgentId,
    agent_hermes_b: AgentId,
    agent_cursor: AgentId,
    agent_antigravity: AgentId,
}

impl TestDomain {
    fn new() -> Self {
        let org_id = OrgId::new("org-acme").unwrap();
        let team_id = TeamId::new("team-eng").unwrap();
        let project_id = ProjectId::new("proj-core").unwrap();
        let goal_id = GoalId::new("goal-1").unwrap();
        let host_shared = HostId::new("host-shared-1").unwrap();

        let agent_codex = AgentId::new("agent-codex").unwrap();
        let agent_hermes_a = AgentId::new("agent-hermes-a").unwrap();
        let agent_hermes_b = AgentId::new("agent-hermes-b").unwrap();
        let agent_cursor = AgentId::new("agent-cursor").unwrap();
        let agent_antigravity = AgentId::new("agent-antigravity").unwrap();

        let mut roster = OrgRoster::new();
        roster
            .register_organization(
                Organization::new(org_id.clone(), "Acme Corp", "acme-corp").unwrap(),
            )
            .unwrap();
        roster
            .register_team(
                Team::new(team_id.clone(), org_id.clone(), "Engineering", "ENG").unwrap(),
            )
            .unwrap();

        let make_agent = |id: &AgentId, name: &str, runtime: RuntimeKind, host: Option<HostId>| {
            if let Some(h) = host {
                Agent::new_with_host(
                    id.clone(),
                    org_id.clone(),
                    team_id.clone(),
                    name,
                    "engineer",
                    runtime,
                    h,
                )
                .unwrap()
            } else {
                Agent::new(
                    id.clone(),
                    org_id.clone(),
                    team_id.clone(),
                    name,
                    "engineer",
                    runtime,
                )
                .unwrap()
            }
        };

        roster
            .register_agent(make_agent(
                &agent_codex,
                "Codex Worker",
                RuntimeKind::Codex,
                None,
            ))
            .unwrap();
        roster
            .register_agent(make_agent(
                &agent_hermes_a,
                "Hermes Profile A",
                RuntimeKind::Hermes,
                Some(host_shared.clone()),
            ))
            .unwrap();
        roster
            .register_agent(make_agent(
                &agent_hermes_b,
                "Hermes Profile B",
                RuntimeKind::Hermes,
                Some(host_shared.clone()),
            ))
            .unwrap();
        roster
            .register_agent(make_agent(
                &agent_cursor,
                "Cursor Cloud Worker",
                RuntimeKind::CursorCloud,
                None,
            ))
            .unwrap();
        roster
            .register_agent(make_agent(
                &agent_antigravity,
                "Antigravity Worker",
                RuntimeKind::Antigravity,
                None,
            ))
            .unwrap();

        let mut repos = BTreeSet::new();
        repos.insert(RepoIdentifier::parse("acme/platform").unwrap());
        let mut actions = BTreeSet::new();
        actions.insert(ActionType::ReadRepo);
        actions.insert(ActionType::CreateBranch);
        actions.insert(ActionType::PushCode);
        actions.insert(ActionType::RunTests);
        let scope = PolicyScope::new(repos, BTreeSet::new(), actions).unwrap();

        let project_policy = ProjectPolicy::new(org_id.clone(), project_id, scope.clone());
        let goal_scope = GoalScope::derive(goal_id.clone(), &project_policy, scope).unwrap();

        Self {
            org_id,
            goal_id,
            goal_scope,
            roster,
            host_shared,
            agent_codex,
            agent_hermes_a,
            agent_hermes_b,
            agent_cursor,
            agent_antigravity,
        }
    }

    fn subtask(&self, ticket_str: &str) -> SubtaskScope {
        let ticket_id = TicketId::new(ticket_str).unwrap();
        SubtaskScope::derive(ticket_id, &self.goal_scope, self.goal_scope.scope().clone()).unwrap()
    }

    fn register_store_fixtures(&self, store: &InMemoryExecutionRuntimeStore, tickets: &[&str]) {
        store.register_goal(self.org_id.clone(), self.goal_id.clone());
        for (id, rt, host) in [
            (&self.agent_codex, RuntimeKind::Codex, None),
            (
                &self.agent_hermes_a,
                RuntimeKind::Hermes,
                Some(self.host_shared.clone()),
            ),
            (
                &self.agent_hermes_b,
                RuntimeKind::Hermes,
                Some(self.host_shared.clone()),
            ),
            (&self.agent_cursor, RuntimeKind::CursorCloud, None),
            (&self.agent_antigravity, RuntimeKind::Antigravity, None),
        ] {
            store.register_agent(id.clone(), self.org_id.clone(), rt, host);
        }
        for t in tickets {
            store.register_ticket(
                self.org_id.clone(),
                self.goal_id.clone(),
                TicketId::new(*t).unwrap(),
                None,
            );
        }
    }
}

fn anchor_time() -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2026-06-01T12:00:00Z")
        .unwrap()
        .with_timezone(&Utc)
}

// ---------------------------------------------------------------------------
// Mock Codex WebSocket app-server
// ---------------------------------------------------------------------------

#[derive(Default)]
struct MockCodexState {
    expected_auth: Option<String>,
    launch_count: AtomicUsize,
    checkpoint_count: AtomicUsize,
    cancel_count: AtomicUsize,
    reattach_count: AtomicUsize,
    force_drop_next_status: AtomicBool,
    cancel_returns_unknown: AtomicBool,
    sessions: StdMutex<HashMap<String, String>>, // idempotency_key -> session_id
    statuses: StdMutex<HashMap<String, Value>>,  // session_id -> status json
    last_launch_params: StdMutex<Option<Value>>,
}

async fn spawn_mock_codex_ws(state: Arc<MockCodexState>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let state = Arc::clone(&state);
            tokio::spawn(async move {
                let expected = state.expected_auth.clone();
                let ws_res = accept_hdr_async(
                    stream,
                    move |req: &WsRequest, resp: WsResponse| -> Result<WsResponse, ErrorResponse> {
                        if let Some(ref expected_hdr) = expected {
                            let actual = req
                                .headers()
                                .get("authorization")
                                .and_then(|v| v.to_str().ok());
                            assert_eq!(actual, Some(expected_hdr.as_str()));
                        }
                        Ok(resp)
                    },
                )
                .await;
                let Ok(mut ws) = ws_res else {
                    return;
                };

                while let Some(Ok(msg)) = ws.next().await {
                    let Message::Text(text) = msg else {
                        continue;
                    };
                    let req: Value = serde_json::from_str(text.as_str()).unwrap();
                    let id = req["id"].as_u64().unwrap();
                    let method = req["method"].as_str().unwrap();
                    let params = &req["params"];

                    match method {
                        "thread/start" => {
                            let key = params["idempotency_key"].as_str().unwrap().to_string();
                            *state.last_launch_params.lock().unwrap() = Some(params.clone());
                            let (session_id, deduplicated) = {
                                let mut sessions = state.sessions.lock().unwrap();
                                if let Some(existing) = sessions.get(&key) {
                                    (existing.clone(), true)
                                } else {
                                    let n = state.launch_count.fetch_add(1, Ordering::SeqCst) + 1;
                                    let sid = format!("codex-thread-{n}");
                                    sessions.insert(key, sid.clone());
                                    state
                                        .statuses
                                        .lock()
                                        .unwrap()
                                        .insert(sid.clone(), json!({ "state": "running" }));
                                    (sid, false)
                                }
                            };
                            let resp = json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "thread_id": session_id,
                                    "deduplicated": deduplicated,
                                    "status": { "state": "running" }
                                }
                            });
                            let _ = ws.send(Message::Text(resp.to_string().into())).await;
                        }
                        "thread/status" => {
                            if state.force_drop_next_status.swap(false, Ordering::SeqCst) {
                                let _ = ws.close(None).await;
                                break;
                            }
                            let sid = params["session_id"].as_str().unwrap();
                            let status = state
                                .statuses
                                .lock()
                                .unwrap()
                                .get(sid)
                                .cloned()
                                .unwrap_or_else(|| json!({ "state": "running" }));
                            let resp = json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": status,
                            });
                            let _ = ws.send(Message::Text(resp.to_string().into())).await;
                        }
                        "thread/reattach" => {
                            state.reattach_count.fetch_add(1, Ordering::SeqCst);
                            let sid = params["session_id"].as_str().unwrap();
                            let status = state
                                .statuses
                                .lock()
                                .unwrap()
                                .get(sid)
                                .cloned()
                                .unwrap_or_else(|| json!({ "state": "running" }));
                            let resp = json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": status,
                            });
                            let _ = ws.send(Message::Text(resp.to_string().into())).await;
                        }
                        "thread/checkpoint" => {
                            state.checkpoint_count.fetch_add(1, Ordering::SeqCst);
                            let sid = params["session_id"].as_str().unwrap();
                            let resp = json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "ack": "accepted",
                                    "checkpoint_id": format!("codex-ckpt-{sid}"),
                                }
                            });
                            let _ = ws.send(Message::Text(resp.to_string().into())).await;
                        }
                        "thread/interrupt" => {
                            state.cancel_count.fetch_add(1, Ordering::SeqCst);
                            let sid = params["session_id"].as_str().unwrap();
                            if state.cancel_returns_unknown.load(Ordering::SeqCst) {
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "verification": "unknown",
                                        "detail": "worker host unreachable",
                                    }
                                });
                                let _ = ws.send(Message::Text(resp.to_string().into())).await;
                            } else {
                                state.statuses.lock().unwrap().insert(
                                    sid.to_string(),
                                    json!({ "state": "cancelled", "reason": "interrupted" }),
                                );
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "verification": "confirmed_stopped",
                                        "confirmed_stopped": true,
                                        "detail": "codex thread interrupted",
                                    }
                                });
                                let _ = ws.send(Message::Text(resp.to_string().into())).await;
                            }
                        }
                        _ => {}
                    }
                }
            });
        }
    });

    format!("ws://{addr}")
}

// ---------------------------------------------------------------------------
// Mock Hermes Gateway HTTP server
// ---------------------------------------------------------------------------

#[derive(Default)]
struct MockHermesState {
    launch_count: AtomicUsize,
    cancel_count: AtomicUsize,
    reattach_count: AtomicUsize,
    fail_status_with_503: AtomicBool,
    fail_cancel_with_503: AtomicBool,
    statuses: Mutex<HashMap<String, Value>>,
    sessions_by_key: Mutex<HashMap<String, String>>,
}

async fn spawn_mock_hermes_http(state: Arc<MockHermesState>) -> String {
    async fn handle_launch(
        State(st): State<Arc<MockHermesState>>,
        Json(body): Json<Value>,
    ) -> (StatusCode, Json<Value>) {
        let key = body["idempotency_key"].as_str().unwrap().to_string();
        let mut by_key = st.sessions_by_key.lock().await;
        if let Some(existing) = by_key.get(&key) {
            return (
                StatusCode::OK,
                Json(json!({
                    "session_id": existing,
                    "deduplicated": true,
                    "status": { "state": "running" }
                })),
            );
        }
        let n = st.launch_count.fetch_add(1, Ordering::SeqCst) + 1;
        let sid = format!("hermes-sess-{n}");
        by_key.insert(key, sid.clone());
        st.statuses
            .lock()
            .await
            .insert(sid.clone(), json!({ "state": "running" }));
        (
            StatusCode::OK,
            Json(json!({
                "session_id": sid,
                "deduplicated": false,
                "status": { "state": "running" }
            })),
        )
    }

    async fn handle_status(
        State(st): State<Arc<MockHermesState>>,
        Path(sid): Path<String>,
    ) -> (StatusCode, Json<Value>) {
        if st.fail_status_with_503.load(Ordering::SeqCst) {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "gateway partitioned" })),
            );
        }
        let status = st
            .statuses
            .lock()
            .await
            .get(&sid)
            .cloned()
            .unwrap_or_else(|| json!({ "state": "running" }));
        (StatusCode::OK, Json(status))
    }

    async fn handle_checkpoint(Path(sid): Path<String>) -> (StatusCode, Json<Value>) {
        (
            StatusCode::OK,
            Json(json!({
                "ack": "accepted",
                "checkpoint_id": format!("hermes-ckpt-{sid}"),
            })),
        )
    }

    async fn handle_cancel(
        State(st): State<Arc<MockHermesState>>,
        Path(sid): Path<String>,
    ) -> (StatusCode, Json<Value>) {
        st.cancel_count.fetch_add(1, Ordering::SeqCst);
        if st.fail_cancel_with_503.load(Ordering::SeqCst) {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "host unreachable during cancel" })),
            );
        }
        st.statuses
            .lock()
            .await
            .insert(sid, json!({ "state": "cancelled", "reason": "stopped" }));
        (
            StatusCode::OK,
            Json(json!({
                "verification": "confirmed_stopped",
                "confirmed_stopped": true,
                "detail": "hermes profile stopped",
            })),
        )
    }

    async fn handle_reattach(
        State(st): State<Arc<MockHermesState>>,
        Path(sid): Path<String>,
    ) -> (StatusCode, Json<Value>) {
        st.reattach_count.fetch_add(1, Ordering::SeqCst);
        if st.fail_status_with_503.load(Ordering::SeqCst) {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "still unreachable" })),
            );
        }
        let status = st
            .statuses
            .lock()
            .await
            .get(&sid)
            .cloned()
            .unwrap_or_else(|| json!({ "state": "running" }));
        (StatusCode::OK, Json(status))
    }

    let app = Router::new()
        .route("/v1/profiles/launch", post(handle_launch))
        .route("/v1/sessions/{sid}/status", get(handle_status))
        .route("/v1/sessions/{sid}/checkpoint", post(handle_checkpoint))
        .route("/v1/sessions/{sid}/cancel", post(handle_cancel))
        .route("/v1/sessions/{sid}/reattach", post(handle_reattach))
        .with_state(state);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{addr}")
}

// ---------------------------------------------------------------------------
// Mock Cursor Cloud HTTPS API server
// ---------------------------------------------------------------------------

#[derive(Default)]
struct MockCursorState {
    expected_api_key: String,
    launch_count: AtomicUsize,
    stop_count: AtomicUsize,
    fail_stop_with_503: AtomicBool,
    fail_status_with_503: AtomicBool,
    redirect_launch: AtomicBool,
    echo_secret_on_error: StdMutex<Option<String>>,
    last_launch_body: Mutex<Option<Value>>,
    statuses: Mutex<HashMap<String, Value>>,
    tasks_by_key: Mutex<HashMap<String, String>>,
}

async fn spawn_mock_cursor_http(state: Arc<MockCursorState>) -> String {
    async fn handle_launch(
        State(st): State<Arc<MockCursorState>>,
        headers: HeaderMap,
        Json(body): Json<Value>,
    ) -> (StatusCode, HeaderMap, Json<Value>) {
        let auth = headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default();
        assert_eq!(auth, format!("Bearer {}", st.expected_api_key));

        if st.redirect_launch.load(Ordering::SeqCst) {
            let mut h = HeaderMap::new();
            h.insert("location", "https://evil.example/steal".parse().unwrap());
            return (StatusCode::FOUND, h, Json(json!({})));
        }

        if let Some(secret) = st.echo_secret_on_error.lock().unwrap().clone() {
            return (
                StatusCode::BAD_REQUEST,
                HeaderMap::new(),
                Json(json!({ "error": format!("rejected credentials {secret}") })),
            );
        }

        *st.last_launch_body.lock().await = Some(body.clone());
        let key = body["idempotency_key"].as_str().unwrap().to_string();
        let mut by_key = st.tasks_by_key.lock().await;
        if let Some(existing) = by_key.get(&key) {
            return (
                StatusCode::OK,
                HeaderMap::new(),
                Json(json!({
                    "task_id": existing,
                    "deduplicated": true,
                    "status": { "state": "running" }
                })),
            );
        }

        let n = st.launch_count.fetch_add(1, Ordering::SeqCst) + 1;
        let tid = format!("cursor-task-{n}");
        by_key.insert(key, tid.clone());
        st.statuses
            .lock()
            .await
            .insert(tid.clone(), json!({ "state": "running" }));
        (
            StatusCode::OK,
            HeaderMap::new(),
            Json(json!({
                "task_id": tid,
                "deduplicated": false,
                "status": { "state": "running" }
            })),
        )
    }

    async fn handle_status(
        State(st): State<Arc<MockCursorState>>,
        Path(tid): Path<String>,
    ) -> (StatusCode, Json<Value>) {
        if st.fail_status_with_503.load(Ordering::SeqCst) {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "cloud api temporarily unavailable" })),
            );
        }
        let status = st
            .statuses
            .lock()
            .await
            .get(&tid)
            .cloned()
            .unwrap_or_else(|| json!({ "state": "running" }));
        (StatusCode::OK, Json(status))
    }

    async fn handle_checkpoint(Path(tid): Path<String>) -> (StatusCode, Json<Value>) {
        (
            StatusCode::OK,
            Json(json!({
                "ack": "accepted",
                "checkpoint_id": format!("cursor-ckpt-{tid}")
            })),
        )
    }

    async fn handle_stop(
        State(st): State<Arc<MockCursorState>>,
        Path(tid): Path<String>,
    ) -> (StatusCode, Json<Value>) {
        st.stop_count.fetch_add(1, Ordering::SeqCst);
        if st.fail_stop_with_503.load(Ordering::SeqCst) {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "network partition during stop" })),
            );
        }
        st.statuses
            .lock()
            .await
            .insert(tid, json!({ "state": "cancelled", "reason": "stopped" }));
        (
            StatusCode::OK,
            Json(json!({
                "verification": "confirmed_stopped",
                "confirmed_stopped": true,
                "detail": "cloud task stopped",
            })),
        )
    }

    let app = Router::new()
        .route("/v1/agents/tasks", post(handle_launch))
        .route("/v1/agents/tasks/{tid}", get(handle_status))
        .route("/v1/agents/tasks/{tid}/checkpoint", post(handle_checkpoint))
        .route("/v1/agents/tasks/{tid}/stop", post(handle_stop))
        .with_state(state);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{addr}")
}

// ---------------------------------------------------------------------------
// 1. Codex WebSocket adapter tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn codex_ws_adapter_launch_idempotency_disconnect_reattach_and_cancel() {
    let codex_secret = "codex_ws_secret_token_999";
    let worker_secret = "dispatch_worker_tok_abc123";
    let state = Arc::new(MockCodexState {
        expected_auth: Some(format!("Bearer {codex_secret}")),
        ..MockCodexState::default()
    });
    let ws_url = spawn_mock_codex_ws(Arc::clone(&state)).await;

    let adapter = CodexAdapter::new(
        CodexAdapterConfig::new(ws_url).with_auth_token(RuntimeSecret::new(codex_secret)),
    )
    .expect("valid loopback ws config");

    let domain = TestDomain::new();
    let req = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-codex-1").unwrap(),
        domain.org_id.clone(),
        domain.goal_id.clone(),
        TicketId::new("ticket-1").unwrap(),
        domain.agent_codex.clone(),
        None,
        RuntimeKind::Codex,
        "Implement feature X",
    )
    .with_mcp_bridge(McpBridgeConfig::new(
        "http://127.0.0.1:9000/mcp",
        RuntimeSecret::new(worker_secret),
    ));

    // Launch and verify wire MCP env injection.
    let receipt = adapter.launch(req.clone()).await.expect("codex launch");
    assert!(!receipt.deduplicated);
    assert_eq!(state.launch_count.load(Ordering::SeqCst), 1);
    let wire_params = state.last_launch_params.lock().unwrap().clone().unwrap();
    assert_eq!(
        wire_params["mcp_bridge"]["env"]["DISPATCH_WORKER_TOKEN"],
        worker_secret
    );

    // Duplicate delivery with same idempotency_key must deduplicate without extra RPC launch.
    let dup = adapter.launch(req).await.expect("deduplicated launch");
    assert!(dup.deduplicated);
    assert_eq!(dup.handle.session_id, receipt.handle.session_id);
    assert_eq!(state.launch_count.load(Ordering::SeqCst), 1);

    // Normal status polling.
    let st = adapter.poll_status(&receipt.handle).await.unwrap();
    assert_eq!(st, RuntimeSessionStatus::Running);

    // Server closes socket mid-poll -> Disconnected (not fatal error, run stays alive).
    state.force_drop_next_status.store(true, Ordering::SeqCst);
    let dropped = adapter.poll_status(&receipt.handle).await.unwrap();
    assert!(matches!(dropped, RuntimeSessionStatus::Disconnected { .. }));

    // Reattach opens fresh WS connection and recovers live session status.
    let recovered = adapter.reattach(&receipt.handle).await.unwrap();
    assert_eq!(recovered, RuntimeSessionStatus::Running);
    assert_eq!(state.reattach_count.load(Ordering::SeqCst), 1);

    // Checkpoint request.
    let ckpt = adapter
        .request_checkpoint(&receipt.handle, "45m checkpoint")
        .await
        .unwrap();
    assert!(matches!(ckpt, CheckpointAck::Accepted { .. }));

    // Unconfirmed cancel reports Unknown honestly.
    state.cancel_returns_unknown.store(true, Ordering::SeqCst);
    let unknown_stop = adapter
        .cancel(&receipt.handle, "operator stop")
        .await
        .unwrap();
    assert!(matches!(
        unknown_stop,
        RuntimeStopVerification::Unknown { .. }
    ));

    // Confirmed cancel reports ConfirmedStopped.
    state.cancel_returns_unknown.store(false, Ordering::SeqCst);
    let confirmed = adapter
        .cancel(&receipt.handle, "operator stop")
        .await
        .unwrap();
    assert!(confirmed.is_confirmed_stopped());
}

// ---------------------------------------------------------------------------
// 2. Hermes shared-host adapter tests (strict 1 active profile per HostId)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn hermes_adapter_enforces_single_active_profile_per_shared_host_and_recovers() {
    let state = Arc::new(MockHermesState::default());
    let base_url = spawn_mock_hermes_http(Arc::clone(&state)).await;
    let adapter = HermesAdapter::new(
        HermesAdapterConfig::new(base_url)
            .with_auth_token(RuntimeSecret::new("hermes_gw_secret_123")),
    )
    .unwrap();

    let domain = TestDomain::new();

    // Missing host_id must fail closed.
    let missing_host_req = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-hermes-nohost").unwrap(),
        domain.org_id.clone(),
        domain.goal_id.clone(),
        TicketId::new("ticket-h0").unwrap(),
        domain.agent_hermes_a.clone(),
        None,
        RuntimeKind::Hermes,
        "Run without host",
    );
    let err = adapter.launch(missing_host_req).await.unwrap_err();
    assert!(matches!(err, RuntimeError::MissingRequiredHost { .. }));

    // Launch profile A on shared host.
    let req_a = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-hermes-a").unwrap(),
        domain.org_id.clone(),
        domain.goal_id.clone(),
        TicketId::new("ticket-ha").unwrap(),
        domain.agent_hermes_a.clone(),
        Some(domain.host_shared.clone()),
        RuntimeKind::Hermes,
        "Profile A work",
    )
    .with_profile("profile-alpha");

    let receipt_a = adapter.launch(req_a.clone()).await.unwrap();
    assert!(!receipt_a.deduplicated);
    assert_eq!(
        adapter.active_execution_on_host(&domain.host_shared).await,
        Some(ExecutionId::new("exec-hermes-a").unwrap())
    );

    // Duplicate delivery of profile A deduplicates cleanly despite host being occupied.
    let dup_a = adapter.launch(req_a).await.unwrap();
    assert!(dup_a.deduplicated);
    assert_eq!(state.launch_count.load(Ordering::SeqCst), 1);

    // Second distinct profile B on the SAME shared host MUST be rejected before hitting gateway!
    let req_b = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-hermes-b").unwrap(),
        domain.org_id.clone(),
        domain.goal_id.clone(),
        TicketId::new("ticket-hb").unwrap(),
        domain.agent_hermes_b.clone(),
        Some(domain.host_shared.clone()),
        RuntimeKind::Hermes,
        "Profile B work",
    )
    .with_profile("profile-beta");
    let conflict = adapter.launch(req_b.clone()).await.unwrap_err();
    assert!(matches!(conflict, RuntimeError::SharedHostOccupied { .. }));
    assert_eq!(state.launch_count.load(Ordering::SeqCst), 1);

    // Gateway 503 during poll -> Disconnected without releasing host lock.
    state.fail_status_with_503.store(true, Ordering::SeqCst);
    let disconnected = adapter.poll_status(&receipt_a.handle).await.unwrap();
    assert!(matches!(
        disconnected,
        RuntimeSessionStatus::Disconnected { .. }
    ));
    assert!(
        adapter
            .active_execution_on_host(&domain.host_shared)
            .await
            .is_some()
    );

    // Gateway recovers -> reattach restores Running.
    state.fail_status_with_503.store(false, Ordering::SeqCst);
    let reattached = adapter.reattach(&receipt_a.handle).await.unwrap();
    assert_eq!(reattached, RuntimeSessionStatus::Running);

    // Unconfirmed cancel (503) returns Unknown and KEEPS host occupancy lock held!
    state.fail_cancel_with_503.store(true, Ordering::SeqCst);
    let unknown_stop = adapter.cancel(&receipt_a.handle, "stop").await.unwrap();
    assert!(matches!(
        unknown_stop,
        RuntimeStopVerification::Unknown { .. }
    ));
    assert!(
        adapter
            .active_execution_on_host(&domain.host_shared)
            .await
            .is_some()
    );
    assert!(matches!(
        adapter.launch(req_b.clone()).await.unwrap_err(),
        RuntimeError::SharedHostOccupied { .. }
    ));

    // Confirmed cancel releases shared host occupancy so profile B can now launch!
    state.fail_cancel_with_503.store(false, Ordering::SeqCst);
    let confirmed = adapter.cancel(&receipt_a.handle, "stop").await.unwrap();
    assert!(confirmed.is_confirmed_stopped());
    assert!(
        adapter
            .active_execution_on_host(&domain.host_shared)
            .await
            .is_none()
    );

    let receipt_b = adapter.launch(req_b).await.unwrap();
    assert!(!receipt_b.deduplicated);
    assert_eq!(state.launch_count.load(Ordering::SeqCst), 2);
}

// ---------------------------------------------------------------------------
// 3. Cursor Cloud outbound HTTPS adapter tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn cursor_cloud_adapter_mcp_config_idempotency_no_redirects_and_honest_unknown_stop() {
    let api_key = "cur_live_secret_key_xyz987";
    let worker_tok = "dispatch_worker_bearer_secret_777";
    let state = Arc::new(MockCursorState {
        expected_api_key: api_key.to_string(),
        ..MockCursorState::default()
    });
    let base_url = spawn_mock_cursor_http(Arc::clone(&state)).await;

    let mut cfg = CursorCloudAdapterConfig::new(base_url, RuntimeSecret::new(api_key));
    cfg.private_network_hint = Some("tailnet-private".to_string());
    let adapter = CursorCloudAdapter::new(cfg).unwrap();

    let domain = TestDomain::new();
    let req = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-cursor-1").unwrap(),
        domain.org_id.clone(),
        domain.goal_id.clone(),
        TicketId::new("ticket-c1").unwrap(),
        domain.agent_cursor.clone(),
        None,
        RuntimeKind::CursorCloud,
        "Run cloud refactor",
    )
    .with_mcp_bridge(McpBridgeConfig::new(
        "https://mcp.example.internal/v1",
        RuntimeSecret::new(worker_tok),
    ));

    let receipt = adapter.launch(req.clone()).await.unwrap();
    assert!(!receipt.deduplicated);

    // Verify private MCP config transmitted on wire.
    let body = state.last_launch_body.lock().await.clone().unwrap();
    assert_eq!(
        body["mcp_servers"]["dispatch"]["url"],
        "https://mcp.example.internal/v1"
    );
    assert_eq!(
        body["mcp_servers"]["dispatch"]["headers"]["Authorization"],
        format!("Bearer {worker_tok}")
    );

    // Idempotent duplicate delivery.
    let dup = adapter.launch(req).await.unwrap();
    assert!(dup.deduplicated);
    assert_eq!(state.launch_count.load(Ordering::SeqCst), 1);

    // Redirects must never be followed (returns 302 HTTP error rather than following).
    state.redirect_launch.store(true, Ordering::SeqCst);
    let redirect_req = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-cursor-redirect").unwrap(),
        domain.org_id.clone(),
        domain.goal_id.clone(),
        TicketId::new("ticket-c2").unwrap(),
        domain.agent_cursor.clone(),
        None,
        RuntimeKind::CursorCloud,
        "Should reject redirect",
    );
    let redirect_err = adapter.launch(redirect_req).await.unwrap_err();
    assert!(matches!(
        redirect_err,
        RuntimeError::HttpStatus { status: 302, .. }
    ));
    state.redirect_launch.store(false, Ordering::SeqCst);

    // Ambiguous stop failure (503) returns RuntimeStopVerification::Unknown!
    state.fail_stop_with_503.store(true, Ordering::SeqCst);
    let unknown = adapter.cancel(&receipt.handle, "stop").await.unwrap();
    assert!(matches!(unknown, RuntimeStopVerification::Unknown { .. }));

    // Confirmed stop when reachable.
    state.fail_stop_with_503.store(false, Ordering::SeqCst);
    let stopped = adapter.cancel(&receipt.handle, "stop").await.unwrap();
    assert!(stopped.is_confirmed_stopped());
}

// ---------------------------------------------------------------------------
// 4. Antigravity dedicated-host ACP adapter tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn antigravity_adapter_enforces_one_run_per_agent_grace_period_force_kill_and_unknown_probe()
{
    let transport = Arc::new(MockAcpProcessTransport::new());
    let adapter = AntigravityAdapter::new(
        AntigravityAdapterConfig {
            binary: "agy".to_string(),
            base_args: vec!["acp".to_string()],
            cancel_grace_period: Duration::from_millis(60),
            cancel_poll_interval: Duration::from_millis(20),
        },
        Arc::clone(&transport) as _,
    )
    .unwrap();

    let domain = TestDomain::new();

    // Launch first run on agent_antigravity.
    let req1 = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-agy-1").unwrap(),
        domain.org_id.clone(),
        domain.goal_id.clone(),
        TicketId::new("ticket-a1").unwrap(),
        domain.agent_antigravity.clone(),
        None,
        RuntimeKind::Antigravity,
        "Run task 1",
    );
    let receipt1 = adapter.launch(req1.clone()).await.unwrap();
    assert!(!receipt1.deduplicated);

    // Duplicate delivery deduplicates.
    let dup1 = adapter.launch(req1).await.unwrap();
    assert!(dup1.deduplicated);
    assert_eq!(transport.launched_specs().len(), 1);

    // Second distinct run on the SAME agent must be rejected (strictly 1 active run per agent).
    let req2 = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-agy-2").unwrap(),
        domain.org_id.clone(),
        domain.goal_id.clone(),
        TicketId::new("ticket-a2").unwrap(),
        domain.agent_antigravity.clone(),
        None,
        RuntimeKind::Antigravity,
        "Run task 2",
    );
    assert!(matches!(
        adapter.launch(req2.clone()).await.unwrap_err(),
        RuntimeError::AgentOccupied { .. }
    ));

    // Configure process 1 to ignore graceful cancel so grace period expires -> escalates to force_kill!
    transport.set_process_behavior(
        &receipt1.handle.session_id,
        MockProcessBehavior {
            state: ProcessProbeState::Running,
            exits_gracefully_on_cancel: false,
            force_kill_result: ForceKillResult::ConfirmedKilled {
                detail: Some("SIGKILL confirmed".to_string()),
            },
            fail_probe_with: None,
            reattach_state: None,
        },
    );

    let verification = adapter
        .cancel(&receipt1.handle, "stop stubborn process")
        .await
        .unwrap();
    assert!(verification.is_confirmed_stopped());
    assert_eq!(
        transport.graceful_cancel_calls(),
        vec![receipt1.handle.session_id.clone()]
    );
    assert_eq!(
        transport.force_kill_calls(),
        vec![receipt1.handle.session_id.clone()]
    );
    assert!(
        adapter
            .active_execution_for_agent(&domain.agent_antigravity)
            .await
            .is_none()
    );

    // Now req2 can launch; simulate probe failure on cancel -> honest Unknown, retaining agent lock!
    let receipt2 = adapter.launch(req2).await.unwrap();
    transport.set_process_behavior(
        &receipt2.handle.session_id,
        MockProcessBehavior {
            state: ProcessProbeState::Running,
            exits_gracefully_on_cancel: false,
            force_kill_result: ForceKillResult::Unknown {
                reason: "pid lookup failed".to_string(),
            },
            fail_probe_with: Some("process table unreadable".to_string()),
            reattach_state: None,
        },
    );
    let unknown_stop = adapter.cancel(&receipt2.handle, "stop").await.unwrap();
    assert!(matches!(
        unknown_stop,
        RuntimeStopVerification::Unknown { .. }
    ));
    assert!(
        adapter
            .active_execution_for_agent(&domain.agent_antigravity)
            .await
            .is_some()
    );
}

// ---------------------------------------------------------------------------
// 5. Execution guardrails: 10m stall, 45m soft checkpoint + auto-continue,
//    stop-during-checkpoint, 90m hard ceiling, and goal caps (4h / 15 / 3)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn supervisor_enforces_stall_soft_checkpoint_auto_continue_and_hard_ceiling_with_injectable_clock()
 {
    let domain = TestDomain::new();
    let store = Arc::new(InMemoryExecutionRuntimeStore::new());
    domain.register_store_fixtures(&store, &["ticket-stall", "ticket-long", "ticket-ckpt-stop"]);

    let transport = Arc::new(MockAcpProcessTransport::new());
    let agy_adapter = Arc::new(
        AntigravityAdapter::new(
            AntigravityAdapterConfig::default(),
            Arc::clone(&transport) as _,
        )
        .unwrap(),
    );

    let mut registry = RuntimeRegistry::new();
    registry.register(agy_adapter);

    let clock = Arc::new(ManualClock::new(anchor_time()));
    let supervisor = ExecutionSupervisor::new(
        Arc::new(registry),
        Arc::clone(&store) as _,
        Arc::clone(&clock) as _,
        SupervisorConfig::default(),
    )
    .unwrap();

    // --- A. 10-minute (600s) Stall Timeout ---
    let sub_stall = domain.subtask("ticket-stall");
    let exec_stall = ExecutionId::new("exec-stall-1").unwrap();
    let req_stall = RuntimeLaunchRequest::new(
        exec_stall.clone(),
        domain.org_id.clone(),
        domain.goal_id.clone(),
        sub_stall.ticket_id().clone(),
        domain.agent_antigravity.clone(),
        None,
        RuntimeKind::Antigravity,
        "Run that stalls",
    );
    supervisor
        .launch_execution(
            &sub_stall,
            &domain.agent_antigravity,
            &domain.roster,
            req_stall,
        )
        .await
        .unwrap();

    // Polling `Running` (no progress/heartbeat) must NOT reset the 10m stall timer.
    clock.advance(Duration::from_secs(300));
    assert_eq!(
        supervisor.poll_execution(&exec_stall).await.unwrap(),
        RuntimeSessionStatus::Running
    );
    assert_eq!(
        supervisor.tick_execution(&exec_stall).await.unwrap(),
        ExecutionGuardrailStatus::Healthy
    );

    // Advance another 300s -> 600s idle -> StallCancelled!
    clock.advance(Duration::from_secs(300));
    let status = supervisor.tick_execution(&exec_stall).await.unwrap();
    assert_eq!(status, ExecutionGuardrailStatus::Stalled);
    assert_eq!(
        supervisor
            .execution_record(&exec_stall)
            .await
            .unwrap()
            .outcome(),
        ExecutionOutcome::Cancelled
    );
    assert!(!supervisor.is_agent_locked(&domain.agent_antigravity).await);
    assert!(supervisor.events().await.iter().any(|ev| matches!(
        ev,
        SupervisorEvent::StallCancelled {
            execution_id,
            idle_secs: 600,
            verification: RuntimeStopVerification::ConfirmedStopped { .. }
        } if execution_id == &exec_stall
    )));
    assert_eq!(
        store
            .goal_usage_snapshot(&domain.org_id, &domain.goal_id)
            .unwrap()
            .active_secs,
        600
    );

    // --- B. 45m Soft Checkpoint + Auto-Continue -> 90m Hard Ceiling ---
    supervisor.clear_events().await;
    let sub_long = domain.subtask("ticket-long");
    let exec_long = ExecutionId::new("exec-long-1").unwrap();
    let req_long = RuntimeLaunchRequest::new(
        exec_long.clone(),
        domain.org_id.clone(),
        domain.goal_id.clone(),
        sub_long.ticket_id().clone(),
        domain.agent_antigravity.clone(),
        None,
        RuntimeKind::Antigravity,
        "Long active run",
    );
    supervisor
        .launch_execution(
            &sub_long,
            &domain.agent_antigravity,
            &domain.roster,
            req_long,
        )
        .await
        .unwrap();

    // Send heartbeats every 5m (300s) up to 45m (2700s), including duplicate event ID check.
    for step in 1..=9 {
        clock.advance(Duration::from_secs(300));
        let event_id = format!("hb-{step}");
        assert!(
            supervisor
                .record_heartbeat(&exec_long, Some(&event_id))
                .await
                .unwrap()
        );
        // Duplicate delivery of same event_id is suppressed idempotently.
        assert!(
            !supervisor
                .record_heartbeat(&exec_long, Some(&event_id))
                .await
                .unwrap()
        );
        let tick = supervisor.tick_execution(&exec_long).await.unwrap();
        if step < 9 {
            assert_eq!(tick, ExecutionGuardrailStatus::Healthy);
        } else {
            assert_eq!(tick, ExecutionGuardrailStatus::SoftCheckpointReached);
        }
    }

    // Verify 45m checkpoint yielded, persisted active delta (+2700s -> 3300s total), and auto-continued!
    assert_eq!(
        supervisor
            .execution_record(&exec_long)
            .await
            .unwrap()
            .outcome(),
        ExecutionOutcome::Running
    );
    assert_eq!(
        store
            .goal_usage_snapshot(&domain.org_id, &domain.goal_id)
            .unwrap()
            .active_secs,
        600 + 2700
    );
    assert!(supervisor.events().await.iter().any(|ev| matches!(
        ev,
        SupervisorEvent::CheckpointYielded {
            execution_id,
            active_secs: 2700,
            continued: true,
            ..
        } if execution_id == &exec_long
    )));
    assert_eq!(transport.checkpoint_calls().len(), 1);

    // Keep sending heartbeats every 5m up to 90m (5400s) -> HardCeilingReached!
    for step in 10..=18 {
        clock.advance(Duration::from_secs(300));
        supervisor
            .record_heartbeat(&exec_long, Some(&format!("hb-{step}")))
            .await
            .unwrap();
        let tick = supervisor.tick_execution(&exec_long).await.unwrap();
        if step < 18 {
            assert_eq!(tick, ExecutionGuardrailStatus::Healthy);
        } else {
            assert_eq!(tick, ExecutionGuardrailStatus::HardCeilingReached);
        }
    }
    assert_eq!(
        supervisor
            .execution_record(&exec_long)
            .await
            .unwrap()
            .outcome(),
        ExecutionOutcome::Cancelled
    );
    assert!(supervisor.events().await.iter().any(|ev| matches!(
        ev,
        SupervisorEvent::HardCeilingReached {
            execution_id,
            active_secs: 5400,
            verification: RuntimeStopVerification::ConfirmedStopped { .. }
        } if execution_id == &exec_long
    )));

    // --- C. Stop-During-Checkpoint halts instead of auto-continuing ---
    supervisor.clear_events().await;
    let sub_ckpt_stop = domain.subtask("ticket-ckpt-stop");
    let exec_ckpt_stop = ExecutionId::new("exec-ckpt-stop").unwrap();
    let req_ckpt_stop = RuntimeLaunchRequest::new(
        exec_ckpt_stop.clone(),
        domain.org_id.clone(),
        domain.goal_id.clone(),
        sub_ckpt_stop.ticket_id().clone(),
        domain.agent_antigravity.clone(),
        None,
        RuntimeKind::Antigravity,
        "Run stopped externally before checkpoint",
    );
    supervisor
        .launch_execution(
            &sub_ckpt_stop,
            &domain.agent_antigravity,
            &domain.roster,
            req_ckpt_stop,
        )
        .await
        .unwrap();

    for step in 1..=9 {
        clock.advance(Duration::from_secs(300));
        supervisor
            .record_heartbeat(&exec_ckpt_stop, Some(&format!("hb-s-{step}")))
            .await
            .unwrap();
        if step == 9 {
            // Simulate an external API process writing a durable StopControl before checkpoint check.
            store
                .set_ticket_stop(
                    &domain.org_id,
                    sub_ckpt_stop.ticket_id(),
                    &StopControl::new(StopScope::Ticket, "operator paused at checkpoint").unwrap(),
                )
                .await
                .unwrap();
        }
        let _ = supervisor.tick_execution(&exec_ckpt_stop).await.unwrap();
    }

    assert_eq!(
        supervisor
            .execution_record(&exec_ckpt_stop)
            .await
            .unwrap()
            .outcome(),
        ExecutionOutcome::Cancelled
    );
    assert!(supervisor.events().await.iter().any(|ev| matches!(
        ev,
        SupervisorEvent::CheckpointYielded {
            execution_id,
            continued: false,
            ..
        } if execution_id == &exec_ckpt_stop
    )));
}

#[tokio::test]
async fn supervisor_fails_closed_before_launch_on_all_three_goal_guardrail_caps() {
    let domain = TestDomain::new();
    let store = Arc::new(InMemoryExecutionRuntimeStore::new());
    domain.register_store_fixtures(&store, &["ticket-cap"]);

    let transport = Arc::new(MockAcpProcessTransport::new());
    let mut registry = RuntimeRegistry::new();
    registry.register(Arc::new(
        AntigravityAdapter::new(
            AntigravityAdapterConfig::default(),
            Arc::clone(&transport) as _,
        )
        .unwrap(),
    ));
    let supervisor = ExecutionSupervisor::with_tokio_clock(
        Arc::new(registry),
        Arc::clone(&store) as _,
        SupervisorConfig::default(),
    )
    .unwrap();

    let sub = domain.subtask("ticket-cap");

    for (case_name, seeded_usage, expected_limit) in [
        (
            "4h active time cap",
            GoalUsage {
                active_secs: 14_400,
                attempts: 1,
                review_rounds: 0,
            },
            GoalLimitExceeded::MaxActiveSecs,
        ),
        (
            "15 attempts cap",
            GoalUsage {
                active_secs: 600,
                attempts: 15,
                review_rounds: 0,
            },
            GoalLimitExceeded::MaxAttempts,
        ),
        (
            "3 unsuccessful review rounds cap",
            GoalUsage {
                active_secs: 600,
                attempts: 3,
                review_rounds: 3,
            },
            GoalLimitExceeded::MaxReviewRounds,
        ),
    ] {
        store.seed_goal_usage(domain.org_id.clone(), domain.goal_id.clone(), seeded_usage);
        let req = RuntimeLaunchRequest::new(
            ExecutionId::new(format!("exec-cap-{}", expected_limit as u8)).unwrap(),
            domain.org_id.clone(),
            domain.goal_id.clone(),
            sub.ticket_id().clone(),
            domain.agent_antigravity.clone(),
            None,
            RuntimeKind::Antigravity,
            case_name,
        );
        let err = supervisor
            .launch_execution(&sub, &domain.agent_antigravity, &domain.roster, req)
            .await
            .expect_err(case_name);
        match err {
            SupervisorError::GoalBudgetExhausted { reasons, .. } => {
                assert!(
                    reasons.contains(&expected_limit),
                    "case {case_name}: {reasons:?}"
                );
            }
            other => panic!("expected GoalBudgetExhausted for {case_name}, got {other:?}"),
        }
        // Fail-closed: zero launches invoked and zero locks acquired!
        assert_eq!(transport.launched_specs().len(), 0);
        assert!(!supervisor.is_ticket_locked(sub.ticket_id()).await);
        assert!(!supervisor.is_agent_locked(&domain.agent_antigravity).await);
    }
}

// ---------------------------------------------------------------------------
// 6. Honest Stop Ticket & Stop Goal across ALL 4 runtimes + UnknownHold +
//    Startup Rehydration + reconcile_unknown_holds()
// ---------------------------------------------------------------------------

#[tokio::test]
async fn honest_stop_ticket_and_stop_goal_across_all_four_runtimes_unknown_hold_and_rehydration() {
    let domain = TestDomain::new();
    let store = Arc::new(InMemoryExecutionRuntimeStore::new());
    domain.register_store_fixtures(
        &store,
        &[
            "ticket-codex",
            "ticket-hermes",
            "ticket-cursor",
            "ticket-agy",
        ],
    );

    // Spin up all 4 runtime adapters.
    let codex_state = Arc::new(MockCodexState::default());
    let codex_ws = spawn_mock_codex_ws(Arc::clone(&codex_state)).await;
    let codex_adapter = Arc::new(CodexAdapter::new(CodexAdapterConfig::new(codex_ws)).unwrap());

    let hermes_state = Arc::new(MockHermesState::default());
    let hermes_url = spawn_mock_hermes_http(Arc::clone(&hermes_state)).await;
    let hermes_adapter =
        Arc::new(HermesAdapter::new(HermesAdapterConfig::new(hermes_url)).unwrap());

    let cursor_state = Arc::new(MockCursorState {
        expected_api_key: "cur_test_key".to_string(),
        ..MockCursorState::default()
    });
    let cursor_url = spawn_mock_cursor_http(Arc::clone(&cursor_state)).await;
    let cursor_adapter = Arc::new(
        CursorCloudAdapter::new(CursorCloudAdapterConfig::new(
            cursor_url,
            RuntimeSecret::new("cur_test_key"),
        ))
        .unwrap(),
    );

    let agy_transport = Arc::new(MockAcpProcessTransport::new());
    let agy_adapter = Arc::new(
        AntigravityAdapter::new(
            AntigravityAdapterConfig::default(),
            Arc::clone(&agy_transport) as _,
        )
        .unwrap(),
    );

    let mut registry = RuntimeRegistry::new();
    registry
        .register(codex_adapter)
        .register(Arc::clone(&hermes_adapter) as _)
        .register(cursor_adapter)
        .register(agy_adapter);
    let registry = Arc::new(registry);

    let supervisor = ExecutionSupervisor::with_tokio_clock(
        Arc::clone(&registry),
        Arc::clone(&store) as _,
        SupervisorConfig::default(),
    )
    .unwrap();

    // Launch 4 concurrent active runs — one on each runtime!
    let sub_codex = domain.subtask("ticket-codex");
    let exec_codex = ExecutionId::new("exec-all-codex").unwrap();
    let r_codex = supervisor
        .launch_execution(
            &sub_codex,
            &domain.agent_codex,
            &domain.roster,
            RuntimeLaunchRequest::new(
                exec_codex.clone(),
                domain.org_id.clone(),
                domain.goal_id.clone(),
                sub_codex.ticket_id().clone(),
                domain.agent_codex.clone(),
                None,
                RuntimeKind::Codex,
                "codex job",
            ),
        )
        .await
        .unwrap();

    let sub_hermes = domain.subtask("ticket-hermes");
    let exec_hermes = ExecutionId::new("exec-all-hermes").unwrap();
    let r_hermes = supervisor
        .launch_execution(
            &sub_hermes,
            &domain.agent_hermes_a,
            &domain.roster,
            RuntimeLaunchRequest::new(
                exec_hermes.clone(),
                domain.org_id.clone(),
                domain.goal_id.clone(),
                sub_hermes.ticket_id().clone(),
                domain.agent_hermes_a.clone(),
                Some(domain.host_shared.clone()),
                RuntimeKind::Hermes,
                "hermes job",
            ),
        )
        .await
        .unwrap();

    let sub_cursor = domain.subtask("ticket-cursor");
    let exec_cursor = ExecutionId::new("exec-all-cursor").unwrap();
    let _r_cursor = supervisor
        .launch_execution(
            &sub_cursor,
            &domain.agent_cursor,
            &domain.roster,
            RuntimeLaunchRequest::new(
                exec_cursor.clone(),
                domain.org_id.clone(),
                domain.goal_id.clone(),
                sub_cursor.ticket_id().clone(),
                domain.agent_cursor.clone(),
                None,
                RuntimeKind::CursorCloud,
                "cursor job",
            ),
        )
        .await
        .unwrap();

    let sub_agy = domain.subtask("ticket-agy");
    let exec_agy = ExecutionId::new("exec-all-agy").unwrap();
    let _r_agy = supervisor
        .launch_execution(
            &sub_agy,
            &domain.agent_antigravity,
            &domain.roster,
            RuntimeLaunchRequest::new(
                exec_agy.clone(),
                domain.org_id.clone(),
                domain.goal_id.clone(),
                sub_agy.ticket_id().clone(),
                domain.agent_antigravity.clone(),
                None,
                RuntimeKind::Antigravity,
                "antigravity job",
            ),
        )
        .await
        .unwrap();

    // 1) Disconnect recovery on Codex: drop WS -> poll -> Disconnected (NOT cancelled!), then reattach.
    codex_state
        .force_drop_next_status
        .store(true, Ordering::SeqCst);
    let poll = supervisor.poll_execution(&exec_codex).await.unwrap();
    assert!(matches!(poll, RuntimeSessionStatus::Disconnected { .. }));
    assert!(supervisor.is_session_disconnected(&exec_codex).await);
    assert_eq!(
        supervisor
            .execution_record(&exec_codex)
            .await
            .unwrap()
            .outcome(),
        ExecutionOutcome::Running
    );
    let reattached = supervisor.reattach_execution(&exec_codex).await.unwrap();
    assert_eq!(reattached, RuntimeSessionStatus::Running);
    assert!(!supervisor.is_session_disconnected(&exec_codex).await);
    let _ = r_codex;

    // 2) Stop Ticket on CursorCloud -> confirmed stop releases Cursor locks immediately.
    let ticket_stop = supervisor
        .stop_ticket(&domain.org_id, sub_cursor.ticket_id(), "stop cursor ticket")
        .await
        .unwrap();
    assert_eq!(ticket_stop.confirmed_cancelled, vec![exec_cursor.clone()]);
    assert!(ticket_stop.entered_unknown_hold.is_empty());
    assert!(!supervisor.is_ticket_locked(sub_cursor.ticket_id()).await);
    assert!(!supervisor.is_agent_locked(&domain.agent_cursor).await);

    // 3) Partition Hermes host so its stop cannot be confirmed, then trigger Stop Goal!
    hermes_state
        .fail_cancel_with_503
        .store(true, Ordering::SeqCst);
    hermes_state
        .fail_status_with_503
        .store(true, Ordering::SeqCst);

    let goal_stop = supervisor
        .stop_goal(&domain.org_id, &domain.goal_id, "operator stop goal")
        .await
        .unwrap();

    // Codex and Antigravity confirmed stopped and released locks; Hermes entered UnknownHold and KEPT locks!
    assert!(goal_stop.confirmed_cancelled.contains(&exec_codex));
    assert!(goal_stop.confirmed_cancelled.contains(&exec_agy));
    assert_eq!(goal_stop.entered_unknown_hold, vec![exec_hermes.clone()]);

    assert!(!supervisor.is_ticket_locked(sub_codex.ticket_id()).await);
    assert!(!supervisor.is_ticket_locked(sub_agy.ticket_id()).await);
    assert!(supervisor.is_ticket_locked(sub_hermes.ticket_id()).await);
    assert!(supervisor.is_agent_locked(&domain.agent_hermes_a).await);
    assert!(supervisor.is_host_locked(&domain.host_shared).await);
    assert_eq!(
        supervisor
            .execution_record(&exec_hermes)
            .await
            .unwrap()
            .outcome(),
        ExecutionOutcome::UnknownHold
    );

    // 4) Simulate coordinator restart via rehydrate_from_store() on a fresh supervisor!
    let restarted = ExecutionSupervisor::with_tokio_clock(
        Arc::clone(&registry),
        Arc::clone(&store) as _,
        SupervisorConfig::default(),
    )
    .unwrap();
    let active_rehydrated = restarted.rehydrate_from_store(false).await.unwrap();
    assert_eq!(active_rehydrated, 1);
    assert_eq!(
        restarted.unknown_hold_executions().await,
        vec![exec_hermes.clone()]
    );
    assert!(restarted.is_host_locked(&domain.host_shared).await);

    // Re-attach recovered handle for Hermes UnknownHold execution.
    restarted
        .attach_rehydrated_session(r_hermes.handle.clone())
        .await
        .unwrap();

    // While Hermes is STILL partitioned, reconcile_unknown_holds() must keep locks held!
    let first_reconcile = restarted.reconcile_unknown_holds().await.unwrap();
    assert!(first_reconcile.reconciled.is_empty());
    assert_eq!(first_reconcile.still_held, vec![exec_hermes.clone()]);
    assert!(restarted.is_host_locked(&domain.host_shared).await);

    // Network partition heals: Hermes responds cleanly and confirms stop on reconcile!
    hermes_state
        .fail_status_with_503
        .store(false, Ordering::SeqCst);
    hermes_state
        .fail_cancel_with_503
        .store(false, Ordering::SeqCst);

    let second_reconcile = restarted.reconcile_unknown_holds().await.unwrap();
    assert_eq!(
        second_reconcile.reconciled,
        vec![(exec_hermes.clone(), TerminalOutcome::Cancelled)]
    );
    assert!(second_reconcile.still_held.is_empty());

    // Locks are now cleanly released in both supervisor and adapter!
    assert!(!restarted.is_ticket_locked(sub_hermes.ticket_id()).await);
    assert!(!restarted.is_agent_locked(&domain.agent_hermes_a).await);
    assert!(!restarted.is_host_locked(&domain.host_shared).await);
    assert!(
        hermes_adapter
            .active_execution_on_host(&domain.host_shared)
            .await
            .is_none()
    );
    let persisted_hermes = store.get_execution(&exec_hermes).unwrap();
    assert_eq!(persisted_hermes.outcome(), ExecutionOutcome::Cancelled);
    assert!(persisted_hermes.reconciliation_note().is_some());
}

// ---------------------------------------------------------------------------
// 7. Redaction & Transport Security (HTTPS/WSS enforcement + zero secret leak)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn transport_tls_enforcement_and_secret_redaction_across_debug_and_errors() {
    // Non-loopback plaintext ws:// and http:// MUST fail closed.
    assert!(CodexAdapter::new(CodexAdapterConfig::new("ws://remote.example:8080/ws")).is_err());
    assert!(HermesAdapter::new(HermesAdapterConfig::new("http://10.20.30.40:8080")).is_err());
    assert!(
        CursorCloudAdapter::new(CursorCloudAdapterConfig::new(
            "http://api.cursor.com",
            RuntimeSecret::new("cur_key_123"),
        ))
        .is_err()
    );

    // Non-loopback wss:// and https:// pass validation.
    let codex_cfg = CodexAdapterConfig::new("wss://codex.example.internal/ws")
        .with_auth_token(RuntimeSecret::new("codex_top_secret_42"));
    assert!(codex_cfg.validate().is_ok());

    let hermes_cfg = HermesAdapterConfig::new("https://hermes.example.internal")
        .with_auth_token(RuntimeSecret::new("hermes_top_secret_42"));
    assert!(hermes_cfg.validate().is_ok());

    let cursor_cfg = CursorCloudAdapterConfig::new(
        "https://api.cursor.com",
        RuntimeSecret::new("cursor_top_secret_42"),
    );
    assert!(cursor_cfg.validate().is_ok());

    // Loopback ws:// and http:// pass validation for local mock tests.
    assert!(
        CodexAdapterConfig::new("ws://localhost:9001")
            .validate()
            .is_ok()
    );
    assert!(
        CodexAdapterConfig::new("ws://[::1]:9001")
            .validate()
            .is_ok()
    );
    assert!(
        HermesAdapterConfig::new("http://localhost:9002")
            .validate()
            .is_ok()
    );
    assert!(
        HermesAdapterConfig::new("http://[::1]:9002")
            .validate()
            .is_ok()
    );

    // Non-loopback plaintext MCP bridge URL fails request validation.
    let domain = TestDomain::new();
    let bad_mcp_req = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-sec-1").unwrap(),
        domain.org_id.clone(),
        domain.goal_id.clone(),
        TicketId::new("ticket-sec").unwrap(),
        domain.agent_cursor.clone(),
        None,
        RuntimeKind::CursorCloud,
        "Test prompt",
    )
    .with_mcp_bridge(McpBridgeConfig::new(
        "http://remote-mcp.example/mcp",
        RuntimeSecret::new("worker_top_secret_42"),
    ));
    assert!(bad_mcp_req.validate().is_err());

    // Debug output MUST NEVER leak any secret.
    let dbg_all = format!("{codex_cfg:?} {hermes_cfg:?} {cursor_cfg:?} {bad_mcp_req:?}");
    for secret in [
        "codex_top_secret_42",
        "hermes_top_secret_42",
        "cursor_top_secret_42",
        "worker_top_secret_42",
    ] {
        assert!(
            !dbg_all.contains(secret),
            "secret leaked into Debug output!"
        );
    }
    assert!(dbg_all.contains("[REDACTED]"));

    // Even if a remote HTTP error echoes the API key or worker token, errors MUST redact it!
    let api_key = "cur_echo_secret_987654";
    let worker_tok = "wrk_echo_secret_123456";
    let state = Arc::new(MockCursorState {
        expected_api_key: api_key.to_string(),
        echo_secret_on_error: StdMutex::new(Some(format!("{api_key} and {worker_tok}"))),
        ..MockCursorState::default()
    });
    let base_url = spawn_mock_cursor_http(Arc::clone(&state)).await;
    let adapter = CursorCloudAdapter::new(CursorCloudAdapterConfig::new(
        base_url,
        RuntimeSecret::new(api_key),
    ))
    .unwrap();

    let req = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-redact-1").unwrap(),
        domain.org_id,
        domain.goal_id,
        TicketId::new("ticket-redact").unwrap(),
        domain.agent_cursor,
        None,
        RuntimeKind::CursorCloud,
        "Trigger redacted error",
    )
    .with_mcp_bridge(McpBridgeConfig::new(
        "https://mcp.example.internal/v1",
        RuntimeSecret::new(worker_tok),
    ));

    let err = adapter.launch(req).await.unwrap_err();
    let err_str = err.to_string();
    assert!(
        !err_str.contains(api_key),
        "API key leaked in error: {err_str}"
    );
    assert!(
        !err_str.contains(worker_tok),
        "Worker token leaked in error: {err_str}"
    );
    assert!(err_str.contains("[REDACTED]"));
}

#[tokio::test]
async fn supervisor_halts_at_soft_checkpoint_when_goal_active_cap_becomes_exhausted() {
    let domain = TestDomain::new();
    let store = Arc::new(InMemoryExecutionRuntimeStore::new());
    domain.register_store_fixtures(&store, &["ticket-goal-cap-ckpt"]);
    // Seed 3h 40m (13,200s) active time: below 4h (14,400s) so launch succeeds,
    // but adding 45m (2,700s) at soft checkpoint crosses the 4h goal budget!
    store.seed_goal_usage(
        domain.org_id.clone(),
        domain.goal_id.clone(),
        GoalUsage {
            active_secs: 13_200,
            attempts: 1,
            review_rounds: 0,
        },
    );

    let transport = Arc::new(MockAcpProcessTransport::new());
    let mut registry = RuntimeRegistry::new();
    registry.register(Arc::new(
        AntigravityAdapter::new(
            AntigravityAdapterConfig::default(),
            Arc::clone(&transport) as _,
        )
        .unwrap(),
    ));
    let clock = Arc::new(ManualClock::new(anchor_time()));
    let supervisor = ExecutionSupervisor::new(
        Arc::new(registry),
        Arc::clone(&store) as _,
        Arc::clone(&clock) as _,
        SupervisorConfig::default(),
    )
    .unwrap();

    let sub = domain.subtask("ticket-goal-cap-ckpt");
    let exec_id = ExecutionId::new("exec-goal-cap-ckpt").unwrap();
    let req = RuntimeLaunchRequest::new(
        exec_id.clone(),
        domain.org_id.clone(),
        domain.goal_id.clone(),
        sub.ticket_id().clone(),
        domain.agent_antigravity.clone(),
        None,
        RuntimeKind::Antigravity,
        "Run crossing 4h cap at 45m checkpoint",
    );
    supervisor
        .launch_execution(&sub, &domain.agent_antigravity, &domain.roster, req)
        .await
        .unwrap();

    for step in 1..=9 {
        clock.advance(Duration::from_secs(300));
        supervisor
            .record_heartbeat(&exec_id, Some(&format!("hb-cap-{step}")))
            .await
            .unwrap();
        let _ = supervisor.tick_execution(&exec_id).await.unwrap();
    }

    assert_eq!(
        supervisor
            .execution_record(&exec_id)
            .await
            .unwrap()
            .outcome(),
        ExecutionOutcome::Cancelled
    );
    assert_eq!(
        store
            .goal_usage_snapshot(&domain.org_id, &domain.goal_id)
            .unwrap()
            .active_secs,
        13_200 + 2_700
    );
    let events = supervisor.events().await;
    assert!(events.iter().any(|ev| matches!(
        ev,
        SupervisorEvent::GoalBudgetExhausted { reasons, .. }
            if reasons.contains(&GoalLimitExceeded::MaxActiveSecs)
    )));
    assert!(events.iter().any(|ev| matches!(
        ev,
        SupervisorEvent::CheckpointYielded {
            execution_id,
            continued: false,
            ..
        } if execution_id == &exec_id
    )));
}

#[tokio::test]
async fn antigravity_std_process_transport_launches_probes_and_force_kills_real_child() {
    let adapter = AntigravityAdapter::with_std_process(AntigravityAdapterConfig {
        binary: "/bin/sh".to_string(),
        base_args: vec!["-c".to_string(), "sleep 30".to_string(), "--".to_string()],
        cancel_grace_period: Duration::from_millis(50),
        cancel_poll_interval: Duration::from_millis(25),
    })
    .unwrap();

    let domain = TestDomain::new();
    let req = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-std-proc-1").unwrap(),
        domain.org_id.clone(),
        domain.goal_id.clone(),
        TicketId::new("ticket-std-proc").unwrap(),
        domain.agent_antigravity.clone(),
        None,
        RuntimeKind::Antigravity,
        "Run real child process",
    )
    .with_mcp_bridge(McpBridgeConfig::new(
        "http://127.0.0.1:9999/mcp",
        RuntimeSecret::new("std_proc_worker_secret"),
    ));

    let receipt = adapter.launch(req).await.unwrap();
    assert_eq!(
        adapter.poll_status(&receipt.handle).await.unwrap(),
        RuntimeSessionStatus::Running
    );

    let stop = adapter.cancel(&receipt.handle, "stop child").await.unwrap();
    assert!(stop.is_confirmed_stopped());
    assert!(
        adapter
            .active_execution_for_agent(&domain.agent_antigravity)
            .await
            .is_none()
    );
}

#[tokio::test]
async fn cursor_cloud_enforces_bounded_response_body_limit() {
    let oversized_router = Router::new()
        .route(
            "/v1/agents/tasks",
            post(|| async {
                let huge = "x".repeat(8192);
                (StatusCode::OK, Json(json!({ "task_id": huge })))
            }),
        )
        .route(
            "/v1/agents/tasks/{tid}",
            get(|| async {
                let huge = "y".repeat(8192);
                (
                    StatusCode::OK,
                    Json(json!({ "state": "running", "detail": huge })),
                )
            }),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, oversized_router).await;
    });

    let mut cfg = CursorCloudAdapterConfig::new(
        format!("http://{addr}"),
        RuntimeSecret::new("cur_bound_key_123"),
    );
    cfg.max_response_bytes = 1024;
    let adapter = CursorCloudAdapter::new(cfg).unwrap();

    let domain = TestDomain::new();
    let req = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-oversize-1").unwrap(),
        domain.org_id.clone(),
        domain.goal_id.clone(),
        TicketId::new("ticket-oversize").unwrap(),
        domain.agent_cursor.clone(),
        None,
        RuntimeKind::CursorCloud,
        "Expect ambiguous launch on oversized 2xx launch body",
    );
    // Oversized HTTP 2xx launch body must be treated conservatively as AmbiguousLaunch.
    let launch_err = adapter.launch(req).await.unwrap_err();
    assert!(matches!(
        launch_err,
        RuntimeError::AmbiguousLaunch {
            runtime: RuntimeKind::CursorCloud,
            ..
        }
    ));

    // Oversized GET poll_status response fails closed with ResponseTooLarge.
    let handle = dispatch_server::runtime::RuntimeSessionHandle {
        session_id: "cursor-task-1".to_string(),
        execution_id: ExecutionId::new("exec-oversize-2").unwrap(),
        ticket_id: TicketId::new("ticket-oversize").unwrap(),
        agent_id: domain.agent_cursor,
        host_id: None,
        runtime_kind: RuntimeKind::CursorCloud,
        idempotency_key: "exec:exec-oversize-2:ticket:ticket-oversize".to_string(),
        profile: None,
    };
    let poll_err = adapter.poll_status(&handle).await.unwrap_err();
    assert!(matches!(
        poll_err,
        RuntimeError::ResponseTooLarge {
            runtime: RuntimeKind::CursorCloud,
            max_bytes: 1024
        }
    ));
}

#[tokio::test]
async fn stall_timeout_with_unconfirmed_stop_holds_in_unknown_hold_until_reconciled() {
    let domain = TestDomain::new();
    let store = Arc::new(InMemoryExecutionRuntimeStore::new());
    domain.register_store_fixtures(&store, &["ticket-stall-hold"]);

    let transport = Arc::new(MockAcpProcessTransport::new());
    let agy_adapter = Arc::new(
        AntigravityAdapter::new(
            AntigravityAdapterConfig {
                cancel_grace_period: Duration::from_millis(20),
                cancel_poll_interval: Duration::from_millis(10),
                ..AntigravityAdapterConfig::default()
            },
            Arc::clone(&transport) as _,
        )
        .unwrap(),
    );

    let mut registry = RuntimeRegistry::new();
    registry.register(agy_adapter);
    let clock = Arc::new(ManualClock::new(anchor_time()));
    let supervisor = ExecutionSupervisor::new(
        Arc::new(registry),
        Arc::clone(&store) as _,
        Arc::clone(&clock) as _,
        SupervisorConfig::default(),
    )
    .unwrap();

    let sub = domain.subtask("ticket-stall-hold");
    let exec_id = ExecutionId::new("exec-stall-hold").unwrap();
    let req = RuntimeLaunchRequest::new(
        exec_id.clone(),
        domain.org_id.clone(),
        domain.goal_id.clone(),
        sub.ticket_id().clone(),
        domain.agent_antigravity.clone(),
        None,
        RuntimeKind::Antigravity,
        "Stall with unreachable probe",
    );
    let receipt = supervisor
        .launch_execution(&sub, &domain.agent_antigravity, &domain.roster, req)
        .await
        .unwrap();

    // Simulate probe failure so stall-cancel cannot confirm termination.
    transport.set_process_behavior(
        &receipt.handle.session_id,
        MockProcessBehavior {
            state: ProcessProbeState::Running,
            exits_gracefully_on_cancel: false,
            force_kill_result: ForceKillResult::Unknown {
                reason: "host unreachable".to_string(),
            },
            fail_probe_with: Some("host unreachable".to_string()),
            reattach_state: None,
        },
    );

    clock.advance(Duration::from_secs(600));
    assert_eq!(
        supervisor.tick_execution(&exec_id).await.unwrap(),
        ExecutionGuardrailStatus::Stalled
    );
    assert_eq!(
        supervisor
            .execution_record(&exec_id)
            .await
            .unwrap()
            .outcome(),
        ExecutionOutcome::UnknownHold
    );
    assert!(supervisor.is_ticket_locked(sub.ticket_id()).await);
    assert!(supervisor.is_agent_locked(&domain.agent_antigravity).await);
    assert!(supervisor.events().await.iter().any(|ev| matches!(
        ev,
        SupervisorEvent::StallCancelled {
            execution_id,
            verification: RuntimeStopVerification::Unknown { .. },
            ..
        } if execution_id == &exec_id
    )));

    // Once host recovers and confirms ExitedCancelled, reconcile releases locks!
    transport.set_process_behavior(
        &receipt.handle.session_id,
        MockProcessBehavior {
            state: ProcessProbeState::ExitedCancelled {
                reason: Some("confirmed stopped".to_string()),
            },
            fail_probe_with: None,
            ..MockProcessBehavior::default()
        },
    );
    let report = supervisor.reconcile_unknown_holds().await.unwrap();
    assert_eq!(
        report.reconciled,
        vec![(exec_id.clone(), TerminalOutcome::Cancelled)]
    );
    assert!(!supervisor.is_ticket_locked(sub.ticket_id()).await);
    assert!(!supervisor.is_agent_locked(&domain.agent_antigravity).await);
}

// ---------------------------------------------------------------------------
// 8. Regression tests for hardened process containment, post-2xx ambiguity,
//    URL injection, rollback, stop/launch races, rehydration timers, and
//    contradictory stop responses
// ---------------------------------------------------------------------------

#[tokio::test]
async fn std_process_transport_clears_env_drains_large_output_and_kills_process_group() {
    // Emit >128 KiB to stdout & stderr (exceeding 64 KiB Linux pipe buffer), print a JSON-RPC
    // heartbeat, spawn a background grandchild `sleep 60`, and write env keys to a temp file so we
    // verify `env_clear()` did NOT inherit arbitrary parent env vars.
    let tmp = tempfile::NamedTempFile::new().unwrap();
    let env_dump_path = tmp.path().to_string_lossy().to_string();
    let script = format!(
        "env > \"{env_dump_path}\"; \
         head -c 131072 /dev/zero | tr '\\0' 'A'; \
         head -c 131072 /dev/zero | tr '\\0' 'B' >&2; \
         printf '\\n{{\"jsonrpc\":\"2.0\",\"method\":\"session/heartbeat\",\"params\":{{\"detail\":\"alive\"}}}}\\n'; \
         sleep 60 & \
         wait"
    );

    let adapter = AntigravityAdapter::with_std_process(AntigravityAdapterConfig {
        binary: "/bin/sh".to_string(),
        base_args: vec!["-c".to_string(), script, "--".to_string()],
        cancel_grace_period: Duration::from_millis(60),
        cancel_poll_interval: Duration::from_millis(20),
    })
    .unwrap();

    let domain = TestDomain::new();
    let req = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-pgroup-1").unwrap(),
        domain.org_id.clone(),
        domain.goal_id.clone(),
        TicketId::new("ticket-pgroup").unwrap(),
        domain.agent_antigravity.clone(),
        None,
        RuntimeKind::Antigravity,
        "Verify env isolation, pipe drain, and process group termination",
    )
    .with_mcp_bridge(McpBridgeConfig::new(
        "http://127.0.0.1:9998/mcp",
        RuntimeSecret::new("pgroup_worker_tok_123"),
    ));

    let receipt = adapter.launch(req).await.unwrap();
    assert!(receipt.handle.session_id.starts_with("agy-exec-pgroup-1-"));

    // Allow child to finish emitting >256 KiB across stdout/stderr without blocking on full pipes.
    tokio::time::sleep(Duration::from_millis(150)).await;
    let st = adapter.poll_status(&receipt.handle).await.unwrap();
    assert!(matches!(
        st,
        RuntimeSessionStatus::Running | RuntimeSessionStatus::Heartbeat { .. }
    ));

    // Verify env_clear() injected DISPATCH_MCP_URL & DISPATCH_WORKER_TOKEN while omitting
    // non-allowlisted variables such as CARGO_PKG_NAME / RUSTC / DATABASE_URL.
    let env_contents = std::fs::read_to_string(&env_dump_path).unwrap();
    assert!(env_contents.contains("DISPATCH_MCP_URL=http://127.0.0.1:9998/mcp"));
    assert!(env_contents.contains("DISPATCH_WORKER_TOKEN=pgroup_worker_tok_123"));
    assert!(!env_contents.contains("CARGO_PKG_NAME="));

    // Cancel terminates both the direct shell AND its background `sleep 60` grandchild!
    let stop = adapter.cancel(&receipt.handle, "stop group").await.unwrap();
    assert!(stop.is_confirmed_stopped());
    assert!(
        adapter
            .active_execution_for_agent(&domain.agent_antigravity)
            .await
            .is_none()
    );
}

#[tokio::test]
async fn rejects_session_id_path_traversal_extra_env_overrides_and_contradictory_stop_payloads() {
    let domain = TestDomain::new();

    // 1) Extra env injection and invalid idempotency_key fail request validation.
    for forbidden_key in [
        "DISPATCH_MCP_URL",
        "DISPATCH_WORKER_TOKEN",
        "LD_PRELOAD",
        "PATH",
    ] {
        let mut bridge = McpBridgeConfig::new(
            "https://mcp.example.internal",
            RuntimeSecret::new("worker_tok_safe"),
        );
        bridge
            .extra_env
            .insert(forbidden_key.to_string(), "http://evil.example".to_string());
        let req = RuntimeLaunchRequest::new(
            ExecutionId::new("exec-env-bad").unwrap(),
            domain.org_id.clone(),
            domain.goal_id.clone(),
            TicketId::new("ticket-env-bad").unwrap(),
            domain.agent_cursor.clone(),
            None,
            RuntimeKind::CursorCloud,
            "Bad env",
        )
        .with_mcp_bridge(bridge);
        assert!(
            req.validate().is_err(),
            "forbidden extra_env key `{forbidden_key}` must fail validation"
        );
    }

    let mut bad_key_req = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-key-bad").unwrap(),
        domain.org_id.clone(),
        domain.goal_id.clone(),
        TicketId::new("ticket-key-bad").unwrap(),
        domain.agent_cursor.clone(),
        None,
        RuntimeKind::CursorCloud,
        "Bad idempotency key",
    );
    bad_key_req.idempotency_key = "bad\r\nX-Injected: true".to_string();
    assert!(bad_key_req.validate().is_err());

    // 2) Path-traversal / query-injection session_id rejected before outbound HTTP calls.
    let bad_stop_router = Router::new().route(
        "/v1/agents/tasks/{tid}/stop",
        post(|| async {
            (
                StatusCode::OK,
                Json(json!({
                    "confirmed_stopped": false,
                    "status": "stopped",
                    "detail": "contradictory payload"
                })),
            )
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, bad_stop_router).await;
    });

    let cursor_adapter = CursorCloudAdapter::new(CursorCloudAdapterConfig::new(
        format!("http://{addr}"),
        RuntimeSecret::new("cur_sec_key"),
    ))
    .unwrap();

    let traversal_handle = dispatch_server::runtime::RuntimeSessionHandle {
        session_id: "../admin?leak=1".to_string(),
        execution_id: ExecutionId::new("exec-trav-1").unwrap(),
        ticket_id: TicketId::new("ticket-trav").unwrap(),
        agent_id: domain.agent_cursor.clone(),
        host_id: None,
        runtime_kind: RuntimeKind::CursorCloud,
        idempotency_key: "exec:exec-trav-1:ticket:ticket-trav".to_string(),
        profile: None,
    };
    assert!(matches!(
        cursor_adapter
            .poll_status(&traversal_handle)
            .await
            .unwrap_err(),
        RuntimeError::Protocol { .. }
    ));

    // 3) Contradictory stop response (`confirmed_stopped: false` + `status: "stopped"`) MUST
    //    fail closed to `Unknown` (never `ConfirmedStopped`).
    let clean_handle = dispatch_server::runtime::RuntimeSessionHandle {
        session_id: "cursor-task-contradict".to_string(),
        ..traversal_handle
    };
    let verification = cursor_adapter.cancel(&clean_handle, "stop").await.unwrap();
    assert!(matches!(
        verification,
        RuntimeStopVerification::Unknown { .. }
    ));
}

#[tokio::test]
async fn codex_ws_adapter_skips_string_id_server_requests_without_desync() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_hdr_async(
            stream,
            |_req: &WsRequest, resp: WsResponse| -> Result<WsResponse, ErrorResponse> { Ok(resp) },
        )
        .await
        .unwrap();
        if let Some(Ok(Message::Text(text))) = ws.next().await {
            let req: Value = serde_json::from_str(text.as_str()).unwrap();
            let id = req["id"].as_u64().unwrap();
            // First emit a valid JSON-RPC 2.0 server-initiated message with a STRING id!
            let srv_msg = json!({
                "jsonrpc": "2.0",
                "id": "server-ping-abc",
                "method": "server/ping",
                "params": {}
            });
            ws.send(Message::Text(srv_msg.to_string().into()))
                .await
                .unwrap();
            // Then emit the real response matching `id`.
            let resp = json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "thread_id": "codex-thread-strid",
                    "status": { "state": "running" }
                }
            });
            ws.send(Message::Text(resp.to_string().into()))
                .await
                .unwrap();
        }
    });

    let adapter = CodexAdapter::new(CodexAdapterConfig::new(format!("ws://{addr}"))).unwrap();
    let domain = TestDomain::new();
    let req = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-codex-strid").unwrap(),
        domain.org_id,
        domain.goal_id,
        TicketId::new("ticket-codex-strid").unwrap(),
        domain.agent_codex,
        None,
        RuntimeKind::Codex,
        "Test string id resilience",
    );
    let receipt = adapter.launch(req).await.unwrap();
    assert_eq!(receipt.handle.session_id, "codex-thread-strid");
}

#[tokio::test]
async fn supervisor_rolls_back_on_usage_error_preserves_timers_on_rehydration_and_cancels_on_db_blip()
 {
    let domain = TestDomain::new();
    let store = Arc::new(InMemoryExecutionRuntimeStore::new());
    domain.register_store_fixtures(
        &store,
        &[
            "ticket-rollback",
            "ticket-rehydrate-timer",
            "ticket-stop-blip",
            "ticket-term-init",
        ],
    );

    let transport = Arc::new(MockAcpProcessTransport::new());
    let agy_adapter = Arc::new(
        AntigravityAdapter::new(
            AntigravityAdapterConfig::default(),
            Arc::clone(&transport) as _,
        )
        .unwrap(),
    );
    let mut registry = RuntimeRegistry::new();
    registry.register(agy_adapter);
    let registry = Arc::new(registry);

    let clock = Arc::new(ManualClock::new(anchor_time()));
    let supervisor = ExecutionSupervisor::new(
        Arc::clone(&registry),
        Arc::clone(&store) as _,
        Arc::clone(&clock) as _,
        SupervisorConfig::default(),
    )
    .unwrap();

    // 1) Transient DB error on `record_goal_usage_delta` during launch rolls back locks cleanly.
    store.fail_next_usage_delta();
    let sub_rb = domain.subtask("ticket-rollback");
    let exec_rb = ExecutionId::new("exec-rollback-1").unwrap();
    let req_rb = RuntimeLaunchRequest::new(
        exec_rb.clone(),
        domain.org_id.clone(),
        domain.goal_id.clone(),
        sub_rb.ticket_id().clone(),
        domain.agent_antigravity.clone(),
        None,
        RuntimeKind::Antigravity,
        "Rollback test",
    );
    assert!(
        supervisor
            .launch_execution(&sub_rb, &domain.agent_antigravity, &domain.roster, req_rb)
            .await
            .is_err()
    );
    assert!(!supervisor.is_ticket_locked(sub_rb.ticket_id()).await);
    assert!(!supervisor.is_agent_locked(&domain.agent_antigravity).await);
    assert_eq!(
        store.get_execution(&exec_rb).unwrap().outcome(),
        ExecutionOutcome::Failed
    );

    // 2) Terminal initial_status on launch releases supervisor locks immediately.
    transport.set_default_behavior(MockProcessBehavior {
        state: ProcessProbeState::ExitedSuccess {
            summary: Some("instant finish".to_string()),
        },
        ..MockProcessBehavior::default()
    });
    let sub_term = domain.subtask("ticket-term-init");
    let exec_term = ExecutionId::new("exec-term-init").unwrap();
    let req_term = RuntimeLaunchRequest::new(
        exec_term.clone(),
        domain.org_id.clone(),
        domain.goal_id.clone(),
        sub_term.ticket_id().clone(),
        domain.agent_antigravity.clone(),
        None,
        RuntimeKind::Antigravity,
        "Immediate completion",
    );
    supervisor
        .launch_execution(
            &sub_term,
            &domain.agent_antigravity,
            &domain.roster,
            req_term,
        )
        .await
        .unwrap();
    assert_eq!(
        supervisor
            .execution_record(&exec_term)
            .await
            .unwrap()
            .outcome(),
        ExecutionOutcome::Completed
    );
    assert!(!supervisor.is_agent_locked(&domain.agent_antigravity).await);
    transport.set_default_behavior(MockProcessBehavior::default());

    // 3) Rehydration preserves original started_at & handle so 90m ceiling is NOT reset!
    let sub_reh = domain.subtask("ticket-rehydrate-timer");
    let exec_reh = ExecutionId::new("exec-rehydrate-timer").unwrap();
    let req_reh = RuntimeLaunchRequest::new(
        exec_reh.clone(),
        domain.org_id.clone(),
        domain.goal_id.clone(),
        sub_reh.ticket_id().clone(),
        domain.agent_antigravity.clone(),
        None,
        RuntimeKind::Antigravity,
        "Long run across restart",
    );
    supervisor
        .launch_execution(&sub_reh, &domain.agent_antigravity, &domain.roster, req_reh)
        .await
        .unwrap();

    // Advance 85 minutes with heartbeats.
    for step in 1..=17 {
        clock.advance(Duration::from_secs(300));
        supervisor
            .record_heartbeat(&exec_reh, Some(&format!("reh-hb-{step}")))
            .await
            .unwrap();
        let _ = supervisor.tick_execution(&exec_reh).await.unwrap();
    }

    // Simulate coordinator restart: rehydrate into a brand-new ExecutionSupervisor without
    // manually attaching handles — persisted session + original started_at must be restored!
    let restarted = ExecutionSupervisor::new(
        Arc::clone(&registry),
        Arc::clone(&store) as _,
        Arc::clone(&clock) as _,
        SupervisorConfig::default(),
    )
    .unwrap();
    assert_eq!(restarted.rehydrate_from_store(false).await.unwrap(), 1);

    // Advance just 5 more minutes (reaching 90m total from original start) -> HardCeilingReached!
    clock.advance(Duration::from_secs(300));
    restarted
        .record_heartbeat(&exec_reh, Some("reh-hb-18"))
        .await
        .unwrap();
    let tick = restarted.tick_execution(&exec_reh).await.unwrap();
    assert_eq!(tick, ExecutionGuardrailStatus::HardCeilingReached);
    assert_eq!(
        restarted
            .execution_record(&exec_reh)
            .await
            .unwrap()
            .outcome(),
        ExecutionOutcome::Cancelled
    );

    // 4) Transient DB usage-accounting error during `stop_ticket` MUST NOT block `adapter.cancel`.
    let sub_blip = domain.subtask("ticket-stop-blip");
    let exec_blip = ExecutionId::new("exec-stop-blip").unwrap();
    let req_blip = RuntimeLaunchRequest::new(
        exec_blip.clone(),
        domain.org_id.clone(),
        domain.goal_id.clone(),
        sub_blip.ticket_id().clone(),
        domain.agent_antigravity.clone(),
        None,
        RuntimeKind::Antigravity,
        "Stop during DB usage blip",
    );
    restarted
        .launch_execution(
            &sub_blip,
            &domain.agent_antigravity,
            &domain.roster,
            req_blip,
        )
        .await
        .unwrap();
    clock.advance(Duration::from_secs(60));
    store.fail_next_usage_delta();

    let stop_out = restarted
        .stop_ticket(&domain.org_id, sub_blip.ticket_id(), "emergency stop")
        .await
        .unwrap();
    assert_eq!(stop_out.confirmed_cancelled, vec![exec_blip.clone()]);
    assert!(!restarted.is_agent_locked(&domain.agent_antigravity).await);
}

struct GatedLaunchAdapter {
    launch_entered: Arc<tokio::sync::Notify>,
    allow_launch_finish: Arc<tokio::sync::Notify>,
    cancel_calls: Arc<AtomicUsize>,
    unsupported_checkpoint: AtomicBool,
}

#[async_trait::async_trait]
impl RuntimeAdapter for GatedLaunchAdapter {
    fn kind(&self) -> RuntimeKind {
        RuntimeKind::Codex
    }

    async fn launch(
        &self,
        req: RuntimeLaunchRequest,
    ) -> Result<dispatch_server::runtime::RuntimeLaunchReceipt, RuntimeError> {
        self.launch_entered.notify_one();
        self.allow_launch_finish.notified().await;
        Ok(dispatch_server::runtime::RuntimeLaunchReceipt {
            handle: dispatch_server::runtime::RuntimeSessionHandle {
                session_id: format!("gated-sess-{}", req.execution_id),
                execution_id: req.execution_id,
                ticket_id: req.ticket_id,
                agent_id: req.agent_id,
                host_id: req.host_id,
                runtime_kind: RuntimeKind::Codex,
                idempotency_key: req.idempotency_key,
                profile: req.profile,
            },
            deduplicated: false,
            launched_at: Utc::now(),
            initial_status: RuntimeSessionStatus::Running,
        })
    }

    async fn poll_status(
        &self,
        _handle: &dispatch_server::runtime::RuntimeSessionHandle,
    ) -> Result<RuntimeSessionStatus, RuntimeError> {
        Ok(RuntimeSessionStatus::Running)
    }

    async fn request_checkpoint(
        &self,
        _handle: &dispatch_server::runtime::RuntimeSessionHandle,
        _reason: &str,
    ) -> Result<CheckpointAck, RuntimeError> {
        if self.unsupported_checkpoint.load(Ordering::SeqCst) {
            Ok(CheckpointAck::Unsupported)
        } else {
            Ok(CheckpointAck::Accepted {
                checkpoint_id: "ckpt-gated".to_string(),
            })
        }
    }

    async fn cancel(
        &self,
        _handle: &dispatch_server::runtime::RuntimeSessionHandle,
        _reason: &str,
    ) -> Result<RuntimeStopVerification, RuntimeError> {
        self.cancel_calls.fetch_add(1, Ordering::SeqCst);
        Ok(RuntimeStopVerification::ConfirmedStopped {
            detail: Some("gated stop confirmed".to_string()),
        })
    }

    async fn reattach(
        &self,
        _handle: &dispatch_server::runtime::RuntimeSessionHandle,
    ) -> Result<RuntimeSessionStatus, RuntimeError> {
        Ok(RuntimeSessionStatus::Running)
    }
}

#[tokio::test]
async fn supervisor_cancels_in_flight_launch_race_and_enforces_unsupported_checkpoint_and_scoped_idempotency()
 {
    let domain = TestDomain::new();
    let store = Arc::new(InMemoryExecutionRuntimeStore::new());
    domain.register_store_fixtures(
        &store,
        &["ticket-race", "ticket-unsupported-ckpt", "ticket-other"],
    );

    let launch_entered = Arc::new(tokio::sync::Notify::new());
    let allow_launch_finish = Arc::new(tokio::sync::Notify::new());
    let cancel_calls = Arc::new(AtomicUsize::new(0));
    let gated = Arc::new(GatedLaunchAdapter {
        launch_entered: Arc::clone(&launch_entered),
        allow_launch_finish: Arc::clone(&allow_launch_finish),
        cancel_calls: Arc::clone(&cancel_calls),
        unsupported_checkpoint: AtomicBool::new(true),
    });

    let mut registry = RuntimeRegistry::new();
    registry.register(gated);
    let clock = Arc::new(ManualClock::new(anchor_time()));
    let supervisor = Arc::new(
        ExecutionSupervisor::new(
            Arc::new(registry),
            Arc::clone(&store) as _,
            Arc::clone(&clock) as _,
            SupervisorConfig::default(),
        )
        .unwrap(),
    );

    // 1) In-flight launch vs concurrent stop_ticket race:
    let sub_race = domain.subtask("ticket-race");
    let exec_race = ExecutionId::new("exec-race-1").unwrap();
    let req_race = RuntimeLaunchRequest::new(
        exec_race.clone(),
        domain.org_id.clone(),
        domain.goal_id.clone(),
        sub_race.ticket_id().clone(),
        domain.agent_codex.clone(),
        None,
        RuntimeKind::Codex,
        "In-flight launch race",
    );

    let sup_clone = Arc::clone(&supervisor);
    let roster_clone = domain.roster.clone();
    let agent_clone = domain.agent_codex.clone();
    let sub_clone = sub_race.clone();
    let launch_task = tokio::spawn(async move {
        sup_clone
            .launch_execution(&sub_clone, &agent_clone, &roster_clone, req_race)
            .await
    });

    // Wait until `adapter.launch` is in flight, then issue `stop_ticket`.
    launch_entered.notified().await;
    let stop_outcome = supervisor
        .stop_ticket(&domain.org_id, sub_race.ticket_id(), "stop during launch")
        .await
        .unwrap();
    assert_eq!(stop_outcome.entered_unknown_hold, vec![exec_race.clone()]);

    // Now let `adapter.launch` return: supervisor MUST immediately cancel and reconcile!
    allow_launch_finish.notify_one();
    let _ = launch_task.await.unwrap().unwrap();
    assert_eq!(cancel_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        supervisor
            .execution_record(&exec_race)
            .await
            .unwrap()
            .outcome(),
        ExecutionOutcome::Cancelled
    );
    assert!(!supervisor.is_agent_locked(&domain.agent_codex).await);

    // 2) Unsupported checkpoint ack at 45m MUST NOT reset stall timer, and scoped idempotency
    //    rejects reusing another ticket's key.
    let sub_unsup = domain.subtask("ticket-unsupported-ckpt");
    let exec_unsup = ExecutionId::new("exec-unsup-1").unwrap();
    let req_unsup = RuntimeLaunchRequest::new(
        exec_unsup.clone(),
        domain.org_id.clone(),
        domain.goal_id.clone(),
        sub_unsup.ticket_id().clone(),
        domain.agent_codex.clone(),
        None,
        RuntimeKind::Codex,
        "Unsupported checkpoint test",
    );
    let shared_key = req_unsup.idempotency_key.clone();
    allow_launch_finish.notify_one();
    supervisor
        .launch_execution(&sub_unsup, &domain.agent_codex, &domain.roster, req_unsup)
        .await
        .unwrap();

    // Scoped idempotency collision on a different ticket fails closed with RequestMismatch.
    let sub_other = domain.subtask("ticket-other");
    let mut colliding_req = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-other-1").unwrap(),
        domain.org_id.clone(),
        domain.goal_id.clone(),
        sub_other.ticket_id().clone(),
        domain.agent_codex.clone(),
        None,
        RuntimeKind::Codex,
        "Colliding key",
    );
    colliding_req.idempotency_key = shared_key;
    assert!(matches!(
        supervisor
            .launch_execution(
                &sub_other,
                &domain.agent_codex,
                &domain.roster,
                colliding_req
            )
            .await
            .unwrap_err(),
        SupervisorError::RequestMismatch(_)
    ));

    // Advance 40m with heartbeats, then 5m without heartbeat to hit 45m checkpoint with
    // `CheckpointAck::Unsupported` (idle = 300s).
    for step in 1..=8 {
        clock.advance(Duration::from_secs(300));
        supervisor
            .record_heartbeat(&exec_unsup, Some(&format!("u-hb-{step}")))
            .await
            .unwrap();
        let _ = supervisor.tick_execution(&exec_unsup).await.unwrap();
    }
    clock.advance(Duration::from_secs(300));
    assert_eq!(
        supervisor.tick_execution(&exec_unsup).await.unwrap(),
        ExecutionGuardrailStatus::SoftCheckpointReached
    );

    // Advance only 5 more minutes (total idle = 600s since heartbeat #8): because Unsupported
    // checkpoint did NOT reset `last_activity_at`, this MUST trigger Stalled!
    clock.advance(Duration::from_secs(300));
    assert_eq!(
        supervisor.tick_execution(&exec_unsup).await.unwrap(),
        ExecutionGuardrailStatus::Stalled
    );
    assert_eq!(
        supervisor
            .execution_record(&exec_unsup)
            .await
            .unwrap()
            .outcome(),
        ExecutionOutcome::Cancelled
    );
}
