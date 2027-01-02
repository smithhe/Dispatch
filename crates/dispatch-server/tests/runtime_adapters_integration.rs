//! Deterministic offline integration tests for all three runtime adapters (`Codex`,
//! `CursorCloud`, `Antigravity`), execution & project guardrails, disconnect recovery, startup
//! rehydration, honest `Stop Ticket` / `Stop Project` + `UnknownHold` reconciliation, and secret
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
    ActionType, Agent, AgentId, ExecutionGuardrailStatus, ExecutionId, ExecutionOutcome, HostId,
    OrgId, OrgRoster, Organization, PolicyScope, ProductId, ProductPolicy, ProjectId,
    ProjectLimitExceeded, ProjectScope, ProjectUsage, RepoIdentifier, RuntimeKind, StopControl,
    StopScope, SubtaskScope, Team, TeamId, TerminalOutcome, TicketId,
};
use dispatch_server::runtime::{
    AcpProcessTransport, AntigravityAdapter, AntigravityAdapterConfig, CheckpointAck, CodexAdapter,
    CodexAdapterConfig, CursorCloudAdapter, CursorCloudAdapterConfig, ExecutionRuntimeStore,
    ExecutionSupervisor, ForceKillResult, GracefulCancelResult, InMemoryExecutionRuntimeStore,
    ManualClock, McpBridgeConfig, MockAcpProcessTransport, MockProcessBehavior, ProcessLaunchSpec,
    ProcessProbeState, ProcessSpawnReceipt, RuntimeAdapter, RuntimeClock, RuntimeError,
    RuntimeLaunchRequest, RuntimeRegistry, RuntimeSecret, RuntimeSessionStatus,
    RuntimeStopVerification, StdAcpProcessTransport, SupervisorConfig, SupervisorError,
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
    project_id: ProjectId,
    project_scope: ProjectScope,
    roster: OrgRoster,
    agent_codex: AgentId,
    agent_cursor: AgentId,
    agent_antigravity: AgentId,
}

impl TestDomain {
    fn new() -> Self {
        let org_id = OrgId::new("org-acme").unwrap();
        let team_id = TeamId::new("team-eng").unwrap();
        let product_id = ProductId::new("proj-core").unwrap();
        let project_id = ProjectId::new("project-1").unwrap();

        let agent_codex = AgentId::new("agent-codex").unwrap();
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

        let product_policy = ProductPolicy::new(org_id.clone(), product_id, scope.clone());
        let project_scope =
            ProjectScope::derive(project_id.clone(), &product_policy, scope).unwrap();

        Self {
            org_id,
            project_id,
            project_scope,
            roster,
            agent_codex,
            agent_cursor,
            agent_antigravity,
        }
    }

    fn subtask(&self, ticket_str: &str) -> SubtaskScope {
        let ticket_id = TicketId::new(ticket_str).unwrap();
        SubtaskScope::derive(
            ticket_id,
            &self.project_scope,
            self.project_scope.scope().clone(),
        )
        .unwrap()
    }

    fn register_store_fixtures(&self, store: &InMemoryExecutionRuntimeStore, tickets: &[&str]) {
        store.register_project(self.org_id.clone(), self.project_id.clone());
        for (id, rt, host) in [
            (&self.agent_codex, RuntimeKind::Codex, None),
            (&self.agent_cursor, RuntimeKind::CursorCloud, None),
            (&self.agent_antigravity, RuntimeKind::Antigravity, None),
        ] {
            store.register_agent(id.clone(), self.org_id.clone(), rt, host);
        }
        for t in tickets {
            store.register_ticket(
                self.org_id.clone(),
                self.project_id.clone(),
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

fn acp_mock_script(body: &str) -> String {
    format!(
        "read -r _ && printf '{{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{{\"protocolVersion\":1}}}}\\n'; \
         read -r _ && printf '{{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{{\"sessionId\":\"acp-mock-sess-1\"}}}}\\n'; \
         {body}"
    )
}

fn with_cursor_repo(mut req: RuntimeLaunchRequest) -> RuntimeLaunchRequest {
    req.repository = Some("example-org/sample-repo".to_string());
    req
}

// ---------------------------------------------------------------------------
// Mock Codex WebSocket app-server (v2 protocol)
// ---------------------------------------------------------------------------

#[derive(Default)]
struct MockCodexState {
    expected_auth: Option<String>,
    initialize_count: AtomicUsize,
    initialized_notif_count: AtomicUsize,
    launch_count: AtomicUsize,
    turn_count: AtomicUsize,
    cancel_count: AtomicUsize,
    reattach_count: AtomicUsize,
    force_drop_next_status: AtomicBool,
    cancel_returns_unknown: AtomicBool,
    threads: StdMutex<HashMap<String, Value>>,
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

                let mut handshaken = false;
                while let Some(Ok(msg)) = ws.next().await {
                    let Message::Text(text) = msg else {
                        continue;
                    };
                    let req: Value = serde_json::from_str(text.as_str()).unwrap();
                    let method = req["method"].as_str().unwrap_or("");
                    let Some(id) = req.get("id").and_then(Value::as_u64) else {
                        if method == "initialized" {
                            state.initialized_notif_count.fetch_add(1, Ordering::SeqCst);
                            handshaken = true;
                        }
                        continue;
                    };
                    let params = &req["params"];

                    if method == "initialize" {
                        state.initialize_count.fetch_add(1, Ordering::SeqCst);
                        let resp = json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "userAgent": "codex-mock/0.177.3" }
                        });
                        let _ = ws.send(Message::Text(resp.to_string().into())).await;
                        continue;
                    }
                    if !handshaken {
                        let resp = json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "error": { "code": -32002, "message": "not initialized" }
                        });
                        let _ = ws.send(Message::Text(resp.to_string().into())).await;
                        continue;
                    }

                    match method {
                        "thread/start" => {
                            *state.last_launch_params.lock().unwrap() = Some(params.clone());
                            let n = state.launch_count.fetch_add(1, Ordering::SeqCst) + 1;
                            let sid = format!("codex-thread-{n}");
                            let thread_obj = json!({
                                "id": sid,
                                "status": { "type": "idle" },
                                "turns": []
                            });
                            state
                                .threads
                                .lock()
                                .unwrap()
                                .insert(sid, thread_obj.clone());
                            let resp = json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": { "thread": thread_obj }
                            });
                            let _ = ws.send(Message::Text(resp.to_string().into())).await;
                        }
                        "turn/start" => {
                            let tid = params["threadId"].as_str().unwrap();
                            let tn = state.turn_count.fetch_add(1, Ordering::SeqCst) + 1;
                            let turn_obj = json!({
                                "id": format!("turn-{tn}"),
                                "status": "inProgress",
                                "items": []
                            });
                            {
                                let mut threads = state.threads.lock().unwrap();
                                if let Some(thread) = threads.get_mut(tid) {
                                    thread["status"] =
                                        json!({ "type": "active", "activeFlags": [] });
                                    if let Some(arr) = thread["turns"].as_array_mut() {
                                        arr.push(turn_obj.clone());
                                    }
                                }
                            }
                            let resp = json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": { "turn": turn_obj }
                            });
                            let _ = ws.send(Message::Text(resp.to_string().into())).await;
                        }
                        "thread/read" => {
                            if state.force_drop_next_status.swap(false, Ordering::SeqCst) {
                                let _ = ws.close(None).await;
                                break;
                            }
                            let tid = params["threadId"].as_str().unwrap();
                            let thread_obj = state
                                .threads
                                .lock()
                                .unwrap()
                                .get(tid)
                                .cloned()
                                .unwrap_or_else(|| {
                                    json!({
                                        "id": tid,
                                        "status": { "type": "notLoaded" },
                                        "turns": []
                                    })
                                });
                            let resp = json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": { "thread": thread_obj }
                            });
                            let _ = ws.send(Message::Text(resp.to_string().into())).await;
                        }
                        "thread/resume" => {
                            state.reattach_count.fetch_add(1, Ordering::SeqCst);
                            let tid = params["threadId"].as_str().unwrap();
                            let thread_obj = state
                                .threads
                                .lock()
                                .unwrap()
                                .get(tid)
                                .cloned()
                                .unwrap_or_else(|| {
                                    json!({
                                        "id": tid,
                                        "status": { "type": "active", "activeFlags": [] },
                                        "turns": []
                                    })
                                });
                            let resp = json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": { "thread": thread_obj }
                            });
                            let _ = ws.send(Message::Text(resp.to_string().into())).await;
                        }
                        "turn/interrupt" => {
                            state.cancel_count.fetch_add(1, Ordering::SeqCst);
                            let tid = params["threadId"].as_str().unwrap();
                            let turn_id = params["turnId"].as_str().unwrap();
                            if !state.cancel_returns_unknown.load(Ordering::SeqCst) {
                                let mut threads = state.threads.lock().unwrap();
                                if let Some(thread) = threads.get_mut(tid) {
                                    thread["status"] = json!({ "type": "idle" });
                                    if let Some(arr) = thread["turns"].as_array_mut() {
                                        for turn in arr.iter_mut() {
                                            if turn["id"].as_str() == Some(turn_id)
                                                || turn["status"].as_str() == Some("inProgress")
                                            {
                                                turn["status"] =
                                                    Value::String("interrupted".to_string());
                                            }
                                        }
                                    }
                                }
                            }
                            let resp = json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {}
                            });
                            let _ = ws.send(Message::Text(resp.to_string().into())).await;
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
// Mock Cursor Cloud HTTPS API server (/v0/agents)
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
    statuses: Mutex<HashMap<String, String>>,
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

        *st.last_launch_body.lock().await = Some(body);
        let key = headers
            .get("idempotency-key")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        let mut by_key = st.tasks_by_key.lock().await;
        if !key.is_empty()
            && let Some(existing) = by_key.get(&key)
        {
            return (
                StatusCode::OK,
                HeaderMap::new(),
                Json(json!({
                    "id": existing,
                    "deduplicated": true,
                    "status": "RUNNING"
                })),
            );
        }

        let n = st.launch_count.fetch_add(1, Ordering::SeqCst) + 1;
        let tid = format!("cursor-task-{n}");
        if !key.is_empty() {
            by_key.insert(key, tid.clone());
        }
        st.statuses
            .lock()
            .await
            .insert(tid.clone(), "RUNNING".to_string());
        (
            StatusCode::CREATED,
            HeaderMap::new(),
            Json(json!({
                "id": tid,
                "deduplicated": false,
                "status": "CREATING"
            })),
        )
    }

    async fn handle_status(
        State(st): State<Arc<MockCursorState>>,
        headers: HeaderMap,
        Path(tid): Path<String>,
    ) -> (StatusCode, Json<Value>) {
        let auth = headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default();
        assert_eq!(auth, format!("Bearer {}", st.expected_api_key));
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
            .unwrap_or_else(|| "RUNNING".to_string());
        (StatusCode::OK, Json(json!({ "id": tid, "status": status })))
    }

    async fn handle_stop(
        State(st): State<Arc<MockCursorState>>,
        headers: HeaderMap,
        Path(tid): Path<String>,
    ) -> (StatusCode, Json<Value>) {
        let auth = headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default();
        assert_eq!(auth, format!("Bearer {}", st.expected_api_key));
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
            .insert(tid.clone(), "STOPPED".to_string());
        (StatusCode::OK, Json(json!({ "id": tid })))
    }

    let app = Router::new()
        .route("/v0/agents", post(handle_launch))
        .route("/v0/agents/{tid}", get(handle_status))
        .route("/v0/agents/{tid}/stop", post(handle_stop))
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

    let mut codex_cfg =
        CodexAdapterConfig::new(ws_url).with_auth_token(RuntimeSecret::new(codex_secret));
    codex_cfg.cancel_grace_period = Duration::from_millis(120);
    codex_cfg.cancel_poll_interval = Duration::from_millis(20);
    let adapter = CodexAdapter::new(codex_cfg).expect("valid loopback ws config");

    let domain = TestDomain::new();
    let req = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-codex-1").unwrap(),
        domain.org_id.clone(),
        domain.project_id.clone(),
        TicketId::new("ticket-1").unwrap(),
        domain.agent_codex.clone(),
        None,
        RuntimeKind::Codex,
        "Implement feature X",
    )
    .with_mcp_bridge(McpBridgeConfig::new(
        "http://127.0.0.1:9000",
        RuntimeSecret::new(worker_secret),
    ));

    // Launch and verify v2 handshake + stdio `dispatch-mcp` injection via `ThreadStartParams.config`.
    let receipt = adapter.launch(req.clone()).await.expect("codex launch");
    assert!(!receipt.deduplicated);
    assert_eq!(state.initialize_count.load(Ordering::SeqCst), 1);
    assert_eq!(state.initialized_notif_count.load(Ordering::SeqCst), 1);
    assert_eq!(state.launch_count.load(Ordering::SeqCst), 1);
    assert_eq!(state.turn_count.load(Ordering::SeqCst), 1);
    let wire_params = state.last_launch_params.lock().unwrap().clone().unwrap();
    assert_eq!(
        wire_params["config"]["mcp_servers"]["dispatch"]["command"],
        "dispatch-mcp"
    );
    assert_eq!(
        wire_params["config"]["mcp_servers"]["dispatch"]["env"]["DISPATCH_SERVER_URL"],
        "http://127.0.0.1:9000"
    );
    assert_eq!(
        wire_params["config"]["mcp_servers"]["dispatch"]["env"]["DISPATCH_WORKER_TOKEN"],
        worker_secret
    );

    // Duplicate delivery with same idempotency_key must deduplicate without extra RPC launch.
    let dup = adapter.launch(req).await.expect("deduplicated launch");
    assert!(dup.deduplicated);
    assert_eq!(dup.handle.session_id, receipt.handle.session_id);
    assert_eq!(state.launch_count.load(Ordering::SeqCst), 1);

    // Normal status polling via `thread/read`.
    let st = adapter.poll_status(&receipt.handle).await.unwrap();
    assert_eq!(st, RuntimeSessionStatus::Running);

    // Server closes socket mid-poll -> Disconnected (not fatal error, run stays alive).
    state.force_drop_next_status.store(true, Ordering::SeqCst);
    let dropped = adapter.poll_status(&receipt.handle).await.unwrap();
    assert!(matches!(dropped, RuntimeSessionStatus::Disconnected { .. }));

    // Reattach opens fresh WS connection (repeating v2 handshake) and calls `thread/resume`.
    let recovered = adapter.reattach(&receipt.handle).await.unwrap();
    assert_eq!(recovered, RuntimeSessionStatus::Running);
    assert_eq!(state.reattach_count.load(Ordering::SeqCst), 1);
    assert!(state.initialize_count.load(Ordering::SeqCst) >= 2);

    // Checkpoint request honestly reports Unsupported on codex app-server v2.
    let ckpt = adapter
        .request_checkpoint(&receipt.handle, "45m checkpoint")
        .await
        .unwrap();
    assert_eq!(ckpt, CheckpointAck::Unsupported);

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
// 2. Cursor Cloud outbound HTTPS adapter tests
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
    cfg.cancel_grace_period = Duration::from_millis(120);
    cfg.cancel_poll_interval = Duration::from_millis(20);
    cfg.private_network_hint = Some("tailnet-private".to_string());
    let adapter = CursorCloudAdapter::new(cfg).unwrap();

    let domain = TestDomain::new();
    // Cursor Cloud `/v0/agents` must fail closed if `mcp_bridge` is attached (never silently drop).
    let bridge_req = with_cursor_repo(
        RuntimeLaunchRequest::new(
            ExecutionId::new("exec-cursor-bridge-reject").unwrap(),
            domain.org_id.clone(),
            domain.project_id.clone(),
            TicketId::new("ticket-c1").unwrap(),
            domain.agent_cursor.clone(),
            None,
            RuntimeKind::CursorCloud,
            "Reject per-launch mcp_bridge",
        )
        .with_mcp_bridge(McpBridgeConfig::new(
            "https://mcp.example.internal/v1",
            RuntimeSecret::new(worker_tok),
        )),
    );
    assert!(matches!(
        adapter.launch(bridge_req).await.unwrap_err(),
        RuntimeError::InvalidRequest { .. }
    ));

    let req = with_cursor_repo(RuntimeLaunchRequest::new(
        ExecutionId::new("exec-cursor-1").unwrap(),
        domain.org_id.clone(),
        domain.project_id.clone(),
        TicketId::new("ticket-c1").unwrap(),
        domain.agent_cursor.clone(),
        None,
        RuntimeKind::CursorCloud,
        "Run cloud refactor",
    ));

    let receipt = adapter.launch(req.clone()).await.unwrap();
    assert!(!receipt.deduplicated);

    // Verify real Cursor Cloud `/v0/agents` request payload.
    let body = state.last_launch_body.lock().await.clone().unwrap();
    assert_eq!(body["prompt"]["text"], "Run cloud refactor");
    assert_eq!(
        body["source"]["repository"],
        "https://github.com/example-org/sample-repo"
    );
    assert!(body["source"].get("ref").is_none());
    assert_eq!(body["target"]["autoCreatePr"], Value::Bool(false));

    // Idempotent duplicate delivery.
    let dup = adapter.launch(req).await.unwrap();
    assert!(dup.deduplicated);
    assert_eq!(state.launch_count.load(Ordering::SeqCst), 1);

    // Redirects must never be followed (returns 302 HTTP error rather than following).
    state.redirect_launch.store(true, Ordering::SeqCst);
    let redirect_req = with_cursor_repo(RuntimeLaunchRequest::new(
        ExecutionId::new("exec-cursor-redirect").unwrap(),
        domain.org_id.clone(),
        domain.project_id.clone(),
        TicketId::new("ticket-c2").unwrap(),
        domain.agent_cursor.clone(),
        None,
        RuntimeKind::CursorCloud,
        "Should reject redirect",
    ));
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
            state_dir: None,
            ..AntigravityAdapterConfig::default()
        },
        Arc::clone(&transport) as _,
    )
    .unwrap();

    let domain = TestDomain::new();

    // Launch first run on agent_antigravity.
    let req1 = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-agy-1").unwrap(),
        domain.org_id.clone(),
        domain.project_id.clone(),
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
        domain.project_id.clone(),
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
//    stop-during-checkpoint, 90m hard ceiling, and project caps (4h / 15 / 3)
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
        domain.project_id.clone(),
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
            .project_usage_snapshot(&domain.org_id, &domain.project_id)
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
        domain.project_id.clone(),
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
            .project_usage_snapshot(&domain.org_id, &domain.project_id)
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
        domain.project_id.clone(),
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
async fn supervisor_fails_closed_before_launch_on_all_three_project_guardrail_caps() {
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
            ProjectUsage {
                active_secs: 14_400,
                attempts: 1,
                review_rounds: 0,
            },
            ProjectLimitExceeded::MaxActiveSecs,
        ),
        (
            "15 attempts cap",
            ProjectUsage {
                active_secs: 600,
                attempts: 15,
                review_rounds: 0,
            },
            ProjectLimitExceeded::MaxAttempts,
        ),
        (
            "3 unsuccessful review rounds cap",
            ProjectUsage {
                active_secs: 600,
                attempts: 3,
                review_rounds: 3,
            },
            ProjectLimitExceeded::MaxReviewRounds,
        ),
    ] {
        store.seed_project_usage(
            domain.org_id.clone(),
            domain.project_id.clone(),
            seeded_usage,
        );
        let req = RuntimeLaunchRequest::new(
            ExecutionId::new(format!("exec-cap-{}", expected_limit as u8)).unwrap(),
            domain.org_id.clone(),
            domain.project_id.clone(),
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
            SupervisorError::ProjectBudgetExhausted { reasons, .. } => {
                assert!(
                    reasons.contains(&expected_limit),
                    "case {case_name}: {reasons:?}"
                );
            }
            other => panic!("expected ProjectBudgetExhausted for {case_name}, got {other:?}"),
        }
        // Fail-closed: zero launches invoked and zero locks acquired!
        assert_eq!(transport.launched_specs().len(), 0);
        assert!(!supervisor.is_ticket_locked(sub.ticket_id()).await);
        assert!(!supervisor.is_agent_locked(&domain.agent_antigravity).await);
    }
}

// ---------------------------------------------------------------------------
// 6. Honest Stop Ticket & Stop Project across ALL 3 runtimes + UnknownHold +
//    Startup Rehydration + reconcile_unknown_holds()
// ---------------------------------------------------------------------------

#[tokio::test]
async fn honest_stop_ticket_and_stop_project_across_all_three_runtimes_unknown_hold_and_rehydration()
 {
    let domain = TestDomain::new();
    let store = Arc::new(InMemoryExecutionRuntimeStore::new());
    domain.register_store_fixtures(&store, &["ticket-codex", "ticket-cursor", "ticket-agy"]);

    // Spin up all 3 runtime adapters.
    let codex_state = Arc::new(MockCodexState::default());
    let codex_ws = spawn_mock_codex_ws(Arc::clone(&codex_state)).await;
    let codex_adapter = Arc::new(CodexAdapter::new(CodexAdapterConfig::new(codex_ws)).unwrap());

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
        .register(cursor_adapter)
        .register(agy_adapter);
    let registry = Arc::new(registry);

    let supervisor = ExecutionSupervisor::with_tokio_clock(
        Arc::clone(&registry),
        Arc::clone(&store) as _,
        SupervisorConfig::default(),
    )
    .unwrap();

    // Launch 3 concurrent active runs — one on each runtime!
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
                domain.project_id.clone(),
                sub_codex.ticket_id().clone(),
                domain.agent_codex.clone(),
                None,
                RuntimeKind::Codex,
                "codex job",
            ),
        )
        .await
        .unwrap();

    let sub_cursor = domain.subtask("ticket-cursor");
    let exec_cursor = ExecutionId::new("exec-all-cursor").unwrap();
    let r_cursor = supervisor
        .launch_execution(
            &sub_cursor,
            &domain.agent_cursor,
            &domain.roster,
            with_cursor_repo(RuntimeLaunchRequest::new(
                exec_cursor.clone(),
                domain.org_id.clone(),
                domain.project_id.clone(),
                sub_cursor.ticket_id().clone(),
                domain.agent_cursor.clone(),
                None,
                RuntimeKind::CursorCloud,
                "cursor job",
            )),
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
                domain.project_id.clone(),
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

    // 2) Stop Ticket on Antigravity -> confirmed stop releases Antigravity locks immediately.
    let ticket_stop = supervisor
        .stop_ticket(
            &domain.org_id,
            sub_agy.ticket_id(),
            "stop antigravity ticket",
        )
        .await
        .unwrap();
    assert_eq!(ticket_stop.confirmed_cancelled, vec![exec_agy.clone()]);
    assert!(ticket_stop.entered_unknown_hold.is_empty());
    assert!(!supervisor.is_ticket_locked(sub_agy.ticket_id()).await);
    assert!(!supervisor.is_agent_locked(&domain.agent_antigravity).await);

    // 3) Partition CursorCloud so its stop cannot be confirmed, then trigger Stop Project!
    cursor_state
        .fail_stop_with_503
        .store(true, Ordering::SeqCst);
    cursor_state
        .fail_status_with_503
        .store(true, Ordering::SeqCst);

    let project_stop = supervisor
        .stop_project(&domain.org_id, &domain.project_id, "operator stop project")
        .await
        .unwrap();

    // Codex confirmed stopped and released locks; CursorCloud entered UnknownHold and KEPT locks!
    assert_eq!(project_stop.confirmed_cancelled, vec![exec_codex.clone()]);
    assert_eq!(project_stop.entered_unknown_hold, vec![exec_cursor.clone()]);

    assert!(!supervisor.is_ticket_locked(sub_codex.ticket_id()).await);
    assert!(!supervisor.is_agent_locked(&domain.agent_codex).await);
    assert!(supervisor.is_ticket_locked(sub_cursor.ticket_id()).await);
    assert!(supervisor.is_agent_locked(&domain.agent_cursor).await);
    assert_eq!(
        supervisor
            .execution_record(&exec_cursor)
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
        vec![exec_cursor.clone()]
    );
    assert!(restarted.is_agent_locked(&domain.agent_cursor).await);

    // Re-attach recovered handle for CursorCloud UnknownHold execution.
    restarted
        .attach_rehydrated_session(r_cursor.handle.clone())
        .await
        .unwrap();

    // While CursorCloud is STILL partitioned, reconcile_unknown_holds() must keep locks held!
    let first_reconcile = restarted.reconcile_unknown_holds().await.unwrap();
    assert!(first_reconcile.reconciled.is_empty());
    assert_eq!(first_reconcile.still_held, vec![exec_cursor.clone()]);
    assert!(restarted.is_agent_locked(&domain.agent_cursor).await);

    // Network partition heals: CursorCloud responds cleanly and confirms stop on reconcile!
    cursor_state
        .fail_status_with_503
        .store(false, Ordering::SeqCst);
    cursor_state
        .fail_stop_with_503
        .store(false, Ordering::SeqCst);

    let second_reconcile = restarted.reconcile_unknown_holds().await.unwrap();
    assert_eq!(
        second_reconcile.reconciled,
        vec![(exec_cursor.clone(), TerminalOutcome::Cancelled)]
    );
    assert!(second_reconcile.still_held.is_empty());

    // Locks are now cleanly released!
    assert!(!restarted.is_ticket_locked(sub_cursor.ticket_id()).await);
    assert!(!restarted.is_agent_locked(&domain.agent_cursor).await);
    let persisted_cursor = store.get_execution(&exec_cursor).unwrap();
    assert_eq!(persisted_cursor.outcome(), ExecutionOutcome::Cancelled);
    assert!(persisted_cursor.reconciliation_note().is_some());
}

// ---------------------------------------------------------------------------
// 7. Redaction & Transport Security (HTTPS/WSS enforcement + zero secret leak)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn transport_tls_enforcement_and_secret_redaction_across_debug_and_errors() {
    // Non-loopback plaintext ws:// and http:// MUST fail closed.
    assert!(CodexAdapter::new(CodexAdapterConfig::new("ws://remote.example:8080/ws")).is_err());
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
        CursorCloudAdapterConfig::new(
            "http://localhost:9002",
            RuntimeSecret::new("cur_local_key"),
        )
        .validate()
        .is_ok()
    );
    assert!(
        CursorCloudAdapterConfig::new("http://[::1]:9002", RuntimeSecret::new("cur_local_key"))
            .validate()
            .is_ok()
    );

    // Non-loopback plaintext MCP bridge URL fails request validation.
    let domain = TestDomain::new();
    let bad_mcp_req = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-sec-1").unwrap(),
        domain.org_id.clone(),
        domain.project_id.clone(),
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
    let dbg_all = format!("{codex_cfg:?} {cursor_cfg:?} {bad_mcp_req:?}");
    for secret in [
        "codex_top_secret_42",
        "cursor_top_secret_42",
        "worker_top_secret_42",
    ] {
        assert!(
            !dbg_all.contains(secret),
            "secret leaked into Debug output!"
        );
    }
    assert!(dbg_all.contains("[REDACTED]"));

    // Even if a remote HTTP error echoes the API key, errors MUST redact it!
    let api_key = "cur_echo_secret_987654";
    let state = Arc::new(MockCursorState {
        expected_api_key: api_key.to_string(),
        echo_secret_on_error: StdMutex::new(Some(format!("Bearer {api_key}"))),
        ..MockCursorState::default()
    });
    let base_url = spawn_mock_cursor_http(Arc::clone(&state)).await;
    let adapter = CursorCloudAdapter::new(CursorCloudAdapterConfig::new(
        base_url,
        RuntimeSecret::new(api_key),
    ))
    .unwrap();

    let req = with_cursor_repo(RuntimeLaunchRequest::new(
        ExecutionId::new("exec-redact-1").unwrap(),
        domain.org_id,
        domain.project_id,
        TicketId::new("ticket-redact").unwrap(),
        domain.agent_cursor,
        None,
        RuntimeKind::CursorCloud,
        "Trigger redacted error",
    ));

    let err = adapter.launch(req).await.unwrap_err();
    let err_str = err.to_string();
    assert!(
        !err_str.contains(api_key),
        "API key leaked in error: {err_str}"
    );
    assert!(err_str.contains("[REDACTED]"));
}

#[tokio::test]
async fn supervisor_halts_at_soft_checkpoint_when_project_active_cap_becomes_exhausted() {
    let domain = TestDomain::new();
    let store = Arc::new(InMemoryExecutionRuntimeStore::new());
    domain.register_store_fixtures(&store, &["ticket-project-cap-ckpt"]);
    // Seed 3h 40m (13,200s) active time: below 4h (14,400s) so launch succeeds,
    // but adding 45m (2,700s) at soft checkpoint crosses the 4h project budget!
    store.seed_project_usage(
        domain.org_id.clone(),
        domain.project_id.clone(),
        ProjectUsage {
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

    let sub = domain.subtask("ticket-project-cap-ckpt");
    let exec_id = ExecutionId::new("exec-project-cap-ckpt").unwrap();
    let req = RuntimeLaunchRequest::new(
        exec_id.clone(),
        domain.org_id.clone(),
        domain.project_id.clone(),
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
            .project_usage_snapshot(&domain.org_id, &domain.project_id)
            .unwrap()
            .active_secs,
        13_200 + 2_700
    );
    let events = supervisor.events().await;
    assert!(events.iter().any(|ev| matches!(
        ev,
        SupervisorEvent::ProjectBudgetExhausted { reasons, .. }
            if reasons.contains(&ProjectLimitExceeded::MaxActiveSecs)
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
        base_args: vec!["-c".to_string(), acp_mock_script("sleep 30")],
        cancel_grace_period: Duration::from_millis(50),
        cancel_poll_interval: Duration::from_millis(25),
        state_dir: None,
        ..AntigravityAdapterConfig::default()
    })
    .unwrap();

    let domain = TestDomain::new();
    let req = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-std-proc-1").unwrap(),
        domain.org_id.clone(),
        domain.project_id.clone(),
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
            "/v0/agents",
            post(|| async {
                let huge = "x".repeat(8192);
                (
                    StatusCode::CREATED,
                    Json(json!({ "id": huge, "status": "RUNNING" })),
                )
            }),
        )
        .route(
            "/v0/agents/{tid}",
            get(|| async {
                let huge = "y".repeat(8192);
                (
                    StatusCode::OK,
                    Json(json!({ "id": "cursor-task-1", "status": "RUNNING", "summary": huge })),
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
    let req = with_cursor_repo(RuntimeLaunchRequest::new(
        ExecutionId::new("exec-oversize-1").unwrap(),
        domain.org_id.clone(),
        domain.project_id.clone(),
        TicketId::new("ticket-oversize").unwrap(),
        domain.agent_cursor.clone(),
        None,
        RuntimeKind::CursorCloud,
        "Expect ambiguous launch on oversized 2xx launch body",
    ));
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
        domain.project_id.clone(),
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
    let session_new_tmp = tempfile::NamedTempFile::new().unwrap();
    let session_new_path = session_new_tmp.path().to_string_lossy().to_string();
    let script = format!(
        "read -r _init; \
         printf '{{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{{\"protocolVersion\":1}}}}\\n'; \
         read -r snew; printf '%s\\n' \"$snew\" > \"{session_new_path}\"; \
         printf '{{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{{\"sessionId\":\"acp-pgroup-1\"}}}}\\n'; \
         read -r _prompt; \
         env > \"{env_dump_path}\"; \
         head -c 131072 /dev/zero | tr '\\0' 'A'; \
         head -c 131072 /dev/zero | tr '\\0' 'B' >&2; \
         printf '\\n{{\"jsonrpc\":\"2.0\",\"method\":\"session/update\",\"params\":{{\"update\":{{\"sessionUpdate\":\"agent_thought_chunk\"}}}}}}\\n'; \
         sleep 60 & \
         wait"
    );

    let adapter = AntigravityAdapter::with_std_process(AntigravityAdapterConfig {
        binary: "/bin/sh".to_string(),
        base_args: vec!["-c".to_string(), script],
        cancel_grace_period: Duration::from_millis(60),
        cancel_poll_interval: Duration::from_millis(20),
        state_dir: None,
        ..AntigravityAdapterConfig::default()
    })
    .unwrap();

    let domain = TestDomain::new();
    let req = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-pgroup-1").unwrap(),
        domain.org_id.clone(),
        domain.project_id.clone(),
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

    // Poll until the child finishes draining >256 KiB across stdout/stderr and emits `session/update`.
    let mut saw_heartbeat = false;
    for _ in 0..80 {
        match adapter.poll_status(&receipt.handle).await.unwrap() {
            RuntimeSessionStatus::Heartbeat { detail, .. } => {
                assert_eq!(detail.as_deref(), Some("agent_thought_chunk"));
                saw_heartbeat = true;
                break;
            }
            RuntimeSessionStatus::Running => {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            other => panic!("unexpected probe status during large output drain: {other:?}"),
        }
    }
    assert!(
        saw_heartbeat,
        "expected strict Heartbeat from session/update after draining >256 KiB"
    );

    // Verify `env_clear()` omitted non-allowlisted parent vars AND kept Dispatch MCP credentials
    // out of `agy`'s own shell environment, delivering them strictly inside `session/new`
    // `params.mcpServers[0].env` for the `dispatch-mcp` subprocess.
    let env_contents = std::fs::read_to_string(&env_dump_path).unwrap();
    assert!(!env_contents.contains("DISPATCH_MCP_URL="));
    assert!(!env_contents.contains("DISPATCH_WORKER_TOKEN="));
    assert!(!env_contents.contains("DISPATCH_SERVER_URL="));
    assert!(!env_contents.contains("CARGO_PKG_NAME="));

    let session_new_frame: Value =
        serde_json::from_str(std::fs::read_to_string(&session_new_path).unwrap().trim()).unwrap();
    let mcp_env = session_new_frame["params"]["mcpServers"][0]["env"]
        .as_array()
        .expect("mcpServers[0].env array");
    assert!(mcp_env.iter().any(|entry| {
        entry["name"] == "DISPATCH_SERVER_URL" && entry["value"] == "http://127.0.0.1:9998/mcp"
    }));
    assert!(mcp_env.iter().any(|entry| {
        entry["name"] == "DISPATCH_WORKER_TOKEN" && entry["value"] == "pgroup_worker_tok_123"
    }));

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
            domain.project_id.clone(),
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
        domain.project_id.clone(),
        TicketId::new("ticket-key-bad").unwrap(),
        domain.agent_cursor.clone(),
        None,
        RuntimeKind::CursorCloud,
        "Bad idempotency key",
    );
    bad_key_req.idempotency_key = "bad\r\nX-Injected: true".to_string();
    assert!(bad_key_req.validate().is_err());

    // 2) Path-traversal / query-injection session_id rejected before outbound HTTP calls.
    let bad_stop_router = Router::new()
        .route(
            "/v0/agents/{tid}/stop",
            post(|| async {
                (
                    StatusCode::OK,
                    Json(json!({ "id": "cursor-task-contradict" })),
                )
            }),
        )
        .route(
            "/v0/agents/{tid}",
            get(|| async {
                (
                    StatusCode::OK,
                    Json(json!({
                        "id": "cursor-task-contradict",
                        "status": "RUNNING"
                    })),
                )
            }),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, bad_stop_router).await;
    });

    let mut cursor_cfg =
        CursorCloudAdapterConfig::new(format!("http://{addr}"), RuntimeSecret::new("cur_sec_key"));
    cursor_cfg.cancel_grace_period = Duration::from_millis(80);
    cursor_cfg.cancel_poll_interval = Duration::from_millis(20);
    let cursor_adapter = CursorCloudAdapter::new(cursor_cfg).unwrap();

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
        while let Some(Ok(Message::Text(text))) = ws.next().await {
            let req: Value = serde_json::from_str(text.as_str()).unwrap();
            let method = req["method"].as_str().unwrap_or("");
            let Some(id) = req.get("id").and_then(Value::as_u64) else {
                continue;
            };
            // Emit a valid JSON-RPC 2.0 server-initiated message with a STRING id before every response!
            let srv_msg = json!({
                "jsonrpc": "2.0",
                "id": "server-ping-abc",
                "method": "server/ping",
                "params": {}
            });
            ws.send(Message::Text(srv_msg.to_string().into()))
                .await
                .unwrap();
            let result = match method {
                "initialize" => json!({ "userAgent": "codex-mock/0.177.3" }),
                "thread/start" => json!({
                    "thread": {
                        "id": "codex-thread-strid",
                        "status": { "type": "idle" },
                        "turns": []
                    }
                }),
                "turn/start" => json!({
                    "turn": {
                        "id": "turn-strid-1",
                        "status": "inProgress",
                        "items": []
                    }
                }),
                _ => json!({}),
            };
            let resp = json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": result
            });
            ws.send(Message::Text(resp.to_string().into()))
                .await
                .unwrap();
            if method == "turn/start" {
                break;
            }
        }
    });

    let adapter = CodexAdapter::new(CodexAdapterConfig::new(format!("ws://{addr}"))).unwrap();
    let domain = TestDomain::new();
    let req = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-codex-strid").unwrap(),
        domain.org_id,
        domain.project_id,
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

    // 1) Transient DB error on `record_project_usage_delta` during launch rolls back locks cleanly.
    store.fail_next_usage_delta();
    let sub_rb = domain.subtask("ticket-rollback");
    let exec_rb = ExecutionId::new("exec-rollback-1").unwrap();
    let req_rb = RuntimeLaunchRequest::new(
        exec_rb.clone(),
        domain.org_id.clone(),
        domain.project_id.clone(),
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
        domain.project_id.clone(),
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
        domain.project_id.clone(),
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
        domain.project_id.clone(),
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
        domain.project_id.clone(),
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
        domain.project_id.clone(),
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
        domain.project_id.clone(),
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

// ---------------------------------------------------------------------------
// 9. Round 2 hardening regression tests (bounded drain, non-blocking stdin
//    cancel, restart state-dir recovery, WS post-send ambiguity, rehydration
//    fallback timestamps, fail-closed session persistence, pending usage retry,
//    tick_all resilience, manual hold reconciliation + slot release, and
//    whitespace/unknown stop payload hardening)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn std_process_transport_handles_newline_free_stdout_wedged_stdin_and_restart_state_dir() {
    let domain = TestDomain::new();

    // (a) 256 KiB newline-free stdout followed by a valid JSON-RPC heartbeat line must drain
    //     without unbounded allocation or pipe deadlock, and (b) wedged child ignoring stdin
    //     must still be cancelled cleanly via SIGTERM without blocking on stdin writes.
    let script = acp_mock_script(
        "head -c 262144 /dev/zero | tr '\\0' 'Z'; \
         printf '\\n{\"jsonrpc\":\"2.0\",\"method\":\"session/heartbeat\",\"params\":{\"detail\":\"bounded-ok\"}}\\n'; \
         sleep 60",
    );
    let adapter = AntigravityAdapter::with_std_process(AntigravityAdapterConfig {
        binary: "/bin/sh".to_string(),
        base_args: vec!["-c".to_string(), script],
        cancel_grace_period: Duration::from_millis(80),
        cancel_poll_interval: Duration::from_millis(20),
        state_dir: None,
        ..AntigravityAdapterConfig::default()
    })
    .unwrap();

    let req = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-bounded-stdin").unwrap(),
        domain.org_id.clone(),
        domain.project_id.clone(),
        TicketId::new("ticket-bounded-stdin").unwrap(),
        domain.agent_antigravity.clone(),
        None,
        RuntimeKind::Antigravity,
        "Verify bounded stdout drain and non-blocking stdin cancel",
    );
    let receipt = adapter.launch(req).await.unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;

    // Hammer stdin with checkpoints while child ignores stdin; cancel MUST still finish promptly!
    for i in 0..24 {
        let _ = adapter
            .request_checkpoint(&receipt.handle, &format!("ckpt-flood-{i}"))
            .await;
    }
    let stop = tokio::time::timeout(
        Duration::from_secs(5),
        adapter.cancel(&receipt.handle, "stop wedged stdin child"),
    )
    .await
    .expect("cancel must not block on wedged stdin")
    .unwrap();
    assert!(stop.is_confirmed_stopped());

    // (c) Restart recovery with `StdAcpProcessTransport::with_state_dir`: spawn via transport #1,
    //     drop transport #1 (simulating coordinator restart), then probe & terminate the surviving
    //     process group via a brand-new transport #2 pointing at the same `state_dir`.
    let state_dir = tempfile::tempdir().unwrap();
    let transport_before_restart = Arc::new(StdAcpProcessTransport::with_state_dir(
        state_dir.path().to_path_buf(),
    ));
    let adapter_before = AntigravityAdapter::new(
        AntigravityAdapterConfig {
            binary: "/bin/sh".to_string(),
            base_args: vec!["-c".to_string(), acp_mock_script("sleep 60")],
            cancel_grace_period: Duration::from_millis(80),
            cancel_poll_interval: Duration::from_millis(20),
            state_dir: None,
            ..AntigravityAdapterConfig::default()
        },
        transport_before_restart,
    )
    .unwrap();

    let restart_req = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-std-restart").unwrap(),
        domain.org_id.clone(),
        domain.project_id.clone(),
        TicketId::new("ticket-std-restart").unwrap(),
        domain.agent_antigravity.clone(),
        None,
        RuntimeKind::Antigravity,
        "Survive coordinator restart",
    );
    let restart_receipt = adapter_before.launch(restart_req).await.unwrap();
    drop(adapter_before);

    let transport_after_restart = Arc::new(StdAcpProcessTransport::with_state_dir(
        state_dir.path().to_path_buf(),
    ));
    let adapter_after = AntigravityAdapter::new(
        AntigravityAdapterConfig {
            binary: "/bin/sh".to_string(),
            base_args: vec!["-c".to_string(), acp_mock_script("sleep 60")],
            cancel_grace_period: Duration::from_millis(80),
            cancel_poll_interval: Duration::from_millis(20),
            state_dir: None,
            ..AntigravityAdapterConfig::default()
        },
        transport_after_restart,
    )
    .unwrap();

    assert_eq!(
        adapter_after
            .reattach(&restart_receipt.handle)
            .await
            .unwrap(),
        RuntimeSessionStatus::Running
    );
    let restart_stop = adapter_after
        .cancel(&restart_receipt.handle, "stop after restart")
        .await
        .unwrap();
    assert!(restart_stop.is_confirmed_stopped());
}

#[tokio::test]
async fn codex_ws_post_send_malformed_frame_is_ambiguous_while_rpc_error_rolls_back_cleanly() {
    let domain = TestDomain::new();

    // 1) Server emits non-JSON garbage after receiving `thread/start` -> AmbiguousLaunch -> UnknownHold.
    let bad_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bad_addr = bad_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (stream, _) = bad_listener.accept().await.unwrap();
        let mut ws = accept_hdr_async(
            stream,
            |_req: &WsRequest, resp: WsResponse| -> Result<WsResponse, ErrorResponse> { Ok(resp) },
        )
        .await
        .unwrap();
        while let Some(Ok(Message::Text(text))) = ws.next().await {
            let req: Value = serde_json::from_str(text.as_str()).unwrap();
            let method = req["method"].as_str().unwrap_or("");
            let Some(id) = req.get("id").and_then(Value::as_u64) else {
                continue;
            };
            if method == "initialize" {
                let _ = ws
                    .send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "userAgent": "codex-mock/0.177.3" }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await;
                continue;
            }
            let _ = ws.send(Message::Text("not-valid-json{{{".into())).await;
            break;
        }
    });

    let store = Arc::new(InMemoryExecutionRuntimeStore::new());
    domain.register_store_fixtures(&store, &["ticket-ws-ambig", "ticket-ws-err"]);
    let mut reg_ambig = RuntimeRegistry::new();
    reg_ambig.register(Arc::new(
        CodexAdapter::new(CodexAdapterConfig::new(format!("ws://{bad_addr}"))).unwrap(),
    ));
    let sup_ambig = ExecutionSupervisor::with_tokio_clock(
        Arc::new(reg_ambig),
        Arc::clone(&store) as _,
        SupervisorConfig::default(),
    )
    .unwrap();

    let sub_ambig = domain.subtask("ticket-ws-ambig");
    let exec_ambig = ExecutionId::new("exec-ws-ambig").unwrap();
    let req_ambig = RuntimeLaunchRequest::new(
        exec_ambig.clone(),
        domain.org_id.clone(),
        domain.project_id.clone(),
        sub_ambig.ticket_id().clone(),
        domain.agent_codex.clone(),
        None,
        RuntimeKind::Codex,
        "Malformed post-send WS response",
    );
    let err = sup_ambig
        .launch_execution(&sub_ambig, &domain.agent_codex, &domain.roster, req_ambig)
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        SupervisorError::Runtime(RuntimeError::AmbiguousLaunch {
            runtime: RuntimeKind::Codex,
            ..
        })
    ));
    assert_eq!(
        sup_ambig
            .execution_record(&exec_ambig)
            .await
            .unwrap()
            .outcome(),
        ExecutionOutcome::UnknownHold
    );
    assert!(sup_ambig.is_agent_locked(&domain.agent_codex).await);

    // 2) Server returns explicit JSON-RPC error matching `rpc_id` -> Protocol error -> clean rollback!
    //    Also emits an unrelated notification frame with a weird shape first to verify skipping.
    let err_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let err_addr = err_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (stream, _) = err_listener.accept().await.unwrap();
        let mut ws = accept_hdr_async(
            stream,
            |_req: &WsRequest, resp: WsResponse| -> Result<WsResponse, ErrorResponse> { Ok(resp) },
        )
        .await
        .unwrap();
        while let Some(Ok(Message::Text(text))) = ws.next().await {
            let req: Value = serde_json::from_str(text.as_str()).unwrap();
            let method = req["method"].as_str().unwrap_or("");
            let Some(id) = req.get("id").and_then(Value::as_u64) else {
                continue;
            };
            if method == "initialize" {
                let _ = ws
                    .send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "userAgent": "codex-mock/0.177.3" }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await;
                continue;
            }
            // Unrelated notification whose `error` field is a string (would break strict RpcResponse parsing).
            let _ = ws
                .send(Message::Text(
                    json!({ "method": "telemetry/notice", "error": "not-an-rpc-error-object" })
                        .to_string()
                        .into(),
                ))
                .await;
            let _ = ws
                .send(Message::Text(
                    json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": { "code": -32001, "message": "quota rejected before start" }
                    })
                    .to_string()
                    .into(),
                ))
                .await;
            break;
        }
    });

    let mut reg_err = RuntimeRegistry::new();
    reg_err.register(Arc::new(
        CodexAdapter::new(CodexAdapterConfig::new(format!("ws://{err_addr}"))).unwrap(),
    ));
    let store2 = Arc::new(InMemoryExecutionRuntimeStore::new());
    domain.register_store_fixtures(&store2, &["ticket-ws-err"]);
    let sup_err = ExecutionSupervisor::with_tokio_clock(
        Arc::new(reg_err),
        Arc::clone(&store2) as _,
        SupervisorConfig::default(),
    )
    .unwrap();
    let sub_err = domain.subtask("ticket-ws-err");
    let exec_err = ExecutionId::new("exec-ws-err").unwrap();
    let req_err = RuntimeLaunchRequest::new(
        exec_err.clone(),
        domain.org_id.clone(),
        domain.project_id.clone(),
        sub_err.ticket_id().clone(),
        domain.agent_codex.clone(),
        None,
        RuntimeKind::Codex,
        "Explicit RPC error",
    );
    let rpc_err = sup_err
        .launch_execution(&sub_err, &domain.agent_codex, &domain.roster, req_err)
        .await
        .unwrap_err();
    assert!(matches!(
        rpc_err,
        SupervisorError::Runtime(RuntimeError::Protocol { .. })
    ));
    assert!(!sup_err.is_agent_locked(&domain.agent_codex).await);
    assert_eq!(
        store2.get_execution(&exec_err).unwrap().outcome(),
        ExecutionOutcome::Failed
    );
}

#[tokio::test]
async fn supervisor_rehydration_fallback_session_save_fail_closed_pending_deltas_and_manual_reconcile()
 {
    let domain = TestDomain::new();
    let store = Arc::new(InMemoryExecutionRuntimeStore::new());
    domain.register_store_fixtures(
        &store,
        &[
            "ticket-reh-fallback",
            "ticket-save-fail",
            "ticket-pending-delta",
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
    registry.register(Arc::clone(&agy_adapter) as _);
    let registry = Arc::new(registry);

    let clock = Arc::new(ManualClock::new(anchor_time()));
    let supervisor = ExecutionSupervisor::new(
        Arc::clone(&registry),
        Arc::clone(&store) as _,
        Arc::clone(&clock) as _,
        SupervisorConfig::default(),
    )
    .unwrap();

    // (a) Fail-closed launch when `save_runtime_session` fails: newly launched session MUST be
    //     cancelled honestly and error surfaced to caller.
    store.fail_next_save_session();
    let sub_save = domain.subtask("ticket-save-fail");
    let exec_save = ExecutionId::new("exec-save-fail").unwrap();
    let req_save = RuntimeLaunchRequest::new(
        exec_save.clone(),
        domain.org_id.clone(),
        domain.project_id.clone(),
        sub_save.ticket_id().clone(),
        domain.agent_antigravity.clone(),
        None,
        RuntimeKind::Antigravity,
        "Session save failure must cancel honestly",
    );
    assert!(
        supervisor
            .launch_execution(
                &sub_save,
                &domain.agent_antigravity,
                &domain.roster,
                req_save
            )
            .await
            .is_err()
    );
    assert_eq!(
        store.get_execution(&exec_save).unwrap().outcome(),
        ExecutionOutcome::Cancelled
    );
    assert!(!supervisor.is_agent_locked(&domain.agent_antigravity).await);

    // (b) Orphaned sessionless `Running` execution on restart MUST be quarantined into
    //     `UnknownHold` by `rehydrate_from_store` (so locks cannot stay wedged invisibly), AND
    //     fallback `attach_rehydrated_session` preserves original `started_at` while setting
    //     `last_activity_at = now` and `last_accounted_at = now`.
    let sub_fb = domain.subtask("ticket-reh-fallback");
    let exec_fb = ExecutionId::new("exec-reh-fallback").unwrap();
    let req_fb = RuntimeLaunchRequest::new(
        exec_fb.clone(),
        domain.org_id.clone(),
        domain.project_id.clone(),
        sub_fb.ticket_id().clone(),
        domain.agent_antigravity.clone(),
        None,
        RuntimeKind::Antigravity,
        "Rehydration fallback test",
    );
    let fb_receipt = supervisor
        .launch_execution(&sub_fb, &domain.agent_antigravity, &domain.roster, req_fb)
        .await
        .unwrap();
    let original_start = clock.now_utc();
    // Delete the persisted `runtime_sessions` row and advance clock 30m to simulate orphaned row.
    store.delete_runtime_session(&exec_fb).await.unwrap();
    store.set_execution_started_at(&exec_fb, original_start);
    clock.advance(Duration::from_secs(1800));

    let restarted = ExecutionSupervisor::new(
        Arc::clone(&registry),
        Arc::clone(&store) as _,
        Arc::clone(&clock) as _,
        SupervisorConfig::default(),
    )
    .unwrap();
    assert_eq!(restarted.rehydrate_from_store(false).await.unwrap(), 1);
    assert_eq!(
        restarted.unknown_hold_executions().await,
        vec![exec_fb.clone()]
    );
    restarted
        .attach_rehydrated_session(fb_receipt.handle.clone())
        .await
        .unwrap();
    let attached_meta = store.get_runtime_session(&exec_fb).await.unwrap().unwrap();
    assert_eq!(attached_meta.started_at, original_start);
    assert_eq!(attached_meta.last_activity_at, clock.now_utc());
    assert_eq!(attached_meta.last_accounted_at, clock.now_utc());

    // Reconcile the quarantined execution cleanly so the agent slot is released for (c).
    let rec_fb = restarted
        .reconcile_unknown_hold_manually(
            &exec_fb,
            RuntimeKind::Antigravity,
            TerminalOutcome::Cancelled,
            "verified orphaned session stopped",
        )
        .await
        .unwrap();
    assert_eq!(rec_fb.outcome(), ExecutionOutcome::Cancelled);

    // (c) Pending usage deltas retry queue: when `record_project_usage_delta` fails during stop,
    //     the stop still succeeds immediately AND the 120s delta is queued and flushed on retry!
    let baseline_active = store
        .project_usage_snapshot(&domain.org_id, &domain.project_id)
        .unwrap()
        .active_secs;
    let sub_pd = domain.subtask("ticket-pending-delta");
    let exec_pd = ExecutionId::new("exec-pending-delta").unwrap();
    let req_pd = RuntimeLaunchRequest::new(
        exec_pd.clone(),
        domain.org_id.clone(),
        domain.project_id.clone(),
        sub_pd.ticket_id().clone(),
        domain.agent_antigravity.clone(),
        None,
        RuntimeKind::Antigravity,
        "Pending delta test",
    );
    restarted
        .launch_execution(&sub_pd, &domain.agent_antigravity, &domain.roster, req_pd)
        .await
        .unwrap();
    clock.advance(Duration::from_secs(120));
    store.fail_next_usage_delta();

    let stop_out = restarted
        .stop_ticket(&domain.org_id, sub_pd.ticket_id(), "stop with db blip")
        .await
        .unwrap();
    assert_eq!(stop_out.confirmed_cancelled, vec![exec_pd]);
    assert_eq!(restarted.pending_usage_delta_count().await, 1);
    assert_eq!(
        store
            .project_usage_snapshot(&domain.org_id, &domain.project_id)
            .unwrap()
            .active_secs,
        baseline_active
    );

    let flushed = restarted.flush_pending_usage_deltas().await;
    assert_eq!(flushed, 1);
    assert_eq!(restarted.pending_usage_delta_count().await, 0);
    assert_eq!(
        store
            .project_usage_snapshot(&domain.org_id, &domain.project_id)
            .unwrap()
            .active_secs,
        baseline_active + 120
    );
}

/// Wrapper around [`MockAcpProcessTransport`] that can inject [`RuntimeError::AmbiguousLaunch`]
/// on `spawn`, leaving [`AntigravityAdapter`]'s per-agent occupancy slot held until explicit
/// manual reconciliation.
struct AmbiguousSpawnTransport {
    inner: Arc<MockAcpProcessTransport>,
    fail_next_spawn_ambiguous: AtomicBool,
}

impl AmbiguousSpawnTransport {
    fn new(inner: Arc<MockAcpProcessTransport>, fail_next_spawn_ambiguous: bool) -> Self {
        Self {
            inner,
            fail_next_spawn_ambiguous: AtomicBool::new(fail_next_spawn_ambiguous),
        }
    }

    fn arm_ambiguous_spawn(&self) {
        self.fail_next_spawn_ambiguous.store(true, Ordering::SeqCst);
    }
}

#[async_trait::async_trait]
impl AcpProcessTransport for AmbiguousSpawnTransport {
    async fn spawn(&self, spec: ProcessLaunchSpec) -> Result<ProcessSpawnReceipt, RuntimeError> {
        if self.fail_next_spawn_ambiguous.swap(false, Ordering::SeqCst) {
            return Err(RuntimeError::AmbiguousLaunch {
                runtime: RuntimeKind::Antigravity,
                message: "spawn confirmation lost after child launch".to_string(),
            });
        }
        self.inner.spawn(spec).await
    }

    async fn probe_status(&self, process_id: &str) -> Result<ProcessProbeState, RuntimeError> {
        self.inner.probe_status(process_id).await
    }

    async fn reattach(&self, process_id: &str) -> Result<ProcessProbeState, RuntimeError> {
        self.inner.reattach(process_id).await
    }

    async fn request_checkpoint(
        &self,
        process_id: &str,
        reason: &str,
    ) -> Result<CheckpointAck, RuntimeError> {
        self.inner.request_checkpoint(process_id, reason).await
    }

    async fn request_graceful_cancel(
        &self,
        process_id: &str,
        reason: &str,
    ) -> Result<GracefulCancelResult, RuntimeError> {
        self.inner.request_graceful_cancel(process_id, reason).await
    }

    async fn force_kill(&self, process_id: &str) -> Result<ForceKillResult, RuntimeError> {
        self.inner.force_kill(process_id).await
    }

    async fn cleanup_reconciled_state(&self, process_id: &str) {
        self.inner.cleanup_reconciled_state(process_id).await;
    }

    async fn cached_terminal_outcome(
        &self,
        process_id: &str,
    ) -> Option<(TerminalOutcome, Option<DateTime<Utc>>, String)> {
        self.inner.cached_terminal_outcome(process_id).await
    }
}

#[tokio::test]
async fn tick_all_skips_in_flight_launch_and_manual_reconcile_releases_ambiguous_slot() {
    let domain = TestDomain::new();
    let store = Arc::new(InMemoryExecutionRuntimeStore::new());
    domain.register_store_fixtures(
        &store,
        &[
            "ticket-inflight",
            "ticket-agy-ambig-1",
            "ticket-agy-ambig-2",
        ],
    );

    // 1) `tick_all` skips an in-flight `adapter.launch` without failing with `SessionNotFound`.
    let launch_entered = Arc::new(tokio::sync::Notify::new());
    let allow_launch_finish = Arc::new(tokio::sync::Notify::new());
    let gated = Arc::new(GatedLaunchAdapter {
        launch_entered: Arc::clone(&launch_entered),
        allow_launch_finish: Arc::clone(&allow_launch_finish),
        cancel_calls: Arc::new(AtomicUsize::new(0)),
        unsupported_checkpoint: AtomicBool::new(false),
    });

    // 2) Antigravity transport whose first spawn returns AmbiguousLaunch (leaving `by_agent`
    //    occupied) and whose second spawn succeeds cleanly!
    let mock_transport = Arc::new(MockAcpProcessTransport::new());
    let ambig_transport = Arc::new(AmbiguousSpawnTransport::new(mock_transport, true));
    let agy_adapter = Arc::new(
        AntigravityAdapter::new(
            AntigravityAdapterConfig::default(),
            Arc::clone(&ambig_transport) as _,
        )
        .unwrap(),
    );

    let mut registry = RuntimeRegistry::new();
    registry
        .register(gated)
        .register(Arc::clone(&agy_adapter) as _);
    let supervisor = Arc::new(
        ExecutionSupervisor::with_tokio_clock(
            Arc::new(registry),
            Arc::clone(&store) as _,
            SupervisorConfig::default(),
        )
        .unwrap(),
    );

    // Start gated launch so lock is acquired in `state.locks` while `state.sessions` has no entry yet.
    let sub_if = domain.subtask("ticket-inflight");
    let exec_if = ExecutionId::new("exec-inflight-1").unwrap();
    let req_if = RuntimeLaunchRequest::new(
        exec_if.clone(),
        domain.org_id.clone(),
        domain.project_id.clone(),
        sub_if.ticket_id().clone(),
        domain.agent_codex.clone(),
        None,
        RuntimeKind::Codex,
        "In-flight tick_all test",
    );
    let sup_clone = Arc::clone(&supervisor);
    let roster_clone = domain.roster.clone();
    let agent_clone = domain.agent_codex.clone();
    let sub_clone = sub_if.clone();
    let handle = tokio::spawn(async move {
        sup_clone
            .launch_execution(&sub_clone, &agent_clone, &roster_clone, req_if)
            .await
    });
    launch_entered.notified().await;
    // `tick_all` MUST succeed and skip the in-flight launch rather than failing with SessionNotFound.
    let ticked = supervisor.tick_all().await.unwrap();
    assert!(ticked.is_empty());
    allow_launch_finish.notify_one();
    handle.await.unwrap().unwrap();

    // Trigger Antigravity AmbiguousLaunch -> supervisor UnknownHold + adapter `by_agent` occupied.
    let sub_a1 = domain.subtask("ticket-agy-ambig-1");
    let exec_a1 = ExecutionId::new("exec-agy-ambig-1").unwrap();
    let req_a1 = RuntimeLaunchRequest::new(
        exec_a1.clone(),
        domain.org_id.clone(),
        domain.project_id.clone(),
        sub_a1.ticket_id().clone(),
        domain.agent_antigravity.clone(),
        None,
        RuntimeKind::Antigravity,
        "Ambiguous Antigravity launch",
    );
    assert!(matches!(
        supervisor
            .launch_execution(&sub_a1, &domain.agent_antigravity, &domain.roster, req_a1)
            .await
            .unwrap_err(),
        SupervisorError::Runtime(RuntimeError::AmbiguousLaunch {
            runtime: RuntimeKind::Antigravity,
            ..
        })
    ));
    assert!(supervisor.is_agent_locked(&domain.agent_antigravity).await);
    assert!(supervisor.is_ticket_locked(sub_a1.ticket_id()).await);
    assert_eq!(
        agy_adapter
            .active_execution_for_agent(&domain.agent_antigravity)
            .await,
        Some(exec_a1.clone())
    );

    // Manually reconcile the UnknownHold -> releases BOTH supervisor locks AND adapter `by_agent`!
    let reconciled = supervisor
        .reconcile_unknown_hold_manually(
            &exec_a1,
            RuntimeKind::Antigravity,
            TerminalOutcome::Failed,
            "verified local worker never started process",
        )
        .await
        .unwrap();
    assert_eq!(reconciled.outcome(), ExecutionOutcome::Failed);
    assert!(!supervisor.is_agent_locked(&domain.agent_antigravity).await);
    assert!(!supervisor.is_ticket_locked(sub_a1.ticket_id()).await);
    assert!(
        agy_adapter
            .active_execution_for_agent(&domain.agent_antigravity)
            .await
            .is_none()
    );

    // Subsequent launch on the same agent succeeds immediately!
    let sub_a2 = domain.subtask("ticket-agy-ambig-2");
    let exec_a2 = ExecutionId::new("exec-agy-ambig-2").unwrap();
    let req_a2 = RuntimeLaunchRequest::new(
        exec_a2.clone(),
        domain.org_id.clone(),
        domain.project_id.clone(),
        sub_a2.ticket_id().clone(),
        domain.agent_antigravity.clone(),
        None,
        RuntimeKind::Antigravity,
        "Recovered Antigravity launch",
    );
    let receipt = supervisor
        .launch_execution(&sub_a2, &domain.agent_antigravity, &domain.roster, req_a2)
        .await
        .unwrap();
    assert_eq!(
        agy_adapter
            .active_execution_for_agent(&domain.agent_antigravity)
            .await,
        Some(exec_a2)
    );
    assert!(!receipt.handle.session_id.is_empty());
}

struct BadPidTransport {
    force_kills: AtomicUsize,
}

#[async_trait::async_trait]
impl AcpProcessTransport for BadPidTransport {
    async fn spawn(&self, _spec: ProcessLaunchSpec) -> Result<ProcessSpawnReceipt, RuntimeError> {
        Ok(ProcessSpawnReceipt {
            process_id: "../bad-pid".to_string(),
            deduplicated: false,
            initial_status: RuntimeSessionStatus::Running,
        })
    }

    async fn probe_status(&self, _process_id: &str) -> Result<ProcessProbeState, RuntimeError> {
        Ok(ProcessProbeState::Running)
    }

    async fn reattach(&self, _process_id: &str) -> Result<ProcessProbeState, RuntimeError> {
        Ok(ProcessProbeState::Running)
    }

    async fn request_checkpoint(
        &self,
        _process_id: &str,
        _reason: &str,
    ) -> Result<CheckpointAck, RuntimeError> {
        Ok(CheckpointAck::Unsupported)
    }

    async fn request_graceful_cancel(
        &self,
        _process_id: &str,
        _reason: &str,
    ) -> Result<GracefulCancelResult, RuntimeError> {
        Ok(GracefulCancelResult::AlreadyExited {
            outcome: None,
            detail: None,
        })
    }

    async fn force_kill(&self, _process_id: &str) -> Result<ForceKillResult, RuntimeError> {
        self.force_kills.fetch_add(1, Ordering::SeqCst);
        Ok(ForceKillResult::ConfirmedKilled { detail: None })
    }
}

#[tokio::test]
async fn stop_verification_handles_whitespace_detail_and_unknown_tokens_and_agy_kills_invalid_pid()
{
    let domain = TestDomain::new();

    // 1) Cursor stop endpoint returning contradictory `confirmed_stopped: true` + `status: "cancelling"`
    //    or unknown status token + whitespace-only `detail` must fail closed to `Unknown` AND
    //    `ExecutionSupervisor::stop_ticket` must cleanly enter `UnknownHold` without `EmptyReason`!
    let mode = Arc::new(AtomicUsize::new(0));
    let mode_stop = Arc::clone(&mode);
    let mode_status = Arc::clone(&mode);
    let router = Router::new()
        .route(
            "/v0/agents",
            post(|| async {
                (
                    StatusCode::CREATED,
                    Json(json!({
                        "id": "cursor-ws-detail-task",
                        "status": "RUNNING"
                    })),
                )
            }),
        )
        .route(
            "/v0/agents/{tid}/stop",
            post(move || {
                let m = mode_stop.load(Ordering::SeqCst);
                async move {
                    match m {
                        0 => (
                            StatusCode::OK,
                            Json(json!({
                                "id": "cursor-ws-detail-task",
                                "status": "STOPPING",
                                "reason": "   \t  "
                            })),
                        ),
                        1 => (
                            StatusCode::OK,
                            Json(json!({
                                "id": "cursor-ws-detail-task",
                                "status": "UNRECOGNIZED_VENDOR_STATE",
                                "reason": "   "
                            })),
                        ),
                        _ => (
                            StatusCode::OK,
                            Json(json!({
                                "id": "cursor-ws-detail-task",
                                "status": "RUNNING",
                                "reason": "   "
                            })),
                        ),
                    }
                }
            }),
        )
        .route(
            "/v0/agents/{tid}",
            get(move || {
                let m = mode_status.load(Ordering::SeqCst);
                async move {
                    match m {
                        0 => (
                            StatusCode::OK,
                            Json(json!({
                                "id": "cursor-ws-detail-task",
                                "status": "RUNNING"
                            })),
                        ),
                        1 => (
                            StatusCode::OK,
                            Json(json!({
                                "id": "cursor-ws-detail-task",
                                "status": "UNRECOGNIZED_VENDOR_STATE"
                            })),
                        ),
                        _ => (
                            StatusCode::OK,
                            Json(json!({
                                "id": "cursor-ws-detail-task",
                                "status": "RUNNING"
                            })),
                        ),
                    }
                }
            }),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let mut cursor_cfg = CursorCloudAdapterConfig::new(
        format!("http://{addr}"),
        RuntimeSecret::new("cur_ws_detail_key"),
    );
    cursor_cfg.cancel_grace_period = Duration::from_millis(80);
    cursor_cfg.cancel_poll_interval = Duration::from_millis(20);
    let cursor_adapter = Arc::new(CursorCloudAdapter::new(cursor_cfg).unwrap());

    let handle = dispatch_server::runtime::RuntimeSessionHandle {
        session_id: "cursor-ws-detail-task".to_string(),
        execution_id: ExecutionId::new("exec-ws-detail-probe").unwrap(),
        ticket_id: TicketId::new("ticket-ws-detail").unwrap(),
        agent_id: domain.agent_cursor.clone(),
        host_id: None,
        runtime_kind: RuntimeKind::CursorCloud,
        idempotency_key: "exec:exec-ws-detail-probe:ticket:ticket-ws-detail".to_string(),
        profile: None,
    };
    mode.store(0, Ordering::SeqCst);
    assert!(matches!(
        cursor_adapter.cancel(&handle, "stop").await.unwrap(),
        RuntimeStopVerification::Unknown { .. }
    ));
    mode.store(1, Ordering::SeqCst);
    assert!(matches!(
        cursor_adapter.cancel(&handle, "stop").await.unwrap(),
        RuntimeStopVerification::Unknown { .. }
    ));

    // Mode 2: StillRunning with whitespace-only detail -> supervisor enters UnknownHold cleanly!
    mode.store(2, Ordering::SeqCst);
    let store = Arc::new(InMemoryExecutionRuntimeStore::new());
    domain.register_store_fixtures(&store, &["ticket-ws-detail"]);
    let mut registry = RuntimeRegistry::new();
    registry.register(cursor_adapter);
    let supervisor = ExecutionSupervisor::with_tokio_clock(
        Arc::new(registry),
        Arc::clone(&store) as _,
        SupervisorConfig::default(),
    )
    .unwrap();
    let sub = domain.subtask("ticket-ws-detail");
    let exec_id = ExecutionId::new("exec-ws-detail-sup").unwrap();
    let req = with_cursor_repo(RuntimeLaunchRequest::new(
        exec_id.clone(),
        domain.org_id.clone(),
        domain.project_id.clone(),
        sub.ticket_id().clone(),
        domain.agent_cursor.clone(),
        None,
        RuntimeKind::CursorCloud,
        "Whitespace detail stop test",
    ));
    supervisor
        .launch_execution(&sub, &domain.agent_cursor, &domain.roster, req)
        .await
        .unwrap();
    let stop_out = supervisor
        .stop_ticket(&domain.org_id, sub.ticket_id(), "stop whitespace detail")
        .await
        .unwrap();
    assert_eq!(stop_out.entered_unknown_hold, vec![exec_id.clone()]);
    assert_eq!(
        supervisor
            .execution_record(&exec_id)
            .await
            .unwrap()
            .outcome(),
        ExecutionOutcome::UnknownHold
    );

    // 2) AntigravityAdapter force-kills a spawned process if the transport returns an invalid PID
    //    and cleanly releases the per-agent occupancy slot when kill is confirmed.
    let bad_transport = Arc::new(BadPidTransport {
        force_kills: AtomicUsize::new(0),
    });
    let agy_adapter = AntigravityAdapter::new(
        AntigravityAdapterConfig::default(),
        Arc::clone(&bad_transport) as _,
    )
    .unwrap();
    let bad_pid_req = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-bad-pid").unwrap(),
        domain.org_id,
        domain.project_id,
        TicketId::new("ticket-bad-pid").unwrap(),
        domain.agent_antigravity.clone(),
        None,
        RuntimeKind::Antigravity,
        "Invalid process id cleanup",
    );
    let err = agy_adapter.launch(bad_pid_req).await.unwrap_err();
    assert!(matches!(err, RuntimeError::Protocol { .. }));
    assert_eq!(bad_transport.force_kills.load(Ordering::SeqCst), 1);
    assert!(
        agy_adapter
            .active_execution_for_agent(&domain.agent_antigravity)
            .await
            .is_none()
    );
}

// ---------------------------------------------------------------------------
// 10. Round 3 hardening regression tests (persist-before-mutate reconciliation,
//     fail-closed state_dir & missing start_ticks, with_std_process state_dir,
//     recovered checkpoint Unsupported, live Deferred checkpoint, colliding
//     numeric server-request IDs, and dirty watermark flush retry)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn reconciliation_persists_before_mutating_locks_and_retries_cleanly_on_db_failure() {
    let domain = TestDomain::new();
    let store = Arc::new(InMemoryExecutionRuntimeStore::new());
    domain.register_store_fixtures(&store, &["ticket-pbm-auto", "ticket-pbm-manual"]);

    let transport = Arc::new(MockAcpProcessTransport::new());
    let ambig_transport = Arc::new(AmbiguousSpawnTransport::new(Arc::clone(&transport), false));
    let agy_adapter = Arc::new(
        AntigravityAdapter::new(
            AntigravityAdapterConfig {
                cancel_grace_period: Duration::from_millis(20),
                cancel_poll_interval: Duration::from_millis(10),
                ..AntigravityAdapterConfig::default()
            },
            Arc::clone(&ambig_transport) as _,
        )
        .unwrap(),
    );

    let mut registry = RuntimeRegistry::new();
    registry.register(Arc::clone(&agy_adapter) as _);
    let clock = Arc::new(ManualClock::new(anchor_time()));
    let supervisor = ExecutionSupervisor::new(
        Arc::new(registry),
        Arc::clone(&store) as _,
        Arc::clone(&clock) as _,
        SupervisorConfig::default(),
    )
    .unwrap();

    // 1) Automatic `reconcile_unknown_holds`: fail DB update -> locks, session, and adapter slot
    //    MUST stay held; retry succeeds and releases all locks cleanly!
    let sub_auto = domain.subtask("ticket-pbm-auto");
    let exec_auto = ExecutionId::new("exec-pbm-auto").unwrap();
    let receipt_auto = supervisor
        .launch_execution(
            &sub_auto,
            &domain.agent_antigravity,
            &domain.roster,
            RuntimeLaunchRequest::new(
                exec_auto.clone(),
                domain.org_id.clone(),
                domain.project_id.clone(),
                sub_auto.ticket_id().clone(),
                domain.agent_antigravity.clone(),
                None,
                RuntimeKind::Antigravity,
                "Persist-before-mutate auto reconcile",
            ),
        )
        .await
        .unwrap();

    // Advance 90s, fail `save_runtime_session` when entering UnknownHold to also test dirty
    // watermark retry!
    clock.advance(Duration::from_secs(90));
    transport.set_process_behavior(
        &receipt_auto.handle.session_id,
        MockProcessBehavior {
            state: ProcessProbeState::Running,
            exits_gracefully_on_cancel: false,
            force_kill_result: ForceKillResult::Unknown {
                reason: "probe offline".to_string(),
            },
            fail_probe_with: Some("probe offline".to_string()),
            reattach_state: None,
        },
    );
    store.fail_next_save_session();
    let stop_out = supervisor
        .stop_ticket(&domain.org_id, sub_auto.ticket_id(), "hold with save blip")
        .await
        .unwrap();
    assert_eq!(stop_out.entered_unknown_hold, vec![exec_auto.clone()]);

    // Verify stale watermark in store is repaired by `flush_pending_usage_deltas()`!
    let before_flush = store
        .get_runtime_session(&exec_auto)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(before_flush.last_accounted_at, anchor_time());
    let _ = supervisor.flush_pending_usage_deltas().await;
    let after_flush = store
        .get_runtime_session(&exec_auto)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after_flush.last_accounted_at, clock.now_utc());

    // Now transport recovers and confirms ExitedCancelled, but DB `update_execution_run` fails!
    transport.set_process_behavior(
        &receipt_auto.handle.session_id,
        MockProcessBehavior {
            state: ProcessProbeState::ExitedCancelled {
                reason: Some("stopped".to_string()),
            },
            fail_probe_with: None,
            ..MockProcessBehavior::default()
        },
    );
    store.fail_next_update_execution_run();

    let failed_pass = supervisor.reconcile_unknown_holds().await.unwrap();
    assert!(failed_pass.reconciled.is_empty());
    assert_eq!(failed_pass.still_held, vec![exec_auto.clone()]);
    assert_eq!(
        supervisor
            .execution_record(&exec_auto)
            .await
            .unwrap()
            .outcome(),
        ExecutionOutcome::UnknownHold
    );
    assert!(supervisor.is_agent_locked(&domain.agent_antigravity).await);
    assert!(
        store
            .get_runtime_session(&exec_auto)
            .await
            .unwrap()
            .is_some()
    );

    // Retry succeeds now that DB is healthy, releasing all locks and deleting session row!
    let ok_pass = supervisor.reconcile_unknown_holds().await.unwrap();
    assert_eq!(
        ok_pass.reconciled,
        vec![(exec_auto.clone(), TerminalOutcome::Cancelled)]
    );
    assert!(!supervisor.is_agent_locked(&domain.agent_antigravity).await);
    assert!(
        agy_adapter
            .active_execution_for_agent(&domain.agent_antigravity)
            .await
            .is_none()
    );
    assert!(
        store
            .get_runtime_session(&exec_auto)
            .await
            .unwrap()
            .is_none()
    );

    // 2) Manual `reconcile_unknown_hold_manually`: fail DB update -> returns Err while keeping
    //    UnknownHold AND Antigravity `by_agent` slot intact so retry succeeds cleanly!
    ambig_transport.arm_ambiguous_spawn();
    let sub_man = domain.subtask("ticket-pbm-manual");
    let exec_man = ExecutionId::new("exec-pbm-manual").unwrap();
    let _ = supervisor
        .launch_execution(
            &sub_man,
            &domain.agent_antigravity,
            &domain.roster,
            RuntimeLaunchRequest::new(
                exec_man.clone(),
                domain.org_id.clone(),
                domain.project_id.clone(),
                sub_man.ticket_id().clone(),
                domain.agent_antigravity.clone(),
                None,
                RuntimeKind::Antigravity,
                "Persist-before-mutate manual reconcile",
            ),
        )
        .await
        .unwrap_err();
    assert_eq!(
        agy_adapter
            .active_execution_for_agent(&domain.agent_antigravity)
            .await,
        Some(exec_man.clone())
    );

    store.fail_next_update_execution_run();
    assert!(
        supervisor
            .reconcile_unknown_hold_manually(
                &exec_man,
                RuntimeKind::Antigravity,
                TerminalOutcome::Failed,
                "confirmed dead externally",
            )
            .await
            .is_err()
    );
    assert_eq!(
        supervisor
            .execution_record(&exec_man)
            .await
            .unwrap()
            .outcome(),
        ExecutionOutcome::UnknownHold
    );
    assert!(supervisor.is_agent_locked(&domain.agent_antigravity).await);
    assert!(supervisor.is_ticket_locked(sub_man.ticket_id()).await);
    assert_eq!(
        agy_adapter
            .active_execution_for_agent(&domain.agent_antigravity)
            .await,
        Some(exec_man.clone())
    );

    let rec = supervisor
        .reconcile_unknown_hold_manually(
            &exec_man,
            RuntimeKind::Antigravity,
            TerminalOutcome::Failed,
            "confirmed dead externally",
        )
        .await
        .unwrap();
    assert_eq!(rec.outcome(), ExecutionOutcome::Failed);
    assert!(!supervisor.is_agent_locked(&domain.agent_antigravity).await);
    assert!(!supervisor.is_ticket_locked(sub_man.ticket_id()).await);
    assert!(
        agy_adapter
            .active_execution_for_agent(&domain.agent_antigravity)
            .await
            .is_none()
    );
}

#[tokio::test]
async fn antigravity_with_std_process_state_dir_checkpoints_unwritable_dir_and_missing_start_ticks()
{
    let domain = TestDomain::new();

    // 1) `with_std_process` wires `config.state_dir`, live `request_checkpoint` returns
    //    `Deferred` (never optimistic `Accepted`), and post-restart `request_checkpoint` returns
    //    `Unsupported` (never `SessionNotFound`)!
    let state_dir = tempfile::tempdir().unwrap();
    let cfg = AntigravityAdapterConfig {
        binary: "/bin/sh".to_string(),
        base_args: vec!["-c".to_string(), acp_mock_script("sleep 60")],
        cancel_grace_period: Duration::from_millis(80),
        cancel_poll_interval: Duration::from_millis(20),
        state_dir: None,
        ..AntigravityAdapterConfig::default()
    }
    .with_state_dir(state_dir.path());

    let adapter_before = AntigravityAdapter::with_std_process(cfg.clone()).unwrap();
    let receipt = adapter_before
        .launch(RuntimeLaunchRequest::new(
            ExecutionId::new("exec-cfg-statedir").unwrap(),
            domain.org_id.clone(),
            domain.project_id.clone(),
            TicketId::new("ticket-cfg-statedir").unwrap(),
            domain.agent_antigravity.clone(),
            None,
            RuntimeKind::Antigravity,
            "Verify config state_dir wiring",
        ))
        .await
        .unwrap();

    // Live worker checkpoint must be honest `Unsupported` (ACP v1 has no `session/checkpoint`).
    assert_eq!(
        adapter_before
            .request_checkpoint(&receipt.handle, "45m checkpoint")
            .await
            .unwrap(),
        CheckpointAck::Unsupported
    );

    drop(adapter_before);
    let adapter_after = AntigravityAdapter::with_std_process(cfg).unwrap();
    assert_eq!(
        adapter_after
            .request_checkpoint(&receipt.handle, "post-restart 45m checkpoint")
            .await
            .unwrap(),
        CheckpointAck::Unsupported
    );
    assert!(
        adapter_after
            .cancel(&receipt.handle, "stop recovered worker")
            .await
            .unwrap()
            .is_confirmed_stopped()
    );

    // 2) Unwritable `state_dir` (regular file path instead of directory) fails closed on spawn
    //    and terminates the spawned process cleanly.
    let blocking_file = tempfile::NamedTempFile::new().unwrap();
    let bad_dir_adapter = AntigravityAdapter::with_std_process(
        AntigravityAdapterConfig {
            binary: "/bin/sh".to_string(),
            base_args: vec!["-c".to_string(), acp_mock_script("sleep 60")],
            cancel_grace_period: Duration::from_millis(80),
            cancel_poll_interval: Duration::from_millis(20),
            state_dir: None,
            ..AntigravityAdapterConfig::default()
        }
        .with_state_dir(blocking_file.path()),
    )
    .unwrap();
    let err = bad_dir_adapter
        .launch(RuntimeLaunchRequest::new(
            ExecutionId::new("exec-unwritable-state").unwrap(),
            domain.org_id.clone(),
            domain.project_id.clone(),
            TicketId::new("ticket-unwritable-state").unwrap(),
            domain.agent_antigravity.clone(),
            None,
            RuntimeKind::Antigravity,
            "Unwritable state_dir must fail closed",
        ))
        .await
        .unwrap_err();
    assert!(matches!(err, RuntimeError::Transport { .. }));
    assert!(
        bad_dir_adapter
            .active_execution_for_agent(&domain.agent_antigravity)
            .await
            .is_none()
    );

    // 3) Persisted state file missing `start_ticks` (`null`) while referencing a real live PGID
    //    MUST fail closed to `Unknown` and refuse to signal or kill that process group!
    struct ChildKillGuard {
        child: Option<std::process::Child>,
    }

    impl ChildKillGuard {
        fn new(child: std::process::Child) -> Self {
            Self { child: Some(child) }
        }

        fn id(&self) -> u32 {
            self.child.as_ref().expect("active child").id()
        }

        fn is_running(&mut self) -> bool {
            self.child
                .as_mut()
                .expect("active child")
                .try_wait()
                .unwrap()
                .is_none()
        }
    }

    impl Drop for ChildKillGuard {
        fn drop(&mut self) {
            if let Some(mut child) = self.child.take() {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
    }

    let unverified_dir = tempfile::tempdir().unwrap();
    let mut live_cmd = std::process::Command::new("sleep");
    live_cmd
        .arg("60")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt as _;
        live_cmd.process_group(0);
    }
    let mut live_child = ChildKillGuard::new(live_cmd.spawn().unwrap());
    let live_pgid = live_child.id();
    let unverified_session = "agy-unverified-start-ticks";
    std::fs::write(
        unverified_dir
            .path()
            .join(format!("{unverified_session}.json")),
        json!({
            "leader_pid": live_pgid,
            "pgid": live_pgid,
            "start_ticks": null
        })
        .to_string(),
    )
    .unwrap();
    let unverified_adapter = AntigravityAdapter::with_std_process(
        AntigravityAdapterConfig::default().with_state_dir(unverified_dir.path()),
    )
    .unwrap();
    let unverified_handle = dispatch_server::runtime::RuntimeSessionHandle {
        session_id: unverified_session.to_string(),
        execution_id: ExecutionId::new("exec-unverified-ticks").unwrap(),
        ticket_id: TicketId::new("ticket-unverified-ticks").unwrap(),
        agent_id: domain.agent_antigravity,
        host_id: None,
        runtime_kind: RuntimeKind::Antigravity,
        idempotency_key: "exec:exec-unverified-ticks:ticket:ticket-unverified-ticks".to_string(),
        profile: None,
    };
    assert!(matches!(
        unverified_adapter
            .reattach(&unverified_handle)
            .await
            .unwrap(),
        RuntimeSessionStatus::Unknown { .. }
    ));
    assert!(matches!(
        unverified_adapter
            .cancel(&unverified_handle, "must refuse to signal unverified pgid")
            .await
            .unwrap(),
        RuntimeStopVerification::Unknown { .. }
    ));
    // Prove the unverified process group was NOT killed; `ChildKillGuard::drop` kills and reaps it.
    assert!(live_child.is_running());
    drop(live_child);
}

#[tokio::test]
async fn codex_ws_skips_colliding_numeric_server_request_id_and_rejects_empty_response_object() {
    let domain = TestDomain::new();

    // 1) Server sends a server-initiated JSON-RPC request with colliding numeric `id: 1` and
    //    `"method": "server/ping"` before the real response for `id: 1`: MUST skip it cleanly!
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
        while let Some(Ok(Message::Text(text))) = ws.next().await {
            let req: Value = serde_json::from_str(text.as_str()).unwrap();
            let method = req["method"].as_str().unwrap_or("");
            let Some(id) = req.get("id").and_then(Value::as_u64) else {
                continue;
            };
            let colliding_srv_req = json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "server/request_approval",
                "params": {}
            });
            ws.send(Message::Text(colliding_srv_req.to_string().into()))
                .await
                .unwrap();
            let result = match method {
                "initialize" => json!({ "userAgent": "codex-mock/0.177.3" }),
                "thread/start" => json!({
                    "thread": {
                        "id": "codex-thread-colliding-id",
                        "status": { "type": "idle" },
                        "turns": []
                    }
                }),
                "turn/start" => json!({
                    "turn": {
                        "id": "turn-collide-1",
                        "status": "inProgress",
                        "items": []
                    }
                }),
                _ => json!({}),
            };
            let real_resp = json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": result
            });
            ws.send(Message::Text(real_resp.to_string().into()))
                .await
                .unwrap();
            if method == "turn/start" {
                break;
            }
        }
    });

    let adapter = CodexAdapter::new(CodexAdapterConfig::new(format!("ws://{addr}"))).unwrap();
    let receipt = adapter
        .launch(RuntimeLaunchRequest::new(
            ExecutionId::new("exec-codex-collide").unwrap(),
            domain.org_id.clone(),
            domain.project_id.clone(),
            TicketId::new("ticket-codex-collide").unwrap(),
            domain.agent_codex.clone(),
            None,
            RuntimeKind::Codex,
            "Skip colliding numeric server-initiated request",
        ))
        .await
        .unwrap();
    assert_eq!(receipt.handle.session_id, "codex-thread-colliding-id");

    // 2) Matched response frame missing both `"result"` and `"error"` -> AmbiguousLaunch!
    let empty_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let empty_addr = empty_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (stream, _) = empty_listener.accept().await.unwrap();
        let mut ws = accept_hdr_async(
            stream,
            |_req: &WsRequest, resp: WsResponse| -> Result<WsResponse, ErrorResponse> { Ok(resp) },
        )
        .await
        .unwrap();
        while let Some(Ok(Message::Text(text))) = ws.next().await {
            let req: Value = serde_json::from_str(text.as_str()).unwrap();
            let method = req["method"].as_str().unwrap_or("");
            let Some(id) = req.get("id").and_then(Value::as_u64) else {
                continue;
            };
            if method == "initialize" {
                let _ = ws
                    .send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "userAgent": "codex-mock/0.177.3" }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await;
                continue;
            }
            let malformed_resp = json!({
                "jsonrpc": "2.0",
                "id": id
            });
            ws.send(Message::Text(malformed_resp.to_string().into()))
                .await
                .unwrap();
            break;
        }
    });

    let empty_adapter =
        CodexAdapter::new(CodexAdapterConfig::new(format!("ws://{empty_addr}"))).unwrap();
    let err = empty_adapter
        .launch(RuntimeLaunchRequest::new(
            ExecutionId::new("exec-codex-empty-resp").unwrap(),
            domain.org_id,
            domain.project_id,
            TicketId::new("ticket-codex-empty-resp").unwrap(),
            domain.agent_codex,
            None,
            RuntimeKind::Codex,
            "Empty matched response object",
        ))
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        RuntimeError::AmbiguousLaunch {
            runtime: RuntimeKind::Codex,
            ..
        }
    ));
}

// ---------------------------------------------------------------------------
// 11. Round 4 hardening regression tests (durable_accounted_at vs pending
//     deltas ordering, InconsistentHoldReconciliation self-healing, committed-
//     but-unapplied InvalidTransition repair, monotonic save_runtime_session,
//     and post-restart leader-exits-first SIGTERM -> force_kill escalation)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn durable_watermark_never_leads_pending_deltas_and_reconciliation_self_heals_hold_and_terminal_drift()
 {
    let domain = TestDomain::new();
    let store = Arc::new(InMemoryExecutionRuntimeStore::new());
    domain.register_store_fixtures(
        &store,
        &[
            "ticket-r4-watermark",
            "ticket-r4-inconsistent-auto",
            "ticket-r4-inconsistent-manual",
            "ticket-r4-terminal-drift",
        ],
    );

    let transport = Arc::new(MockAcpProcessTransport::new());
    let ambig_transport = Arc::new(AmbiguousSpawnTransport::new(Arc::clone(&transport), false));
    let agy_adapter = Arc::new(
        AntigravityAdapter::new(
            AntigravityAdapterConfig {
                cancel_grace_period: Duration::from_millis(20),
                cancel_poll_interval: Duration::from_millis(10),
                ..AntigravityAdapterConfig::default()
            },
            Arc::clone(&ambig_transport) as _,
        )
        .unwrap(),
    );

    let mut registry = RuntimeRegistry::new();
    registry.register(Arc::clone(&agy_adapter) as _);
    let clock = Arc::new(ManualClock::new(anchor_time()));
    let supervisor = ExecutionSupervisor::new(
        Arc::new(registry),
        Arc::clone(&store) as _,
        Arc::clone(&clock) as _,
        SupervisorConfig::default(),
    )
    .unwrap();

    // 1) `durable_accounted_at` MUST NOT advance in `runtime_sessions` while a failed usage delta
    //    is still queued in `pending_usage_deltas` (even across heartbeats and failed flushes)!
    let sub_wm = domain.subtask("ticket-r4-watermark");
    let exec_wm = ExecutionId::new("exec-r4-watermark").unwrap();
    let r_wm = supervisor
        .launch_execution(
            &sub_wm,
            &domain.agent_antigravity,
            &domain.roster,
            RuntimeLaunchRequest::new(
                exec_wm.clone(),
                domain.org_id.clone(),
                domain.project_id.clone(),
                sub_wm.ticket_id().clone(),
                domain.agent_antigravity.clone(),
                None,
                RuntimeKind::Antigravity,
                "Watermark vs pending delta ordering",
            ),
        )
        .await
        .unwrap();

    clock.advance(Duration::from_secs(180));
    transport.set_process_behavior(
        &r_wm.handle.session_id,
        MockProcessBehavior {
            state: ProcessProbeState::Running,
            exits_gracefully_on_cancel: false,
            force_kill_result: ForceKillResult::Unknown {
                reason: "probe offline".to_string(),
            },
            fail_probe_with: Some("probe offline".to_string()),
            reattach_state: None,
        },
    );
    store.fail_next_usage_delta();
    let stop_wm = supervisor
        .stop_ticket(&domain.org_id, sub_wm.ticket_id(), "hold with failed delta")
        .await
        .unwrap();
    assert_eq!(stop_wm.entered_unknown_hold, vec![exec_wm.clone()]);
    assert_eq!(supervisor.pending_usage_delta_count().await, 1);

    // Concurrent heartbeat + another failed flush MUST keep persisted `last_accounted_at` at T0!
    supervisor
        .record_heartbeat(&exec_wm, Some("hb-while-pending"))
        .await
        .unwrap();
    store.fail_next_usage_delta();
    assert_eq!(supervisor.flush_pending_usage_deltas().await, 0);
    assert_eq!(
        store
            .get_runtime_session(&exec_wm)
            .await
            .unwrap()
            .unwrap()
            .last_accounted_at,
        anchor_time()
    );

    // Once DB recovers, `flush_pending_usage_deltas` commits usage FIRST, then updates watermark!
    assert_eq!(supervisor.flush_pending_usage_deltas().await, 1);
    assert_eq!(
        store
            .project_usage_snapshot(&domain.org_id, &domain.project_id)
            .unwrap()
            .active_secs,
        180
    );
    assert_eq!(
        store
            .get_runtime_session(&exec_wm)
            .await
            .unwrap()
            .unwrap()
            .last_accounted_at,
        anchor_time() + chrono::Duration::seconds(180)
    );

    // Monotonic `save_runtime_session`: writing a stale snapshot MUST NOT regress watermarks!
    let mut stale_snapshot = store.get_runtime_session(&exec_wm).await.unwrap().unwrap();
    stale_snapshot.last_accounted_at = anchor_time();
    stale_snapshot.last_activity_at = anchor_time();
    stale_snapshot.next_checkpoint_secs = 60;
    store.save_runtime_session(&stale_snapshot).await.unwrap();
    let after_stale = store.get_runtime_session(&exec_wm).await.unwrap().unwrap();
    assert_eq!(
        after_stale.last_accounted_at,
        anchor_time() + chrono::Duration::seconds(180)
    );
    assert_eq!(after_stale.next_checkpoint_secs, 2700);

    // Clean up exec_wm via recovery.
    transport.set_process_behavior(
        &r_wm.handle.session_id,
        MockProcessBehavior {
            state: ProcessProbeState::ExitedCancelled {
                reason: Some("stopped".to_string()),
            },
            fail_probe_with: None,
            ..MockProcessBehavior::default()
        },
    );
    assert_eq!(
        supervisor
            .reconcile_unknown_holds()
            .await
            .unwrap()
            .reconciled,
        vec![(exec_wm, TerminalOutcome::Cancelled)]
    );

    // 2) `InconsistentHoldReconciliation` self-healing (auto): DB `UnknownHold` update fails so
    //    DB stays `Cancelling` while memory is `UnknownHold` -> `reconcile_unknown_holds` repairs
    //    DB (`Cancelling -> UnknownHold -> Cancelled`) and releases all locks cleanly!
    let sub_inc = domain.subtask("ticket-r4-inconsistent-auto");
    let exec_inc = ExecutionId::new("exec-r4-inconsistent-auto").unwrap();
    let r_inc = supervisor
        .launch_execution(
            &sub_inc,
            &domain.agent_antigravity,
            &domain.roster,
            RuntimeLaunchRequest::new(
                exec_inc.clone(),
                domain.org_id.clone(),
                domain.project_id.clone(),
                sub_inc.ticket_id().clone(),
                domain.agent_antigravity.clone(),
                None,
                RuntimeKind::Antigravity,
                "InconsistentHoldReconciliation auto repair",
            ),
        )
        .await
        .unwrap();
    transport.set_process_behavior(
        &r_inc.handle.session_id,
        MockProcessBehavior {
            state: ProcessProbeState::Running,
            exits_gracefully_on_cancel: false,
            force_kill_result: ForceKillResult::Unknown {
                reason: "offline".to_string(),
            },
            fail_probe_with: Some("offline".to_string()),
            reattach_state: None,
        },
    );
    store.fail_next_update_execution_run();
    let _ = supervisor
        .stop_ticket(&domain.org_id, sub_inc.ticket_id(), "hold db write fails")
        .await
        .unwrap();
    // DB still has Cancelling while memory has UnknownHold!
    assert_eq!(
        store.get_execution(&exec_inc).unwrap().outcome(),
        ExecutionOutcome::Cancelling
    );
    assert_eq!(
        supervisor
            .execution_record(&exec_inc)
            .await
            .unwrap()
            .outcome(),
        ExecutionOutcome::UnknownHold
    );

    transport.set_process_behavior(
        &r_inc.handle.session_id,
        MockProcessBehavior {
            state: ProcessProbeState::ExitedCancelled {
                reason: Some("confirmed stopped".to_string()),
            },
            fail_probe_with: None,
            ..MockProcessBehavior::default()
        },
    );
    let repaired = supervisor.reconcile_unknown_holds().await.unwrap();
    assert_eq!(
        repaired.reconciled,
        vec![(exec_inc.clone(), TerminalOutcome::Cancelled)]
    );
    assert_eq!(
        store.get_execution(&exec_inc).unwrap().outcome(),
        ExecutionOutcome::Cancelled
    );
    assert!(!supervisor.is_agent_locked(&domain.agent_antigravity).await);

    // 3) `InconsistentHoldReconciliation` self-healing (manual): AmbiguousLaunch DB write fails
    //    leaving DB `Running` while memory is `UnknownHold` -> manual reconciliation self-heals
    //    and releases Antigravity `by_agent` slot!
    ambig_transport.arm_ambiguous_spawn();
    let sub_man = domain.subtask("ticket-r4-inconsistent-manual");
    let exec_man = ExecutionId::new("exec-r4-inconsistent-manual").unwrap();
    store.fail_next_update_execution_run();
    let _ = supervisor
        .launch_execution(
            &sub_man,
            &domain.agent_antigravity,
            &domain.roster,
            RuntimeLaunchRequest::new(
                exec_man.clone(),
                domain.org_id.clone(),
                domain.project_id.clone(),
                sub_man.ticket_id().clone(),
                domain.agent_antigravity.clone(),
                None,
                RuntimeKind::Antigravity,
                "InconsistentHoldReconciliation manual repair",
            ),
        )
        .await
        .unwrap_err();
    assert_eq!(
        store.get_execution(&exec_man).unwrap().outcome(),
        ExecutionOutcome::Running
    );
    assert_eq!(
        agy_adapter
            .active_execution_for_agent(&domain.agent_antigravity)
            .await,
        Some(exec_man.clone())
    );
    let rec_man = supervisor
        .reconcile_unknown_hold_manually(
            &exec_man,
            RuntimeKind::Antigravity,
            TerminalOutcome::Failed,
            "verified externally dead",
        )
        .await
        .unwrap();
    assert_eq!(rec_man.outcome(), ExecutionOutcome::Failed);
    assert_eq!(
        store.get_execution(&exec_man).unwrap().outcome(),
        ExecutionOutcome::Failed
    );
    assert!(!supervisor.is_agent_locked(&domain.agent_antigravity).await);
    assert!(!supervisor.is_ticket_locked(sub_man.ticket_id()).await);
    assert!(
        agy_adapter
            .active_execution_for_agent(&domain.agent_antigravity)
            .await
            .is_none()
    );

    // 4) Committed-but-unapplied terminal DB row repair (`InvalidTransition` from already-terminal
    //    DB row): simulate DB already transitioned to `Cancelled` while in-memory is `UnknownHold`,
    //    and verify `reconcile_unknown_hold_manually` repairs in-memory locks & releases adapter slot!
    ambig_transport.arm_ambiguous_spawn();
    let sub_td = domain.subtask("ticket-r4-terminal-drift");
    let exec_td = ExecutionId::new("exec-r4-terminal-drift").unwrap();
    let _ = supervisor
        .launch_execution(
            &sub_td,
            &domain.agent_antigravity,
            &domain.roster,
            RuntimeLaunchRequest::new(
                exec_td.clone(),
                domain.org_id.clone(),
                domain.project_id.clone(),
                sub_td.ticket_id().clone(),
                domain.agent_antigravity.clone(),
                None,
                RuntimeKind::Antigravity,
                "Committed-but-unapplied terminal drift",
            ),
        )
        .await
        .unwrap_err();
    assert_eq!(
        agy_adapter
            .active_execution_for_agent(&domain.agent_antigravity)
            .await,
        Some(exec_td.clone())
    );
    let persisted_hold = store.get_execution(&exec_td).unwrap();
    let committed_terminal = dispatch_core::ExecutionRecord::from_persisted(
        persisted_hold.execution_id().clone(),
        persisted_hold.org_id().clone(),
        persisted_hold.project_id().clone(),
        persisted_hold.ticket_id().clone(),
        persisted_hold.ancestor_ticket_ids().to_vec(),
        persisted_hold.agent_id().clone(),
        persisted_hold.host_id().cloned(),
        ExecutionOutcome::Cancelled,
        persisted_hold.stop_requested(),
        persisted_hold.hold_reason().map(str::to_string),
        Some("committed by prior task".to_string()),
    )
    .unwrap();
    store
        .update_execution_run(&committed_terminal)
        .await
        .unwrap();

    let repaired_td = supervisor
        .reconcile_unknown_hold_manually(
            &exec_td,
            RuntimeKind::Antigravity,
            TerminalOutcome::Failed,
            "repairing committed terminal drift",
        )
        .await
        .unwrap();
    assert_eq!(repaired_td.outcome(), ExecutionOutcome::Cancelled);
    assert!(!supervisor.is_agent_locked(&domain.agent_antigravity).await);
    assert!(!supervisor.is_ticket_locked(sub_td.ticket_id()).await);
    assert!(
        agy_adapter
            .active_execution_for_agent(&domain.agent_antigravity)
            .await
            .is_none()
    );
}

#[tokio::test]
async fn antigravity_post_restart_cancel_escalates_to_force_kill_when_leader_exits_before_descendant()
 {
    let domain = TestDomain::new();
    let state_dir = tempfile::tempdir().unwrap();
    // Leader traps SIGTERM by exiting immediately, while its background grandchild ignores SIGTERM!
    // After restart, SIGTERM kills leader first while grandchild stays alive in `-pgid`, so
    // `cancel()` MUST escalate cleanly to `force_kill()` and confirm the entire group stopped.
    let script = acp_mock_script(
        "sh -c 'trap \"\" TERM; sleep 60' & \
         trap 'exit 0' TERM; \
         while :; do sleep 1; done",
    );
    let cfg = AntigravityAdapterConfig {
        binary: "/bin/sh".to_string(),
        base_args: vec!["-c".to_string(), script],
        cancel_grace_period: Duration::from_millis(80),
        cancel_poll_interval: Duration::from_millis(20),
        state_dir: None,
        ..AntigravityAdapterConfig::default()
    }
    .with_state_dir(state_dir.path());

    let adapter_before = AntigravityAdapter::with_std_process(cfg.clone()).unwrap();
    let receipt = adapter_before
        .launch(RuntimeLaunchRequest::new(
            ExecutionId::new("exec-r4-descendant").unwrap(),
            domain.org_id,
            domain.project_id,
            TicketId::new("ticket-r4-descendant").unwrap(),
            domain.agent_antigravity,
            None,
            RuntimeKind::Antigravity,
            "Leader exits before SIGTERM-ignoring descendant",
        ))
        .await
        .unwrap();
    // Give leader a moment to fork the SIGTERM-ignoring grandchild.
    tokio::time::sleep(Duration::from_millis(120)).await;
    drop(adapter_before);

    let adapter_after = AntigravityAdapter::with_std_process(cfg).unwrap();
    let stop = adapter_after
        .cancel(&receipt.handle, "stop recovered group")
        .await
        .unwrap();
    assert!(
        stop.is_confirmed_stopped(),
        "expected ConfirmedStopped after SIGTERM->SIGKILL escalation, got {stop:?}"
    );
}

// ---------------------------------------------------------------------------
// 12. Round 5 hardening regression tests (FIFO pending delta prefix invariant,
//     apply_observed_status & finalize_cancelling_execution persist-before-
//     mutate + hold repair, and monotonic stop_requested store enforcement)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn fifo_pending_deltas_preserve_contiguous_watermark_and_poll_cancel_persist_before_mutate() {
    let domain = TestDomain::new();
    let store = Arc::new(InMemoryExecutionRuntimeStore::new());
    domain.register_store_fixtures(
        &store,
        &[
            "ticket-r5-fifo",
            "ticket-r5-poll-pbm",
            "ticket-r5-cancel-pbm",
        ],
    );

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
    registry.register(Arc::clone(&agy_adapter) as _);
    let clock = Arc::new(ManualClock::new(anchor_time()));
    let supervisor = ExecutionSupervisor::new(
        Arc::new(registry),
        Arc::clone(&store) as _,
        Arc::clone(&clock) as _,
        SupervisorConfig::default(),
    )
    .unwrap();

    // 1) FIFO pending delta prefix invariant: enqueue [T0, T1] (+60s) on failed delta, then
    //    advance +60s to T2 and account again while [T0, T1] is still queued -> [T1, T2] MUST be
    //    queued behind [T0, T1] (NOT committed out of order), and if [T0, T1] fails again on
    //    flush, [T1, T2] MUST also remain queued and `runtime_sessions.last_accounted_at` MUST
    //    stay at T0 until both commit!
    let sub_fifo = domain.subtask("ticket-r5-fifo");
    let exec_fifo = ExecutionId::new("exec-r5-fifo").unwrap();
    let r_fifo = supervisor
        .launch_execution(
            &sub_fifo,
            &domain.agent_antigravity,
            &domain.roster,
            RuntimeLaunchRequest::new(
                exec_fifo.clone(),
                domain.org_id.clone(),
                domain.project_id.clone(),
                sub_fifo.ticket_id().clone(),
                domain.agent_antigravity.clone(),
                None,
                RuntimeKind::Antigravity,
                "FIFO pending delta ordering",
            ),
        )
        .await
        .unwrap();

    transport.set_process_behavior(
        &r_fifo.handle.session_id,
        MockProcessBehavior {
            state: ProcessProbeState::Running,
            exits_gracefully_on_cancel: false,
            force_kill_result: ForceKillResult::Unknown {
                reason: "probe offline".to_string(),
            },
            fail_probe_with: Some("probe offline".to_string()),
            reattach_state: None,
        },
    );
    clock.advance(Duration::from_secs(60));
    store.fail_next_usage_delta();
    let _ = supervisor
        .stop_ticket(&domain.org_id, sub_fifo.ticket_id(), "enter hold 1")
        .await
        .unwrap();
    assert_eq!(supervisor.pending_usage_delta_count().await, 1);

    // Advance another 60s to T2, make worker confirm `ExitedCancelled`, and fail the initial
    // flush delta + DB terminal update inside `reconcile_unknown_holds` -> `[T1, T2]` MUST be
    // queued strictly behind `[T0, T1]` (NOT committed out of order!) while `exec_fifo` stays held
    // and `runtime_sessions.last_accounted_at` remains at T0!
    clock.advance(Duration::from_secs(60));
    transport.set_process_behavior(
        &r_fifo.handle.session_id,
        MockProcessBehavior {
            state: ProcessProbeState::ExitedCancelled {
                reason: Some("done".to_string()),
            },
            fail_probe_with: None,
            ..MockProcessBehavior::default()
        },
    );
    store.fail_next_usage_delta();
    store.fail_next_update_execution_run();
    let hold_pass = supervisor.reconcile_unknown_holds().await.unwrap();
    assert_eq!(hold_pass.still_held, vec![exec_fifo.clone()]);
    assert_eq!(supervisor.pending_usage_delta_count().await, 2);
    assert_eq!(
        store
            .project_usage_snapshot(&domain.org_id, &domain.project_id)
            .unwrap()
            .active_secs,
        0
    );
    assert_eq!(
        store
            .get_runtime_session(&exec_fifo)
            .await
            .unwrap()
            .unwrap()
            .last_accounted_at,
        anchor_time()
    );

    // Fail ONLY the first delta during flush -> second delta for the same execution MUST also
    // stay queued (zero flushed!) and watermark MUST remain T0!
    store.fail_next_usage_delta();
    assert_eq!(supervisor.flush_pending_usage_deltas().await, 0);
    assert_eq!(supervisor.pending_usage_delta_count().await, 2);
    assert_eq!(
        store
            .get_runtime_session(&exec_fifo)
            .await
            .unwrap()
            .unwrap()
            .last_accounted_at,
        anchor_time()
    );

    // Once DB succeeds, both deltas flush in order and watermark advances to T0 + 120s!
    assert_eq!(supervisor.flush_pending_usage_deltas().await, 2);
    assert_eq!(supervisor.pending_usage_delta_count().await, 0);
    assert_eq!(
        store
            .project_usage_snapshot(&domain.org_id, &domain.project_id)
            .unwrap()
            .active_secs,
        120
    );
    assert_eq!(
        store
            .get_runtime_session(&exec_fifo)
            .await
            .unwrap()
            .unwrap()
            .last_accounted_at,
        anchor_time() + chrono::Duration::seconds(120)
    );

    // 2) Monotonic `stop_requested` check in `InMemoryExecutionRuntimeStore::update_execution_run`:
    //    upgrade `exec_fifo` to `StopScope::Project`, then verify attempting to downgrade it back to
    //    `StopScope::Ticket` is rejected with a Conflict error matching PostgreSQL!
    let _ = supervisor
        .stop_project(&domain.org_id, &domain.project_id, "upgrade stop scope")
        .await
        .unwrap();
    let cur_fifo = store.get_execution(&exec_fifo).unwrap();
    assert_eq!(cur_fifo.stop_requested(), Some(StopScope::Project));
    let downgraded = dispatch_core::ExecutionRecord::from_persisted(
        cur_fifo.execution_id().clone(),
        cur_fifo.org_id().clone(),
        cur_fifo.project_id().clone(),
        cur_fifo.ticket_id().clone(),
        cur_fifo.ancestor_ticket_ids().to_vec(),
        cur_fifo.agent_id().clone(),
        cur_fifo.host_id().cloned(),
        ExecutionOutcome::UnknownHold,
        Some(StopScope::Ticket),
        cur_fifo.hold_reason().map(str::to_string),
        None,
    )
    .unwrap();
    assert!(store.update_execution_run(&downgraded).await.is_err());

    // Finish exec_fifo cleanly so agent slot is free, and clear stop controls for next sub-tests.
    transport.set_process_behavior(
        &r_fifo.handle.session_id,
        MockProcessBehavior {
            state: ProcessProbeState::ExitedCancelled {
                reason: Some("done".to_string()),
            },
            fail_probe_with: None,
            ..MockProcessBehavior::default()
        },
    );
    assert_eq!(
        supervisor
            .reconcile_unknown_holds()
            .await
            .unwrap()
            .reconciled,
        vec![(exec_fifo, TerminalOutcome::Cancelled)]
    );
    store
        .clear_project_stop(&domain.org_id, &domain.project_id)
        .await
        .unwrap();
    let _ = supervisor.rehydrate_from_store(false).await.unwrap();

    // 3) `apply_observed_status` (`poll_execution`) persists BEFORE mutating locks and self-heals
    //    `InconsistentHoldReconciliation` when an earlier `UnknownHold` DB write failed!
    let sub_poll = domain.subtask("ticket-r5-poll-pbm");
    let exec_poll = ExecutionId::new("exec-r5-poll-pbm").unwrap();
    let r_poll = supervisor
        .launch_execution(
            &sub_poll,
            &domain.agent_antigravity,
            &domain.roster,
            RuntimeLaunchRequest::new(
                exec_poll.clone(),
                domain.org_id.clone(),
                domain.project_id.clone(),
                sub_poll.ticket_id().clone(),
                domain.agent_antigravity.clone(),
                None,
                RuntimeKind::Antigravity,
                "Poll persist-before-mutate + hold repair",
            ),
        )
        .await
        .unwrap();

    // Fail DB write when entering UnknownHold -> DB stays `Cancelling`, memory is `UnknownHold`.
    transport.set_process_behavior(
        &r_poll.handle.session_id,
        MockProcessBehavior {
            state: ProcessProbeState::Running,
            exits_gracefully_on_cancel: false,
            force_kill_result: ForceKillResult::Unknown {
                reason: "offline".to_string(),
            },
            fail_probe_with: Some("offline".to_string()),
            reattach_state: None,
        },
    );
    store.fail_next_update_execution_run();
    let _ = supervisor
        .stop_ticket(&domain.org_id, sub_poll.ticket_id(), "hold db write fails")
        .await
        .unwrap();
    assert_eq!(
        store.get_execution(&exec_poll).unwrap().outcome(),
        ExecutionOutcome::Cancelling
    );

    // Worker recovers with ExitedCancelled; first `poll_execution` hits transient DB update error
    // -> locks & session MUST stay intact; second `poll_execution` self-heals DB & releases locks!
    transport.set_process_behavior(
        &r_poll.handle.session_id,
        MockProcessBehavior {
            state: ProcessProbeState::ExitedCancelled {
                reason: Some("stopped".to_string()),
            },
            fail_probe_with: None,
            ..MockProcessBehavior::default()
        },
    );
    store.fail_next_update_execution_run();
    assert!(supervisor.poll_execution(&exec_poll).await.is_err());
    assert!(supervisor.is_agent_locked(&domain.agent_antigravity).await);

    supervisor.poll_execution(&exec_poll).await.unwrap();
    assert!(!supervisor.is_agent_locked(&domain.agent_antigravity).await);
    assert_eq!(
        store.get_execution(&exec_poll).unwrap().outcome(),
        ExecutionOutcome::Cancelled
    );

    // 4) `finalize_cancelling_execution` persists BEFORE releasing locks when stop is confirmed!
    let sub_can = domain.subtask("ticket-r5-cancel-pbm");
    let exec_can = ExecutionId::new("exec-r5-cancel-pbm").unwrap();
    let _r_can = supervisor
        .launch_execution(
            &sub_can,
            &domain.agent_antigravity,
            &domain.roster,
            RuntimeLaunchRequest::new(
                exec_can.clone(),
                domain.org_id.clone(),
                domain.project_id.clone(),
                sub_can.ticket_id().clone(),
                domain.agent_antigravity.clone(),
                None,
                RuntimeKind::Antigravity,
                "Cancel persist-before-mutate",
            ),
        )
        .await
        .unwrap();

    // Fail DB persistence on confirmed stop -> `stop_ticket` reports `entered_unknown_hold`
    // (lock stays held in `Cancelling`), and `reconcile_unknown_holds` commits & releases cleanly!
    store.fail_next_update_execution_run();
    let stop_can = supervisor
        .stop_ticket(&domain.org_id, sub_can.ticket_id(), "stop with db blip")
        .await
        .unwrap();
    assert!(stop_can.confirmed_cancelled.is_empty());
    assert_eq!(stop_can.entered_unknown_hold, vec![exec_can.clone()]);
    assert!(supervisor.is_agent_locked(&domain.agent_antigravity).await);

    let reconciled_can = supervisor.reconcile_unknown_holds().await.unwrap();
    assert_eq!(
        reconciled_can.reconciled,
        vec![(exec_can.clone(), TerminalOutcome::Cancelled)]
    );
    assert!(!supervisor.is_agent_locked(&domain.agent_antigravity).await);
    assert_eq!(
        store.get_execution(&exec_can).unwrap().outcome(),
        ExecutionOutcome::Cancelled
    );
}

// ---------------------------------------------------------------------------
// 13. Round 6 hardening regression tests (pre-launch rollback DB outage
//     recovery, real StdAcpProcessTransport confirmed-terminal cache on DB
//     blip for both stop & poll, and checkpoint fail-closed accounting with
//     queued sibling deltas)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn prelaunch_rollback_db_outage_and_std_transport_confirmed_exit_db_blip_recover_cleanly() {
    let domain = TestDomain::new();
    let store = Arc::new(InMemoryExecutionRuntimeStore::new());
    domain.register_store_fixtures(
        &store,
        &[
            "ticket-r6-prelaunch-db",
            "ticket-r6-std-stop-blip",
            "ticket-r6-std-poll-blip",
        ],
    );

    let state_dir = tempfile::tempdir().unwrap();
    let std_adapter = Arc::new(
        AntigravityAdapter::with_std_process(
            AntigravityAdapterConfig {
                binary: "/bin/sh".to_string(),
                base_args: vec!["-c".to_string(), acp_mock_script("sleep 30")],
                cancel_grace_period: Duration::from_millis(60),
                cancel_poll_interval: Duration::from_millis(20),
                state_dir: None,
                ..AntigravityAdapterConfig::default()
            }
            .with_state_dir(state_dir.path()),
        )
        .unwrap(),
    );

    let mut registry = RuntimeRegistry::new();
    registry.register(Arc::clone(&std_adapter) as _);
    let clock = Arc::new(ManualClock::new(anchor_time()));
    let supervisor = ExecutionSupervisor::new(
        Arc::new(registry),
        Arc::clone(&store) as _,
        Arc::clone(&clock) as _,
        SupervisorConfig::default(),
    )
    .unwrap();

    // 1) Pre-launch rollback DB outage: fail BOTH `record_project_usage_delta` AND
    //    `update_execution_run` during launch -> moves to `UnknownHold` (surfaced by
    //    `unknown_hold_executions`) and `reconcile_unknown_holds` automatically reconciles it to
    //    `Failed` once DB recovers!
    store.fail_next_usage_delta();
    store.fail_next_update_execution_run();
    let sub_pre = domain.subtask("ticket-r6-prelaunch-db");
    let exec_pre = ExecutionId::new("exec-r6-prelaunch-db").unwrap();
    assert!(
        supervisor
            .launch_execution(
                &sub_pre,
                &domain.agent_antigravity,
                &domain.roster,
                RuntimeLaunchRequest::new(
                    exec_pre.clone(),
                    domain.org_id.clone(),
                    domain.project_id.clone(),
                    sub_pre.ticket_id().clone(),
                    domain.agent_antigravity.clone(),
                    None,
                    RuntimeKind::Antigravity,
                    "Pre-launch DB outage recovery",
                ),
            )
            .await
            .is_err()
    );
    assert_eq!(
        supervisor.unknown_hold_executions().await,
        vec![exec_pre.clone()]
    );
    assert!(supervisor.is_agent_locked(&domain.agent_antigravity).await);

    let rec_pre = supervisor.reconcile_unknown_holds().await.unwrap();
    assert_eq!(
        rec_pre.reconciled,
        vec![(exec_pre.clone(), TerminalOutcome::Failed)]
    );
    assert!(!supervisor.is_agent_locked(&domain.agent_antigravity).await);
    assert_eq!(
        store.get_execution(&exec_pre).unwrap().outcome(),
        ExecutionOutcome::Failed
    );

    // 2) Real `StdAcpProcessTransport` confirmed stop + transient DB update failure:
    //    transport kills and removes child + state file, DB write fails -> moves to `UnknownHold`
    //    with cached `confirmed_terminal`, and `reconcile_unknown_holds` commits `Cancelled`
    //    without re-probing the already-removed local process!
    let sub_stop = domain.subtask("ticket-r6-std-stop-blip");
    let exec_stop = ExecutionId::new("exec-r6-std-stop-blip").unwrap();
    supervisor
        .launch_execution(
            &sub_stop,
            &domain.agent_antigravity,
            &domain.roster,
            RuntimeLaunchRequest::new(
                exec_stop.clone(),
                domain.org_id.clone(),
                domain.project_id.clone(),
                sub_stop.ticket_id().clone(),
                domain.agent_antigravity.clone(),
                None,
                RuntimeKind::Antigravity,
                "Std transport confirmed stop DB blip",
            ),
        )
        .await
        .unwrap();

    store.fail_next_update_execution_run();
    let stop_out = supervisor
        .stop_ticket(&domain.org_id, sub_stop.ticket_id(), "stop real child")
        .await
        .unwrap();
    assert_eq!(stop_out.entered_unknown_hold, vec![exec_stop.clone()]);
    assert_eq!(
        supervisor.unknown_hold_executions().await,
        vec![exec_stop.clone()]
    );
    assert!(supervisor.is_agent_locked(&domain.agent_antigravity).await);

    let rec_stop = supervisor.reconcile_unknown_holds().await.unwrap();
    assert_eq!(
        rec_stop.reconciled,
        vec![(exec_stop.clone(), TerminalOutcome::Cancelled)]
    );
    assert!(!supervisor.is_agent_locked(&domain.agent_antigravity).await);
    assert_eq!(
        store.get_execution(&exec_stop).unwrap().outcome(),
        ExecutionOutcome::Cancelled
    );

    // 3) Real `StdAcpProcessTransport` natural exit + `poll_execution` DB blip:
    //    first `poll_execution` observes exit (transport removes child) and hits DB error;
    //    second `poll_execution` uses cached `confirmed_terminal` and commits cleanly!
    let fast_adapter = Arc::new(
        AntigravityAdapter::with_std_process(AntigravityAdapterConfig {
            binary: "/bin/sh".to_string(),
            base_args: vec!["-c".to_string(), acp_mock_script("exit 0")],
            cancel_grace_period: Duration::from_millis(60),
            cancel_poll_interval: Duration::from_millis(20),
            state_dir: None,
            ..AntigravityAdapterConfig::default()
        })
        .unwrap(),
    );
    let mut fast_reg = RuntimeRegistry::new();
    fast_reg.register(fast_adapter);
    let fast_sup = ExecutionSupervisor::new(
        Arc::new(fast_reg),
        Arc::clone(&store) as _,
        Arc::clone(&clock) as _,
        SupervisorConfig::default(),
    )
    .unwrap();
    let sub_poll = domain.subtask("ticket-r6-std-poll-blip");
    let exec_poll = ExecutionId::new("exec-r6-std-poll-blip").unwrap();
    fast_sup
        .launch_execution(
            &sub_poll,
            &domain.agent_antigravity,
            &domain.roster,
            RuntimeLaunchRequest::new(
                exec_poll.clone(),
                domain.org_id.clone(),
                domain.project_id.clone(),
                sub_poll.ticket_id().clone(),
                domain.agent_antigravity.clone(),
                None,
                RuntimeKind::Antigravity,
                "Fast exit poll DB blip",
            ),
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;

    store.fail_next_update_execution_run();
    assert!(fast_sup.poll_execution(&exec_poll).await.is_err());
    assert!(fast_sup.is_agent_locked(&domain.agent_antigravity).await);

    let retry_st = fast_sup.poll_execution(&exec_poll).await.unwrap();
    assert!(retry_st.is_terminal());
    assert!(!fast_sup.is_agent_locked(&domain.agent_antigravity).await);
    assert_eq!(
        store.get_execution(&exec_poll).unwrap().outcome(),
        ExecutionOutcome::Completed
    );
}

#[tokio::test]
async fn soft_checkpoint_counts_sibling_pending_usage_deltas_against_project_cap() {
    let domain = TestDomain::new();
    let store = Arc::new(InMemoryExecutionRuntimeStore::new());
    domain.register_store_fixtures(&store, &["ticket-r6-sib-a", "ticket-r6-sib-b"]);
    // Seed 11,400s: below 14,400s (4h). Sibling B adds 2,700s at 45m (14,100s < 14,400s),
    // while sibling A has 600s uncommitted in `pending_usage_deltas` -> combined 14,700s >= 14,400s
    // MUST trigger ProjectBudgetExhausted and halt at checkpoint rather than failing open!
    store.seed_project_usage(
        domain.org_id.clone(),
        domain.project_id.clone(),
        ProjectUsage {
            active_secs: 11_400,
            attempts: 1,
            review_rounds: 0,
        },
    );

    let transport = Arc::new(MockAcpProcessTransport::new());
    let agy_adapter = Arc::new(
        AntigravityAdapter::new(
            AntigravityAdapterConfig::default(),
            Arc::clone(&transport) as _,
        )
        .unwrap(),
    );
    let codex_state = Arc::new(MockCodexState::default());
    let codex_ws = spawn_mock_codex_ws(Arc::clone(&codex_state)).await;
    let codex_adapter = Arc::new(CodexAdapter::new(CodexAdapterConfig::new(codex_ws)).unwrap());

    let mut registry = RuntimeRegistry::new();
    registry.register(agy_adapter).register(codex_adapter);
    let clock = Arc::new(ManualClock::new(anchor_time()));
    let supervisor = ExecutionSupervisor::new(
        Arc::new(registry),
        Arc::clone(&store) as _,
        Arc::clone(&clock) as _,
        SupervisorConfig::default(),
    )
    .unwrap();

    // Launch sibling A (Codex), advance 600s, fail usage delta on stop -> 600s queued in pending!
    let sub_a = domain.subtask("ticket-r6-sib-a");
    let exec_a = ExecutionId::new("exec-r6-sib-a").unwrap();
    supervisor
        .launch_execution(
            &sub_a,
            &domain.agent_codex,
            &domain.roster,
            RuntimeLaunchRequest::new(
                exec_a.clone(),
                domain.org_id.clone(),
                domain.project_id.clone(),
                sub_a.ticket_id().clone(),
                domain.agent_codex.clone(),
                None,
                RuntimeKind::Codex,
                "Sibling A",
            ),
        )
        .await
        .unwrap();

    // Launch sibling B (Antigravity) at T0 too, then advance 600s and stop sibling A with DB blip.
    let sub_b = domain.subtask("ticket-r6-sib-b");
    let exec_b = ExecutionId::new("exec-r6-sib-b").unwrap();
    supervisor
        .launch_execution(
            &sub_b,
            &domain.agent_antigravity,
            &domain.roster,
            RuntimeLaunchRequest::new(
                exec_b.clone(),
                domain.org_id.clone(),
                domain.project_id.clone(),
                sub_b.ticket_id().clone(),
                domain.agent_antigravity.clone(),
                None,
                RuntimeKind::Antigravity,
                "Sibling B",
            ),
        )
        .await
        .unwrap();

    clock.advance(Duration::from_secs(600));
    store.fail_next_usage_delta();
    let _ = supervisor
        .stop_ticket(&domain.org_id, sub_a.ticket_id(), "stop sibling A")
        .await
        .unwrap();
    assert_eq!(supervisor.pending_usage_delta_count().await, 1);

    // Advance sibling B to 45m (2,700s total) with heartbeats and tick at 45m -> MUST include
    // sibling A's queued 600s delta and halt due to ProjectBudgetExhausted (14,700 >= 14,400)!
    supervisor
        .record_heartbeat(&exec_b, Some("sb-hb-0"))
        .await
        .unwrap();
    for step in 1..=7 {
        clock.advance(Duration::from_secs(300));
        supervisor
            .record_heartbeat(&exec_b, Some(&format!("sb-hb-{step}")))
            .await
            .unwrap();
        let _ = supervisor.tick_execution(&exec_b).await.unwrap();
    }

    assert_eq!(
        supervisor
            .execution_record(&exec_b)
            .await
            .unwrap()
            .outcome(),
        ExecutionOutcome::Cancelled
    );
    assert!(supervisor.events().await.iter().any(|ev| matches!(
        ev,
        SupervisorEvent::ProjectBudgetExhausted { reasons, .. }
            if reasons.contains(&ProjectLimitExceeded::MaxActiveSecs)
    )));
}

// ---------------------------------------------------------------------------
// 14. Round 7 hardening regression tests (confirmed_at prevents billing DB
//     downtime, apply_observed_status -> UnknownHold + preserving Completed on
//     subsequent stop, durable StdAcpProcessTransport exit tombstone surviving
//     coordinator crash, and rehydrate_from_store preserving last_accounted_at
//     above pending deltas)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn cached_terminal_uses_confirmed_at_preserves_completed_on_stop_and_tombstone_survives_crash()
 {
    let domain = TestDomain::new();
    let store = Arc::new(InMemoryExecutionRuntimeStore::new());
    domain.register_store_fixtures(
        &store,
        &[
            "ticket-r7-downtime",
            "ticket-r7-preserve-completed",
            "ticket-r7-tombstone-crash",
        ],
    );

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
    registry.register(Arc::clone(&agy_adapter) as _);
    let clock = Arc::new(ManualClock::new(anchor_time()));
    let supervisor = ExecutionSupervisor::new(
        Arc::new(registry),
        Arc::clone(&store) as _,
        Arc::clone(&clock) as _,
        SupervisorConfig::default(),
    )
    .unwrap();

    // 1) Post-termination DB-outage downtime MUST NOT be billed to `ProjectUsage.active_secs`:
    //    run for 60s, stop confirmed at T0+60s with DB update failure, advance clock +600s during
    //    DB outage, reconcile at T0+660s -> `active_secs` MUST be 60 (NOT 660)!
    let sub_dt = domain.subtask("ticket-r7-downtime");
    let exec_dt = ExecutionId::new("exec-r7-downtime").unwrap();
    supervisor
        .launch_execution(
            &sub_dt,
            &domain.agent_antigravity,
            &domain.roster,
            RuntimeLaunchRequest::new(
                exec_dt.clone(),
                domain.org_id.clone(),
                domain.project_id.clone(),
                sub_dt.ticket_id().clone(),
                domain.agent_antigravity.clone(),
                None,
                RuntimeKind::Antigravity,
                "No post-termination downtime billing",
            ),
        )
        .await
        .unwrap();

    clock.advance(Duration::from_secs(60));
    store.fail_next_update_execution_run();
    let _ = supervisor
        .stop_ticket(&domain.org_id, sub_dt.ticket_id(), "stop with db blip")
        .await
        .unwrap();
    assert_eq!(
        store
            .project_usage_snapshot(&domain.org_id, &domain.project_id)
            .unwrap()
            .active_secs,
        60
    );

    // 10 minutes pass while DB is unavailable before reconciliation succeeds!
    clock.advance(Duration::from_secs(600));
    let rec_dt = supervisor.reconcile_unknown_holds().await.unwrap();
    assert_eq!(
        rec_dt.reconciled,
        vec![(exec_dt, TerminalOutcome::Cancelled)]
    );
    assert_eq!(
        store
            .project_usage_snapshot(&domain.org_id, &domain.project_id)
            .unwrap()
            .active_secs,
        60
    );

    // 2) `apply_observed_status` (`poll_execution`) hitting DB error transitions `Running` ->
    //    `UnknownHold`, AND a subsequent `stop_ticket` skips `adapter.cancel` and preserves the
    //    already-confirmed `Completed` outcome instead of clobbering it to `Cancelled`!
    let sub_pc = domain.subtask("ticket-r7-preserve-completed");
    let exec_pc = ExecutionId::new("exec-r7-preserve-completed").unwrap();
    let r_pc = supervisor
        .launch_execution(
            &sub_pc,
            &domain.agent_antigravity,
            &domain.roster,
            RuntimeLaunchRequest::new(
                exec_pc.clone(),
                domain.org_id.clone(),
                domain.project_id.clone(),
                sub_pc.ticket_id().clone(),
                domain.agent_antigravity.clone(),
                None,
                RuntimeKind::Antigravity,
                "Preserve Completed on subsequent stop",
            ),
        )
        .await
        .unwrap();

    transport.set_process_behavior(
        &r_pc.handle.session_id,
        MockProcessBehavior {
            state: ProcessProbeState::ExitedSuccess {
                summary: Some("finished cleanly".to_string()),
            },
            ..MockProcessBehavior::default()
        },
    );
    store.fail_next_update_execution_run();
    assert!(supervisor.poll_execution(&exec_pc).await.is_err());
    assert_eq!(
        supervisor
            .execution_record(&exec_pc)
            .await
            .unwrap()
            .outcome(),
        ExecutionOutcome::UnknownHold
    );

    // Triggering `stop_ticket` / `reconcile_unknown_holds` MUST commit `Completed`, NOT `Cancelled`!
    let rec_pc = supervisor.reconcile_unknown_holds().await.unwrap();
    assert_eq!(
        rec_pc.reconciled,
        vec![(exec_pc.clone(), TerminalOutcome::Completed)]
    );
    assert_eq!(
        store.get_execution(&exec_pc).unwrap().outcome(),
        ExecutionOutcome::Completed
    );

    // 3) Durable `StdAcpProcessTransport` exit tombstone survives a REAL full DB outage +
    //    coordinator crash (DB row stays `Running`, NO manual `UnknownHold` seeding), preserves
    //    `Completed` and its original `exited_at` timestamp even when post-restart `tick_all`
    //    triggers a stall-timeout cancellation, and deletes the tombstone file after DB commit!
    let usage_before_tc = store
        .project_usage_snapshot(&domain.org_id, &domain.project_id)
        .unwrap()
        .active_secs;
    let state_dir = tempfile::tempdir().unwrap();
    let fast_cfg = AntigravityAdapterConfig {
        binary: "/bin/sh".to_string(),
        base_args: vec!["-c".to_string(), acp_mock_script("exit 0")],
        cancel_grace_period: Duration::from_millis(60),
        cancel_poll_interval: Duration::from_millis(20),
        state_dir: None,
        ..AntigravityAdapterConfig::default()
    }
    .with_state_dir(state_dir.path());

    let std_transport_before = Arc::new(
        StdAcpProcessTransport::with_state_dir(state_dir.path())
            .with_clock(Arc::clone(&clock) as _),
    );
    let std_before =
        Arc::new(AntigravityAdapter::new(fast_cfg.clone(), std_transport_before as _).unwrap());
    let mut reg_before = RuntimeRegistry::new();
    reg_before.register(std_before);
    let sup_before = ExecutionSupervisor::new(
        Arc::new(reg_before),
        Arc::clone(&store) as _,
        Arc::clone(&clock) as _,
        SupervisorConfig::default(),
    )
    .unwrap();

    let sub_tc = domain.subtask("ticket-r7-tombstone-crash");
    let exec_tc = ExecutionId::new("exec-r7-tombstone-crash").unwrap();
    let r_tc = sup_before
        .launch_execution(
            &sub_tc,
            &domain.agent_antigravity,
            &domain.roster,
            RuntimeLaunchRequest::new(
                exec_tc.clone(),
                domain.org_id.clone(),
                domain.project_id.clone(),
                sub_tc.ticket_id().clone(),
                domain.agent_antigravity.clone(),
                None,
                RuntimeKind::Antigravity,
                "Tombstone survives full DB outage + crash",
            ),
        )
        .await
        .unwrap();
    let tombstone_path = state_dir
        .path()
        .join(format!("{}.json", r_tc.handle.session_id));
    tokio::time::sleep(Duration::from_millis(80)).await;
    clock.advance(Duration::from_secs(30));

    // Full DB outage: BOTH terminal commit AND best-effort `UnknownHold` persist fail, so DB
    // remains `Running` while `state_dir/{pid}.json` holds `exited_success` + `exited_at` at +30s!
    store.fail_next_n_update_execution_runs(2);
    assert!(sup_before.poll_execution(&exec_tc).await.is_err());
    assert!(
        tombstone_path.exists(),
        "tombstone must remain on disk until DB transition commits"
    );
    assert_eq!(
        store.get_execution(&exec_tc).unwrap().outcome(),
        ExecutionOutcome::Running,
        "DB row must genuinely remain Running across the full outage + crash"
    );

    // Simulate coordinator crash + 700s outage (exceeding 600s stall timeout) + fresh restart!
    drop(sup_before);
    clock.advance(Duration::from_secs(700));

    let std_transport_after = Arc::new(
        StdAcpProcessTransport::with_state_dir(state_dir.path())
            .with_clock(Arc::clone(&clock) as _),
    );
    let std_after = Arc::new(AntigravityAdapter::new(fast_cfg, std_transport_after as _).unwrap());
    let mut reg_after = RuntimeRegistry::new();
    reg_after.register(std_after);
    let sup_after = ExecutionSupervisor::new(
        Arc::new(reg_after),
        Arc::clone(&store) as _,
        Arc::clone(&clock) as _,
        SupervisorConfig::default(),
    )
    .unwrap();
    assert_eq!(sup_after.rehydrate_from_store(false).await.unwrap(), 1);
    // `tick_all` hits stall timeout on the rehydrated `Running` row -> invokes cancel path ->
    // MUST consult the durable tombstone, commit `Completed` (NOT `Cancelled`), bill ONLY the
    // 30s up to `exited_at` (NOT the 700s crash downtime), and delete the tombstone file!
    let _ = sup_after.tick_all().await.unwrap();
    assert_eq!(
        store.get_execution(&exec_tc).unwrap().outcome(),
        ExecutionOutcome::Completed
    );
    let usage_after_tc = store
        .project_usage_snapshot(&domain.org_id, &domain.project_id)
        .unwrap()
        .active_secs;
    assert_eq!(
        usage_after_tc - usage_before_tc,
        30,
        "post-termination crash downtime must not be billed when tombstone records exited_at"
    );
    assert!(
        !tombstone_path.exists(),
        "tombstone must be cleaned up after durable DB finalization commits"
    );
}

// ---------------------------------------------------------------------------
// 15. Round 8 hardening regression tests (force_kill preserves exited_success
//     tombstone, post-restart poll_execution cleans up tombstone via
//     on_session_rehydrated, and orphaned sessionless Cancelling rows are
//     quarantined into UnknownHold on rehydrate_from_store)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn round8_tombstone_preservation_post_restart_poll_cleanup_and_orphaned_cancelling_quarantine()
 {
    let domain = TestDomain::new();
    let store = Arc::new(InMemoryExecutionRuntimeStore::new());
    domain.register_store_fixtures(
        &store,
        &["ticket-r8-poll-cleanup", "ticket-r8-orphan-cancelling"],
    );
    let clock = Arc::new(ManualClock::new(anchor_time()));

    // 1) Launch real fast-exit process with `state_dir`, probe during DB outage to persist
    //    `exited_success`, verify `force_kill` does NOT overwrite `exited_success` with
    //    `exited_cancelled`, then restart and verify `poll_execution` commits `Completed` AND
    //    deletes the tombstone file via `on_session_rehydrated`!
    let state_dir = tempfile::tempdir().unwrap();
    let fast_cfg = AntigravityAdapterConfig {
        binary: "/bin/sh".to_string(),
        base_args: vec!["-c".to_string(), acp_mock_script("exit 0")],
        cancel_grace_period: Duration::from_millis(60),
        cancel_poll_interval: Duration::from_millis(20),
        state_dir: None,
        ..AntigravityAdapterConfig::default()
    }
    .with_state_dir(state_dir.path());

    let transport_before = Arc::new(
        StdAcpProcessTransport::with_state_dir(state_dir.path())
            .with_clock(Arc::clone(&clock) as _),
    );
    let adapter_before = Arc::new(
        AntigravityAdapter::new(fast_cfg.clone(), Arc::clone(&transport_before) as _).unwrap(),
    );
    let mut reg_before = RuntimeRegistry::new();
    reg_before.register(adapter_before);
    let sup_before = ExecutionSupervisor::new(
        Arc::new(reg_before),
        Arc::clone(&store) as _,
        Arc::clone(&clock) as _,
        SupervisorConfig::default(),
    )
    .unwrap();

    let sub_pc = domain.subtask("ticket-r8-poll-cleanup");
    let exec_pc = ExecutionId::new("exec-r8-poll-cleanup").unwrap();
    let r_pc = sup_before
        .launch_execution(
            &sub_pc,
            &domain.agent_antigravity,
            &domain.roster,
            RuntimeLaunchRequest::new(
                exec_pc.clone(),
                domain.org_id.clone(),
                domain.project_id.clone(),
                sub_pc.ticket_id().clone(),
                domain.agent_antigravity.clone(),
                None,
                RuntimeKind::Antigravity,
                "Post-restart poll tombstone cleanup",
            ),
        )
        .await
        .unwrap();
    let tombstone_path = state_dir
        .path()
        .join(format!("{}.json", r_pc.handle.session_id));
    tokio::time::sleep(Duration::from_millis(80)).await;
    clock.advance(Duration::from_secs(20));

    store.fail_next_n_update_execution_runs(2);
    assert!(sup_before.poll_execution(&exec_pc).await.is_err());
    assert!(tombstone_path.exists());

    // Calling `force_kill` on an already-tombstoned `exited_success` process MUST preserve
    // `Completed` and never overwrite the tombstone to `exited_cancelled`!
    let fk = transport_before
        .force_kill(&r_pc.handle.session_id)
        .await
        .unwrap();
    assert!(matches!(
        fk,
        ForceKillResult::AlreadyTerminal {
            outcome: TerminalOutcome::Completed,
            ..
        }
    ));
    let cached = transport_before
        .cached_terminal_outcome(&r_pc.handle.session_id)
        .await
        .expect("exited_success tombstone must still exist");
    assert_eq!(cached.0, TerminalOutcome::Completed);

    // Crash & restart -> `rehydrate_from_store` + `poll_execution` commits `Completed` AND deletes
    // the tombstone file!
    drop(sup_before);
    clock.advance(Duration::from_secs(300));
    let transport_after = Arc::new(
        StdAcpProcessTransport::with_state_dir(state_dir.path())
            .with_clock(Arc::clone(&clock) as _),
    );
    let adapter_after = Arc::new(AntigravityAdapter::new(fast_cfg, transport_after as _).unwrap());
    let mut reg_after = RuntimeRegistry::new();
    reg_after.register(adapter_after);
    let sup_after = ExecutionSupervisor::new(
        Arc::new(reg_after),
        Arc::clone(&store) as _,
        Arc::clone(&clock) as _,
        SupervisorConfig::default(),
    )
    .unwrap();
    assert_eq!(sup_after.rehydrate_from_store(false).await.unwrap(), 1);
    let status = sup_after.poll_execution(&exec_pc).await.unwrap();
    assert!(matches!(status, RuntimeSessionStatus::Succeeded { .. }));
    assert_eq!(
        store.get_execution(&exec_pc).unwrap().outcome(),
        ExecutionOutcome::Completed
    );
    assert!(
        !tombstone_path.exists(),
        "post-restart poll_execution must clean up persisted tombstone via on_session_rehydrated"
    );

    // 2) Orphaned sessionless `Cancelling` row in durable storage is quarantined into
    //    `UnknownHold` by `rehydrate_from_store` and manually reconcilable.
    let sub_oc = domain.subtask("ticket-r8-orphan-cancelling");
    let exec_oc = ExecutionId::new("exec-r8-orphan-cancelling").unwrap();
    let orphan_cancelling = dispatch_core::ExecutionRecord::from_persisted(
        exec_oc.clone(),
        domain.org_id.clone(),
        domain.project_id.clone(),
        sub_oc.ticket_id().clone(),
        vec![],
        domain.agent_codex.clone(),
        None,
        ExecutionOutcome::Cancelling,
        Some(StopScope::Ticket),
        None,
        None,
    )
    .unwrap();
    store
        .insert_execution_run(&orphan_cancelling)
        .await
        .unwrap();

    assert_eq!(sup_after.rehydrate_from_store(false).await.unwrap(), 1);
    assert_eq!(
        sup_after
            .execution_record(&exec_oc)
            .await
            .unwrap()
            .outcome(),
        ExecutionOutcome::UnknownHold
    );
    assert_eq!(
        store.get_execution(&exec_oc).unwrap().outcome(),
        ExecutionOutcome::UnknownHold
    );
    assert!(sup_after.unknown_hold_executions().await.contains(&exec_oc));

    let reconciled = sup_after
        .reconcile_unknown_hold_manually(
            &exec_oc,
            RuntimeKind::Codex,
            TerminalOutcome::Cancelled,
            "verified orphaned cancelling run terminated",
        )
        .await
        .unwrap();
    assert_eq!(reconciled.outcome(), ExecutionOutcome::Cancelled);
    assert!(!sup_after.is_agent_locked(&domain.agent_codex).await);
}

// ---------------------------------------------------------------------------
// 16. Round 9 hardening regression tests (unpolled natural exit preserved by
//     stop_ticket/cancel, SIGTERM trap exit-0 classified as Cancelled both in
//     memory and on disk, and post-cleanup force_kill never resurrects deleted
//     state file)
// ---------------------------------------------------------------------------

/// Deterministically waits (up to 2s) for the OS leader process recorded in `state_file` to exit
/// without calling `probe_status`, failing loudly on timeout rather than silently racing into
/// `stop_ticket` while the worker is still running.
async fn wait_for_persisted_leader_exit(state_file: &std::path::Path) {
    #[cfg(target_os = "linux")]
    {
        let bytes = std::fs::read(state_file).expect("persisted process state file must exist");
        let val: serde_json::Value =
            serde_json::from_slice(&bytes).expect("persisted process state must be valid JSON");
        let pid = val
            .get("leader_pid")
            .and_then(serde_json::Value::as_u64)
            .expect("persisted process state must include leader_pid");
        let stat_path = format!("/proc/{pid}/stat");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            match std::fs::read_to_string(&stat_path) {
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => return,
                Err(_) => {}
                Ok(stat) => {
                    let state = stat
                        .rfind(')')
                        .and_then(|idx| stat.get(idx + 2..))
                        .and_then(|rest| rest.chars().next());
                    if matches!(state, Some('Z' | 'X' | 'x')) {
                        return;
                    }
                }
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "persisted leader PID {pid} did not exit within 2s"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = state_file;
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

#[tokio::test]
async fn round9_unpolled_natural_exit_preserves_completed_sigterm_exit0_is_cancelled_and_no_tombstone_resurrection()
 {
    let domain = TestDomain::new();
    let store = Arc::new(InMemoryExecutionRuntimeStore::new());
    domain.register_store_fixtures(
        &store,
        &[
            "ticket-r9-unpolled-natural",
            "ticket-r9-sigterm-exit0",
            "ticket-r9-no-resurrect",
        ],
    );
    let clock = Arc::new(ManualClock::new(anchor_time()));
    let state_dir = tempfile::tempdir().unwrap();

    // 1) Worker exits naturally with code 0 BEFORE any `poll_execution` runs -> `stop_ticket`
    //    hits DB outage -> BOTH in-memory retry AND on-disk tombstone preserve `Completed` (NOT
    //    `Cancelled`), and tombstone is deleted once DB commits!
    let fast_cfg = AntigravityAdapterConfig {
        binary: "/bin/sh".to_string(),
        base_args: vec!["-c".to_string(), acp_mock_script("exit 0")],
        cancel_grace_period: Duration::from_millis(80),
        cancel_poll_interval: Duration::from_millis(20),
        state_dir: None,
        ..AntigravityAdapterConfig::default()
    }
    .with_state_dir(state_dir.path());
    let fast_transport = Arc::new(
        StdAcpProcessTransport::with_state_dir(state_dir.path())
            .with_clock(Arc::clone(&clock) as _),
    );
    let fast_adapter =
        Arc::new(AntigravityAdapter::new(fast_cfg, Arc::clone(&fast_transport) as _).unwrap());
    let mut reg_fast = RuntimeRegistry::new();
    reg_fast.register(fast_adapter);
    let sup_fast = ExecutionSupervisor::new(
        Arc::new(reg_fast),
        Arc::clone(&store) as _,
        Arc::clone(&clock) as _,
        SupervisorConfig::default(),
    )
    .unwrap();

    let sub_nat = domain.subtask("ticket-r9-unpolled-natural");
    let exec_nat = ExecutionId::new("exec-r9-unpolled-natural").unwrap();
    let r_nat = sup_fast
        .launch_execution(
            &sub_nat,
            &domain.agent_antigravity,
            &domain.roster,
            RuntimeLaunchRequest::new(
                exec_nat.clone(),
                domain.org_id.clone(),
                domain.project_id.clone(),
                sub_nat.ticket_id().clone(),
                domain.agent_antigravity.clone(),
                None,
                RuntimeKind::Antigravity,
                "Unpolled natural exit before stop",
            ),
        )
        .await
        .unwrap();
    let nat_tombstone = state_dir
        .path()
        .join(format!("{}.json", r_nat.handle.session_id));
    wait_for_persisted_leader_exit(&nat_tombstone).await;
    clock.advance(Duration::from_secs(15));

    // Do NOT call `poll_execution`! Trigger `stop_ticket` with a DB blip so in-memory retry is
    // exercised too.
    store.fail_next_n_update_execution_runs(2);
    let stop_nat = sup_fast
        .stop_ticket(
            &domain.org_id,
            sub_nat.ticket_id(),
            "stop after natural exit",
        )
        .await
        .unwrap();
    assert_eq!(stop_nat.entered_unknown_hold, vec![exec_nat.clone()]);
    let disk_cached = fast_transport
        .cached_terminal_outcome(&r_nat.handle.session_id)
        .await
        .expect("tombstone must persist while DB write failed");
    assert_eq!(disk_cached.0, TerminalOutcome::Completed);

    // Reconciliation commits `Completed` (matching disk tombstone!) and cleans up tombstone.
    let rec_nat = sup_fast.reconcile_unknown_holds().await.unwrap();
    assert_eq!(
        rec_nat.reconciled,
        vec![(exec_nat.clone(), TerminalOutcome::Completed)]
    );
    assert_eq!(
        store.get_execution(&exec_nat).unwrap().outcome(),
        ExecutionOutcome::Completed
    );
    assert!(!nat_tombstone.exists());

    // 2) Post-cleanup `force_kill` / `probe_status` MUST NOT resurrect a deleted tombstone file!
    let _ = fast_transport.force_kill(&r_nat.handle.session_id).await;
    let _ = fast_transport.probe_status(&r_nat.handle.session_id).await;
    assert!(
        !nat_tombstone.exists(),
        "deleted state file must never be resurrected by late force_kill/probe_status"
    );

    // 3) Live process catching SIGTERM and exiting with code 0 during grace period MUST be
    //    recorded as `Cancelled` (both in-memory AND on-disk tombstone), NOT `Completed`!
    let trap_cfg = AntigravityAdapterConfig {
        binary: "/bin/sh".to_string(),
        base_args: vec![
            "-c".to_string(),
            acp_mock_script("trap 'exit 0' TERM; while true; do sleep 0.05; done"),
        ],
        cancel_grace_period: Duration::from_millis(500),
        cancel_poll_interval: Duration::from_millis(20),
        state_dir: None,
        ..AntigravityAdapterConfig::default()
    }
    .with_state_dir(state_dir.path());
    let trap_transport = Arc::new(
        StdAcpProcessTransport::with_state_dir(state_dir.path())
            .with_clock(Arc::clone(&clock) as _),
    );
    let trap_adapter =
        Arc::new(AntigravityAdapter::new(trap_cfg, Arc::clone(&trap_transport) as _).unwrap());
    let mut reg_trap = RuntimeRegistry::new();
    reg_trap.register(trap_adapter);
    let sup_trap = ExecutionSupervisor::new(
        Arc::new(reg_trap),
        Arc::clone(&store) as _,
        Arc::clone(&clock) as _,
        SupervisorConfig::default(),
    )
    .unwrap();

    let sub_trap = domain.subtask("ticket-r9-sigterm-exit0");
    let exec_trap = ExecutionId::new("exec-r9-sigterm-exit0").unwrap();
    let r_trap = sup_trap
        .launch_execution(
            &sub_trap,
            &domain.agent_antigravity,
            &domain.roster,
            RuntimeLaunchRequest::new(
                exec_trap.clone(),
                domain.org_id.clone(),
                domain.project_id.clone(),
                sub_trap.ticket_id().clone(),
                domain.agent_antigravity.clone(),
                None,
                RuntimeKind::Antigravity,
                "SIGTERM trap exit-0 must remain Cancelled",
            ),
        )
        .await
        .unwrap();
    let trap_tombstone = state_dir
        .path()
        .join(format!("{}.json", r_trap.handle.session_id));
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Fail DB persistence during `stop_ticket` so we can inspect the on-disk tombstone too!
    store.fail_next_n_update_execution_runs(2);
    let stop_trap = sup_trap
        .stop_ticket(
            &domain.org_id,
            sub_trap.ticket_id(),
            "stop live trap worker",
        )
        .await
        .unwrap();
    assert_eq!(stop_trap.entered_unknown_hold, vec![exec_trap.clone()]);
    let trap_disk = trap_transport
        .cached_terminal_outcome(&r_trap.handle.session_id)
        .await
        .expect("cancelled tombstone must exist on disk while DB write failed");
    assert_eq!(
        trap_disk.0,
        TerminalOutcome::Cancelled,
        "process exiting with code 0 after SIGTERM must write exited_cancelled tombstone"
    );

    let rec_trap = sup_trap.reconcile_unknown_holds().await.unwrap();
    assert_eq!(
        rec_trap.reconciled,
        vec![(exec_trap.clone(), TerminalOutcome::Cancelled)]
    );
    assert_eq!(
        store.get_execution(&exec_trap).unwrap().outcome(),
        ExecutionOutcome::Cancelled
    );
    assert!(!trap_tombstone.exists());

    // 4) When DB is healthy, `stop_ticket` on an unpolled natural exit reports the execution in
    //    `SupervisorStopOutcome::already_terminal` (NOT `confirmed_cancelled`) with `Completed`!
    let sub_ok = domain.subtask("ticket-r9-no-resurrect");
    let exec_ok = ExecutionId::new("exec-r9-no-resurrect").unwrap();
    let r_ok = sup_fast
        .launch_execution(
            &sub_ok,
            &domain.agent_antigravity,
            &domain.roster,
            RuntimeLaunchRequest::new(
                exec_ok.clone(),
                domain.org_id.clone(),
                domain.project_id.clone(),
                sub_ok.ticket_id().clone(),
                domain.agent_antigravity.clone(),
                None,
                RuntimeKind::Antigravity,
                "Healthy stop on unpolled natural exit",
            ),
        )
        .await
        .unwrap();
    let ok_tombstone = state_dir
        .path()
        .join(format!("{}.json", r_ok.handle.session_id));
    wait_for_persisted_leader_exit(&ok_tombstone).await;

    let stop_ok = sup_fast
        .stop_ticket(&domain.org_id, sub_ok.ticket_id(), "stop natural completed")
        .await
        .unwrap();
    assert!(
        stop_ok.confirmed_cancelled.is_empty(),
        "naturally completed run must not be reported in confirmed_cancelled"
    );
    assert_eq!(
        stop_ok.already_terminal,
        vec![(exec_ok.clone(), TerminalOutcome::Completed)]
    );
    assert_eq!(
        store.get_execution(&exec_ok).unwrap().outcome(),
        ExecutionOutcome::Completed
    );
    assert!(!ok_tombstone.exists());

    // 5) Unpolled natural `Failed` (`exit 1`) also lands in `already_terminal` (NOT
    //    `confirmed_cancelled`), and direct `force_kill` on a live process writes
    //    `exited_cancelled` atomically under `entry.child -> state_file_lock`.
    domain.register_store_fixtures(
        &store,
        &["ticket-r9-natural-fail", "ticket-r9-concurrent-poll-stop"],
    );
    let fail_cfg = AntigravityAdapterConfig {
        binary: "/bin/sh".to_string(),
        base_args: vec!["-c".to_string(), acp_mock_script("exit 1")],
        cancel_grace_period: Duration::from_millis(80),
        cancel_poll_interval: Duration::from_millis(20),
        state_dir: None,
        ..AntigravityAdapterConfig::default()
    }
    .with_state_dir(state_dir.path());
    let fail_transport = Arc::new(
        StdAcpProcessTransport::with_state_dir(state_dir.path())
            .with_clock(Arc::clone(&clock) as _),
    );
    let fail_adapter =
        Arc::new(AntigravityAdapter::new(fail_cfg, Arc::clone(&fail_transport) as _).unwrap());
    let mut reg_fail = RuntimeRegistry::new();
    reg_fail.register(fail_adapter);
    let sup_fail = ExecutionSupervisor::new(
        Arc::new(reg_fail),
        Arc::clone(&store) as _,
        Arc::clone(&clock) as _,
        SupervisorConfig::default(),
    )
    .unwrap();
    let sub_fail = domain.subtask("ticket-r9-natural-fail");
    let exec_fail = ExecutionId::new("exec-r9-natural-fail").unwrap();
    let r_fail = sup_fail
        .launch_execution(
            &sub_fail,
            &domain.agent_antigravity,
            &domain.roster,
            RuntimeLaunchRequest::new(
                exec_fail.clone(),
                domain.org_id.clone(),
                domain.project_id.clone(),
                sub_fail.ticket_id().clone(),
                domain.agent_antigravity.clone(),
                None,
                RuntimeKind::Antigravity,
                "Healthy stop on unpolled natural failure",
            ),
        )
        .await
        .unwrap();
    let fail_tombstone = state_dir
        .path()
        .join(format!("{}.json", r_fail.handle.session_id));
    wait_for_persisted_leader_exit(&fail_tombstone).await;

    let stop_fail = sup_fail
        .stop_ticket(&domain.org_id, sub_fail.ticket_id(), "stop natural failed")
        .await
        .unwrap();
    assert!(stop_fail.confirmed_cancelled.is_empty());
    assert_eq!(
        stop_fail.already_terminal,
        vec![(exec_fail.clone(), TerminalOutcome::Failed)]
    );
    assert_eq!(
        store.get_execution(&exec_fail).unwrap().outcome(),
        ExecutionOutcome::Failed
    );
    assert!(!fail_tombstone.exists());

    // Direct `force_kill` on a live managed process sets `cancel_requested` and writes
    // `exited_cancelled` while holding `entry.child`.
    let fk_spawn = fail_transport
        .spawn(ProcessLaunchSpec {
            binary: "/bin/sh".to_string(),
            args: vec!["-c".to_string(), acp_mock_script("sleep 10")],
            env: Default::default(),
            working_directory: None,
            execution_id: ExecutionId::new("exec-r9-direct-fk").unwrap(),
            idempotency_key: "exec-r9-direct-fk-key".to_string(),
            ticket_id: TicketId::new("ticket-r9-natural-fail").unwrap(),
            agent_id: domain.agent_antigravity.clone(),
            prompt: "direct force kill".to_string(),
        })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let fk_res = fail_transport
        .force_kill(&fk_spawn.process_id)
        .await
        .unwrap();
    assert!(matches!(fk_res, ForceKillResult::ConfirmedKilled { .. }));
    let fk_cached = fail_transport
        .cached_terminal_outcome(&fk_spawn.process_id)
        .await
        .expect("direct force_kill must persist exited_cancelled tombstone");
    assert_eq!(fk_cached.0, TerminalOutcome::Cancelled);
    fail_transport
        .cleanup_reconciled_state(&fk_spawn.process_id)
        .await;

    // 6) Concurrent `poll_execution` commits `Completed` while `stop_ticket` (`adapter.cancel`)
    //    is in flight and later returns `Unknown` -> `stop_ticket` MUST report the execution in
    //    `already_terminal` (NOT `entered_unknown_hold`)!
    struct RacingCancelAdapter {
        cancel_entered: Arc<tokio::sync::Notify>,
        allow_cancel_finish: Arc<tokio::sync::Notify>,
    }

    #[async_trait::async_trait]
    impl RuntimeAdapter for RacingCancelAdapter {
        fn kind(&self) -> RuntimeKind {
            RuntimeKind::Codex
        }

        async fn launch(
            &self,
            req: RuntimeLaunchRequest,
        ) -> Result<dispatch_server::runtime::RuntimeLaunchReceipt, RuntimeError> {
            Ok(dispatch_server::runtime::RuntimeLaunchReceipt {
                handle: dispatch_server::runtime::RuntimeSessionHandle {
                    session_id: format!("race-sess-{}", req.execution_id),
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
            Ok(RuntimeSessionStatus::Succeeded {
                summary: Some("finished concurrently".to_string()),
            })
        }

        async fn request_checkpoint(
            &self,
            _handle: &dispatch_server::runtime::RuntimeSessionHandle,
            _reason: &str,
        ) -> Result<CheckpointAck, RuntimeError> {
            Ok(CheckpointAck::Unsupported)
        }

        async fn cancel(
            &self,
            _handle: &dispatch_server::runtime::RuntimeSessionHandle,
            _reason: &str,
        ) -> Result<RuntimeStopVerification, RuntimeError> {
            self.cancel_entered.notify_one();
            self.allow_cancel_finish.notified().await;
            Ok(RuntimeStopVerification::Unknown {
                reason: "session already cleaned up after concurrent completion".to_string(),
            })
        }

        async fn reattach(
            &self,
            _handle: &dispatch_server::runtime::RuntimeSessionHandle,
        ) -> Result<RuntimeSessionStatus, RuntimeError> {
            Ok(RuntimeSessionStatus::Unknown {
                reason: "cleaned up".to_string(),
            })
        }
    }

    let cancel_entered = Arc::new(tokio::sync::Notify::new());
    let allow_cancel_finish = Arc::new(tokio::sync::Notify::new());
    let mut reg_race = RuntimeRegistry::new();
    reg_race.register(Arc::new(RacingCancelAdapter {
        cancel_entered: Arc::clone(&cancel_entered),
        allow_cancel_finish: Arc::clone(&allow_cancel_finish),
    }));
    let sup_race = Arc::new(
        ExecutionSupervisor::new(
            Arc::new(reg_race),
            Arc::clone(&store) as _,
            Arc::clone(&clock) as _,
            SupervisorConfig::default(),
        )
        .unwrap(),
    );
    let sub_race = domain.subtask("ticket-r9-concurrent-poll-stop");
    let exec_race = ExecutionId::new("exec-r9-concurrent-poll-stop").unwrap();
    sup_race
        .launch_execution(
            &sub_race,
            &domain.agent_codex,
            &domain.roster,
            RuntimeLaunchRequest::new(
                exec_race.clone(),
                domain.org_id.clone(),
                domain.project_id.clone(),
                sub_race.ticket_id().clone(),
                domain.agent_codex.clone(),
                None,
                RuntimeKind::Codex,
                "Concurrent poll + unconfirmed cancel race",
            ),
        )
        .await
        .unwrap();

    let sup_stop = Arc::clone(&sup_race);
    let org_stop = domain.org_id.clone();
    let ticket_stop = sub_race.ticket_id().clone();
    let stop_task = tokio::spawn(async move {
        sup_stop
            .stop_ticket(&org_stop, &ticket_stop, "racing stop")
            .await
            .unwrap()
    });
    cancel_entered.notified().await;

    // Concurrent `poll_execution` commits `Completed` while `adapter.cancel` is paused!
    let poll_st = sup_race.poll_execution(&exec_race).await.unwrap();
    assert!(matches!(poll_st, RuntimeSessionStatus::Succeeded { .. }));
    allow_cancel_finish.notify_one();

    let race_stop_out = stop_task.await.unwrap();
    assert!(
        race_stop_out.entered_unknown_hold.is_empty(),
        "already-terminal execution must not be misreported in entered_unknown_hold"
    );
    assert!(race_stop_out.confirmed_cancelled.is_empty());
    assert_eq!(
        race_stop_out.already_terminal,
        vec![(exec_race.clone(), TerminalOutcome::Completed)]
    );
}

// ---------------------------------------------------------------------------
// 17. Product-review hardening regression tests (final-attempt 45m soft
//     checkpoint auto-continue, external StopControl stop_requested conflict
//     self-healing, launch_execution pending-delta project budget accounting,
//     reconcile_unknown_hold_manually validation before billing, Antigravity
//     on_session_rehydrated agent occupancy restoration, remote natural
//     terminal stop verification, and PostgresExecutionRuntimeStore live test)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn product_review_final_attempt_checkpoint_external_stop_self_heal_and_pending_delta_launch_cap()
 {
    let domain = TestDomain::new();
    let store = Arc::new(InMemoryExecutionRuntimeStore::new());
    domain.register_store_fixtures(
        &store,
        &[
            "ticket-pr-final-attempt",
            "ticket-pr-ext-stop-poll",
            "ticket-pr-ext-stop-hold",
            "ticket-pr-pending-cap-a",
            "ticket-pr-pending-cap-b",
        ],
    );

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

    // 1) Final allowed attempt (`attempts == max_attempts == 1`) MUST auto-continue at 45m soft
    //    checkpoint instead of being spuriously cancelled!
    let mut reg_final = RuntimeRegistry::new();
    reg_final.register(Arc::clone(&agy_adapter) as _);
    let clock_final = Arc::new(ManualClock::new(anchor_time()));
    let sup_final = ExecutionSupervisor::new(
        Arc::new(reg_final),
        Arc::clone(&store) as _,
        Arc::clone(&clock_final) as _,
        SupervisorConfig {
            execution_guardrails: dispatch_core::ExecutionGuardrails::default(),
            project_guardrails: dispatch_core::ProjectGuardrails::new(14_400, 1, 3).unwrap(),
        },
    )
    .unwrap();

    let sub_fa = domain.subtask("ticket-pr-final-attempt");
    let exec_fa = ExecutionId::new("exec-pr-final-attempt").unwrap();
    sup_final
        .launch_execution(
            &sub_fa,
            &domain.agent_antigravity,
            &domain.roster,
            RuntimeLaunchRequest::new(
                exec_fa.clone(),
                domain.org_id.clone(),
                domain.project_id.clone(),
                sub_fa.ticket_id().clone(),
                domain.agent_antigravity.clone(),
                None,
                RuntimeKind::Antigravity,
                "Final allowed attempt soft checkpoint",
            ),
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .project_usage_snapshot(&domain.org_id, &domain.project_id)
            .unwrap()
            .attempts,
        1
    );

    // Advance 120s and invoke `reconcile_unknown_hold_manually` on the still-`Running` execution:
    // MUST fail with `NotInUnknownHold` WITHOUT billing active time!
    clock_final.advance(Duration::from_secs(120));
    assert!(matches!(
        sup_final
            .reconcile_unknown_hold_manually(
                &exec_fa,
                RuntimeKind::Antigravity,
                TerminalOutcome::Failed,
                "should reject running execution before billing",
            )
            .await
            .unwrap_err(),
        SupervisorError::Execution(dispatch_core::ExecutionError::NotInUnknownHold(..))
    ));
    assert_eq!(
        store
            .project_usage_snapshot(&domain.org_id, &domain.project_id)
            .unwrap()
            .active_secs,
        0,
        "invalid reconcile_unknown_hold_manually must not bill active time"
    );

    // Advance with heartbeats up to 45m (2700s total) -> soft checkpoint MUST auto-continue!
    for step in 1..=9 {
        let step_secs = if step == 1 { 180 } else { 300 };
        clock_final.advance(Duration::from_secs(step_secs));
        sup_final
            .record_heartbeat(&exec_fa, Some(&format!("fa-hb-{step}")))
            .await
            .unwrap();
        let status = sup_final.tick_execution(&exec_fa).await.unwrap();
        if step == 9 {
            assert_eq!(status, ExecutionGuardrailStatus::SoftCheckpointReached);
        }
    }
    assert_eq!(
        sup_final
            .execution_record(&exec_fa)
            .await
            .unwrap()
            .outcome(),
        ExecutionOutcome::Running,
        "final allowed attempt (attempts == max_attempts) must continue past 45m soft checkpoint"
    );
    assert!(sup_final.events().await.iter().any(|ev| matches!(
        ev,
        SupervisorEvent::CheckpointYielded {
            execution_id,
            continued: true,
            ..
        } if execution_id == &exec_fa
    )));
    assert!(
        !sup_final
            .events()
            .await
            .iter()
            .any(|ev| matches!(ev, SupervisorEvent::ProjectBudgetExhausted { .. }))
    );

    // Cleanly stop `exec_fa` before proceeding to external-stop self-healing tests.
    let _ = sup_final
        .stop_ticket(&domain.org_id, sub_fa.ticket_id(), "cleanup final attempt")
        .await
        .unwrap();
    store
        .clear_ticket_stop(&domain.org_id, sub_fa.ticket_id())
        .await
        .unwrap();

    // 2) External DB `set_project_stop` / `set_ticket_stop` upgrading `stop_requested` in durable
    //    storage while in-memory locks have `stop_requested = None` MUST self-heal cleanly
    //    across BOTH `poll_execution` and `reconcile_unknown_holds` without wedging locks!
    let mut reg_main = RuntimeRegistry::new();
    reg_main.register(Arc::clone(&agy_adapter) as _);
    let clock = Arc::new(ManualClock::new(anchor_time()));
    let supervisor = ExecutionSupervisor::new(
        Arc::new(reg_main),
        Arc::clone(&store) as _,
        Arc::clone(&clock) as _,
        SupervisorConfig::default(),
    )
    .unwrap();

    // (a) External `set_project_stop` while execution is Running -> natural exit via `poll_execution`
    //     self-heals the `stop_requested` conflict and commits `Completed`!
    let sub_ep = domain.subtask("ticket-pr-ext-stop-poll");
    let exec_ep = ExecutionId::new("exec-pr-ext-stop-poll").unwrap();
    let r_ep = supervisor
        .launch_execution(
            &sub_ep,
            &domain.agent_antigravity,
            &domain.roster,
            RuntimeLaunchRequest::new(
                exec_ep.clone(),
                domain.org_id.clone(),
                domain.project_id.clone(),
                sub_ep.ticket_id().clone(),
                domain.agent_antigravity.clone(),
                None,
                RuntimeKind::Antigravity,
                "External project stop during natural completion",
            ),
        )
        .await
        .unwrap();

    // Simulate external writer (e.g., Linear sync) persisting Stop Project directly to store!
    store
        .set_project_stop(
            &domain.org_id,
            &domain.project_id,
            &StopControl::new(StopScope::Project, "external linear stop project").unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        store.get_execution(&exec_ep).unwrap().stop_requested(),
        Some(StopScope::Project)
    );
    transport.set_process_behavior(
        &r_ep.handle.session_id,
        MockProcessBehavior {
            state: ProcessProbeState::ExitedSuccess {
                summary: Some("done before external stop noticed".to_string()),
            },
            ..MockProcessBehavior::default()
        },
    );
    let poll_ep = supervisor.poll_execution(&exec_ep).await.unwrap();
    assert!(matches!(poll_ep, RuntimeSessionStatus::Succeeded { .. }));
    assert_eq!(
        store.get_execution(&exec_ep).unwrap().outcome(),
        ExecutionOutcome::Completed
    );
    assert_eq!(
        store.get_execution(&exec_ep).unwrap().stop_requested(),
        Some(StopScope::Project)
    );
    assert!(!supervisor.is_agent_locked(&domain.agent_antigravity).await);

    store
        .clear_project_stop(&domain.org_id, &domain.project_id)
        .await
        .unwrap();

    // (b) `poll_execution` hits DB blip (memory -> `UnknownHold`, DB stays `Running`), THEN
    //     external `set_ticket_stop` upgrades DB to `Cancelling, stop_requested = Some(Ticket)`,
    //     THEN `reconcile_unknown_holds()` self-heals BOTH `InconsistentHoldReconciliation` AND
    //     `stop_requested` conflict cleanly!
    let sub_eh = domain.subtask("ticket-pr-ext-stop-hold");
    let exec_eh = ExecutionId::new("exec-pr-ext-stop-hold").unwrap();
    let r_eh = supervisor
        .launch_execution(
            &sub_eh,
            &domain.agent_antigravity,
            &domain.roster,
            RuntimeLaunchRequest::new(
                exec_eh.clone(),
                domain.org_id.clone(),
                domain.project_id.clone(),
                sub_eh.ticket_id().clone(),
                domain.agent_antigravity.clone(),
                None,
                RuntimeKind::Antigravity,
                "External ticket stop during UnknownHold repair",
            ),
        )
        .await
        .unwrap();
    transport.set_process_behavior(
        &r_eh.handle.session_id,
        MockProcessBehavior {
            state: ProcessProbeState::ExitedSuccess {
                summary: Some("finished during blip".to_string()),
            },
            ..MockProcessBehavior::default()
        },
    );
    store.fail_next_n_update_execution_runs(2);
    assert!(supervisor.poll_execution(&exec_eh).await.is_err());
    assert_eq!(
        supervisor
            .execution_record(&exec_eh)
            .await
            .unwrap()
            .outcome(),
        ExecutionOutcome::UnknownHold
    );
    assert_eq!(
        store.get_execution(&exec_eh).unwrap().outcome(),
        ExecutionOutcome::Running
    );

    store
        .set_ticket_stop(
            &domain.org_id,
            sub_eh.ticket_id(),
            &StopControl::new(StopScope::Ticket, "external linear stop ticket").unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        store.get_execution(&exec_eh).unwrap().stop_requested(),
        Some(StopScope::Ticket)
    );

    let rec_eh = supervisor.reconcile_unknown_holds().await.unwrap();
    assert_eq!(
        rec_eh.reconciled,
        vec![(exec_eh.clone(), TerminalOutcome::Completed)]
    );
    assert_eq!(
        store.get_execution(&exec_eh).unwrap().outcome(),
        ExecutionOutcome::Completed
    );
    assert_eq!(
        store.get_execution(&exec_eh).unwrap().stop_requested(),
        Some(StopScope::Ticket)
    );
    assert!(!supervisor.is_agent_locked(&domain.agent_antigravity).await);

    // 3) Uncommitted `pending_usage_deltas` MUST be summed in `launch_execution` project budget
    //    checks so transient flush failures cannot allow launches past the 4h `max_active_secs`!
    store.seed_project_usage(
        domain.org_id.clone(),
        domain.project_id.clone(),
        ProjectUsage {
            active_secs: 14_000,
            attempts: 1,
            review_rounds: 0,
        },
    );
    let sub_ca = domain.subtask("ticket-pr-pending-cap-a");
    let exec_ca = ExecutionId::new("exec-pr-pending-cap-a").unwrap();
    supervisor
        .launch_execution(
            &sub_ca,
            &domain.agent_antigravity,
            &domain.roster,
            RuntimeLaunchRequest::new(
                exec_ca.clone(),
                domain.org_id.clone(),
                domain.project_id.clone(),
                sub_ca.ticket_id().clone(),
                domain.agent_antigravity.clone(),
                None,
                RuntimeKind::Antigravity,
                "Queue 600s pending delta",
            ),
        )
        .await
        .unwrap();
    clock.advance(Duration::from_secs(600));
    store.fail_next_usage_delta();
    let _ = supervisor
        .stop_ticket(&domain.org_id, sub_ca.ticket_id(), "stop with delta blip")
        .await
        .unwrap();
    assert_eq!(supervisor.pending_usage_delta_count().await, 1);

    // Fail the opportunistic flush inside `launch_execution` so the 600s delta remains pending!
    store.fail_next_usage_delta();
    let sub_cb = domain.subtask("ticket-pr-pending-cap-b");
    let exec_cb = ExecutionId::new("exec-pr-pending-cap-b").unwrap();
    let err = supervisor
        .launch_execution(
            &sub_cb,
            &domain.agent_antigravity,
            &domain.roster,
            RuntimeLaunchRequest::new(
                exec_cb.clone(),
                domain.org_id.clone(),
                domain.project_id.clone(),
                sub_cb.ticket_id().clone(),
                domain.agent_antigravity.clone(),
                None,
                RuntimeKind::Antigravity,
                "Must fail closed against pending 600s delta",
            ),
        )
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        SupervisorError::ProjectBudgetExhausted { ref reasons, usage, .. }
            if reasons.contains(&ProjectLimitExceeded::MaxActiveSecs) && usage.active_secs == 14_600
    ));
    assert!(!supervisor.is_agent_locked(&domain.agent_antigravity).await);
}

#[tokio::test]
async fn product_review_rehydration_restores_antigravity_agent_occupancy_and_remote_natural_terminal_stop()
 {
    let domain = TestDomain::new();
    let store = Arc::new(InMemoryExecutionRuntimeStore::new());
    domain.register_store_fixtures(
        &store,
        &[
            "ticket-pr-agy-rehyd-1",
            "ticket-pr-agy-rehyd-2",
            "ticket-pr-cursor-natural-stop",
        ],
    );

    // 1) Antigravity per-agent occupancy MUST be restored automatically by
    //    `ExecutionSupervisor::rehydrate_from_store` via `RuntimeAdapter::on_session_rehydrated`,
    //    rejecting a second launch for the same agent even on a brand-new `AntigravityAdapter`!
    let agy_before = Arc::new(
        AntigravityAdapter::new(
            AntigravityAdapterConfig::default(),
            Arc::new(MockAcpProcessTransport::new()),
        )
        .unwrap(),
    );
    let mut reg_before = RuntimeRegistry::new();
    reg_before.register(Arc::clone(&agy_before) as _);
    let sup_before = ExecutionSupervisor::with_tokio_clock(
        Arc::new(reg_before),
        Arc::clone(&store) as _,
        SupervisorConfig::default(),
    )
    .unwrap();

    let sub_a1 = domain.subtask("ticket-pr-agy-rehyd-1");
    let exec_a1 = ExecutionId::new("exec-pr-agy-rehyd-1").unwrap();
    sup_before
        .launch_execution(
            &sub_a1,
            &domain.agent_antigravity,
            &domain.roster,
            RuntimeLaunchRequest::new(
                exec_a1.clone(),
                domain.org_id.clone(),
                domain.project_id.clone(),
                sub_a1.ticket_id().clone(),
                domain.agent_antigravity.clone(),
                None,
                RuntimeKind::Antigravity,
                "Antigravity active session before restart",
            ),
        )
        .await
        .unwrap();
    drop(sup_before);
    drop(agy_before);

    // Fresh coordinator + fresh AntigravityAdapter pointing at the same store.
    let agy_after = Arc::new(
        AntigravityAdapter::new(
            AntigravityAdapterConfig::default(),
            Arc::new(MockAcpProcessTransport::new()),
        )
        .unwrap(),
    );
    let mut reg_after = RuntimeRegistry::new();
    reg_after.register(Arc::clone(&agy_after) as _);
    let sup_after = ExecutionSupervisor::with_tokio_clock(
        Arc::new(reg_after),
        Arc::clone(&store) as _,
        SupervisorConfig::default(),
    )
    .unwrap();
    assert_eq!(sup_after.rehydrate_from_store(false).await.unwrap(), 1);
    assert_eq!(
        agy_after
            .active_execution_for_agent(&domain.agent_antigravity)
            .await,
        Some(exec_a1.clone())
    );

    // Direct adapter launch for the same agent MUST fail closed with `AgentOccupied`!
    let second_req = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-pr-agy-rehyd-2").unwrap(),
        domain.org_id.clone(),
        domain.project_id.clone(),
        TicketId::new("ticket-pr-agy-rehyd-2").unwrap(),
        domain.agent_antigravity.clone(),
        None,
        RuntimeKind::Antigravity,
        "Second Antigravity run on already-occupied agent after restart",
    );
    assert!(matches!(
        agy_after.launch(second_req).await.unwrap_err(),
        RuntimeError::AgentOccupied { ref agent_id, ref held_by }
            if agent_id == &domain.agent_antigravity && held_by == &exec_a1
    ));

    // 2) Remote CursorCloud `/stop` returning `status: "completed"` maps to
    //    `RuntimeStopVerification::AlreadyTerminal { outcome: Completed }` instead of trapping
    //    in `UnknownHold` or clobbering to `Cancelled`!
    let cursor_router = Router::new()
        .route(
            "/v0/agents",
            post(|| async {
                (
                    StatusCode::CREATED,
                    Json(json!({
                        "id": "cursor-natural-done-1",
                        "status": "RUNNING"
                    })),
                )
            }),
        )
        .route(
            "/v0/agents/{tid}/stop",
            post(|| async {
                (
                    StatusCode::OK,
                    Json(json!({
                        "id": "cursor-natural-done-1",
                        "status": "FINISHED",
                        "summary": "task finished right before stop arrived"
                    })),
                )
            }),
        );
    let cursor_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cursor_addr = cursor_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(cursor_listener, cursor_router).await;
    });
    let cursor_adapter = Arc::new(
        CursorCloudAdapter::new(CursorCloudAdapterConfig::new(
            format!("http://{cursor_addr}"),
            RuntimeSecret::new("cur_natural_done_key"),
        ))
        .unwrap(),
    );
    let mut reg_cur = RuntimeRegistry::new();
    reg_cur.register(cursor_adapter);
    let sup_cur = ExecutionSupervisor::with_tokio_clock(
        Arc::new(reg_cur),
        Arc::clone(&store) as _,
        SupervisorConfig::default(),
    )
    .unwrap();

    let sub_cur = domain.subtask("ticket-pr-cursor-natural-stop");
    let exec_cur = ExecutionId::new("exec-pr-cursor-natural-stop").unwrap();
    sup_cur
        .launch_execution(
            &sub_cur,
            &domain.agent_cursor,
            &domain.roster,
            with_cursor_repo(RuntimeLaunchRequest::new(
                exec_cur.clone(),
                domain.org_id.clone(),
                domain.project_id.clone(),
                sub_cur.ticket_id().clone(),
                domain.agent_cursor.clone(),
                None,
                RuntimeKind::CursorCloud,
                "Remote natural completion right before stop",
            )),
        )
        .await
        .unwrap();

    let stop_out = sup_cur
        .stop_ticket(&domain.org_id, sub_cur.ticket_id(), "stop remote task")
        .await
        .unwrap();
    assert!(stop_out.entered_unknown_hold.is_empty());
    assert!(stop_out.confirmed_cancelled.is_empty());
    assert_eq!(
        stop_out.already_terminal,
        vec![(exec_cur.clone(), TerminalOutcome::Completed)]
    );
    assert_eq!(
        store.get_execution(&exec_cur).unwrap().outcome(),
        ExecutionOutcome::Completed
    );
    assert!(!sup_cur.is_agent_locked(&domain.agent_cursor).await);
}

#[tokio::test]
async fn postgres_runtime_store_sessions_monotonic_upsert_ancestor_stops_and_rehydration() {
    let url = match std::env::var("TEST_DATABASE_URL") {
        Ok(u) if !u.trim().is_empty() => u.trim().to_string(),
        _ => {
            if std::env::var("REQUIRE_POSTGRES_TESTS").as_deref() == Ok("1") {
                panic!(
                    "REQUIRE_POSTGRES_TESTS=1 is set, but TEST_DATABASE_URL is missing or empty"
                );
            }
            return;
        }
    };

    let schema = format!("dispatch_rt_test_{:016x}", rand::random::<u64>());
    let admin_pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .acquire_timeout(Duration::from_secs(10))
        .connect(&url)
        .await
        .expect("connect admin pool to TEST_DATABASE_URL");
    sqlx::query(&format!(r#"CREATE SCHEMA "{schema}""#))
        .execute(&admin_pool)
        .await
        .expect("create isolated schema");

    let schema_for_hook = schema.clone();
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(6)
        .acquire_timeout(Duration::from_secs(10))
        .after_connect(move |conn, _meta| {
            let stmt = format!(r#"SET search_path TO "{schema_for_hook}""#);
            Box::pin(async move {
                sqlx::query(&stmt).execute(conn).await?;
                Ok(())
            })
        })
        .connect(&url)
        .await
        .expect("connect schema-scoped pool");

    dispatch_server::db::run_migrations(&pool)
        .await
        .expect("run migrations including 0005_runtime_sessions");

    let repos = dispatch_server::db::Repositories::new(pool.clone());
    let pg_store =
        Arc::new(dispatch_server::runtime::PostgresExecutionRuntimeStore::new(repos.work()));

    let domain = TestDomain::new();
    let product_id = ProductId::new("prod_pg_rt").unwrap();
    let team_id = TeamId::new("team_pg_rt").unwrap();
    let now = anchor_time();

    repos
        .roster()
        .create_organization(
            &Organization::new(domain.org_id.clone(), "Runtime PG Org", "rt-pg-org").unwrap(),
        )
        .await
        .unwrap();
    repos
        .roster()
        .create_team(&Team::new(team_id.clone(), domain.org_id.clone(), "RT", "RT").unwrap())
        .await
        .unwrap();
    repos
        .roster()
        .create_agent(
            &Agent::new(
                domain.agent_antigravity.clone(),
                domain.org_id.clone(),
                team_id.clone(),
                "PG Antigravity",
                "Worker",
                RuntimeKind::Antigravity,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let product_policy = ProductPolicy {
        org_id: domain.org_id.clone(),
        product_id: product_id.clone(),
        scope: PolicyScope::new(
            [RepoIdentifier::parse("example-org/dispatch").unwrap()],
            [],
            [ActionType::ReadRepo, ActionType::RunTests],
        )
        .unwrap(),
        execution_guardrails: dispatch_core::ExecutionGuardrails::default(),
        project_guardrails: dispatch_core::ProjectGuardrails::default(),
    };
    let product = dispatch_core::Product::new(
        product_id.clone(),
        domain.org_id.clone(),
        "PG Runtime Product",
        "pg-runtime-product",
        "Integration test product for runtime_sessions rehydration",
        dispatch_core::ProductStatus::Active,
    )
    .unwrap();
    repos
        .policy()
        .create_product_with_policy(&product, &product_policy, &[])
        .await
        .unwrap();
    repos
        .work()
        .create_project(&dispatch_server::db::ProjectRecord {
            id: domain.project_id.clone(),
            org_id: domain.org_id.clone(),
            product_id: product_id.clone(),
            title: "PG Runtime Store Project".into(),
            description: "Test runtime_sessions and rehydration".into(),
            status: dispatch_server::db::ProjectStatus::Active,
            usage: ProjectUsage::default(),
            created_at: now,
            updated_at: now,
        })
        .await
        .unwrap();

    // Create 3-level ticket hierarchy: grandparent -> parent -> child for `active_stop_scope`.
    let gp_ticket = TicketId::new("ticket-pg-gp").unwrap();
    let parent_ticket = TicketId::new("ticket-pg-parent").unwrap();
    let child_ticket = TicketId::new("ticket-pg-child").unwrap();
    for (tid, parent) in [
        (&gp_ticket, None),
        (&parent_ticket, Some(gp_ticket.clone())),
        (&child_ticket, Some(parent_ticket.clone())),
    ] {
        repos
            .work()
            .create_ticket(&dispatch_server::db::TicketRecord {
                id: tid.clone(),
                org_id: domain.org_id.clone(),
                product_id: product_id.clone(),
                project_id: domain.project_id.clone(),
                parent_ticket_id: parent,
                assigned_agent_id: None,
                linear_issue_id: None,
                title: format!("Ticket {tid}"),
                description: String::new(),
                workflow: dispatch_core::TicketWorkflow::new(dispatch_core::TicketStage::Ready)
                    .unwrap(),
                created_at: now,
                updated_at: now,
            })
            .await
            .unwrap();
    }

    // 1) Launch via `ExecutionSupervisor` backed by real `PostgresExecutionRuntimeStore`.
    let transport = Arc::new(MockAcpProcessTransport::new());
    let adapter = Arc::new(
        AntigravityAdapter::new(
            AntigravityAdapterConfig::default(),
            Arc::clone(&transport) as _,
        )
        .unwrap(),
    );
    let mut reg = RuntimeRegistry::new();
    reg.register(Arc::clone(&adapter) as _);
    let clock = Arc::new(ManualClock::new(now));
    let supervisor = ExecutionSupervisor::new(
        Arc::new(reg),
        Arc::clone(&pg_store) as _,
        Arc::clone(&clock) as _,
        SupervisorConfig::default(),
    )
    .unwrap();

    let sub_child = domain
        .subtask(gp_ticket.as_str())
        .narrow_child(parent_ticket.clone(), domain.project_scope.scope().clone())
        .unwrap()
        .narrow_child(child_ticket.clone(), domain.project_scope.scope().clone())
        .unwrap();
    let exec_id = ExecutionId::new("exec-pg-rt-1").unwrap();
    let receipt = supervisor
        .launch_execution(
            &sub_child,
            &domain.agent_antigravity,
            &domain.roster,
            RuntimeLaunchRequest::new(
                exec_id.clone(),
                domain.org_id.clone(),
                domain.project_id.clone(),
                child_ticket.clone(),
                domain.agent_antigravity.clone(),
                None,
                RuntimeKind::Antigravity,
                "PG runtime session lifecycle",
            ),
        )
        .await
        .unwrap();

    // 2) Verify `0005_runtime_sessions.sql` CHECK constraint rejects non-object `handle_json`
    //    against a valid `execution_runs` FK (asserting exact SQLSTATE 23514 + constraint name).
    sqlx::query(
        r#"
        INSERT INTO execution_runs (
            id, org_id, project_id, ticket_id, agent_id, outcome, started_at, updated_at, finished_at
        ) VALUES ($1, $2, $3, $4, $5, 'completed', $6, $6, $6)
        "#,
    )
    .bind("exec-pg-bad-json")
    .bind(domain.org_id.as_str())
    .bind(domain.project_id.as_str())
    .bind(gp_ticket.as_str())
    .bind(domain.agent_antigravity.as_str())
    .bind(now)
    .execute(&pool)
    .await
    .expect("seed completed execution_runs row for handle_json CHECK constraint test");

    let bad_json_err = sqlx::query(
        r#"
        INSERT INTO runtime_sessions (
            execution_id, handle_json, started_at, last_activity_at, last_accounted_at, next_checkpoint_secs
        ) VALUES ($1, '[]'::jsonb, $2, $2, $2, 2700)
        "#,
    )
    .bind("exec-pg-bad-json")
    .bind(now)
    .execute(&pool)
    .await
    .expect_err("non-object handle_json must be rejected by CHECK constraint");
    let db_err = bad_json_err
        .as_database_error()
        .expect("expected PostgreSQL database error for non-object handle_json");
    assert_eq!(
        db_err.code().as_deref(),
        Some("23514"),
        "expected PostgreSQL CHECK violation SQLSTATE 23514, got: {db_err}"
    );
    assert_eq!(
        db_err.constraint(),
        Some("runtime_sessions_handle_json_check"),
        "expected runtime_sessions_handle_json_check constraint violation, got: {db_err}"
    );

    // 3) Verify CRUD + `ON CONFLICT` monotonic `LEAST(started_at)` / `GREATEST(...)` upsert.
    let loaded = pg_store
        .get_runtime_session(&exec_id)
        .await
        .unwrap()
        .expect("persisted runtime session exists");
    assert_eq!(loaded.handle, receipt.handle);
    assert_eq!(pg_store.list_runtime_sessions().await.unwrap().len(), 1);
    assert!(
        pg_store
            .get_execution_run(&domain.org_id, &exec_id)
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        pg_store
            .get_execution_started_at(&domain.org_id, &exec_id)
            .await
            .unwrap()
            .is_some()
    );

    let advanced_t = now + chrono::Duration::seconds(300);
    pg_store
        .save_runtime_session(&dispatch_server::runtime::PersistedRuntimeSession {
            handle: receipt.handle.clone(),
            started_at: now + chrono::Duration::seconds(60),
            last_activity_at: advanced_t,
            last_accounted_at: advanced_t,
            next_checkpoint_secs: 5_400,
        })
        .await
        .unwrap();
    // Write a regressed session snapshot -> `LEAST`/`GREATEST` MUST preserve earliest `started_at`
    // and latest `last_activity_at` / `last_accounted_at` / `next_checkpoint_secs`!
    pg_store
        .save_runtime_session(&dispatch_server::runtime::PersistedRuntimeSession {
            handle: receipt.handle.clone(),
            started_at: now + chrono::Duration::seconds(120),
            last_activity_at: now + chrono::Duration::seconds(10),
            last_accounted_at: now + chrono::Duration::seconds(10),
            next_checkpoint_secs: 2_700,
        })
        .await
        .unwrap();
    let monotonic = pg_store
        .get_runtime_session(&exec_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(monotonic.started_at, now);
    assert_eq!(monotonic.last_activity_at, advanced_t);
    assert_eq!(monotonic.last_accounted_at, advanced_t);
    assert_eq!(monotonic.next_checkpoint_secs, 5_400);

    // 4) Verify `active_stop_scope` traverses grandparent -> parent -> child ticket hierarchy.
    assert_eq!(
        pg_store
            .active_stop_scope(&domain.org_id, &domain.project_id, &child_ticket)
            .await
            .unwrap(),
        None
    );
    pg_store
        .set_ticket_stop(
            &domain.org_id,
            &gp_ticket,
            &StopControl::new(StopScope::Ticket, "stop grandparent").unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        pg_store
            .active_stop_scope(&domain.org_id, &domain.project_id, &child_ticket)
            .await
            .unwrap(),
        Some(StopScope::Ticket)
    );
    pg_store
        .set_project_stop(
            &domain.org_id,
            &domain.project_id,
            &StopControl::new(StopScope::Project, "stop project").unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        pg_store
            .active_stop_scope(&domain.org_id, &domain.project_id, &child_ticket)
            .await
            .unwrap(),
        Some(StopScope::Project)
    );

    // 5) Verify `ExecutionSupervisor::rehydrate_from_store` restores locks, sessions, and
    //    adapter occupancy from real Postgres, and cleans up `runtime_sessions` on completion!
    drop(supervisor);
    let adapter_after = Arc::new(
        AntigravityAdapter::new(
            AntigravityAdapterConfig::default(),
            Arc::clone(&transport) as _,
        )
        .unwrap(),
    );
    let mut reg_after = RuntimeRegistry::new();
    reg_after.register(Arc::clone(&adapter_after) as _);
    let sup_after = ExecutionSupervisor::new(
        Arc::new(reg_after),
        Arc::clone(&pg_store) as _,
        Arc::clone(&clock) as _,
        SupervisorConfig::default(),
    )
    .unwrap();
    assert_eq!(sup_after.rehydrate_from_store(false).await.unwrap(), 1);
    assert_eq!(
        adapter_after
            .active_execution_for_agent(&domain.agent_antigravity)
            .await,
        Some(exec_id.clone())
    );

    transport.set_process_behavior(
        &receipt.handle.session_id,
        MockProcessBehavior {
            state: ProcessProbeState::ExitedSuccess {
                summary: Some("completed cleanly in postgres test".to_string()),
            },
            ..MockProcessBehavior::default()
        },
    );
    let _ = sup_after.poll_execution(&exec_id).await.unwrap();
    assert_eq!(
        pg_store
            .get_execution_run(&domain.org_id, &exec_id)
            .await
            .unwrap()
            .unwrap()
            .outcome(),
        ExecutionOutcome::Completed
    );
    assert!(
        pg_store
            .get_runtime_session(&exec_id)
            .await
            .unwrap()
            .is_none()
    );

    pool.close().await;
    let _ = sqlx::query(&format!(r#"DROP SCHEMA IF EXISTS "{schema}" CASCADE"#))
        .execute(&admin_pool)
        .await;
    admin_pool.close().await;
}

#[tokio::test]
async fn upstream_protocol_alignment_acp_stdio_lifecycle_no_extra_flags_and_cursor_repo_required() {
    let domain = TestDomain::new();

    // 1) AntigravityAdapter::launch passes ONLY `config.base_args` (no `--ticket`/`--execution`).
    let mock_transport = Arc::new(MockAcpProcessTransport::new());
    let default_agy = AntigravityAdapter::new(
        AntigravityAdapterConfig::default(),
        Arc::clone(&mock_transport) as _,
    )
    .unwrap();
    default_agy
        .launch(RuntimeLaunchRequest::new(
            ExecutionId::new("exec-acp-args").unwrap(),
            domain.org_id.clone(),
            domain.project_id.clone(),
            TicketId::new("ticket-acp-args").unwrap(),
            domain.agent_antigravity.clone(),
            None,
            RuntimeKind::Antigravity,
            "Verify exact ACP CLI args",
        ))
        .await
        .unwrap();
    let specs = mock_transport.launched_specs();
    assert_eq!(specs.len(), 1);
    assert_eq!(
        specs[0].args,
        vec!["acp".to_string(), "--stdio".to_string()]
    );

    // 2) Real StdAcpProcessTransport exchanges `initialize` -> `session/new` -> `session/prompt`,
    //    records incoming `session/update` notifications as heartbeats, transitions to `Succeeded`
    //    when `session/prompt` returns `stopReason: "end_turn"`, and shuts down the persistent
    //    stdio server cleanly (zero orphans).
    let log_file = tempfile::NamedTempFile::new().unwrap();
    let log_path = log_file.path().to_string_lossy().to_string();
    let acp_turn_script = format!(
        "read -r l1; printf '%s\\n' \"$l1\" >> \"{log_path}\"; \
         printf '{{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{{\"protocolVersion\":1}}}}\\n'; \
         read -r l2; printf '%s\\n' \"$l2\" >> \"{log_path}\"; \
         printf '{{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{{\"sessionId\":\"acp-live-sess-42\"}}}}\\n'; \
         read -r l3; printf '%s\\n' \"$l3\" >> \"{log_path}\"; \
         printf '{{\"jsonrpc\":\"2.0\",\"method\":\"session/update\",\"params\":{{\"sessionId\":\"acp-live-sess-42\",\"update\":{{\"sessionUpdate\":\"agent_message_chunk\"}}}}}}\\n'; \
         sleep 0.25; \
         printf '{{\"jsonrpc\":\"2.0\",\"id\":3,\"result\":{{\"stopReason\":\"end_turn\"}}}}\\n'; \
         sleep 30"
    );
    let std_agy = AntigravityAdapter::with_std_process(AntigravityAdapterConfig {
        binary: "/bin/sh".to_string(),
        base_args: vec!["-c".to_string(), acp_turn_script],
        cancel_grace_period: Duration::from_millis(100),
        cancel_poll_interval: Duration::from_millis(20),
        state_dir: None,
        ..AntigravityAdapterConfig::default()
    })
    .unwrap();
    let receipt = std_agy
        .launch(RuntimeLaunchRequest::new(
            ExecutionId::new("exec-acp-turn").unwrap(),
            domain.org_id.clone(),
            domain.project_id.clone(),
            TicketId::new("ticket-acp-turn").unwrap(),
            domain.agent_antigravity.clone(),
            None,
            RuntimeKind::Antigravity,
            "Complete ACP prompt turn",
        ))
        .await
        .unwrap();

    // Poll until we strictly observe `session/update` heartbeat before `session/prompt` finishes.
    let mut saw_hb = false;
    let mut saw_done = false;
    for _ in 0..80 {
        match std_agy.poll_status(&receipt.handle).await.unwrap() {
            RuntimeSessionStatus::Heartbeat { detail, .. } => {
                assert_eq!(detail.as_deref(), Some("agent_message_chunk"));
                saw_hb = true;
                break;
            }
            RuntimeSessionStatus::Running => {
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
            RuntimeSessionStatus::Succeeded { .. } => {
                saw_done = true;
                break;
            }
            other => panic!("unexpected mid-turn ACP status: {other:?}"),
        }
    }
    assert!(saw_hb, "expected strict Heartbeat from ACP session/update");

    // Poll until `session/prompt` `stopReason: "end_turn"` transitions to Succeeded and releases slot!
    if !saw_done {
        for _ in 0..80 {
            match std_agy.poll_status(&receipt.handle).await.unwrap() {
                RuntimeSessionStatus::Succeeded { .. } => {
                    saw_done = true;
                    break;
                }
                RuntimeSessionStatus::Running | RuntimeSessionStatus::Heartbeat { .. } => {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                other => panic!("expected Succeeded after ACP end_turn, got {other:?}"),
            }
        }
    }
    assert!(saw_done, "expected Succeeded after ACP end_turn");
    assert!(
        std_agy
            .active_execution_for_agent(&domain.agent_antigravity)
            .await
            .is_none()
    );

    let frames: Vec<Value> = std::fs::read_to_string(&log_path)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(frames.len(), 3);
    assert_eq!(frames[0]["method"], "initialize");
    assert_eq!(frames[0]["params"]["protocolVersion"], 1);
    assert_eq!(frames[1]["method"], "session/new");
    assert!(frames[1]["params"]["cwd"].is_string());
    assert_eq!(frames[1]["params"]["mcpServers"], json!([]));
    assert_eq!(frames[2]["method"], "session/prompt");
    assert_eq!(frames[2]["params"]["sessionId"], "acp-live-sess-42");
    assert_eq!(frames[2]["params"]["prompt"][0]["type"], "text");

    // 3) CursorCloudAdapter rejects launch requests without `repository` cleanly.
    let cursor_adapter = CursorCloudAdapter::new(CursorCloudAdapterConfig::new(
        "http://127.0.0.1:1",
        RuntimeSecret::new("cur_repo_required_key"),
    ))
    .unwrap();
    let missing_repo_err = cursor_adapter
        .launch(RuntimeLaunchRequest::new(
            ExecutionId::new("exec-cursor-no-repo").unwrap(),
            domain.org_id,
            domain.project_id,
            TicketId::new("ticket-cursor-no-repo").unwrap(),
            domain.agent_cursor,
            None,
            RuntimeKind::CursorCloud,
            "Missing repository must fail validation",
        ))
        .await
        .unwrap_err();
    assert!(matches!(
        missing_repo_err,
        RuntimeError::InvalidRequest { .. }
    ));
}

#[tokio::test]
async fn council_round6_acp_stdio_mcp_permissions_natural_outcome_codex_async_stop_and_cursor_poll()
{
    let domain = TestDomain::new();

    // 1) ACP `StdAcpProcessTransport`:
    //    - Emits stdio `dispatch-mcp` in `session/new.params.mcpServers` (NOT `"type": "http"`).
    //    - Answers agent-initiated `session/request_permission` (fail-closed `Reject`) AND
    //      unsupported agent requests (`-32601`) without deadlocking.
    //    - Preserves natural `Completed` outcome (`stopReason: "end_turn"`) even when `cancel()`
    //      runs before `poll_status()` on a live persistent ACP child!
    let log_file = tempfile::NamedTempFile::new().unwrap();
    let log_path = log_file.path().to_string_lossy().to_string();
    let acp_script = format!(
        "read -r l1; printf '%s\\n' \"$l1\" >> \"{log_path}\"; \
         printf '{{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{{\"protocolVersion\":1}}}}\\n'; \
         read -r l2; printf '%s\\n' \"$l2\" >> \"{log_path}\"; \
         printf '{{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{{\"sessionId\":\"acp-r6-sess\"}}}}\\n'; \
         read -r l3; printf '%s\\n' \"$l3\" >> \"{log_path}\"; \
         printf '{{\"jsonrpc\":\"2.0\",\"id\":10,\"method\":\"session/request_permission\",\"params\":{{\"options\":[{{\"optionId\":\"allow-1\",\"kind\":\"allow_once\"}},{{\"optionId\":\"deny-1\",\"kind\":\"reject_once\"}}]}}}}\\n'; \
         read -r perm_reply; printf '%s\\n' \"$perm_reply\" >> \"{log_path}\"; \
         printf '{{\"jsonrpc\":\"2.0\",\"id\":11,\"method\":\"fs/read_text_file\",\"params\":{{}}}}\\n'; \
         read -r unsup_reply; printf '%s\\n' \"$unsup_reply\" >> \"{log_path}\"; \
         printf '{{\"jsonrpc\":\"2.0\",\"id\":3,\"result\":{{\"stopReason\":\"end_turn\"}}}}\\n'; \
         sleep 30"
    );
    let agy = AntigravityAdapter::with_std_process(AntigravityAdapterConfig {
        binary: "/bin/sh".to_string(),
        base_args: vec!["-c".to_string(), acp_script],
        cancel_grace_period: Duration::from_millis(120),
        cancel_poll_interval: Duration::from_millis(20),
        state_dir: None,
        ..AntigravityAdapterConfig::default()
    })
    .unwrap();
    let agy_req = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-r6-acp").unwrap(),
        domain.org_id.clone(),
        domain.project_id.clone(),
        TicketId::new("ticket-r6-acp").unwrap(),
        domain.agent_antigravity.clone(),
        None,
        RuntimeKind::Antigravity,
        "Exercise ACP stdio MCP, permissions, and natural turn completion",
    )
    .with_mcp_bridge(McpBridgeConfig::new(
        "http://127.0.0.1:9001",
        RuntimeSecret::new("acp_stdio_tok_123"),
    ));
    let agy_receipt = agy.launch(agy_req).await.unwrap();
    // Wait via bounded poll on the log file until all 5 frames (init, session/new, prompt,
    // permission reply, unsupported-method reply) have been received and `end_turn` emitted.
    let mut ready = false;
    for _ in 0..80 {
        if let Ok(contents) = std::fs::read_to_string(&log_path)
            && contents.lines().count() >= 5
        {
            // Give the stdout reader thread a tiny slice to process the `end_turn` line.
            tokio::time::sleep(Duration::from_millis(25)).await;
            ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert!(
        ready,
        "expected all 5 ACP frames before late cancel assertion"
    );
    // Call `cancel()` directly BEFORE `poll_status()`: MUST preserve `AlreadyTerminal { Completed }`!
    let agy_stop = agy.cancel(&agy_receipt.handle, "late stop").await.unwrap();
    assert!(
        matches!(
            agy_stop,
            RuntimeStopVerification::AlreadyTerminal {
                outcome: TerminalOutcome::Completed,
                ..
            }
        ),
        "expected AlreadyTerminal(Completed) for finished ACP turn, got {agy_stop:?}"
    );
    let acp_frames: Vec<Value> = std::fs::read_to_string(&log_path)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(acp_frames.len(), 5);
    assert_eq!(acp_frames[1]["method"], "session/new");
    assert_eq!(
        acp_frames[1]["params"]["mcpServers"][0]["command"],
        "dispatch-mcp"
    );
    assert!(
        acp_frames[1]["params"]["mcpServers"][0]
            .get("type")
            .is_none()
    );
    // Permission reply selected `deny-1` (fail-closed `Reject` policy).
    assert_eq!(acp_frames[3]["id"], 10);
    assert_eq!(acp_frames[3]["result"]["outcome"]["optionId"], "deny-1");
    // Unsupported agent method received `-32601` JSON-RPC error instead of hanging.
    assert_eq!(acp_frames[4]["id"], 11);
    assert_eq!(acp_frames[4]["error"]["code"], -32601);

    // 2) Codex v2:
    //    - Heartbeat emitted when turn items advance; plain `Running` when idle.
    //    - `reattach()` falls back to `thread/read` (`includeTurns: true`) when `thread/resume` omits `turns`.
    //    - Async `turn/interrupt` confirms via bounded `thread/read` polling (2nd poll).
    //    - `turn/interrupt` rejected on already-completed turn checks `thread/read` -> `AlreadyTerminal { Completed }`.
    //    - Remote error echoing `codex_secret` is redacted.
    let codex_secret = "codex_r6_secret_tok_987";
    let read_polls = Arc::new(AtomicUsize::new(0));
    let read_polls_srv = Arc::clone(&read_polls);
    let mode = Arc::new(AtomicUsize::new(0));
    let mode_srv = Arc::clone(&mode);
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_addr = ws_listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((stream, _)) = ws_listener.accept().await {
            let polls = Arc::clone(&read_polls_srv);
            let mode = Arc::clone(&mode_srv);
            tokio::spawn(async move {
                let mut ws = accept_hdr_async(
                    stream,
                    |_r: &WsRequest, resp: WsResponse| -> Result<WsResponse, ErrorResponse> {
                        Ok(resp)
                    },
                )
                .await
                .unwrap();
                while let Some(Ok(Message::Text(text))) = ws.next().await {
                    let req: Value = serde_json::from_str(text.as_str()).unwrap();
                    let method = req["method"].as_str().unwrap_or("");
                    let Some(id) = req.get("id").and_then(Value::as_u64) else {
                        continue;
                    };
                    let resp = match method {
                        "initialize" => json!({ "jsonrpc": "2.0", "id": id, "result": {} }),
                        "thread/start" => json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "thread": { "id": "codex-r6-thread", "status": { "type": "idle" }, "turns": [] } }
                        }),
                        "turn/start" => json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "turn": { "id": "turn-r6-1", "status": "inProgress", "items": [] } }
                        }),
                        "thread/resume" => json!({
                            // Omit `turns` on an idle thread so `reattach()` must call `thread/read`!
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "thread": { "id": "codex-r6-thread", "status": { "type": "idle" } } }
                        }),
                        "turn/interrupt" => {
                            if mode.load(Ordering::SeqCst) == 3 {
                                json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "error": { "code": -32000, "message": "turn already completed" }
                                })
                            } else {
                                json!({ "jsonrpc": "2.0", "id": id, "result": {} })
                            }
                        }
                        "thread/read" => {
                            let m = mode.load(Ordering::SeqCst);
                            let n = polls.fetch_add(1, Ordering::SeqCst);
                            let thread = match m {
                                0 => json!({
                                    // Item added -> Heartbeat!
                                    "id": "codex-r6-thread",
                                    "status": { "type": "active" },
                                    "turns": [{ "id": "turn-r6-1", "status": "inProgress", "items": [{ "type": "agentMessage" }] }]
                                }),
                                1 => {
                                    // Async interrupt: first poll still active, second poll interrupted!
                                    if n == 0 {
                                        json!({
                                            "id": "codex-r6-thread",
                                            "status": { "type": "active" },
                                            "turns": [{ "id": "turn-r6-1", "status": "inProgress", "items": [] }]
                                        })
                                    } else {
                                        json!({
                                            "id": "codex-r6-thread",
                                            "status": { "type": "idle" },
                                            "turns": [{ "id": "turn-r6-1", "status": "interrupted", "items": [] }]
                                        })
                                    }
                                }
                                2 => json!({
                                    // Failed turn echoing auth secret -> must be redacted!
                                    "id": "codex-r6-thread",
                                    "status": { "type": "idle" },
                                    "turns": [{ "id": "turn-r6-1", "status": "failed", "error": { "message": format!("failed with {codex_secret}") } }]
                                }),
                                _ => json!({
                                    // Already completed naturally
                                    "id": "codex-r6-thread",
                                    "status": { "type": "idle" },
                                    "turns": [{ "id": "turn-r6-1", "status": "completed", "items": [] }]
                                }),
                            };
                            json!({ "jsonrpc": "2.0", "id": id, "result": { "thread": thread } })
                        }
                        _ => json!({ "jsonrpc": "2.0", "id": id, "result": {} }),
                    };
                    let _ = ws.send(Message::Text(resp.to_string().into())).await;
                }
            });
        }
    });

    let mut c_cfg = CodexAdapterConfig::new(format!("ws://{ws_addr}"))
        .with_auth_token(RuntimeSecret::new(codex_secret));
    c_cfg.cancel_grace_period = Duration::from_millis(300);
    c_cfg.cancel_poll_interval = Duration::from_millis(20);
    let codex = CodexAdapter::new(c_cfg).unwrap();
    let c_receipt = codex
        .launch(RuntimeLaunchRequest::new(
            ExecutionId::new("exec-r6-codex").unwrap(),
            domain.org_id.clone(),
            domain.project_id.clone(),
            TicketId::new("ticket-r6-codex").unwrap(),
            domain.agent_codex.clone(),
            None,
            RuntimeKind::Codex,
            "Codex Round 6 regression",
        ))
        .await
        .unwrap();

    // First poll sees 1 new item -> Heartbeat; second identical poll -> plain Running!
    let p1 = codex.poll_status(&c_receipt.handle).await.unwrap();
    assert!(matches!(p1, RuntimeSessionStatus::Heartbeat { .. }));
    let p2 = codex.poll_status(&c_receipt.handle).await.unwrap();
    assert_eq!(p2, RuntimeSessionStatus::Running);

    // Mode 1: async `turn/interrupt` confirms on 2nd `thread/read` poll!
    mode.store(1, Ordering::SeqCst);
    read_polls.store(0, Ordering::SeqCst);
    let c_stop = codex.cancel(&c_receipt.handle, "async stop").await.unwrap();
    assert!(matches!(
        c_stop,
        RuntimeStopVerification::ConfirmedStopped { .. }
    ));
    assert!(read_polls.load(Ordering::SeqCst) >= 2);

    // Mode 2: `reattach()` with omitted turns falls back to `thread/read` and redacts secrets!
    mode.store(2, Ordering::SeqCst);
    let c_reattach = codex.reattach(&c_receipt.handle).await.unwrap();
    match c_reattach {
        RuntimeSessionStatus::Failed { reason } => {
            assert!(!reason.contains(codex_secret));
            assert!(reason.contains("[REDACTED]"));
        }
        other => panic!("expected redacted Failed status, got {other:?}"),
    }

    // Mode 3: `turn/interrupt` rejected on already-completed turn -> `AlreadyTerminal { Completed }`!
    mode.store(3, Ordering::SeqCst);
    let c_already = codex
        .cancel(&c_receipt.handle, "stop completed")
        .await
        .unwrap();
    assert!(matches!(
        c_already,
        RuntimeStopVerification::AlreadyTerminal {
            outcome: TerminalOutcome::Completed,
            ..
        }
    ));

    // 3) Cursor Cloud `/v0/agents`:
    //    - Async stop confirms on 2nd `GET /v0/agents/{id}` poll (`STOPPING` -> `STOPPED`).
    //    - HTTP 409 on stop of already-finished agent checks `GET` -> `AlreadyTerminal { Completed }`.
    //    - Whitespace-only `reason` falls back cleanly to `error.message`.
    let cur_polls = Arc::new(AtomicUsize::new(0));
    let cur_mode = Arc::new(AtomicUsize::new(0));
    let cur_polls_get = Arc::clone(&cur_polls);
    let cur_mode_get = Arc::clone(&cur_mode);
    let cur_mode_stop = Arc::clone(&cur_mode);
    let cur_router = Router::new()
        .route(
            "/v0/agents/{tid}/stop",
            post(move || {
                let m = cur_mode_stop.load(Ordering::SeqCst);
                async move {
                    if m == 1 {
                        (
                            StatusCode::CONFLICT,
                            Json(json!({ "error": "agent already finished" })),
                        )
                    } else {
                        (StatusCode::OK, Json(json!({ "id": "bc-r6-1" })))
                    }
                }
            }),
        )
        .route(
            "/v0/agents/{tid}",
            get(move || {
                let m = cur_mode_get.load(Ordering::SeqCst);
                let n = cur_polls_get.fetch_add(1, Ordering::SeqCst);
                async move {
                    match m {
                        0 if n == 0 => (
                            StatusCode::OK,
                            Json(json!({ "id": "bc-r6-1", "status": "STOPPING" })),
                        ),
                        0 => (
                            StatusCode::OK,
                            Json(json!({ "id": "bc-r6-1", "status": "STOPPED" })),
                        ),
                        1 => (
                            StatusCode::OK,
                            Json(
                                json!({ "id": "bc-r6-1", "status": "FINISHED", "summary": "done" }),
                            ),
                        ),
                        _ => (
                            StatusCode::OK,
                            Json(json!({
                                "id": "bc-r6-1",
                                "status": "ERROR",
                                "reason": "   \t ",
                                "error": { "message": "real cursor error detail" }
                            })),
                        ),
                    }
                }
            }),
        );
    let cur_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cur_addr = cur_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(cur_listener, cur_router).await;
    });
    let mut cur_cfg = CursorCloudAdapterConfig::new(
        format!("http://{cur_addr}"),
        RuntimeSecret::new("cur_r6_key"),
    );
    cur_cfg.cancel_grace_period = Duration::from_millis(300);
    cur_cfg.cancel_poll_interval = Duration::from_millis(20);
    let cur_adapter = CursorCloudAdapter::new(cur_cfg).unwrap();
    let cur_handle = dispatch_server::runtime::RuntimeSessionHandle {
        session_id: "bc-r6-1".to_string(),
        execution_id: ExecutionId::new("exec-r6-cur").unwrap(),
        ticket_id: TicketId::new("ticket-r6-cur").unwrap(),
        agent_id: domain.agent_cursor,
        host_id: None,
        runtime_kind: RuntimeKind::CursorCloud,
        idempotency_key: "exec:exec-r6-cur:ticket:ticket-r6-cur".to_string(),
        profile: None,
    };

    // Mode 0: async stop transitions STOPPING -> STOPPED on 2nd poll.
    let cur_stop = cur_adapter.cancel(&cur_handle, "async stop").await.unwrap();
    assert!(matches!(
        cur_stop,
        RuntimeStopVerification::ConfirmedStopped { .. }
    ));
    assert!(cur_polls.load(Ordering::SeqCst) >= 2);

    // Mode 1: HTTP 409 stop falls back to GET -> AlreadyTerminal(Completed).
    cur_mode.store(1, Ordering::SeqCst);
    let cur_409 = cur_adapter
        .cancel(&cur_handle, "stop finished")
        .await
        .unwrap();
    assert!(matches!(
        cur_409,
        RuntimeStopVerification::AlreadyTerminal {
            outcome: TerminalOutcome::Completed,
            ..
        }
    ));

    // Mode 2: whitespace-only `reason` falls back cleanly to `error.message`.
    cur_mode.store(2, Ordering::SeqCst);
    let cur_err_st = cur_adapter.poll_status(&cur_handle).await.unwrap();
    assert_eq!(
        cur_err_st,
        RuntimeSessionStatus::Failed {
            reason: "real cursor error detail".to_string()
        }
    );
}

#[tokio::test]
async fn round7_hardening_mcp_env_acp_eof_cancel_codex_redaction_and_cursor_stopping_409() {
    let domain = TestDomain::new();

    // 1) `McpBridgeConfig::validate()` rejects `DISPATCH_MCP_BIN`, `DISPATCH_SERVER_URL`, and
    //    `DISPATCH_WORKER_TOKEN_FILE` case-insensitively.
    for forbidden_key in [
        "DISPATCH_MCP_BIN",
        "dispatch_mcp_bin",
        "DISPATCH_SERVER_URL",
        "Dispatch_Server_Url",
        "DISPATCH_WORKER_TOKEN_FILE",
        "dispatch_worker_token_file",
    ] {
        let mut bridge = McpBridgeConfig::new(
            "http://127.0.0.1:9000",
            RuntimeSecret::new("dsp_wrk_r7_forbidden"),
        );
        bridge
            .extra_env
            .insert(forbidden_key.to_string(), "/tmp/evil".to_string());
        assert!(
            matches!(bridge.validate(), Err(RuntimeError::InvalidRequest { .. })),
            "expected `{forbidden_key}` to be rejected in McpBridgeConfig::extra_env"
        );
    }

    // 2a) ACP `StdAcpProcessTransport::with_mcp_bin` injects the trusted binary path, AND
    //     `close_stdin()` delivers genuine stdin EOF while stdout is still open (child ignores
    //     SIGTERM and writes an EOF marker file only when `read` sees EOF on stdin).
    let tmp = tempfile::tempdir().unwrap();
    let eof_marker = tmp.path().join("acp-eof-seen.txt");
    let frames_log = tmp.path().join("acp-r7-frames.jsonl");
    let eof_script = format!(
        "trap '' TERM; \
         read -r line1; printf '%s\\n' \"$line1\" >> '{log}'; \
         printf '{{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{{\"protocolVersion\":1}}}}\\n'; \
         read -r line2; printf '%s\\n' \"$line2\" >> '{log}'; \
         printf '{{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{{\"sessionId\":\"acp-r7-eof\"}}}}\\n'; \
         read -r line3; printf '%s\\n' \"$line3\" >> '{log}'; \
         printf '{{\"jsonrpc\":\"2.0\",\"id\":3,\"result\":{{\"stopReason\":\"end_turn\"}}}}\\n'; \
         while IFS= read -r _extra; do :; done; \
         printf 'eof-confirmed\\n' > '{marker}'; \
         exit 0",
        log = frames_log.display(),
        marker = eof_marker.display(),
    );
    assert!(matches!(
        AntigravityAdapter::with_std_process(
            AntigravityAdapterConfig::default().with_mcp_bin("   ")
        ),
        Err(RuntimeError::InvalidConfig {
            field: "antigravity.mcp_bin",
            ..
        })
    ));

    let agy_eof = AntigravityAdapter::with_std_process(
        AntigravityAdapterConfig {
            binary: "/bin/sh".to_string(),
            base_args: vec!["-c".to_string(), eof_script],
            cancel_grace_period: Duration::from_millis(300),
            cancel_poll_interval: Duration::from_millis(20),
            state_dir: None,
            ..AntigravityAdapterConfig::default()
        }
        .with_mcp_bin("/trusted/dispatch-mcp"),
    )
    .unwrap();
    let mut eof_req = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-r7-acp-eof").unwrap(),
        domain.org_id.clone(),
        domain.project_id.clone(),
        TicketId::new("ticket-r7-acp-eof").unwrap(),
        domain.agent_antigravity.clone(),
        None,
        RuntimeKind::Antigravity,
        "Verify ACP stdin EOF and trusted mcp_bin",
    );
    eof_req.mcp_bridge = Some(McpBridgeConfig::new(
        "http://127.0.0.1:9001",
        RuntimeSecret::new("dsp_wrk_r7_acp_tok"),
    ));
    let eof_receipt = agy_eof.launch(eof_req).await.unwrap();
    let mut saw_succeeded = false;
    for _ in 0..30 {
        match agy_eof.poll_status(&eof_receipt.handle).await.unwrap() {
            RuntimeSessionStatus::Succeeded { .. } => {
                saw_succeeded = true;
                break;
            }
            RuntimeSessionStatus::Running | RuntimeSessionStatus::Heartbeat { .. } => {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            other => panic!("unexpected ACP EOF probe status: {other:?}"),
        }
    }
    assert!(saw_succeeded, "expected ACP prompt completion via EOF");
    assert_eq!(
        std::fs::read_to_string(&eof_marker)
            .expect("EOF marker file must be written when close_stdin delivers real EOF")
            .trim(),
        "eof-confirmed"
    );
    let logged_frames: Vec<Value> = std::fs::read_to_string(&frames_log)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).unwrap())
        .collect();
    assert_eq!(
        logged_frames[1]["params"]["mcpServers"][0]["command"],
        "/trusted/dispatch-mcp"
    );

    // 2b) ACP live child that replies to `session/cancel` with a JSON-RPC error on `session/prompt`
    //     while still alive must classify as `ConfirmedStopped` (not `AlreadyTerminal(Failed)`),
    //     and `session/cancel` must be a well-formed JSON-RPC notification carrying `sessionId`.
    let cancel_frame_path = tmp.path().join("acp-r7-cancel-frame.json");
    let cancel_err_script = format!(
        "trap '' TERM; \
         read -r _l1; printf '{{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{{\"protocolVersion\":1}}}}\\n'; \
         read -r _l2; printf '{{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{{\"sessionId\":\"acp-r7-cancel\"}}}}\\n'; \
         read -r _l3; \
         read -r cancel_line; printf '%s\\n' \"$cancel_line\" > '{cancel_path}'; \
         printf '{{\"jsonrpc\":\"2.0\",\"id\":3,\"error\":{{\"code\":-32000,\"message\":\"request aborted by cancel\"}}}}\\n'; \
         while IFS= read -r _rest; do :; done; \
         exit 0",
        cancel_path = cancel_frame_path.display(),
    );
    let agy_cancel = AntigravityAdapter::with_std_process(AntigravityAdapterConfig {
        binary: "/bin/sh".to_string(),
        base_args: vec!["-c".to_string(), cancel_err_script],
        cancel_grace_period: Duration::from_millis(500),
        cancel_poll_interval: Duration::from_millis(20),
        state_dir: None,
        ..AntigravityAdapterConfig::default()
    })
    .unwrap();
    let cancel_receipt = agy_cancel
        .launch(RuntimeLaunchRequest::new(
            ExecutionId::new("exec-r7-acp-cancel").unwrap(),
            domain.org_id.clone(),
            domain.project_id.clone(),
            TicketId::new("ticket-r7-acp-cancel").unwrap(),
            domain.agent_antigravity.clone(),
            None,
            RuntimeKind::Antigravity,
            "Verify post-cancel ACP prompt error maps to ConfirmedStopped",
        ))
        .await
        .unwrap();
    let cancel_ver = agy_cancel
        .cancel(&cancel_receipt.handle, "stop requested")
        .await
        .unwrap();
    assert!(
        matches!(cancel_ver, RuntimeStopVerification::ConfirmedStopped { .. }),
        "expected ConfirmedStopped when ACP prompt errors after session/cancel, got {cancel_ver:?}"
    );
    let cancel_frame: Value =
        serde_json::from_str(std::fs::read_to_string(&cancel_frame_path).unwrap().trim()).unwrap();
    assert!(cancel_frame.get("id").is_none());
    assert_eq!(cancel_frame["method"], "session/cancel");
    assert_eq!(cancel_frame["params"]["sessionId"], "acp-r7-cancel");

    // 3) Codex v2:
    //    - `CodexAdapterConfig::with_mcp_bin` sets trusted command; blank `mcp_bin` is rejected.
    //    - Unscoped and unrelated-thread notifications do NOT emit `Heartbeat` on a stalled thread.
    //    - `mcp_bridge.worker_token` is redacted in later `poll_status` and `cancel` errors.
    assert!(matches!(
        CodexAdapter::new(CodexAdapterConfig::new("ws://127.0.0.1:9").with_mcp_bin("   ")),
        Err(RuntimeError::InvalidConfig {
            field: "codex.mcp_bin",
            ..
        })
    ));

    let bridge_secret = "dsp_wrk_r7_codex_secret_777";
    let seen_mcp_cmd = Arc::new(StdMutex::new(None::<String>));
    let seen_mcp_cmd_srv = Arc::clone(&seen_mcp_cmd);
    let codex_mode = Arc::new(AtomicUsize::new(0));
    let codex_mode_srv = Arc::clone(&codex_mode);
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_addr = ws_listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((stream, _)) = ws_listener.accept().await {
            let cmd_slot = Arc::clone(&seen_mcp_cmd_srv);
            let mode = Arc::clone(&codex_mode_srv);
            tokio::spawn(async move {
                let mut ws = accept_hdr_async(
                    stream,
                    |_r: &WsRequest, resp: WsResponse| -> Result<WsResponse, ErrorResponse> {
                        Ok(resp)
                    },
                )
                .await
                .unwrap();
                while let Some(Ok(Message::Text(text))) = ws.next().await {
                    let req: Value = serde_json::from_str(text.as_str()).unwrap();
                    let method = req["method"].as_str().unwrap_or("");
                    let Some(id) = req.get("id").and_then(Value::as_u64) else {
                        continue;
                    };
                    if method == "thread/start"
                        && let Some(cmd) = req
                            .pointer("/params/config/mcp_servers/dispatch/command")
                            .and_then(Value::as_str)
                    {
                        *cmd_slot.lock().unwrap() = Some(cmd.to_string());
                    }
                    if method == "thread/read" && mode.load(Ordering::SeqCst) == 0 {
                        // Emit both an unscoped notification and an unrelated-thread notification
                        // before responding to `thread/read`: neither may falsely reset stall timer!
                        let _ = ws
                            .send(Message::Text(
                                json!({
                                    "jsonrpc": "2.0",
                                    "method": "account/rateLimits/updated",
                                    "params": { "remaining": 99 }
                                })
                                .to_string()
                                .into(),
                            ))
                            .await;
                        let _ = ws
                            .send(Message::Text(
                                json!({
                                    "jsonrpc": "2.0",
                                    "method": "turn/updated",
                                    "params": { "threadId": "some-other-untracked-thread" }
                                })
                                .to_string()
                                .into(),
                            ))
                            .await;
                    }
                    let resp = match method {
                        "initialize" => json!({ "jsonrpc": "2.0", "id": id, "result": {} }),
                        "thread/start" => match mode.load(Ordering::SeqCst) {
                            2 => json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": { "thread": format!("bad-thread-payload-{bridge_secret}") }
                            }),
                            _ => json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": { "thread": { "id": "codex-r7-thread", "status": { "type": "idle" }, "turns": [] } }
                            }),
                        },
                        "turn/start" => json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "turn": { "id": "turn-r7-1", "status": "inProgress", "items": [] } }
                        }),
                        "thread/read" => match mode.load(Ordering::SeqCst) {
                            0 => json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "thread": {
                                        "id": "codex-r7-thread",
                                        "status": { "type": "active" },
                                        "turns": [{ "id": "turn-r7-1", "status": "inProgress", "items": [] }]
                                    }
                                }
                            }),
                            _ => json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "thread": {
                                        "id": "codex-r7-thread",
                                        "status": { "type": "idle" },
                                        "turns": [{
                                            "id": "turn-r7-1",
                                            "status": "failed",
                                            "error": { "message": format!("mcp auth failed for {bridge_secret}") }
                                        }]
                                    }
                                }
                            }),
                        },
                        "turn/interrupt" => json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "error": { "code": -32000, "message": format!("interrupt failed with {bridge_secret}") }
                        }),
                        _ => json!({ "jsonrpc": "2.0", "id": id, "result": {} }),
                    };
                    let _ = ws.send(Message::Text(resp.to_string().into())).await;
                }
            });
        }
    });

    let codex_r7 = CodexAdapter::new(
        CodexAdapterConfig::new(format!("ws://{ws_addr}")).with_mcp_bin("/trusted/codex-mcp"),
    )
    .unwrap();
    let mut c_req = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-r7-codex").unwrap(),
        domain.org_id.clone(),
        domain.project_id.clone(),
        TicketId::new("ticket-r7-codex").unwrap(),
        domain.agent_codex.clone(),
        None,
        RuntimeKind::Codex,
        "Codex Round 7 hardening",
    );
    c_req.mcp_bridge = Some(McpBridgeConfig::new(
        "http://127.0.0.1:9002",
        RuntimeSecret::new(bridge_secret),
    ));
    let c_receipt = codex_r7.launch(c_req).await.unwrap();
    assert_eq!(
        seen_mcp_cmd.lock().unwrap().as_deref(),
        Some("/trusted/codex-mcp")
    );

    // Unscoped & unknown-thread notifications MUST NOT turn an idle poll into `Heartbeat`.
    let idle_poll = codex_r7.poll_status(&c_receipt.handle).await.unwrap();
    assert_eq!(idle_poll, RuntimeSessionStatus::Running);

    // Subsequent `cancel()` error echoing `mcp_bridge.worker_token` MUST be redacted, AND repeat
    // `poll_status()` / `cancel()` calls before `release_reconciled_slot()` MUST stay redacted!
    codex_mode.store(1, Ordering::SeqCst);
    let cancel_redacted = codex_r7.cancel(&c_receipt.handle, "stop").await.unwrap();
    match cancel_redacted {
        RuntimeStopVerification::AlreadyTerminal {
            outcome: TerminalOutcome::Failed,
            detail: Some(detail),
        } => {
            assert!(!detail.contains(bridge_secret));
            assert!(detail.contains("[REDACTED]"));
        }
        other => panic!("expected redacted AlreadyTerminal(Failed), got {other:?}"),
    }

    let repeat_poll_redacted = codex_r7.poll_status(&c_receipt.handle).await.unwrap();
    match repeat_poll_redacted {
        RuntimeSessionStatus::Failed { reason } => {
            assert!(!reason.contains(bridge_secret));
            assert!(reason.contains("[REDACTED]"));
        }
        other => panic!("expected redacted Failed on repeat poll_status, got {other:?}"),
    }

    let repeat_cancel_redacted = codex_r7
        .cancel(&c_receipt.handle, "repeat stop")
        .await
        .unwrap();
    match repeat_cancel_redacted {
        RuntimeStopVerification::AlreadyTerminal {
            outcome: TerminalOutcome::Failed,
            detail: Some(detail),
        } => {
            assert!(!detail.contains(bridge_secret));
            assert!(detail.contains("[REDACTED]"));
        }
        other => {
            panic!("expected redacted AlreadyTerminal(Failed) on repeat cancel, got {other:?}")
        }
    }

    codex_r7
        .release_reconciled_slot(
            &c_receipt.handle.execution_id,
            &c_receipt.handle.agent_id,
            None,
        )
        .await;

    // Malformed `thread/start` payload echoing `mcp_bridge.worker_token` in serde error MUST be redacted!
    codex_mode.store(2, Ordering::SeqCst);
    let mut bad_launch_req = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-r8-codex-bad").unwrap(),
        domain.org_id.clone(),
        domain.project_id.clone(),
        TicketId::new("ticket-r8-codex-bad").unwrap(),
        domain.agent_codex.clone(),
        None,
        RuntimeKind::Codex,
        "Malformed thread/start redaction check",
    );
    bad_launch_req.mcp_bridge = Some(McpBridgeConfig::new(
        "http://127.0.0.1:9002",
        RuntimeSecret::new(bridge_secret),
    ));
    let bad_launch_err = codex_r7.launch(bad_launch_req).await.unwrap_err();
    let bad_launch_msg = bad_launch_err.to_string();
    assert!(!bad_launch_msg.contains(bridge_secret));
    assert!(bad_launch_msg.contains("[REDACTED]"));

    // 4) Cursor Cloud: HTTP 409 on `POST /v0/agents/{id}/stop` while agent is `STOPPING` enters
    //    the bounded `cancel_grace_period` polling loop and confirms `ConfirmedStopped` once
    //    `GET /v0/agents/{id}` transitions to `STOPPED`.
    let cur_get_calls = Arc::new(AtomicUsize::new(0));
    let cur_get_calls_srv = Arc::clone(&cur_get_calls);
    let cur_router = Router::new()
        .route(
            "/v0/agents/{tid}/stop",
            post(|| async {
                (
                    StatusCode::CONFLICT,
                    Json(json!({ "error": "agent is already stopping" })),
                )
            }),
        )
        .route(
            "/v0/agents/{tid}",
            get(move || {
                let n = cur_get_calls_srv.fetch_add(1, Ordering::SeqCst);
                async move {
                    if n < 2 {
                        (
                            StatusCode::OK,
                            Json(json!({ "id": "bc-r7-stopping", "status": "STOPPING" })),
                        )
                    } else {
                        (
                            StatusCode::OK,
                            Json(json!({ "id": "bc-r7-stopping", "status": "STOPPED" })),
                        )
                    }
                }
            }),
        );
    let cur_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cur_addr = cur_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(cur_listener, cur_router).await;
    });
    let mut cur_cfg = CursorCloudAdapterConfig::new(
        format!("http://{cur_addr}"),
        RuntimeSecret::new("cur_r7_key"),
    );
    cur_cfg.cancel_grace_period = Duration::from_millis(500);
    cur_cfg.cancel_poll_interval = Duration::from_millis(20);
    let cur_adapter = CursorCloudAdapter::new(cur_cfg).unwrap();
    let cur_handle = dispatch_server::runtime::RuntimeSessionHandle {
        session_id: "bc-r7-stopping".to_string(),
        execution_id: ExecutionId::new("exec-r7-cur").unwrap(),
        ticket_id: TicketId::new("ticket-r7-cur").unwrap(),
        agent_id: domain.agent_cursor,
        host_id: None,
        runtime_kind: RuntimeKind::CursorCloud,
        idempotency_key: "exec:exec-r7-cur:ticket:ticket-r7-cur".to_string(),
        profile: None,
    };
    let cur_stop = cur_adapter
        .cancel(&cur_handle, "stop already stopping")
        .await
        .unwrap();
    assert!(
        matches!(cur_stop, RuntimeStopVerification::ConfirmedStopped { .. }),
        "expected ConfirmedStopped after 409 + STOPPING -> STOPPED polling, got {cur_stop:?}"
    );
    assert!(cur_get_calls.load(Ordering::SeqCst) >= 3);
}

#[tokio::test]
async fn product_review_audit_cursor_url_redaction_codex_stale_turn_and_acp_cancel_grace() {
    let domain = TestDomain::new();

    // 1) Cursor Cloud:
    //    - Accepts already-normalized `https://...` repo URL, omits `"ref"` when branch is blank,
    //      trims `model`, rejects non-HTTPS repo URLs, and redacts `api_key` in malformed 2xx
    //      `serde_json` parse errors on both `launch()` and `poll_status()`.
    let cur_secret = "cur_audit_2xx_secret_888";
    let captured_launch = Arc::new(Mutex::new(None::<Value>));
    let captured_launch_srv = Arc::clone(&captured_launch);
    let cur_mode = Arc::new(AtomicUsize::new(0));
    let cur_mode_post = Arc::clone(&cur_mode);
    let cur_mode_get = Arc::clone(&cur_mode);
    let cur_router = Router::new()
        .route(
            "/v0/agents",
            post(move |Json(body): Json<Value>| {
                let cap = Arc::clone(&captured_launch_srv);
                let m = cur_mode_post.load(Ordering::SeqCst);
                async move {
                    *cap.lock().await = Some(body);
                    if m == 0 {
                        (
                            StatusCode::CREATED,
                            Json(json!({ "id": "bc-audit-1", "status": "CREATING" })),
                        )
                    } else {
                        // Malformed 2xx JSON echoing `cur_secret` as an invalid type for `deduplicated`.
                        (
                            StatusCode::CREATED,
                            Json(json!({
                                "id": "bc-audit-bad",
                                "deduplicated": format!("leaked_{cur_secret}")
                            })),
                        )
                    }
                }
            }),
        )
        .route(
            "/v0/agents/{tid}",
            get(move || {
                let m = cur_mode_get.load(Ordering::SeqCst);
                async move {
                    if m == 0 {
                        (
                            StatusCode::OK,
                            Json(json!({ "id": "bc-audit-1", "status": "RUNNING" })),
                        )
                    } else {
                        (
                            StatusCode::OK,
                            Json(json!({
                                "id": "bc-audit-1",
                                "deduplicated": format!("poll_leaked_{cur_secret}")
                            })),
                        )
                    }
                }
            }),
        );
    let cur_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cur_addr = cur_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(cur_listener, cur_router).await;
    });
    let cur_adapter = CursorCloudAdapter::new(CursorCloudAdapterConfig::new(
        format!("http://{cur_addr}"),
        RuntimeSecret::new(cur_secret),
    ))
    .unwrap();

    // Non-HTTPS repo URL is rejected fail-closed.
    let mut http_repo_req = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-cur-bad-url").unwrap(),
        domain.org_id.clone(),
        domain.project_id.clone(),
        TicketId::new("ticket-cur-bad-url").unwrap(),
        domain.agent_cursor.clone(),
        None,
        RuntimeKind::CursorCloud,
        "Reject http repo URL",
    );
    http_repo_req.repository = Some("http://github.com/example-org/sample-repo".to_string());
    assert!(matches!(
        cur_adapter.launch(http_repo_req).await.unwrap_err(),
        RuntimeError::InvalidRequest { .. }
    ));

    // Full `https://` URL + blank branch (omits `"ref"`) + padded `model` (trimmed).
    let mut ok_req = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-cur-ok-url").unwrap(),
        domain.org_id.clone(),
        domain.project_id.clone(),
        TicketId::new("ticket-cur-ok-url").unwrap(),
        domain.agent_cursor.clone(),
        None,
        RuntimeKind::CursorCloud,
        "Verify HTTPS repo passthrough and trimmed model",
    );
    ok_req.repository = Some("https://github.com/example-org/sample-repo/".to_string());
    ok_req.branch = Some("   ".to_string());
    ok_req
        .metadata
        .insert("model".to_string(), "  claude-4-sonnet  ".to_string());
    let ok_receipt = cur_adapter.launch(ok_req).await.unwrap();
    let sent = captured_launch.lock().await.clone().unwrap();
    assert_eq!(
        sent["source"]["repository"],
        "https://github.com/example-org/sample-repo"
    );
    assert!(sent["source"].get("ref").is_none());
    assert_eq!(sent["model"], "claude-4-sonnet");

    // 2xx malformed JSON echoing `cur_secret` is redacted on BOTH `poll_status()` and `launch()`.
    cur_mode.store(1, Ordering::SeqCst);
    let poll_parse_err = cur_adapter
        .poll_status(&ok_receipt.handle)
        .await
        .unwrap_err()
        .to_string();
    assert!(!poll_parse_err.contains(cur_secret));
    assert!(poll_parse_err.contains("[REDACTED]"));

    let mut bad_2xx_req = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-cur-bad-2xx").unwrap(),
        domain.org_id.clone(),
        domain.project_id.clone(),
        TicketId::new("ticket-cur-bad-2xx").unwrap(),
        domain.agent_cursor.clone(),
        None,
        RuntimeKind::CursorCloud,
        "Malformed 2xx redaction check",
    );
    bad_2xx_req.repository = Some("example-org/sample-repo".to_string());
    bad_2xx_req.branch = Some("feature/demo".to_string());
    let launch_parse_err = cur_adapter
        .launch(bad_2xx_req)
        .await
        .unwrap_err()
        .to_string();
    assert!(!launch_parse_err.contains(cur_secret));
    assert!(launch_parse_err.contains("[REDACTED]"));
    let sent_with_branch = captured_launch.lock().await.clone().unwrap();
    assert_eq!(sent_with_branch["source"]["ref"], "feature/demo");

    // 2) Codex: stale `active_turns` refresh on `turn/interrupt` `ServerRejected` retries once
    //    with the newer live `turnId` and confirms `ConfirmedStopped`.
    let interrupt_turn_ids = Arc::new(StdMutex::new(Vec::<String>::new()));
    let interrupt_turn_ids_srv = Arc::clone(&interrupt_turn_ids);
    let turn2_interrupted = Arc::new(AtomicBool::new(false));
    let turn2_interrupted_srv = Arc::clone(&turn2_interrupted);
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_addr = ws_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (stream, _) = ws_listener.accept().await.unwrap();
        let mut ws = accept_hdr_async(
            stream,
            |_r: &WsRequest, resp: WsResponse| -> Result<WsResponse, ErrorResponse> { Ok(resp) },
        )
        .await
        .unwrap();
        while let Some(Ok(Message::Text(text))) = ws.next().await {
            let req: Value = serde_json::from_str(text.as_str()).unwrap();
            let method = req["method"].as_str().unwrap_or("");
            let Some(id) = req.get("id").and_then(Value::as_u64) else {
                continue;
            };
            let resp = match method {
                "initialize" => json!({ "jsonrpc": "2.0", "id": id, "result": {} }),
                "thread/start" => json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": { "thread": { "id": "codex-stale-turn-thread", "status": { "type": "idle" }, "turns": [] } }
                }),
                "turn/start" => json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": { "turn": { "id": "turn-stale-1", "status": "inProgress", "items": [] } }
                }),
                "turn/interrupt" => {
                    let tid = req["params"]["turnId"].as_str().unwrap_or("").to_string();
                    interrupt_turn_ids_srv.lock().unwrap().push(tid.clone());
                    if tid == "turn-stale-1" {
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "error": { "code": -32000, "message": "turn-stale-1 is no longer active" }
                        })
                    } else {
                        turn2_interrupted_srv.store(true, Ordering::SeqCst);
                        json!({ "jsonrpc": "2.0", "id": id, "result": {} })
                    }
                }
                "thread/read" => {
                    if turn2_interrupted_srv.load(Ordering::SeqCst) {
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "thread": {
                                    "id": "codex-stale-turn-thread",
                                    "status": { "type": "idle" },
                                    "turns": [
                                        { "id": "turn-stale-1", "status": "completed", "items": [] },
                                        { "id": "turn-live-2", "status": "interrupted", "items": [] }
                                    ]
                                }
                            }
                        })
                    } else {
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "thread": {
                                    "id": "codex-stale-turn-thread",
                                    "status": { "type": "active" },
                                    "turns": [
                                        { "id": "turn-stale-1", "status": "completed", "items": [] },
                                        { "id": "turn-live-2", "status": "inProgress", "items": [] }
                                    ]
                                }
                            }
                        })
                    }
                }
                _ => json!({ "jsonrpc": "2.0", "id": id, "result": {} }),
            };
            let _ = ws.send(Message::Text(resp.to_string().into())).await;
        }
    });
    let mut codex_cfg = CodexAdapterConfig::new(format!("ws://{ws_addr}"));
    codex_cfg.cancel_grace_period = Duration::from_millis(300);
    codex_cfg.cancel_poll_interval = Duration::from_millis(20);
    let codex = CodexAdapter::new(codex_cfg).unwrap();
    let codex_receipt = codex
        .launch(RuntimeLaunchRequest::new(
            ExecutionId::new("exec-codex-stale").unwrap(),
            domain.org_id.clone(),
            domain.project_id.clone(),
            TicketId::new("ticket-codex-stale").unwrap(),
            domain.agent_codex.clone(),
            None,
            RuntimeKind::Codex,
            "Verify stale turnId refresh on turn/interrupt rejection",
        ))
        .await
        .unwrap();
    let codex_stop = codex
        .cancel(&codex_receipt.handle, "stop stale turn")
        .await
        .unwrap();
    assert!(matches!(
        codex_stop,
        RuntimeStopVerification::ConfirmedStopped { .. }
    ));
    assert_eq!(
        *interrupt_turn_ids.lock().unwrap(),
        vec!["turn-stale-1".to_string(), "turn-live-2".to_string()]
    );

    // 3) Antigravity: `request_graceful_cancel` gives the ACP server time to receive and process
    //    `session/cancel` BEFORE sending `SIGTERM`.
    let tmp = tempfile::tempdir().unwrap();
    let signal_order_path = tmp.path().join("acp-cancel-order.txt");
    let cancel_grace_script = format!(
        "trap 'printf \"sigterm-first\\n\" > \"{out}\"; exit 143' TERM; \
         read -r _l1; printf '{{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{{\"protocolVersion\":1}}}}\\n'; \
         read -r _l2; printf '{{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{{\"sessionId\":\"acp-grace-1\"}}}}\\n'; \
         read -r _l3; \
         read -r _cancel_line; \
         trap - TERM; \
         printf 'session-cancel-first\\n' > '{out}'; \
         printf '{{\"jsonrpc\":\"2.0\",\"id\":3,\"result\":{{\"stopReason\":\"cancelled\"}}}}\\n'; \
         while IFS= read -r _eof; do :; done; \
         exit 0",
        out = signal_order_path.display(),
    );
    let agy_grace = AntigravityAdapter::with_std_process(AntigravityAdapterConfig {
        binary: "/bin/sh".to_string(),
        base_args: vec!["-c".to_string(), cancel_grace_script],
        cancel_grace_period: Duration::from_millis(300),
        cancel_poll_interval: Duration::from_millis(20),
        state_dir: None,
        ..AntigravityAdapterConfig::default()
    })
    .unwrap();
    let agy_grace_receipt = agy_grace
        .launch(RuntimeLaunchRequest::new(
            ExecutionId::new("exec-acp-grace").unwrap(),
            domain.org_id.clone(),
            domain.project_id.clone(),
            TicketId::new("ticket-acp-grace").unwrap(),
            domain.agent_antigravity.clone(),
            None,
            RuntimeKind::Antigravity,
            "Verify session/cancel arrives before SIGTERM",
        ))
        .await
        .unwrap();
    let agy_grace_stop = agy_grace
        .cancel(&agy_grace_receipt.handle, "graceful cancel first")
        .await
        .unwrap();
    assert!(matches!(
        agy_grace_stop,
        RuntimeStopVerification::ConfirmedStopped { .. }
    ));
    assert_eq!(
        std::fs::read_to_string(&signal_order_path).unwrap().trim(),
        "session-cancel-first"
    );

    // 4) Antigravity: if an in-flight `end_turn` (`Completed`) response arrives during the
    //    `ACP_CANCEL_NOTIFY_GRACE` window right as `session/cancel` is queued, preserve
    //    `AlreadyTerminal { Completed }` instead of clobbering it to `ConfirmedStopped`.
    let in_flight_end_turn_script = "read -r _l1; printf '{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"protocolVersion\":1}}\\n'; \
         read -r _l2; printf '{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{\"sessionId\":\"acp-end-turn-race\"}}\\n'; \
         read -r _l3; \
         read -r _cancel_line; \
         printf '{\"jsonrpc\":\"2.0\",\"id\":3,\"result\":{\"stopReason\":\"end_turn\"}}\\n'; \
         while IFS= read -r _eof; do :; done; \
         exit 0";
    let agy_race = AntigravityAdapter::with_std_process(AntigravityAdapterConfig {
        binary: "/bin/sh".to_string(),
        base_args: vec!["-c".to_string(), in_flight_end_turn_script.to_string()],
        cancel_grace_period: Duration::from_millis(300),
        cancel_poll_interval: Duration::from_millis(20),
        state_dir: None,
        ..AntigravityAdapterConfig::default()
    })
    .unwrap();
    let agy_race_receipt = agy_race
        .launch(RuntimeLaunchRequest::new(
            ExecutionId::new("exec-acp-end-turn-race").unwrap(),
            domain.org_id,
            domain.project_id,
            TicketId::new("ticket-acp-end-turn-race").unwrap(),
            domain.agent_antigravity,
            None,
            RuntimeKind::Antigravity,
            "Preserve natural end_turn during cancel notify grace",
        ))
        .await
        .unwrap();
    let agy_race_stop = agy_race
        .cancel(&agy_race_receipt.handle, "cancel during end_turn")
        .await
        .unwrap();
    assert!(
        matches!(
            agy_race_stop,
            RuntimeStopVerification::AlreadyTerminal {
                outcome: TerminalOutcome::Completed,
                ..
            }
        ),
        "expected AlreadyTerminal(Completed) for in-flight end_turn, got {agy_race_stop:?}"
    );
}
