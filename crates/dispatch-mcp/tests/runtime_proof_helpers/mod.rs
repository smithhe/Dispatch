//! Shared cross-crate integration harness wiring the real `dispatch-server` Axum router,
//! `AuthService`, `WorkerService`, `ExecutionSupervisor`, all 3 runtime adapters (`Codex`,
//! `CursorCloud`, `Antigravity`), mock runtime endpoints, and the real compiled `dispatch-mcp`
//! stdio subprocess.

pub mod mcp_subprocess;
pub mod mock_codex_ws;
pub mod unified_store;

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Utc;
use dispatch_core::{
    ActionType, Agent, AgentId, OrgId, OrgRoster, Organization, PolicyScope, ProductId,
    ProductPolicy, ProjectId, ProjectScope, ProjectUsage, RepoIdentifier, RuntimeKind,
    ServerConfig, SubtaskScope, TargetEnvironment, Team, TeamId, TicketId, TicketKind, TicketStage,
    TicketWorkflow,
};
use dispatch_server::db::{ProjectRecord, ProjectStatus, TicketRecord};
use dispatch_server::runtime::{
    AntigravityAdapter, AntigravityAdapterConfig, CodexAdapter, CodexAdapterConfig,
    CursorCloudAdapter, CursorCloudAdapterConfig, ExecutionSupervisor,
    InMemoryExecutionRuntimeStore, ManualClock, MockAcpProcessTransport, RuntimeRegistry,
    RuntimeSecret, SupervisorConfig,
};
use dispatch_server::storage::ArtifactStore;
use dispatch_server::worker::InMemoryWorkerBackend;
use dispatch_server::{AppState, build_router};
pub use mcp_subprocess::McpSubprocessClient;
use mock_codex_ws::{MockCodexState, spawn_mock_codex_ws};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use unified_store::UnifiedTestStore;

// ---------------------------------------------------------------------------
// Mock Cursor Cloud HTTP API server
// ---------------------------------------------------------------------------

#[derive(Default)]
pub struct MockCursorState {
    pub expected_api_key: String,
    pub launch_count: AtomicUsize,
    pub stop_count: AtomicUsize,
    pub fail_stop_with_503: AtomicBool,
    pub fail_status_with_503: AtomicBool,
    pub echo_secret_on_error: StdMutex<Option<String>>,
    pub last_launch_body: Mutex<Option<Value>>,
    pub last_idempotency_key: Mutex<Option<String>>,
    pub statuses: Mutex<HashMap<String, String>>,
    pub agents_by_key: Mutex<HashMap<String, String>>,
}

pub async fn spawn_mock_cursor_http(
    state: Arc<MockCursorState>,
) -> (String, tokio::task::JoinHandle<()>) {
    async fn handle_launch(
        State(st): State<Arc<MockCursorState>>,
        headers: HeaderMap,
        Json(body): Json<Value>,
    ) -> (StatusCode, Json<Value>) {
        let auth = headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default();
        assert_eq!(auth, format!("Bearer {}", st.expected_api_key));

        if let Some(secret) = st.echo_secret_on_error.lock().unwrap().clone() {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": format!("rejected secret {secret}") })),
            );
        }

        let key = headers
            .get("idempotency-key")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        *st.last_launch_body.lock().await = Some(body);
        *st.last_idempotency_key.lock().await = Some(key.clone());

        let mut by_key = st.agents_by_key.lock().await;
        if !key.is_empty()
            && let Some(existing) = by_key.get(&key)
        {
            return (
                StatusCode::OK,
                Json(json!({
                    "id": existing,
                    "deduplicated": true,
                    "status": "RUNNING"
                })),
            );
        }

        let n = st.launch_count.fetch_add(1, Ordering::SeqCst) + 1;
        let tid = format!("bc-cursor-agent-{n}");
        if !key.is_empty() {
            by_key.insert(key, tid.clone());
        }
        st.statuses
            .lock()
            .await
            .insert(tid.clone(), "RUNNING".to_string());
        (
            StatusCode::CREATED,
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
        // Return only `{ "id": tid }` so the adapter always exercises follow-up `GET /v0/agents/{id}`.
        (StatusCode::OK, Json(json!({ "id": tid })))
    }

    let app = Router::new()
        .route("/v0/agents", post(handle_launch))
        .route("/v0/agents/{tid}", get(handle_status))
        .route("/v0/agents/{tid}/stop", post(handle_stop))
        .with_state(state);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), handle)
}

// ---------------------------------------------------------------------------
// Full Cross-Crate Harness (dispatch-server + ExecutionSupervisor + 3 Runtimes)
// ---------------------------------------------------------------------------

pub struct CrossCrateHarness {
    pub server_url: String,
    pub org_id: OrgId,
    pub project_id: ProjectId,
    pub project_scope: ProjectScope,
    pub roster: OrgRoster,
    pub agent_codex: AgentId,
    pub agent_cursor: AgentId,
    pub agent_antigravity: AgentId,
    pub token_codex: String,
    pub token_cursor: String,
    pub token_antigravity: String,
    pub worker_backend: Arc<InMemoryWorkerBackend>,
    pub runtime_store: Arc<InMemoryExecutionRuntimeStore>,
    pub artifacts: Arc<ArtifactStore>,
    pub clock: Arc<ManualClock>,
    pub supervisor: ExecutionSupervisor,
    pub codex_state: Arc<MockCodexState>,
    pub cursor_state: Arc<MockCursorState>,
    pub cursor_api_key: String,
    pub agy_transport: Arc<MockAcpProcessTransport>,
    server_task: tokio::task::JoinHandle<()>,
    codex_task: tokio::task::JoinHandle<()>,
    cursor_task: tokio::task::JoinHandle<()>,
}

impl CrossCrateHarness {
    pub async fn new(tickets: &[(&str, RuntimeKind)]) -> Self {
        let anchor = Utc::now();
        let clock = Arc::new(ManualClock::new(anchor));

        let mut env = HashMap::new();
        env.insert("OBJECT_STORE_BACKEND".into(), "memory".into());
        env.insert("OBJECT_STORE_PREFIX".into(), "proof-harness".into());
        let config = ServerConfig::from_map(&env).expect("valid server config");
        let artifacts = Arc::new(ArtifactStore::from_config(&config.object_store).unwrap());
        let worker_backend = Arc::new(InMemoryWorkerBackend::new());
        let runtime_store = Arc::new(InMemoryExecutionRuntimeStore::new());

        let org_id = OrgId::new("org_proof").unwrap();
        let team_id = TeamId::new("team_eng").unwrap();
        let product_id = ProductId::new("prod_core").unwrap();
        let project_id = ProjectId::new("project_proof").unwrap();

        let agent_codex = AgentId::new("agent_codex").unwrap();
        let agent_cursor = AgentId::new("agent_cursor").unwrap();
        let agent_antigravity = AgentId::new("agent_antigravity").unwrap();

        let org = Organization::new(org_id.clone(), "Example Org", "example-org").unwrap();
        let team = Team::new(team_id.clone(), org_id.clone(), "Engineering", "ENG").unwrap();

        let perms = [
            ActionType::ReadRepo,
            ActionType::CreateBranch,
            ActionType::PushCode,
            ActionType::OpenPullRequest,
            ActionType::RunTests,
        ];
        let mk_agent = |id: &AgentId, name: &str, runtime: RuntimeKind| {
            Agent::new(
                id.clone(),
                org_id.clone(),
                team_id.clone(),
                name,
                "engineer",
                runtime,
            )
            .unwrap()
            .with_permissions(perms)
        };
        let a_codex = mk_agent(&agent_codex, "Codex Worker", RuntimeKind::Codex);
        let a_cursor = mk_agent(
            &agent_cursor,
            "Cursor Cloud Worker",
            RuntimeKind::CursorCloud,
        );
        let a_agy = mk_agent(
            &agent_antigravity,
            "Antigravity Worker",
            RuntimeKind::Antigravity,
        );

        let mut roster = OrgRoster::new();
        roster.register_organization(org.clone()).unwrap();
        roster.register_team(team.clone()).unwrap();
        roster.register_agent(a_codex.clone()).unwrap();
        roster.register_agent(a_cursor.clone()).unwrap();
        roster.register_agent(a_agy.clone()).unwrap();

        worker_backend.seed_organization(org).await.unwrap();
        worker_backend.seed_team(team).await.unwrap();
        worker_backend.seed_agent(a_codex).await.unwrap();
        worker_backend.seed_agent(a_cursor).await.unwrap();
        worker_backend.seed_agent(a_agy).await.unwrap();

        let repo = RepoIdentifier::parse("example-org/sample-repo").unwrap();
        let scope = PolicyScope::new([repo], [TargetEnvironment::development()], perms).unwrap();
        let product_policy = ProductPolicy::new(org_id.clone(), product_id.clone(), scope.clone());
        let project_scope =
            ProjectScope::derive(project_id.clone(), &product_policy, scope).unwrap();

        worker_backend.seed_product_policy(product_policy).await;
        worker_backend
            .seed_project(ProjectRecord {
                id: project_id.clone(),
                org_id: org_id.clone(),
                product_id: product_id.clone(),
                title: "Runtime Proof Harness Project".to_string(),
                description: "Cross-crate runtime verification".to_string(),
                status: ProjectStatus::Active,
                usage: ProjectUsage::default(),
                created_at: anchor,
                updated_at: anchor,
            })
            .await;
        worker_backend
            .seed_project_scope(project_scope.clone())
            .await;

        runtime_store.register_project(org_id.clone(), project_id.clone());
        for (aid, rt) in [
            (&agent_codex, RuntimeKind::Codex),
            (&agent_cursor, RuntimeKind::CursorCloud),
            (&agent_antigravity, RuntimeKind::Antigravity),
        ] {
            runtime_store.register_agent(aid.clone(), org_id.clone(), rt, None);
        }

        for &(tid_str, rt) in tickets {
            let tid = TicketId::new(tid_str).unwrap();
            let assignee = match rt {
                RuntimeKind::Codex => agent_codex.clone(),
                RuntimeKind::CursorCloud => agent_cursor.clone(),
                RuntimeKind::Antigravity => agent_antigravity.clone(),
            };
            let sub =
                SubtaskScope::derive(tid.clone(), &project_scope, project_scope.scope().clone())
                    .unwrap();
            worker_backend.seed_subtask_scope(sub).await;
            worker_backend
                .seed_ticket(TicketRecord {
                    id: tid.clone(),
                    org_id: org_id.clone(),
                    product_id: product_id.clone(),
                    project_id: project_id.clone(),
                    parent_ticket_id: None,
                    assigned_agent_id: Some(assignee),
                    linear_issue_id: None,
                    title: format!("Ticket {tid_str}"),
                    description: format!("Verification task for {rt:?}"),
                    workflow: TicketWorkflow::new_with_kind(
                        TicketStage::InProgress,
                        TicketKind::Code,
                    )
                    .unwrap(),
                    created_at: anchor,
                    updated_at: anchor,
                })
                .await;
            runtime_store.register_ticket(org_id.clone(), project_id.clone(), tid, None);
        }

        let app_state = AppState::new(config)
            .with_worker_backend(worker_backend.clone())
            .with_artifact_store(artifacts.clone());

        let token_codex = app_state
            .auth
            .issue_worker_token(
                org_id.clone(),
                agent_codex.clone(),
                Some("codex".into()),
                None,
            )
            .await
            .unwrap()
            .bearer_token
            .expose()
            .to_string();
        let token_cursor = app_state
            .auth
            .issue_worker_token(
                org_id.clone(),
                agent_cursor.clone(),
                Some("cursor".into()),
                None,
            )
            .await
            .unwrap()
            .bearer_token
            .expose()
            .to_string();
        let token_antigravity = app_state
            .auth
            .issue_worker_token(
                org_id.clone(),
                agent_antigravity.clone(),
                Some("antigravity".into()),
                None,
            )
            .await
            .unwrap()
            .bearer_token
            .expose()
            .to_string();

        let router = build_router(app_state).expect("build dispatch-server router");
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

        let codex_auth = "codex_synthetic_ws_token_42";
        let codex_state = Arc::new(MockCodexState {
            expected_auth: Some(format!("Bearer {codex_auth}")),
            ..MockCodexState::default()
        });
        let (codex_ws_url, codex_task) = spawn_mock_codex_ws(Arc::clone(&codex_state)).await;
        let mut codex_cfg =
            CodexAdapterConfig::new(codex_ws_url).with_auth_token(RuntimeSecret::new(codex_auth));
        codex_cfg.cancel_grace_period = Duration::from_millis(100);
        codex_cfg.cancel_poll_interval = Duration::from_millis(20);
        let codex_adapter = Arc::new(CodexAdapter::new(codex_cfg).unwrap());

        let cursor_api_key = "cur_synthetic_api_key_999".to_string();
        let cursor_state = Arc::new(MockCursorState {
            expected_api_key: cursor_api_key.clone(),
            ..MockCursorState::default()
        });
        let (cursor_url, cursor_task) = spawn_mock_cursor_http(Arc::clone(&cursor_state)).await;
        let mut cursor_cfg =
            CursorCloudAdapterConfig::new(cursor_url, RuntimeSecret::new(&cursor_api_key));
        cursor_cfg.cancel_grace_period = Duration::from_millis(100);
        cursor_cfg.cancel_poll_interval = Duration::from_millis(20);
        cursor_cfg.private_network_hint = Some("tailnet-private".to_string());
        let cursor_adapter = Arc::new(CursorCloudAdapter::new(cursor_cfg).unwrap());

        let agy_transport = Arc::new(MockAcpProcessTransport::new());
        let agy_adapter = Arc::new(
            AntigravityAdapter::new(
                AntigravityAdapterConfig {
                    binary: "agy".to_string(),
                    base_args: vec!["acp".to_string(), "--stdio".to_string()],
                    cancel_grace_period: Duration::from_millis(50),
                    cancel_poll_interval: Duration::from_millis(10),
                    state_dir: None,
                    ..AntigravityAdapterConfig::default()
                },
                Arc::clone(&agy_transport) as _,
            )
            .unwrap(),
        );

        let mut registry = RuntimeRegistry::new();
        registry
            .register(codex_adapter)
            .register(cursor_adapter)
            .register(agy_adapter);

        let unified = Arc::new(UnifiedTestStore::new(
            Arc::clone(&runtime_store),
            Arc::clone(&worker_backend),
            Arc::clone(&clock),
        ));
        let supervisor = ExecutionSupervisor::new(
            Arc::new(registry),
            unified,
            Arc::clone(&clock) as _,
            SupervisorConfig::default(),
        )
        .unwrap();

        Self {
            server_url: format!("http://{addr}"),
            org_id,
            project_id,
            project_scope,
            roster,
            agent_codex,
            agent_cursor,
            agent_antigravity,
            token_codex,
            token_cursor,
            token_antigravity,
            worker_backend,
            runtime_store,
            artifacts,
            clock,
            supervisor,
            codex_state,
            cursor_state,
            cursor_api_key,
            agy_transport,
            server_task,
            codex_task,
            cursor_task,
        }
    }

    pub fn subtask(&self, ticket_str: &str) -> SubtaskScope {
        let tid = TicketId::new(ticket_str).unwrap();
        SubtaskScope::derive(tid, &self.project_scope, self.project_scope.scope().clone()).unwrap()
    }

    pub fn agent_for(&self, runtime: RuntimeKind) -> &AgentId {
        match runtime {
            RuntimeKind::Codex => &self.agent_codex,
            RuntimeKind::CursorCloud => &self.agent_cursor,
            RuntimeKind::Antigravity => &self.agent_antigravity,
        }
    }

    pub fn token_for(&self, runtime: RuntimeKind) -> &str {
        match runtime {
            RuntimeKind::Codex => &self.token_codex,
            RuntimeKind::CursorCloud => &self.token_cursor,
            RuntimeKind::Antigravity => &self.token_antigravity,
        }
    }

    pub fn launch_req(
        &self,
        execution_id: dispatch_core::ExecutionId,
        ticket_id: TicketId,
        runtime: RuntimeKind,
        prompt: impl Into<String>,
    ) -> dispatch_server::runtime::RuntimeLaunchRequest {
        let mut req = dispatch_server::runtime::RuntimeLaunchRequest::new(
            execution_id,
            self.org_id.clone(),
            self.project_id.clone(),
            ticket_id,
            self.agent_for(runtime).clone(),
            None,
            runtime,
            prompt,
        );
        if runtime == RuntimeKind::CursorCloud {
            req.repository = Some("example-org/sample-repo".to_string());
        }
        req
    }
}

impl Drop for CrossCrateHarness {
    fn drop(&mut self) {
        self.server_task.abort();
        self.codex_task.abort();
        self.cursor_task.abort();
    }
}
