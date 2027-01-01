//! Full live loopback end-to-end integration tests for `dispatch-host` <-> `dispatch-server`
//! over an authenticated outbound WebSocket tunnel.
//!
//! Covers:
//! 1. Pairing token minting (`POST /api/v1/hosts/pairing-tokens`), atomic single-use link
//!    (`dispatch_host::link_to_server` -> `0600` `host.json` in `0700` dir), replay rejection (`401`).
//! 2. Live outbound WebSocket tunnel (`GET /api/v1/hosts/ws`), `Hello`/`HelloAck`, live `GET /api/v1/hosts`.
//! 3. Hiring remote agent (`POST /api/v1/agents`) + rejecting unknown host (`400`).
//! 4. Per-agent single-harness browser OAuth over the tunnel (`start`, `status`, `submit-code`,
//!    `test`, `DELETE /auth` Sign Out) verifying isolated `0700` agent home and zero tokens on server.
//! 5. Full live streaming chat turn + bidirectional live mid-turn approval bridge (`DecisionCard`
//!    persisted -> owner resolves -> remote harness unblocks -> turn completes).
//! 6. Remote `steer`, `interrupt`, `compact` (`session/compact`), and `skills/list` over the tunnel.
//! 7. Host revocation (`409` while active agent assigned -> disable -> `DELETE /api/v1/hosts/{id}`),
//!    forced tunnel teardown, clean `401` daemon exit, and explicit offline-host failure on new turns.

use std::collections::{BTreeSet, HashMap};
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{Duration as ChronoDuration, Utc};
use dispatch_core::{
    ActionType, ChatSessionId, ChatTurnId, EnvironmentTier, OrgId, Organization, PolicyScope,
    Product, ProductId, ProductPolicy, ProductStatus, RepoIdentifier, RuntimeKind, ServerConfig,
    TargetEnvironment, Team, TeamId,
};
use dispatch_host::{CustomHarnessFactory, HostRuntimeExecutor, link_to_server, run_tunnel_loop};
use dispatch_server::auth::crypto::{NATIVE_OWNER_TOKEN_PREFIX, hash_native_owner_token};
use dispatch_server::auth::{
    AuthPolicy, AuthService, InMemorySessionStore, InMemoryWorkerTokenStore, OwnerSession,
    SecretToken, SessionKind, SessionStore, system_clock,
};
use dispatch_server::hosts::agent_isolated_home_dir;
use dispatch_server::owner::{InMemoryOwnerBackend, OwnerBackend};
use dispatch_server::runtime::{
    AcpChatConnection, AcpChatTransport, AntigravityChatProvider, ChatApprovalRequest,
    ChatProviderError, ChatProviderTurnOutput, ChatProviderTurnRequest, ChatSessionCompactOutput,
    ChatSessionCompactRequest, ChatTurnEvent, CliCommandOutput, CliCommandSpec, CliLoginSpec,
    HarnessCapabilities, HarnessProvider, HarnessProviderDescriptor, ProviderAuthError,
    ProviderAuthKiller, ProviderAuthManager, ProviderAuthProcess, ProviderCliTransport,
};
use dispatch_server::writing::config::AcpHarnessConfig;
use dispatch_server::{AppState, build_router};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot, watch};

// ---------------------------------------------------------------------------
// Deterministic Mock CLI Transport for Remote Browser OAuth Verification
// ---------------------------------------------------------------------------

struct MockRemoteCliTransport {
    authenticated: Arc<AtomicBool>,
    last_isolated_home: Arc<StdMutex<Option<PathBuf>>>,
    logout_calls: Arc<AtomicUsize>,
}

impl MockRemoteCliTransport {
    fn new() -> Self {
        Self {
            authenticated: Arc::new(AtomicBool::new(false)),
            last_isolated_home: Arc::new(StdMutex::new(None)),
            logout_calls: Arc::new(AtomicUsize::new(0)),
        }
    }
}

struct MockAuthKiller;
impl ProviderAuthKiller for MockAuthKiller {
    fn terminate(&self) {}
}

struct MockRemoteAuthProcess {
    code_tx: Option<oneshot::Sender<String>>,
    output_rx: Option<mpsc::Receiver<String>>,
    exit_rx: Option<oneshot::Receiver<Option<i32>>>,
}

impl ProviderAuthProcess for MockRemoteAuthProcess {
    fn write_stdin_secret(&mut self, secret: &SecretToken) -> Result<(), ProviderAuthError> {
        if let Some(tx) = self.code_tx.take() {
            let _ = tx.send(secret.expose().to_string());
        }
        Ok(())
    }

    fn take_output_rx(&mut self) -> Option<mpsc::Receiver<String>> {
        self.output_rx.take()
    }

    fn take_exit_rx(&mut self) -> Option<oneshot::Receiver<Option<i32>>> {
        self.exit_rx.take()
    }

    fn killer(&self) -> Arc<dyn ProviderAuthKiller> {
        Arc::new(MockAuthKiller)
    }
}

#[async_trait]
impl ProviderCliTransport for MockRemoteCliTransport {
    fn binary_exists(&self, binary: &str) -> bool {
        matches!(binary, "codex" | "agy" | "cursor-agent")
    }

    async fn run_command(
        &self,
        spec: CliCommandSpec,
    ) -> Result<CliCommandOutput, ProviderAuthError> {
        *self.last_isolated_home.lock().unwrap() = spec.isolated_home_dir.clone();
        if spec.args.first().map(String::as_str) == Some("logout") {
            self.logout_calls.fetch_add(1, Ordering::SeqCst);
            self.authenticated.store(false, Ordering::SeqCst);
            return Ok(CliCommandOutput {
                exit_code: Some(0),
                stdout: "Logged out\n".to_string(),
                stderr: String::new(),
            });
        }
        if spec.args.first().map(String::as_str) == Some("models") {
            return Ok(CliCommandOutput {
                exit_code: Some(0),
                stdout: "\
Fetching available models...
* gemini-2.5-pro - Gemini 2.5 Pro (default)
gemini-2.5-flash - Gemini 2.5 Flash
"
                .to_string(),
                stderr: String::new(),
            });
        }
        if spec.args.first().map(String::as_str) == Some("--list-models") {
            return Ok(CliCommandOutput {
                exit_code: Some(0),
                stdout: "claude-4-sonnet - Claude 4 Sonnet (default)\ngpt-5 - GPT-5\n".to_string(),
                stderr: String::new(),
            });
        }
        if self.authenticated.load(Ordering::SeqCst) {
            Ok(CliCommandOutput {
                exit_code: Some(0),
                stdout: "Logged in as remote-agent@example.com\n".to_string(),
                stderr: String::new(),
            })
        } else {
            Ok(CliCommandOutput {
                exit_code: Some(1),
                stdout: "Not logged in\n".to_string(),
                stderr: String::new(),
            })
        }
    }

    async fn spawn_login(
        &self,
        spec: CliLoginSpec,
    ) -> Result<Box<dyn ProviderAuthProcess>, ProviderAuthError> {
        *self.last_isolated_home.lock().unwrap() = spec.isolated_home_dir.clone();
        let (out_tx, out_rx) = mpsc::channel::<String>(16);
        let (exit_tx, exit_rx) = oneshot::channel::<Option<i32>>();
        let (code_tx, code_rx) = oneshot::channel::<String>();
        let authed = Arc::clone(&self.authenticated);

        tokio::spawn(async move {
            let _ = out_tx
                .send(
                    "Open https://accounts.google.com/o/oauth2/v2/auth?client_id=remote_test\n"
                        .to_string(),
                )
                .await;
            if let Ok(code) = code_rx.await
                && code == "4/0A-remote-oauth-code"
            {
                authed.store(true, Ordering::SeqCst);
                let _ = exit_tx.send(Some(0));
            } else {
                let _ = exit_tx.send(Some(1));
            }
        });

        Ok(Box::new(MockRemoteAuthProcess {
            code_tx: Some(code_tx),
            output_rx: Some(out_rx),
            exit_rx: Some(exit_rx),
        }))
    }
}

// ---------------------------------------------------------------------------
// Deterministic Mock Remote Harness Provider exercising streaming, approvals,
// steer, interrupt, and session compaction across the real WebSocket tunnel!
// ---------------------------------------------------------------------------

struct ScriptedRemoteHarness {
    runtime_kind: RuntimeKind,
    steered_messages: Arc<StdMutex<Vec<String>>>,
    evicted_sessions: Arc<StdMutex<Vec<String>>>,
    interrupt_notify: Arc<StdMutex<Option<oneshot::Sender<String>>>>,
}

impl ScriptedRemoteHarness {
    fn new(runtime_kind: RuntimeKind) -> Self {
        Self {
            runtime_kind,
            steered_messages: Arc::new(StdMutex::new(Vec::new())),
            evicted_sessions: Arc::new(StdMutex::new(Vec::new())),
            interrupt_notify: Arc::new(StdMutex::new(None)),
        }
    }
}

#[async_trait]
impl HarnessProvider for ScriptedRemoteHarness {
    fn runtime_kind(&self) -> RuntimeKind {
        self.runtime_kind
    }

    fn descriptor(&self) -> HarnessProviderDescriptor {
        HarnessProviderDescriptor {
            runtime_kind: self.runtime_kind,
            provider_id: "scripted-remote".to_string(),
            display_name: "Scripted Remote".to_string(),
            configured: true,
            models: vec!["remote-model-v1".to_string()],
            capabilities: HarnessCapabilities {
                supports_streaming: true,
                supports_session_resume: true,
                supports_mcp: true,
                supports_steer: true,
                supports_interrupt: true,
                supports_worktree_edits: true,
                supports_native_compact: false,
            },
        }
    }

    async fn run_turn(
        &self,
        req: ChatProviderTurnRequest,
        event_tx: mpsc::Sender<ChatTurnEvent>,
    ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
        let _ = event_tx
            .send(ChatTurnEvent::TurnStarted {
                runtime_kind: self.runtime_kind,
                model: Some("remote-model-v1".to_string()),
                resumed_session: req.existing_handle.is_some(),
            })
            .await;

        if req.prompt.contains("WAIT_FOR_INTERRUPT") {
            let _ = event_tx
                .send(ChatTurnEvent::DeltaText {
                    delta: "Partial before stop".to_string(),
                })
                .await;
            let (tx, rx) = oneshot::channel::<String>();
            *self.interrupt_notify.lock().unwrap() = Some(tx);
            let reason = rx.await.unwrap_or_else(|_| "cancelled".to_string());
            return Err(ChatProviderError::Interrupted {
                partial_text: Some("Partial before stop".to_string()),
                reason,
            });
        }

        let _ = event_tx
            .send(ChatTurnEvent::ToolCallStarted {
                call_id: "call_remote_1".to_string(),
                tool_name: "run_tests".to_string(),
                summary: Some("cargo test on remote worker".to_string()),
            })
            .await;

        if req.prompt.contains("BLOCK_DEPLOY") {
            let bridge = req
                .approval_bridge
                .as_ref()
                .expect("remote approval bridge must be wired");
            let pending = bridge
                .request_approval(ChatApprovalRequest {
                    action: ActionType::DeployProduction,
                    summary: "Deploy production release from workspace chat".to_string(),
                    repository: req.repository.clone(),
                })
                .await;
            assert!(
                pending.is_none(),
                "privileged DeployProduction on a workspace session must fail closed over tunnel"
            );
        }

        if req.prompt.contains("NEED_APPROVAL") || req.prompt.contains("REJECT_APPROVAL") {
            let bridge = req
                .approval_bridge
                .as_ref()
                .expect("remote approval bridge must be wired");
            let mut pending = bridge
                .request_approval(ChatApprovalRequest {
                    action: ActionType::RunTests,
                    summary: "Run integration tests on remote host".to_string(),
                    repository: req.repository.clone(),
                })
                .await
                .expect("approval card must be persisted on dispatch-server");
            // Verify real server DecisionCardId (never synthetic `happr_...`!).
            assert!(
                !pending.decision_card_id().as_str().starts_with("happr_"),
                "remote approval must receive real server DecisionCardId, got {}",
                pending.decision_card_id()
            );
            let decision = pending
                .receiver_mut()
                .await
                .expect("owner resolution must arrive over tunnel");
            if req.prompt.contains("REJECT_APPROVAL") {
                assert!(
                    !decision.is_approved(),
                    "owner rejected the remote tool call"
                );
            } else {
                assert!(
                    decision.is_approved(),
                    "owner approved the remote tool call"
                );
            }
        }

        let _ = event_tx
            .send(ChatTurnEvent::ToolCallCompleted {
                call_id: "call_remote_1".to_string(),
                tool_name: "run_tests".to_string(),
                succeeded: true,
                summary: Some("All remote checks green".to_string()),
            })
            .await;

        let final_text = format!("Remote reply for: {}", req.prompt);
        let _ = event_tx
            .send(ChatTurnEvent::DeltaText {
                delta: final_text.clone(),
            })
            .await;

        Ok(ChatProviderTurnOutput {
            new_handle: Some(json!({ "remote_thread_id": "rthread_1" })),
            final_text: Some(final_text),
            model: Some("remote-model-v1".to_string()),
            interrupted: false,
        })
    }

    async fn steer_turn(
        &self,
        _session_id: &ChatSessionId,
        _turn_id: &ChatTurnId,
        guidance: &str,
    ) -> Result<(), ChatProviderError> {
        self.steered_messages
            .lock()
            .unwrap()
            .push(guidance.to_string());
        Ok(())
    }

    async fn interrupt_turn(
        &self,
        _session_id: &ChatSessionId,
        _turn_id: &ChatTurnId,
        reason: &str,
    ) -> Result<(), ChatProviderError> {
        if let Some(tx) = self.interrupt_notify.lock().unwrap().take() {
            let _ = tx.send(reason.to_string());
        }
        Ok(())
    }

    async fn evict_session(&self, _org_id: &OrgId, session_id: &ChatSessionId) {
        self.evicted_sessions
            .lock()
            .unwrap()
            .push(session_id.as_str().to_string());
    }
}

#[tokio::test]
async fn full_loopback_dispatch_host_tunnel_e2e_lifecycle() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let server_data_dir = tmp.path().join("server_data");
    let host_data_dir = tmp.path().join("host_data");

    // 1. Boot live loopback `dispatch-server`.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");

    let mut env = HashMap::new();
    env.insert("OBJECT_STORE_BACKEND".into(), "memory".into());
    env.insert("DISPATCH_PUBLIC_BASE_URL".into(), base_url.clone());
    let cfg = Arc::new(ServerConfig::from_map(&env).unwrap());

    let session_store = Arc::new(InMemorySessionStore::new());
    let worker_store = Arc::new(InMemoryWorkerTokenStore::new());
    let now = Utc::now();
    let owner_token = format!("{NATIVE_OWNER_TOKEN_PREFIX}e2e_tunnel_owner_token_001");
    session_store
        .create(OwnerSession::new(
            "sess_e2e_1".into(),
            hash_native_owner_token(&owner_token),
            SessionKind::NativeBearer,
            "owner_e2e".into(),
            Some("e2e@example.com".into()),
            Some("E2E Owner".into()),
            None,
            now,
            now + ChronoDuration::hours(8),
        ))
        .await
        .unwrap();
    let auth = AuthService::new(
        Arc::clone(&cfg),
        session_store,
        worker_store,
        AuthPolicy::default(),
        system_clock(),
    );

    let backend = Arc::new(InMemoryOwnerBackend::new());
    let org_id = OrgId::new("org_e2e").unwrap();
    let team_id = TeamId::new("team_e2e").unwrap();
    let prod_id = ProductId::new("prod_e2e").unwrap();
    backend
        .seed_organization(Organization::new(org_id.clone(), "E2E Org", "e2e-org").unwrap())
        .await
        .unwrap();
    backend
        .seed_team(Team::new(team_id.clone(), org_id.clone(), "Platform", "PLAT").unwrap())
        .await
        .unwrap();
    let product = Product::new(
        prod_id.clone(),
        org_id.clone(),
        "E2E Product",
        "e2e",
        "Loopback E2E product",
        ProductStatus::Active,
    )
    .unwrap();
    let mut repos = BTreeSet::new();
    repos.insert(RepoIdentifier::parse("acme/e2e").unwrap());
    let mut envs = BTreeSet::new();
    envs.insert(TargetEnvironment::new("staging", EnvironmentTier::Staging).unwrap());
    let mut actions = BTreeSet::new();
    actions.insert(ActionType::RunTests);
    let policy = ProductPolicy::new(
        org_id.clone(),
        prod_id.clone(),
        PolicyScope::new(repos, envs, actions).unwrap(),
    );
    backend
        .create_product_with_policy(&product, &policy, &[])
        .await
        .unwrap();

    let providers = dispatch_server::owner::ProviderSetupService::in_memory_default()
        .with_data_dir(server_data_dir);
    let state = AppState::with_auth(cfg, auth)
        .with_owner_backend(Arc::clone(&backend) as Arc<dyn OwnerBackend>)
        .with_provider_setup_service(providers);

    let router = build_router(state.clone()).unwrap();
    let server_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let http = reqwest::Client::new();

    // 2. Mint a single-use pairing token via owner API.
    let pair_resp: Value = http
        .post(format!("{base_url}/api/v1/hosts/pairing-tokens"))
        .bearer_auth(&owner_token)
        .json(&json!({ "label": "Loopback Worker" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let pairing_token = pair_resp["token"].as_str().unwrap().to_string();
    assert!(pairing_token.starts_with("dpair_"));
    assert!(
        pair_resp["command"]
            .as_str()
            .unwrap()
            .contains(&pairing_token)
    );

    // 3. Pair remote `dispatch-host` using `link_to_server`, verify 0600 host.json & 0700 dir.
    let mock_cli = Arc::new(MockRemoteCliTransport::new());
    let auth_mgr = Arc::new(ProviderAuthManager::with_transport(
        Arc::clone(&mock_cli) as Arc<dyn ProviderCliTransport>,
        Duration::from_secs(30),
    ));
    let scripted_harness = Arc::new(ScriptedRemoteHarness::new(RuntimeKind::Antigravity));
    let harness_for_factory = Arc::clone(&scripted_harness);
    let factory: CustomHarnessFactory =
        Arc::new(move |_req| Some(Arc::clone(&harness_for_factory) as Arc<dyn HarnessProvider>));

    let executor = HostRuntimeExecutor::new(host_data_dir.clone())
        .with_auth_manager(auth_mgr)
        .with_custom_harness_factory(factory);

    let creds = link_to_server(
        &base_url,
        &pairing_token,
        Some("Loopback Worker".to_string()),
        &host_data_dir,
        None,
        &executor,
    )
    .await
    .expect("host link must succeed");
    assert!(creds.host_token.starts_with("dhost_"));

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let dir_mode = fs::metadata(&host_data_dir).unwrap().permissions().mode() & 0o777;
        let file_mode = fs::metadata(host_data_dir.join("host.json"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(dir_mode, 0o700);
        assert_eq!(file_mode, 0o600);
    }

    // Replaying the same pairing token MUST fail with 401 Unauthorized.
    let replay = http
        .post(format!("{base_url}/api/v1/hosts/link"))
        .json(&json!({ "token": pairing_token }))
        .send()
        .await
        .unwrap();
    assert_eq!(replay.status(), reqwest::StatusCode::UNAUTHORIZED);

    // 4. Start live outbound WebSocket tunnel loop.
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let tunnel_creds = creds.clone();
    let tunnel_exec = executor.clone();
    let tunnel_task =
        tokio::spawn(
            async move { run_tunnel_loop(tunnel_creds, tunnel_exec, None, shutdown_rx).await },
        );

    // Wait for host to come online in `GET /api/v1/hosts`.
    let mut online = false;
    for _ in 0..40 {
        let hosts_resp: Value = http
            .get(format!("{base_url}/api/v1/hosts"))
            .bearer_auth(&owner_token)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let hosts = hosts_resp["hosts"].as_array().unwrap();
        assert!(
            hosts
                .iter()
                .any(|h| h["id"] == "host_local" && h["kind"] == "local")
        );
        if hosts
            .iter()
            .any(|h| h["id"] == creds.host_id.as_str() && h["connection_status"] == "online")
        {
            online = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        online,
        "remote host must register online over WebSocket tunnel"
    );

    // 5. Reject hiring with unknown host_id (`400`), then hire agent on the linked remote host.
    let bad_hire = http
        .post(format!("{base_url}/api/v1/agents"))
        .bearer_auth(&owner_token)
        .json(&json!({
            "team_id": team_id.as_str(),
            "name": "Bad Host Agent",
            "role": "Engineer",
            "runtime_kind": "antigravity",
            "host_id": "host_nonexistent"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_hire.status(), reqwest::StatusCode::BAD_REQUEST);

    let hired: Value = http
        .post(format!("{base_url}/api/v1/agents"))
        .bearer_auth(&owner_token)
        .json(&json!({
            "team_id": team_id.as_str(),
            "name": "Remote Antigravity Agent",
            "role": "Engineer",
            "runtime_kind": "antigravity",
            "host_id": creds.host_id.as_str(),
            "chat_autonomy_mode": "approval_required"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let agent_id_str = hired["id"].as_str().unwrap().to_string();
    assert_eq!(hired["host_id"], creds.host_id.as_str());
    assert_eq!(hired["host_name"], "Loopback Worker");
    assert_eq!(hired["host_status"], "online");
    assert_eq!(hired["harness_auth_status"], "auth_required");

    // 5b. Unauthenticated live model discovery returns `auth_required` without failing the HTTP call.
    let pre_auth_models: Value = http
        .get(format!("{base_url}/api/v1/agents/{agent_id_str}/models"))
        .bearer_auth(&owner_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(pre_auth_models["status"], "auth_required");
    assert_eq!(pre_auth_models["models"].as_array().unwrap().len(), 0);
    assert_eq!(pre_auth_models["allowlist_active"], false);

    // 6. Per-agent single-harness browser OAuth flow over the tunnel (ZERO tokens on server!).
    let start_snap: Value = http
        .post(format!(
            "{base_url}/api/v1/agents/{agent_id_str}/auth/start"
        ))
        .bearer_auth(&owner_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(start_snap["needs_code_input"], true);
    assert!(
        start_snap["auth_url"]
            .as_str()
            .unwrap()
            .starts_with("https://accounts.google.com/")
    );

    let submit_res = http
        .post(format!(
            "{base_url}/api/v1/agents/{agent_id_str}/auth/submit-code"
        ))
        .bearer_auth(&owner_token)
        .json(&json!({ "code": "4/0A-remote-oauth-code" }))
        .send()
        .await
        .unwrap();
    assert_eq!(submit_res.status(), reqwest::StatusCode::OK);

    // Wait for status poll to observe `connected` + non-secret `account_hint`.
    let mut authed_ok = false;
    for _ in 0..30 {
        let st: Value = http
            .get(format!(
                "{base_url}/api/v1/agents/{agent_id_str}/auth/status"
            ))
            .bearer_auth(&owner_token)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if st["status"] == "connected" {
            assert!(
                st["account_hint"]
                    .as_str()
                    .unwrap_or_default()
                    .contains("remote-agent@example.com"),
                "expected account_hint to contain remote-agent@example.com, got: {:?}",
                st["account_hint"]
            );
            authed_ok = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        authed_ok,
        "remote per-agent browser OAuth must complete cleanly"
    );

    // Verify isolated 0700 per-agent home directory was used on dispatch-host and ZERO secret blob stored on server!
    let expected_home = agent_isolated_home_dir(
        &host_data_dir,
        &dispatch_core::AgentId::new(&agent_id_str).unwrap(),
    )
    .unwrap();
    assert_eq!(
        mock_cli.last_isolated_home.lock().unwrap().as_ref(),
        Some(&expected_home)
    );
    let stored_auth = backend
        .get_agent_harness_auth(
            &org_id,
            &dispatch_core::AgentId::new(&agent_id_str).unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
    assert!(
        stored_auth.encrypted_secret_blob.is_none(),
        "ZERO CLI OAuth tokens may ever be persisted on dispatch-server"
    );

    // 6b. Live per-agent model discovery over the real tunnel + org model policy enforcement!
    let live_models: Value = http
        .get(format!("{base_url}/api/v1/agents/{agent_id_str}/models"))
        .bearer_auth(&owner_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(live_models["status"], "ok");
    assert_eq!(live_models["host_id"], creds.host_id.as_str());
    assert_eq!(live_models["allowlist_active"], false);
    let model_list = live_models["models"].as_array().unwrap();
    assert_eq!(model_list.len(), 2);
    assert_eq!(model_list[0]["id"], "gemini-2.5-pro");
    assert_eq!(model_list[0]["is_default"], true);
    assert_eq!(model_list[1]["id"], "gemini-2.5-flash");
    assert_eq!(
        mock_cli.last_isolated_home.lock().unwrap().as_ref(),
        Some(&expected_home)
    );

    // Tighten org model policy for Antigravity -> allow only `gemini-2.5-pro`.
    let put_policy: Value = http
        .put(format!("{base_url}/api/v1/settings/model-policy"))
        .bearer_auth(&owner_token)
        .json(&json!({
            "runtime_kind": "antigravity",
            "allowed_models": ["gemini-2.5-pro"]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let agy_policy = put_policy["policies"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["runtime_kind"] == "antigravity")
        .unwrap();
    assert_eq!(agy_policy["allowed_models"], json!(["gemini-2.5-pro"]));

    // Filtered discovery returns only allowed models + `allowlist_active: true`.
    let filtered_models: Value = http
        .get(format!("{base_url}/api/v1/agents/{agent_id_str}/models"))
        .bearer_auth(&owner_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(filtered_models["status"], "ok");
    assert_eq!(filtered_models["allowlist_active"], true);
    let filtered_list = filtered_models["models"].as_array().unwrap();
    assert_eq!(filtered_list.len(), 1);
    assert_eq!(filtered_list[0]["id"], "gemini-2.5-pro");

    // PATCH agent with disallowed model fails with 400; clearing model while allowlist is active
    // also fails with 400; allowed model succeeds with 200.
    let bad_model_patch = http
        .patch(format!("{base_url}/api/v1/agents/{agent_id_str}"))
        .bearer_auth(&owner_token)
        .json(&json!({ "model": "gemini-2.5-flash" }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_model_patch.status(), reqwest::StatusCode::BAD_REQUEST);

    let clear_under_policy = http
        .patch(format!("{base_url}/api/v1/agents/{agent_id_str}"))
        .bearer_auth(&owner_token)
        .json(&json!({ "clear_model": true }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        clear_under_policy.status(),
        reqwest::StatusCode::BAD_REQUEST
    );

    // Running a chat turn on an unpinned agent while a non-empty model allowlist is active
    // MUST fail closed instead of falling back to the harness default!
    let unpinned_policy_sess: Value = http
        .post(format!("{base_url}/api/v1/chat/sessions"))
        .bearer_auth(&owner_token)
        .json(&json!({
            "agent_id": agent_id_str,
            "scope_kind": "workspace",
            "title": "Unpinned Model Policy Guard"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let unpinned_policy_sess_id = unpinned_policy_sess["session"]["id"]
        .as_str()
        .unwrap()
        .to_string();
    let unpinned_turn: Value = http
        .post(format!(
            "{base_url}/api/v1/chat/sessions/{unpinned_policy_sess_id}/turns"
        ))
        .bearer_auth(&owner_token)
        .json(&json!({ "content": "Should be blocked by active model allowlist" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let unpinned_turn_id = unpinned_turn["turn"]["id"].as_str().unwrap().to_string();
    let mut unpinned_blocked = false;
    for _ in 0..40 {
        let turns: Value = http
            .get(format!(
                "{base_url}/api/v1/chat/sessions/{unpinned_policy_sess_id}/turns"
            ))
            .bearer_auth(&owner_token)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if let Some(t) = turns["turns"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["id"] == unpinned_turn_id && t["status"] == "failed")
        {
            let err_msg = t["error_summary"].as_str().unwrap_or_default();
            assert!(
                err_msg.contains("model policy") && err_msg.contains("allowlisted model"),
                "unpinned turn under active allowlist must fail closed with policy error, got: {err_msg}"
            );
            unpinned_blocked = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        unpinned_blocked,
        "unpinned agent turn must fail closed when org model allowlist is active"
    );

    let ok_model_patch = http
        .patch(format!("{base_url}/api/v1/agents/{agent_id_str}"))
        .bearer_auth(&owner_token)
        .json(&json!({ "model": "gemini-2.5-pro" }))
        .send()
        .await
        .unwrap();
    assert_eq!(ok_model_patch.status(), reqwest::StatusCode::OK);

    // Clear policy (`[]` = allow all) and clear agent model back to default.
    let clear_policy = http
        .put(format!("{base_url}/api/v1/settings/model-policy"))
        .bearer_auth(&owner_token)
        .json(&json!({
            "runtime_kind": "antigravity",
            "allowed_models": []
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(clear_policy.status(), reqwest::StatusCode::OK);
    let clear_model = http
        .patch(format!("{base_url}/api/v1/agents/{agent_id_str}"))
        .bearer_auth(&owner_token)
        .json(&json!({ "clear_model": true }))
        .send()
        .await
        .unwrap();
    assert_eq!(clear_model.status(), reqwest::StatusCode::OK);

    // Test `host_local` rename (`200`), unlink rejection (`400`), and expired pairing token rejection (`401`).
    let rename_local = http
        .patch(format!("{base_url}/api/v1/hosts/host_local"))
        .bearer_auth(&owner_token)
        .json(&json!({ "name": "Primary Control Plane" }))
        .send()
        .await
        .unwrap();
    assert_eq!(rename_local.status(), reqwest::StatusCode::OK);
    let renamed_body: serde_json::Value = rename_local.json().await.unwrap();
    assert_eq!(renamed_body["name"], "Primary Control Plane");

    let delete_local = http
        .delete(format!("{base_url}/api/v1/hosts/host_local"))
        .bearer_auth(&owner_token)
        .send()
        .await
        .unwrap();
    assert_eq!(delete_local.status(), reqwest::StatusCode::BAD_REQUEST);

    let expired_token_raw = "dpair_expired_e2e_token_001";
    backend
        .create_host_pairing_token(&dispatch_server::owner::backend::HostPairingTokenRecord {
            id: "hpair_expired_1".to_string(),
            org_id: org_id.clone(),
            token_hash: dispatch_server::hosts::hash_pairing_token(expired_token_raw),
            label: Some("Expired Host".to_string()),
            expires_at: Utc::now() - ChronoDuration::minutes(5),
            consumed_at: None,
            consumed_host_id: None,
            created_at: Utc::now() - ChronoDuration::minutes(15),
        })
        .await
        .unwrap();
    let expired_link = http
        .post(format!("{base_url}/api/v1/hosts/link"))
        .json(&json!({ "token": expired_token_raw }))
        .send()
        .await
        .unwrap();
    assert_eq!(expired_link.status(), reqwest::StatusCode::UNAUTHORIZED);

    // 7. Create chat session and run a live streaming turn with bidirectional mid-turn approval!
    let session_resp: Value = http
        .post(format!("{base_url}/api/v1/chat/sessions"))
        .bearer_auth(&owner_token)
        .json(&json!({
            "agent_id": agent_id_str,
            "scope_kind": "product",
            "product_id": prod_id.as_str(),
            "title": "Remote Tunnel Live Chat"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let session_id = session_resp["session"]["id"].as_str().unwrap().to_string();

    // Test remote `skills/list` RPC over the tunnel (strictly confined to `<host_data_dir>/agents/<agent_id>/home`)!
    let agent_skill_dir = expected_home.join(".agents/skills/remote-check");
    fs::create_dir_all(&agent_skill_dir).unwrap();
    fs::write(
        agent_skill_dir.join("SKILL.md"),
        "---\nname: remote-check\ndescription: Skill discovered strictly in isolated remote agent home\n---\n",
    )
    .unwrap();
    let skills_resp: Value = http
        .get(format!(
            "{base_url}/api/v1/chat/skills?session_id={session_id}"
        ))
        .bearer_auth(&owner_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        skills_resp["skills"]
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s["name"] == "remote-check"),
        "skills/list must discover skills on the remote dispatch-host"
    );

    // Submit turn requiring mid-turn approval!
    let turn_resp: Value = http
        .post(format!(
            "{base_url}/api/v1/chat/sessions/{session_id}/turns"
        ))
        .bearer_auth(&owner_token)
        .json(&json!({ "content": "Please run NEED_APPROVAL now" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let turn_id = turn_resp["turn"]["id"].as_str().unwrap().to_string();

    // Poll `/api/v1/inbox` until the remote approval card appears, then approve it!
    let mut approval_card_id: Option<String> = None;
    for _ in 0..40 {
        let inbox: Value = http
            .get(format!("{base_url}/api/v1/inbox"))
            .bearer_auth(&owner_token)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if let Some(card) = inbox["cards"].as_array().and_then(|arr| arr.first()) {
            approval_card_id = card["id"].as_str().map(str::to_string);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let card_id = approval_card_id.expect("remote turn must create live DecisionCard on server");
    let resolve_res = http
        .post(format!("{base_url}/api/v1/inbox/{card_id}/resolve"))
        .bearer_auth(&owner_token)
        .json(&json!({ "action": "accept" }))
        .send()
        .await
        .unwrap();
    assert_eq!(resolve_res.status(), reqwest::StatusCode::OK);

    // Wait for turn to complete and verify streamed events + final reply!
    let mut completed = false;
    for _ in 0..40 {
        let turns: Value = http
            .get(format!(
                "{base_url}/api/v1/chat/sessions/{session_id}/turns"
            ))
            .bearer_auth(&owner_token)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if turns["turns"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["id"] == turn_id && t["status"] == "completed")
        {
            completed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        completed,
        "remote turn must resume after owner approval and complete cleanly"
    );

    let detail: Value = http
        .get(format!("{base_url}/api/v1/chat/sessions/{session_id}"))
        .bearer_auth(&owner_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        detail["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["content"] == "Remote reply for: Please run NEED_APPROVAL now")
    );

    // Verify `GET /api/v1/chat/sessions/{id}/events` returns 200 OK with persisted remote turn events!
    let events_res = http
        .get(format!(
            "{base_url}/api/v1/chat/sessions/{session_id}/events"
        ))
        .bearer_auth(&owner_token)
        .send()
        .await
        .unwrap();
    assert_eq!(events_res.status(), reqwest::StatusCode::OK);
    let events_body: Value = events_res.json().await.unwrap();
    let events_arr = events_body["events"].as_array().unwrap();
    assert!(
        events_arr
            .iter()
            .any(|e| e["event_type"] == "tool_call_started")
            && events_arr
                .iter()
                .any(|e| e["event_type"] == "turn_completed"),
        "GET /chat/sessions/{{id}}/events must return persisted remote turn events, got: {events_arr:?}"
    );

    // 7b. Verify mid-turn approval rejection over the tunnel!
    let reject_turn_resp: Value = http
        .post(format!(
            "{base_url}/api/v1/chat/sessions/{session_id}/turns"
        ))
        .bearer_auth(&owner_token)
        .json(&json!({ "content": "Please run REJECT_APPROVAL now" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let reject_turn_id = reject_turn_resp["turn"]["id"].as_str().unwrap().to_string();
    let mut reject_card_id: Option<String> = None;
    for _ in 0..40 {
        let inbox: Value = http
            .get(format!("{base_url}/api/v1/inbox"))
            .bearer_auth(&owner_token)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if let Some(card) = inbox["cards"].as_array().and_then(|arr| {
            arr.iter()
                .find(|c| c["id"] != card_id && c["status"] == "pending")
        }) {
            reject_card_id = card["id"].as_str().map(str::to_string);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let reject_card = reject_card_id.expect("second remote turn must create pending approval card");
    let reject_res = http
        .post(format!("{base_url}/api/v1/inbox/{reject_card}/resolve"))
        .bearer_auth(&owner_token)
        .json(&json!({ "action": "request_changes", "note": "Declined in test" }))
        .send()
        .await
        .unwrap();
    assert_eq!(reject_res.status(), reqwest::StatusCode::OK);
    let mut reject_completed = false;
    for _ in 0..40 {
        let turns: Value = http
            .get(format!(
                "{base_url}/api/v1/chat/sessions/{session_id}/turns"
            ))
            .bearer_auth(&owner_token)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if turns["turns"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["id"] == reject_turn_id && t["status"] == "completed")
        {
            reject_completed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        reject_completed,
        "remote turn must receive rejection resolution and complete cleanly"
    );

    // 7c. Verify Workspace (non-repo / no-product) chat approval over the remote tunnel using
    //     `POST /api/v1/chat/sessions/{session_id}/approvals/{card_id}/resolve` (approve, reject,
    //     and fail-closed DeployProduction)!
    let ws_session_resp: Value = http
        .post(format!("{base_url}/api/v1/chat/sessions"))
        .bearer_auth(&owner_token)
        .json(&json!({
            "agent_id": agent_id_str,
            "scope_kind": "workspace",
            "title": "Remote Workspace Approval Chat"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ws_session_id = ws_session_resp["session"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    let ws_turn_resp: Value = http
        .post(format!(
            "{base_url}/api/v1/chat/sessions/{ws_session_id}/turns"
        ))
        .bearer_auth(&owner_token)
        .json(&json!({ "content": "Workspace NEED_APPROVAL over tunnel" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ws_turn_id = ws_turn_resp["turn"]["id"].as_str().unwrap().to_string();

    let mut ws_card_id: Option<String> = None;
    for _ in 0..40 {
        let evs: Value = http
            .get(format!(
                "{base_url}/api/v1/chat/sessions/{ws_session_id}/events"
            ))
            .bearer_auth(&owner_token)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if let Some(id_str) = evs["events"].as_array().and_then(|arr| {
            arr.iter().find_map(|e| {
                (e["event_type"] == "approval_requested")
                    .then(|| e["payload"]["decision_card_id"].as_str())
                    .flatten()
            })
        }) {
            ws_card_id = Some(id_str.to_string());
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let ws_card = ws_card_id.expect("remote workspace approval must emit decision_card_id");
    let ws_detail_pending: Value = http
        .get(format!("{base_url}/api/v1/chat/sessions/{ws_session_id}"))
        .bearer_auth(&owner_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ws_detail_pending["session"]["pending_approval_count"], 1);

    let ws_resolve_res = http
        .post(format!(
            "{base_url}/api/v1/chat/sessions/{ws_session_id}/approvals/{ws_card}/resolve"
        ))
        .bearer_auth(&owner_token)
        .json(&json!({ "approve": true }))
        .send()
        .await
        .unwrap();
    assert_eq!(ws_resolve_res.status(), reqwest::StatusCode::OK);
    let ws_resolve_body: Value = ws_resolve_res.json().await.unwrap();
    assert_eq!(ws_resolve_body["approved"], true);
    assert_eq!(ws_resolve_body["resolution"], "approved");

    let mut ws_completed = false;
    for _ in 0..40 {
        let turns: Value = http
            .get(format!(
                "{base_url}/api/v1/chat/sessions/{ws_session_id}/turns"
            ))
            .bearer_auth(&owner_token)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if turns["turns"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["id"] == ws_turn_id && t["status"] == "completed")
        {
            ws_completed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        ws_completed,
        "remote workspace turn must complete cleanly after session-scoped approval"
    );

    // Privileged DeployProduction on workspace session must fail closed over the tunnel!
    let ws_block_turn: Value = http
        .post(format!(
            "{base_url}/api/v1/chat/sessions/{ws_session_id}/turns"
        ))
        .bearer_auth(&owner_token)
        .json(&json!({ "content": "Workspace BLOCK_DEPLOY over tunnel" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ws_block_turn_id = ws_block_turn["turn"]["id"].as_str().unwrap().to_string();
    let mut ws_block_done = false;
    for _ in 0..40 {
        let turns: Value = http
            .get(format!(
                "{base_url}/api/v1/chat/sessions/{ws_session_id}/turns"
            ))
            .bearer_auth(&owner_token)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if turns["turns"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["id"] == ws_block_turn_id && t["status"] == "completed")
        {
            ws_block_done = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        ws_block_done,
        "remote workspace turn with blocked DeployProduction must settle cleanly"
    );

    // 8. Test remote `steer` and `interrupt` on Antigravity ACP AND remote `steer` on Codex!
    let wait_turn: Value = http
        .post(format!(
            "{base_url}/api/v1/chat/sessions/{session_id}/turns"
        ))
        .bearer_auth(&owner_token)
        .json(&json!({ "content": "WAIT_FOR_INTERRUPT" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let wait_turn_id = wait_turn["turn"]["id"].as_str().unwrap().to_string();

    // Wait until harness has registered its interrupt channel (turn actively running on remote host).
    for _ in 0..40 {
        if scripted_harness.interrupt_notify.lock().unwrap().is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        scripted_harness.interrupt_notify.lock().unwrap().is_some(),
        "Antigravity remote turn must be actively running before steer/interrupt"
    );

    // Antigravity ACP stdio reports `supports_steer: true`, so remote steer succeeds (`200 OK`).
    let agy_steer_res = http
        .post(format!(
            "{base_url}/api/v1/chat/sessions/{session_id}/turns/{wait_turn_id}/steer"
        ))
        .bearer_auth(&owner_token)
        .json(&json!({ "content": "Focus on Antigravity ACP edge cases" }))
        .send()
        .await
        .unwrap();
    assert_eq!(agy_steer_res.status(), reqwest::StatusCode::OK);
    assert_eq!(
        scripted_harness.steered_messages.lock().unwrap().as_slice(),
        &["Focus on Antigravity ACP edge cases"]
    );

    let int_res = http
        .post(format!(
            "{base_url}/api/v1/chat/sessions/{session_id}/turns/{wait_turn_id}/interrupt"
        ))
        .bearer_auth(&owner_token)
        .json(&json!({ "reason": "Operator stopped remote run" }))
        .send()
        .await
        .unwrap();
    assert_eq!(int_res.status(), reqwest::StatusCode::OK);

    let mut interrupted = false;
    for _ in 0..40 {
        let turns: Value = http
            .get(format!(
                "{base_url}/api/v1/chat/sessions/{session_id}/turns"
            ))
            .bearer_auth(&owner_token)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if turns["turns"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["id"] == wait_turn_id && t["status"] == "interrupted")
        {
            interrupted = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        interrupted,
        "remote interrupt must transition turn to interrupted"
    );

    // Hire a second `codex` agent on the same linked host to test remote `steer` over the tunnel!
    let codex_hired: Value = http
        .post(format!("{base_url}/api/v1/agents"))
        .bearer_auth(&owner_token)
        .json(&json!({
            "team_id": team_id.as_str(),
            "name": "Remote Codex Agent",
            "role": "Systems Engineer",
            "runtime_kind": "codex",
            "host_id": creds.host_id.as_str()
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let codex_agent_id_str = codex_hired["id"].as_str().unwrap().to_string();

    let codex_session_resp: Value = http
        .post(format!("{base_url}/api/v1/chat/sessions"))
        .bearer_auth(&owner_token)
        .json(&json!({
            "agent_id": codex_agent_id_str,
            "scope_kind": "product",
            "product_id": prod_id.as_str(),
            "title": "Remote Codex Steer Chat"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let codex_session_id = codex_session_resp["session"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    let codex_turn: Value = http
        .post(format!(
            "{base_url}/api/v1/chat/sessions/{codex_session_id}/turns"
        ))
        .bearer_auth(&owner_token)
        .json(&json!({ "content": "WAIT_FOR_INTERRUPT" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let codex_turn_id = codex_turn["turn"]["id"].as_str().unwrap().to_string();

    for _ in 0..40 {
        if scripted_harness.interrupt_notify.lock().unwrap().is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        scripted_harness.interrupt_notify.lock().unwrap().is_some(),
        "Codex remote turn must be actively running before steer/interrupt"
    );

    let steer_res = http
        .post(format!(
            "{base_url}/api/v1/chat/sessions/{codex_session_id}/turns/{codex_turn_id}/steer"
        ))
        .bearer_auth(&owner_token)
        .json(&json!({ "content": "Focus on edge cases" }))
        .send()
        .await
        .unwrap();
    assert_eq!(steer_res.status(), reqwest::StatusCode::OK);
    assert_eq!(
        scripted_harness.steered_messages.lock().unwrap().as_slice(),
        &["Focus on Antigravity ACP edge cases", "Focus on edge cases"]
    );

    let codex_int_res = http
        .post(format!(
            "{base_url}/api/v1/chat/sessions/{codex_session_id}/turns/{codex_turn_id}/interrupt"
        ))
        .bearer_auth(&owner_token)
        .json(&json!({ "reason": "Stop codex steer turn" }))
        .send()
        .await
        .unwrap();
    assert_eq!(codex_int_res.status(), reqwest::StatusCode::OK);

    let mut codex_interrupted = false;
    for _ in 0..40 {
        let turns: Value = http
            .get(format!(
                "{base_url}/api/v1/chat/sessions/{codex_session_id}/turns"
            ))
            .bearer_auth(&owner_token)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if turns["turns"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["id"] == codex_turn_id && t["status"] == "interrupted")
        {
            codex_interrupted = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(codex_interrupted);

    // 9. Test remote `compact` (`session/compact`) RPC!
    let compact_res = http
        .post(format!(
            "{base_url}/api/v1/chat/sessions/{session_id}/compact"
        ))
        .bearer_auth(&owner_token)
        .send()
        .await
        .unwrap();
    assert_eq!(compact_res.status(), reqwest::StatusCode::OK);
    assert!(
        scripted_harness
            .evicted_sessions
            .lock()
            .unwrap()
            .contains(&session_id),
        "remote compact must evict session handle on dispatch-host"
    );

    // 10. Test remote Sign Out (`DELETE /api/v1/agents/{id}/auth`).
    let signout_resp: Value = http
        .delete(format!("{base_url}/api/v1/agents/{agent_id_str}/auth"))
        .bearer_auth(&owner_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(signout_resp["status"], "auth_required");
    assert_eq!(mock_cli.logout_calls.load(Ordering::SeqCst), 1);

    // 11. Unlink/revoke host: rejected 409 while active agent assigned -> disable -> unlink succeeds!
    let unlink_conflict = http
        .delete(format!("{base_url}/api/v1/hosts/{}", creds.host_id))
        .bearer_auth(&owner_token)
        .send()
        .await
        .unwrap();
    assert_eq!(unlink_conflict.status(), reqwest::StatusCode::CONFLICT);

    let disable_res = http
        .patch(format!("{base_url}/api/v1/agents/{agent_id_str}"))
        .bearer_auth(&owner_token)
        .json(&json!({ "availability": "disabled" }))
        .send()
        .await
        .unwrap();
    assert_eq!(disable_res.status(), reqwest::StatusCode::OK);

    let disable_codex_res = http
        .patch(format!("{base_url}/api/v1/agents/{codex_agent_id_str}"))
        .bearer_auth(&owner_token)
        .json(&json!({ "availability": "disabled" }))
        .send()
        .await
        .unwrap();
    assert_eq!(disable_codex_res.status(), reqwest::StatusCode::OK);

    let unlink_ok = http
        .delete(format!("{base_url}/api/v1/hosts/{}", creds.host_id))
        .bearer_auth(&owner_token)
        .send()
        .await
        .unwrap();
    assert_eq!(unlink_ok.status(), reqwest::StatusCode::OK);

    // `dispatch-host` reconnect attempt receives 401 and exits cleanly with an error!
    let tunnel_exit = tokio::time::timeout(Duration::from_secs(5), tunnel_task)
        .await
        .expect("revoked dispatch-host must exit promptly")
        .unwrap();
    assert!(
        tunnel_exit.is_err(),
        "revoked dispatch-host must terminate with clear 401 revocation error"
    );

    // Re-enabling a disabled agent onto a revoked host MUST be rejected (`400 BadRequest`)!
    let reenable_revoked = http
        .patch(format!("{base_url}/api/v1/agents/{agent_id_str}"))
        .bearer_auth(&owner_token)
        .json(&json!({ "availability": "active" }))
        .send()
        .await
        .unwrap();
    assert_eq!(reenable_revoked.status(), reqwest::StatusCode::BAD_REQUEST);

    // `GET /auth` on an agent whose remote host is offline/revoked returns `host_offline`,
    // `POST /auth/start` fails cleanly with `409 Conflict`, and new chat turns fail cleanly!
    let offline_auth: Value = http
        .get(format!("{base_url}/api/v1/agents/{agent_id_str}/auth"))
        .bearer_auth(&owner_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(offline_auth["status"], "host_offline");

    let offline_start = http
        .post(format!(
            "{base_url}/api/v1/agents/{agent_id_str}/auth/start"
        ))
        .bearer_auth(&owner_token)
        .send()
        .await
        .unwrap();
    assert_eq!(offline_start.status(), reqwest::StatusCode::CONFLICT);

    // Also test a second active remote host that is offline -> turn fails cleanly with offline message!
    let pair2: Value = http
        .post(format!("{base_url}/api/v1/hosts/pairing-tokens"))
        .bearer_auth(&owner_token)
        .json(&json!({ "label": "Offline Test Worker" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let host2_dir = tmp.path().join("host2_data");
    let exec2 = HostRuntimeExecutor::new(host2_dir.clone());
    let creds2 = link_to_server(
        &base_url,
        pair2["token"].as_str().unwrap(),
        Some("Offline Test Worker".to_string()),
        &host2_dir,
        None,
        &exec2,
    )
    .await
    .unwrap();
    let offline_agent: Value = http
        .post(format!("{base_url}/api/v1/agents"))
        .bearer_auth(&owner_token)
        .json(&json!({
            "team_id": team_id.as_str(),
            "name": "Offline Host Agent",
            "role": "Engineer",
            "runtime_kind": "codex",
            "host_id": creds2.host_id.as_str()
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let offline_agent_id = offline_agent["id"].as_str().unwrap().to_string();
    let offline_session: Value = http
        .post(format!("{base_url}/api/v1/chat/sessions"))
        .bearer_auth(&owner_token)
        .json(&json!({
            "agent_id": offline_agent_id,
            "scope_kind": "workspace",
            "title": "Offline Turn Check"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let offline_session_id = offline_session["session"]["id"]
        .as_str()
        .unwrap()
        .to_string();
    let offline_turn: Value = http
        .post(format!(
            "{base_url}/api/v1/chat/sessions/{offline_session_id}/turns"
        ))
        .bearer_auth(&owner_token)
        .json(&json!({ "content": "Ping offline host" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let offline_turn_id = offline_turn["turn"]["id"].as_str().unwrap().to_string();
    let mut offline_failed = false;
    for _ in 0..40 {
        let turns: Value = http
            .get(format!(
                "{base_url}/api/v1/chat/sessions/{offline_session_id}/turns"
            ))
            .bearer_auth(&owner_token)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if let Some(t) = turns["turns"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["id"] == offline_turn_id && t["status"] == "failed")
        {
            assert!(
                t["error_summary"]
                    .as_str()
                    .unwrap_or_default()
                    .to_ascii_lowercase()
                    .contains("offline"),
                "offline turn error must clearly report host offline, got: {:?}",
                t["error_summary"]
            );
            offline_failed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        offline_failed,
        "chat turn against offline remote host must fail cleanly"
    );

    // Offline remote `skills/list` must NEVER fall through to server-local skills!
    let offline_skills: Value = http
        .get(format!(
            "{base_url}/api/v1/chat/skills?session_id={offline_session_id}"
        ))
        .bearer_auth(&owner_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(offline_skills["skills"].as_array().unwrap().len(), 0);
    assert!(!offline_skills["commands"].as_array().unwrap().is_empty());

    // Offline remote `/models` returns `host_offline` cleanly with empty models list.
    let offline_models: Value = http
        .get(format!(
            "{base_url}/api/v1/agents/{offline_agent_id}/models"
        ))
        .bearer_auth(&owner_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(offline_models["status"], "host_offline");
    assert_eq!(offline_models["models"].as_array().unwrap().len(), 0);

    let _ = shutdown_tx.send(true);
    server_handle.abort();
}

// ---------------------------------------------------------------------------
// Warm Pooled MCP-Attached ACP Parity Over Remote `dispatch-host` Tunnel
// ---------------------------------------------------------------------------

struct TunnelWarmAcpConn {
    to_server: mpsc::Sender<Value>,
    from_server: mpsc::Receiver<Value>,
    alive: Arc<AtomicBool>,
    terminated: Arc<AtomicBool>,
}

#[async_trait]
impl AcpChatConnection for TunnelWarmAcpConn {
    async fn send_frame(&mut self, frame: Value) -> Result<(), ChatProviderError> {
        self.to_server
            .send(frame)
            .await
            .map_err(|_| ChatProviderError::Unavailable {
                reason: "mock remote ACP server disconnected".to_string(),
                retryable: true,
            })
    }

    async fn recv_frame(&mut self) -> Result<Option<Value>, ChatProviderError> {
        Ok(self.from_server.recv().await)
    }

    fn drain_stale_frames(&mut self) {
        while self.from_server.try_recv().is_ok() {}
    }

    fn is_alive(&self) -> bool {
        self.alive.load(Ordering::SeqCst) && !self.terminated.load(Ordering::SeqCst)
    }

    async fn terminate(&mut self) {
        self.terminated.store(true, Ordering::SeqCst);
        self.alive.store(false, Ordering::SeqCst);
    }
}

struct TunnelWarmAcpTransport {
    connect_count: Arc<AtomicUsize>,
    token_file_path: Arc<StdMutex<Option<PathBuf>>>,
    observed_tokens: Arc<StdMutex<Vec<String>>>,
    terminated_flags: Arc<StdMutex<Vec<Arc<AtomicBool>>>>,
}

impl TunnelWarmAcpTransport {
    fn new() -> Self {
        Self {
            connect_count: Arc::new(AtomicUsize::new(0)),
            token_file_path: Arc::new(StdMutex::new(None)),
            observed_tokens: Arc::new(StdMutex::new(Vec::new())),
            terminated_flags: Arc::new(StdMutex::new(Vec::new())),
        }
    }
}

#[async_trait]
impl AcpChatTransport for TunnelWarmAcpTransport {
    async fn connect(
        &self,
        working_directory: Option<&std::path::Path>,
        _isolate_git_config: bool,
    ) -> Result<(Box<dyn AcpChatConnection>, PathBuf), ChatProviderError> {
        self.connect_count.fetch_add(1, Ordering::SeqCst);
        let (client_tx, mut server_rx) = mpsc::channel::<Value>(64);
        let (server_tx, client_rx) = mpsc::channel::<Value>(64);
        let alive = Arc::new(AtomicBool::new(true));
        let terminated = Arc::new(AtomicBool::new(false));
        self.terminated_flags
            .lock()
            .unwrap()
            .push(Arc::clone(&terminated));
        let resolved_cwd = working_directory
            .map(std::path::Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from("/tmp/remote-warm-acp"));

        let tf_slot = Arc::clone(&self.token_file_path);
        let obs_tokens = Arc::clone(&self.observed_tokens);
        let task_alive = Arc::clone(&alive);
        tokio::spawn(async move {
            let init = server_rx.recv().await.expect("initialize");
            server_tx
                .send(json!({
                    "jsonrpc": "2.0",
                    "id": init["id"],
                    "result": { "protocolVersion": 1 }
                }))
                .await
                .unwrap();

            let snew = server_rx.recv().await.expect("session/new");
            assert_eq!(snew["method"], "session/new");
            let mcp_env = snew["params"]["mcpServers"][0]["env"]
                .as_array()
                .expect("remote ACP mcpServers[0].env must be populated");
            assert!(
                !mcp_env.iter().any(|e| e["name"] == "DISPATCH_WORKER_TOKEN"),
                "remote ACP mcpServers must use DISPATCH_WORKER_TOKEN_FILE"
            );
            let tf_path = PathBuf::from(
                mcp_env
                    .iter()
                    .find(|e| e["name"] == "DISPATCH_WORKER_TOKEN_FILE")
                    .and_then(|e| e["value"].as_str())
                    .expect("DISPATCH_WORKER_TOKEN_FILE must be injected"),
            );
            *tf_slot.lock().unwrap() = Some(tf_path.clone());
            server_tx
                .send(json!({
                    "jsonrpc": "2.0",
                    "id": snew["id"],
                    "result": { "sessionId": "remote_acp_warm_sess_1" }
                }))
                .await
                .unwrap();

            // Handle consecutive turns on the SAME warm pooled connection!
            let mut turn_num = 0usize;
            while let Some(frame) = server_rx.recv().await {
                if frame.get("method").and_then(Value::as_str) == Some("session/prompt") {
                    turn_num += 1;
                    let tok = fs::read_to_string(&tf_path).expect("read active remote token file");
                    obs_tokens.lock().unwrap().push(tok);
                    server_tx
                        .send(json!({
                            "jsonrpc": "2.0",
                            "method": "session/update",
                            "params": {
                                "sessionId": "remote_acp_warm_sess_1",
                                "update": {
                                    "sessionUpdate": "agent_message_chunk",
                                    "content": { "type": "text", "text": format!("Warm remote reply {turn_num}") }
                                }
                            }
                        }))
                        .await
                        .unwrap();
                    server_tx
                        .send(json!({
                            "jsonrpc": "2.0",
                            "id": frame["id"],
                            "result": { "stopReason": "end_turn" }
                        }))
                        .await
                        .unwrap();
                }
            }
            task_alive.store(false, Ordering::SeqCst);
        });

        Ok((
            Box::new(TunnelWarmAcpConn {
                to_server: client_tx,
                from_server: client_rx,
                alive,
                terminated,
            }),
            resolved_cwd,
        ))
    }
}

#[tokio::test]
async fn remote_host_warm_pools_mcp_attached_acp_process_and_rotates_token_file_across_turns() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let server_data_dir = tmp.path().join("server_data");
    let host_data_dir = tmp.path().join("host_data");

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");

    let mut env = HashMap::new();
    env.insert("OBJECT_STORE_BACKEND".into(), "memory".into());
    env.insert("DISPATCH_PUBLIC_BASE_URL".into(), base_url.clone());
    let cfg = Arc::new(ServerConfig::from_map(&env).unwrap());

    let session_store = Arc::new(InMemorySessionStore::new());
    let worker_store = Arc::new(InMemoryWorkerTokenStore::new());
    let now = Utc::now();
    let owner_token = format!("{NATIVE_OWNER_TOKEN_PREFIX}e2e_warm_acp_owner_token_001");
    session_store
        .create(OwnerSession::new(
            "sess_warm_e2e_1".into(),
            hash_native_owner_token(&owner_token),
            SessionKind::NativeBearer,
            "owner_warm_e2e".into(),
            Some("warm-e2e@example.com".into()),
            Some("Warm E2E Owner".into()),
            None,
            now,
            now + ChronoDuration::hours(8),
        ))
        .await
        .unwrap();
    let auth = AuthService::new(
        Arc::clone(&cfg),
        session_store,
        worker_store,
        AuthPolicy::default(),
        system_clock(),
    );

    let backend = Arc::new(InMemoryOwnerBackend::new());
    let org_id = OrgId::new("org_warm_e2e").unwrap();
    let team_id = TeamId::new("team_warm_e2e").unwrap();
    backend
        .seed_organization(Organization::new(org_id.clone(), "Warm Org", "warm-org").unwrap())
        .await
        .unwrap();
    backend
        .seed_team(Team::new(team_id.clone(), org_id.clone(), "Platform", "PLAT").unwrap())
        .await
        .unwrap();

    let providers = dispatch_server::owner::ProviderSetupService::in_memory_default()
        .with_data_dir(server_data_dir);
    let state = AppState::with_auth(cfg, auth)
        .with_owner_backend(Arc::clone(&backend) as Arc<dyn OwnerBackend>)
        .with_provider_setup_service(providers);

    let router = build_router(state).unwrap();
    let server_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let http = reqwest::Client::new();
    let pair_resp: Value = http
        .post(format!("{base_url}/api/v1/hosts/pairing-tokens"))
        .bearer_auth(&owner_token)
        .json(&json!({ "label": "Warm ACP Worker" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let pairing_token = pair_resp["token"].as_str().unwrap().to_string();

    let warm_transport = Arc::new(TunnelWarmAcpTransport::new());
    let acp_provider: Arc<dyn HarnessProvider> = Arc::new(AntigravityChatProvider::with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&warm_transport) as Arc<dyn AcpChatTransport>,
    ));
    let provider_for_factory = Arc::clone(&acp_provider);
    let factory: CustomHarnessFactory =
        Arc::new(move |_req| Some(Arc::clone(&provider_for_factory)));

    let executor =
        HostRuntimeExecutor::new(host_data_dir.clone()).with_custom_harness_factory(factory);

    let creds = link_to_server(
        &base_url,
        &pairing_token,
        Some("Warm ACP Worker".to_string()),
        &host_data_dir,
        None,
        &executor,
    )
    .await
    .expect("host link succeeds");

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let tunnel_creds = creds.clone();
    let tunnel_exec = executor.clone();
    let tunnel_task =
        tokio::spawn(
            async move { run_tunnel_loop(tunnel_creds, tunnel_exec, None, shutdown_rx).await },
        );

    let mut online = false;
    for _ in 0..40 {
        let hosts_resp: Value = http
            .get(format!("{base_url}/api/v1/hosts"))
            .bearer_auth(&owner_token)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if hosts_resp["hosts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|h| h["id"] == creds.host_id.as_str() && h["connection_status"] == "online")
        {
            online = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(online, "remote host must register online over tunnel");

    let hired: Value = http
        .post(format!("{base_url}/api/v1/agents"))
        .bearer_auth(&owner_token)
        .json(&json!({
            "team_id": team_id.as_str(),
            "name": "Warm Remote Antigravity",
            "role": "Engineer",
            "runtime_kind": "antigravity",
            "host_id": creds.host_id.as_str(),
            "chat_autonomy_mode": "approval_required"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let agent_id = hired["id"].as_str().unwrap().to_string();

    let session_resp: Value = http
        .post(format!("{base_url}/api/v1/chat/sessions"))
        .bearer_auth(&owner_token)
        .json(&json!({
            "agent_id": agent_id,
            "scope_kind": "workspace",
            "title": "Warm Remote MCP Pool Test"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let session_id = session_resp["session"]["id"].as_str().unwrap().to_string();

    // Turn 1 over tunnel: spawns 1 ACP process with DISPATCH_WORKER_TOKEN_FILE.
    let turn1_resp: Value = http
        .post(format!(
            "{base_url}/api/v1/chat/sessions/{session_id}/turns"
        ))
        .bearer_auth(&owner_token)
        .json(&json!({ "content": "First remote MCP turn" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let turn1_id = turn1_resp["turn"]["id"].as_str().unwrap().to_string();

    let mut turn1_done = false;
    for _ in 0..40 {
        let turns: Value = http
            .get(format!(
                "{base_url}/api/v1/chat/sessions/{session_id}/turns"
            ))
            .bearer_auth(&owner_token)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if turns["turns"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["id"] == turn1_id && t["status"] == "completed")
        {
            turn1_done = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(turn1_done, "remote turn 1 must complete");

    let tf_path = warm_transport
        .token_file_path
        .lock()
        .unwrap()
        .clone()
        .expect("token file path captured on turn 1");
    assert_eq!(
        fs::read(&tf_path).expect("idle remote token file"),
        b"",
        "remote token file must be wiped to 0 bytes while idle between turns"
    );
    assert_eq!(warm_transport.connect_count.load(Ordering::SeqCst), 1);

    // Turn 2 over tunnel: reuses the EXACT same warm pooled ACP process & rotates fresh token!
    let turn2_resp: Value = http
        .post(format!(
            "{base_url}/api/v1/chat/sessions/{session_id}/turns"
        ))
        .bearer_auth(&owner_token)
        .json(&json!({ "content": "Second remote MCP turn" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let turn2_id = turn2_resp["turn"]["id"].as_str().unwrap().to_string();

    let mut turn2_done = false;
    for _ in 0..40 {
        let turns: Value = http
            .get(format!(
                "{base_url}/api/v1/chat/sessions/{session_id}/turns"
            ))
            .bearer_auth(&owner_token)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if turns["turns"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["id"] == turn2_id && t["status"] == "completed")
        {
            turn2_done = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(turn2_done, "remote turn 2 must complete");

    assert_eq!(
        warm_transport.connect_count.load(Ordering::SeqCst),
        1,
        "remote MCP-attached ACP session must reuse the single warm pooled process across turns"
    );
    let tokens = warm_transport.observed_tokens.lock().unwrap().clone();
    assert_eq!(tokens.len(), 2);
    assert!(tokens[0].starts_with("dsp_wrk_"));
    assert!(tokens[1].starts_with("dsp_wrk_"));
    assert_ne!(
        tokens[0], tokens[1],
        "each remote turn must rotate a distinct per-turn worker token into the token file"
    );
    assert_eq!(
        fs::read(&tf_path).expect("idle remote token file after turn 2"),
        b""
    );

    // Compacting session over tunnel evicts the warm pooled ACP process & deletes its token dir!
    let compact_res = http
        .post(format!(
            "{base_url}/api/v1/chat/sessions/{session_id}/compact"
        ))
        .bearer_auth(&owner_token)
        .send()
        .await
        .unwrap();
    assert_eq!(compact_res.status(), reqwest::StatusCode::OK);
    assert!(
        !tf_path.parent().unwrap().exists(),
        "remote session compact/evict must remove the pooled ACP token directory"
    );
    assert!(
        warm_transport.terminated_flags.lock().unwrap()[0].load(Ordering::SeqCst),
        "remote session compact/evict must terminate the pooled ACP process"
    );

    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), tunnel_task).await;
    server_handle.abort();
}

struct ScriptedRemoteNativeCompactCodex {
    turn_handles_seen: Arc<StdMutex<Vec<Option<Value>>>>,
    compact_calls: Arc<StdMutex<Vec<Value>>>,
    evicted_sessions: Arc<StdMutex<Vec<String>>>,
}

impl ScriptedRemoteNativeCompactCodex {
    fn new() -> Self {
        Self {
            turn_handles_seen: Arc::new(StdMutex::new(Vec::new())),
            compact_calls: Arc::new(StdMutex::new(Vec::new())),
            evicted_sessions: Arc::new(StdMutex::new(Vec::new())),
        }
    }
}

#[async_trait]
impl HarnessProvider for ScriptedRemoteNativeCompactCodex {
    fn runtime_kind(&self) -> RuntimeKind {
        RuntimeKind::Codex
    }

    fn descriptor(&self) -> HarnessProviderDescriptor {
        HarnessProviderDescriptor {
            runtime_kind: RuntimeKind::Codex,
            provider_id: "scripted-remote-codex".to_string(),
            display_name: "Scripted Remote Codex".to_string(),
            configured: true,
            models: vec!["gpt-5.3-codex".to_string()],
            capabilities: HarnessCapabilities {
                supports_streaming: true,
                supports_session_resume: true,
                supports_mcp: true,
                supports_steer: true,
                supports_interrupt: true,
                supports_worktree_edits: true,
                supports_native_compact: true,
            },
        }
    }

    async fn run_turn(
        &self,
        req: ChatProviderTurnRequest,
        event_tx: mpsc::Sender<ChatTurnEvent>,
    ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
        self.turn_handles_seen
            .lock()
            .unwrap()
            .push(req.existing_handle.clone());
        let _ = event_tx
            .send(ChatTurnEvent::TurnStarted {
                runtime_kind: RuntimeKind::Codex,
                model: Some("gpt-5.3-codex".to_string()),
                resumed_session: req.existing_handle.is_some(),
            })
            .await;
        let _ = event_tx
            .send(ChatTurnEvent::ContextUsageUpdated {
                used_tokens: 132_000,
                max_tokens: 258_400,
            })
            .await;
        let _ = event_tx
            .send(ChatTurnEvent::DeltaText {
                delta: "Remote codex reply.".to_string(),
            })
            .await;
        let handle = req.existing_handle.unwrap_or_else(|| {
            json!({
                "provider": "codex",
                "thread_id": "thr_remote_codex_77",
                "autonomy": "approval_required"
            })
        });
        Ok(ChatProviderTurnOutput {
            new_handle: Some(handle),
            final_text: Some("Remote codex reply.".to_string()),
            model: Some("gpt-5.3-codex".to_string()),
            interrupted: false,
        })
    }

    async fn steer_turn(
        &self,
        _session_id: &ChatSessionId,
        _turn_id: &ChatTurnId,
        _guidance: &str,
    ) -> Result<(), ChatProviderError> {
        Ok(())
    }

    async fn interrupt_turn(
        &self,
        _session_id: &ChatSessionId,
        _turn_id: &ChatTurnId,
        _reason: &str,
    ) -> Result<(), ChatProviderError> {
        Ok(())
    }

    async fn compact_session(
        &self,
        req: ChatSessionCompactRequest,
    ) -> Result<ChatSessionCompactOutput, ChatProviderError> {
        assert!(
            req.working_directory.is_some(),
            "dispatch-host must pass a host-local isolated workspace directory to compact_session"
        );
        self.compact_calls
            .lock()
            .unwrap()
            .push(req.existing_handle.clone());
        let mut updated = req.existing_handle;
        if let Some(obj) = updated.as_object_mut() {
            obj.insert("compacted_natively".to_string(), json!(true));
        }
        Ok(ChatSessionCompactOutput {
            updated_handle: Some(updated),
            used_tokens: Some(19_500),
            max_tokens: Some(258_400),
        })
    }

    async fn evict_session(&self, _org_id: &OrgId, session_id: &ChatSessionId) {
        self.evicted_sessions
            .lock()
            .unwrap()
            .push(session_id.as_str().to_string());
    }
}

#[tokio::test]
async fn remote_host_tunnel_native_compact_preserves_codex_thread_and_short_circuits_acp() {
    let tmp = tempfile::tempdir().unwrap();
    let server_data_dir = tmp.path().join("server-data");
    let host_data_dir = tmp.path().join("host-data");

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");

    let mut env = HashMap::new();
    env.insert("OBJECT_STORE_BACKEND".into(), "memory".into());
    env.insert("DISPATCH_PUBLIC_BASE_URL".into(), base_url.clone());
    let cfg = Arc::new(ServerConfig::from_map(&env).unwrap());
    let session_store = Arc::new(InMemorySessionStore::new());
    let worker_store = Arc::new(InMemoryWorkerTokenStore::new());
    let owner_token = format!("{NATIVE_OWNER_TOKEN_PREFIX}native_compact_e2e_tok");
    let now = Utc::now();
    session_store
        .create(OwnerSession::new(
            "sess_native_cmp_1".into(),
            hash_native_owner_token(&owner_token),
            SessionKind::NativeBearer,
            "owner_native_cmp".into(),
            Some("owner@example.com".into()),
            Some("Owner".into()),
            None,
            now,
            now + ChronoDuration::hours(8),
        ))
        .await
        .unwrap();
    let auth = AuthService::new(
        Arc::clone(&cfg),
        session_store,
        worker_store,
        AuthPolicy::default(),
        system_clock(),
    );

    let backend = Arc::new(InMemoryOwnerBackend::new());
    let org_id = OrgId::new("org_remote_cmp").unwrap();
    let team_id = TeamId::new("team_remote_cmp").unwrap();
    backend
        .seed_organization(Organization::new(org_id.clone(), "Remote Org", "remote-org").unwrap())
        .await
        .unwrap();
    backend
        .seed_team(Team::new(team_id.clone(), org_id.clone(), "Core", "CORE").unwrap())
        .await
        .unwrap();

    let providers = dispatch_server::owner::ProviderSetupService::in_memory_default()
        .with_data_dir(server_data_dir);
    let state = AppState::with_auth(cfg, auth)
        .with_owner_backend(Arc::clone(&backend) as Arc<dyn OwnerBackend>)
        .with_provider_setup_service(providers);

    let router = build_router(state).unwrap();
    let server_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let http = reqwest::Client::new();
    let pair_resp: Value = http
        .post(format!("{base_url}/api/v1/hosts/pairing-tokens"))
        .bearer_auth(&owner_token)
        .json(&json!({ "label": "Native Compact Worker" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let pairing_token = pair_resp["token"].as_str().unwrap().to_string();

    let remote_codex = Arc::new(ScriptedRemoteNativeCompactCodex::new());
    let remote_acp = Arc::new(ScriptedRemoteHarness::new(RuntimeKind::Antigravity));
    let codex_for_factory = Arc::clone(&remote_codex);
    let acp_for_factory = Arc::clone(&remote_acp);
    let factory: CustomHarnessFactory = Arc::new(move |req| match req.runtime_kind {
        RuntimeKind::Codex => Some(Arc::clone(&codex_for_factory) as Arc<dyn HarnessProvider>),
        RuntimeKind::Antigravity => Some(Arc::clone(&acp_for_factory) as Arc<dyn HarnessProvider>),
        _ => None,
    });

    let executor =
        HostRuntimeExecutor::new(host_data_dir.clone()).with_custom_harness_factory(factory);
    let creds = link_to_server(
        &base_url,
        &pairing_token,
        Some("Native Compact Worker".to_string()),
        &host_data_dir,
        None,
        &executor,
    )
    .await
    .expect("host link succeeds");

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let tunnel_creds = creds.clone();
    let tunnel_exec = executor.clone();
    let tunnel_task =
        tokio::spawn(
            async move { run_tunnel_loop(tunnel_creds, tunnel_exec, None, shutdown_rx).await },
        );

    let mut online = false;
    for _ in 0..40 {
        let hosts_resp: Value = http
            .get(format!("{base_url}/api/v1/hosts"))
            .bearer_auth(&owner_token)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if hosts_resp["hosts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|h| h["id"] == creds.host_id.as_str() && h["connection_status"] == "online")
        {
            online = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(online, "remote host must register online over tunnel");

    // 1. Remote Codex agent: native compact over tunnel preserves thread_id & updates tokens!
    let codex_agent: Value = http
        .post(format!("{base_url}/api/v1/agents"))
        .bearer_auth(&owner_token)
        .json(&json!({
            "team_id": team_id.as_str(),
            "name": "Remote Codex Engineer",
            "role": "Engineer",
            "runtime_kind": "codex",
            "host_id": creds.host_id.as_str(),
            "chat_autonomy_mode": "approval_required"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let codex_agent_id = codex_agent["id"].as_str().unwrap().to_string();

    let codex_sess: Value = http
        .post(format!("{base_url}/api/v1/chat/sessions"))
        .bearer_auth(&owner_token)
        .json(&json!({
            "agent_id": codex_agent_id,
            "scope_kind": "workspace",
            "title": "Remote Codex Native Compact"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let codex_sid = codex_sess["session"]["id"].as_str().unwrap().to_string();

    // Run Turn 1 so the persisted handle (`thr_remote_codex_77`) is saved.
    let t1: Value = http
        .post(format!("{base_url}/api/v1/chat/sessions/{codex_sid}/turns"))
        .bearer_auth(&owner_token)
        .json(&json!({ "content": "Remote turn 1" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let t1_id = t1["turn"]["id"].as_str().unwrap().to_string();
    let mut t1_done = false;
    for _ in 0..40 {
        let turns: Value = http
            .get(format!("{base_url}/api/v1/chat/sessions/{codex_sid}/turns"))
            .bearer_auth(&owner_token)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if turns["turns"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["id"] == t1_id && t["status"] == "completed")
        {
            t1_done = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(t1_done, "remote codex turn 1 must complete");

    // Trigger `/compact` over the tunnel!
    let cmp_resp: Value = http
        .post(format!(
            "{base_url}/api/v1/chat/sessions/{codex_sid}/compact"
        ))
        .bearer_auth(&owner_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(cmp_resp["context_usage"]["used_tokens"], 19_500);
    assert_eq!(cmp_resp["context_usage"]["max_tokens"], 258_400);
    assert_eq!(
        remote_codex.compact_calls.lock().unwrap().len(),
        1,
        "HostRpcRequest::SessionNativeCompact must invoke remote Codex provider"
    );
    assert!(
        remote_codex.evicted_sessions.lock().unwrap().is_empty(),
        "native compaction must NOT evict the remote Codex session"
    );
    let stored_handle = backend
        .get_chat_runtime_handle(&org_id, &ChatSessionId::new(&codex_sid).unwrap())
        .await
        .unwrap()
        .expect("persisted Codex handle must be preserved after native compaction");
    assert_eq!(
        stored_handle.handle_json["thread_id"],
        "thr_remote_codex_77"
    );
    assert_eq!(stored_handle.handle_json["compacted_natively"], true);

    // Run Turn 2 and confirm the exact preserved handle is resumed over the tunnel!
    let t2: Value = http
        .post(format!("{base_url}/api/v1/chat/sessions/{codex_sid}/turns"))
        .bearer_auth(&owner_token)
        .json(&json!({ "content": "Remote turn 2 after compact" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let t2_id = t2["turn"]["id"].as_str().unwrap().to_string();
    let mut t2_done = false;
    for _ in 0..40 {
        let turns: Value = http
            .get(format!("{base_url}/api/v1/chat/sessions/{codex_sid}/turns"))
            .bearer_auth(&owner_token)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if turns["turns"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["id"] == t2_id && t["status"] == "completed")
        {
            t2_done = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(t2_done, "remote codex turn 2 must complete");
    let seen = remote_codex.turn_handles_seen.lock().unwrap().clone();
    assert_eq!(seen.len(), 2);
    assert!(seen[0].is_none());
    assert_eq!(
        seen[1].as_ref().unwrap()["thread_id"],
        "thr_remote_codex_77",
        "Turn 2 must resume the natively compacted remote Codex thread"
    );

    // 2. Remote ACP agent: short-circuits with UnsupportedCapability (no native compact RPC)
    //    and falls back to server-side summary compaction + eviction.
    let acp_agent: Value = http
        .post(format!("{base_url}/api/v1/agents"))
        .bearer_auth(&owner_token)
        .json(&json!({
            "team_id": team_id.as_str(),
            "name": "Remote ACP Engineer",
            "role": "Engineer",
            "runtime_kind": "antigravity",
            "host_id": creds.host_id.as_str(),
            "chat_autonomy_mode": "approval_required"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let acp_agent_id = acp_agent["id"].as_str().unwrap().to_string();

    let acp_sess: Value = http
        .post(format!("{base_url}/api/v1/chat/sessions"))
        .bearer_auth(&owner_token)
        .json(&json!({
            "agent_id": acp_agent_id,
            "scope_kind": "workspace",
            "title": "Remote ACP Fallback Compact"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let acp_sid = acp_sess["session"]["id"].as_str().unwrap().to_string();
    let acp_t1: Value = http
        .post(format!("{base_url}/api/v1/chat/sessions/{acp_sid}/turns"))
        .bearer_auth(&owner_token)
        .json(&json!({ "content": "Remote ACP turn 1" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let acp_t1_id = acp_t1["turn"]["id"].as_str().unwrap().to_string();
    let mut acp_done = false;
    for _ in 0..40 {
        let turns: Value = http
            .get(format!("{base_url}/api/v1/chat/sessions/{acp_sid}/turns"))
            .bearer_auth(&owner_token)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if turns["turns"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["id"] == acp_t1_id && t["status"] == "completed")
        {
            acp_done = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(acp_done, "remote ACP turn 1 must complete");

    let acp_cmp_status = http
        .post(format!("{base_url}/api/v1/chat/sessions/{acp_sid}/compact"))
        .bearer_auth(&owner_token)
        .send()
        .await
        .unwrap()
        .status();
    assert_eq!(acp_cmp_status, reqwest::StatusCode::OK);
    assert!(
        backend
            .get_chat_runtime_handle(&org_id, &ChatSessionId::new(&acp_sid).unwrap())
            .await
            .unwrap()
            .is_none(),
        "remote ACP compaction must fall back to server-side compaction and delete handle"
    );
    assert!(
        remote_acp
            .evicted_sessions
            .lock()
            .unwrap()
            .contains(&acp_sid),
        "remote ACP fallback compaction must evict the remote pooled session"
    );

    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), tunnel_task).await;
    server_handle.abort();
}
