//! Deterministic unit & integration tests for:
//! - Generic [`AcpChatProvider`] in Cursor Local ACP mode (`cursor-agent acp`) with live streaming,
//!   session resume, local worktree `cwd`, scoped `dispatch-mcp`, and live mid-turn Decision Inbox
//!   approvals.
//! - [`ManagedCodexSupervisor`] & [`ManagedCodexChatProvider`] lazy launch, crash restart, and
//!   clean teardown on shutdown / drop.
//! - [`ProviderAuthManager`] official CLI browser-OAuth flows (`codex login --device-auth`,
//!   `agy login --no-browser`, `NO_OPEN_BROWSER=1 cursor-agent login`), URL & device-code parsing,
//!   hard cap (1 active session per `(org_id, runtime_kind)`), bounded stdin code submission,
//!   cancellation, TTL timeout, and automatic post-login hot-reload.
//! - [`SecretCipher`] AES-256-GCM authenticated encryption, AAD binding, tamper rejection, and
//!   secret redaction.
//! - Owner HTTP `/api/v1/providers*` endpoints with CSRF enforcement, encrypted persistence,
//!   mock loopback Codex WS & Cursor Cloud HTTP probes, and org-scoped hot-reloading.

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Method, Request, StatusCode, header};
use axum::routing::get;
use chrono::{Duration as ChronoDuration, Utc};
use dispatch_core::{
    AgentId, ChatAutonomyMode, ChatSessionId, ChatTurnId, DecisionCardId, OrgId, Organization,
    RuntimeKind, ServerConfig,
};
use dispatch_server::auth::crypto::{
    WEB_SESSION_TOKEN_PREFIX, hash_csrf_token, hash_web_session_token,
};
use dispatch_server::auth::{
    AuthPolicy, AuthService, CSRF_HEADER_NAME, InMemorySessionStore, InMemoryWorkerTokenStore,
    OwnerSession, SESSION_COOKIE_NAME, SecretCipher, SecretToken, SessionKind, SessionStore,
    system_clock,
};
use dispatch_server::owner::{
    InMemoryOwnerBackend, MODE_CLOUD_API, MODE_EXTERNAL_WS, MODE_LOCAL_ACP, MODE_MANAGED_LOCAL,
    ProviderSetupService,
};
use dispatch_server::runtime::{
    AcpChatConnection, AcpChatProvider, AcpChatTransport, CancelApprovalOutcome,
    ChatApprovalBridge, ChatApprovalDecision, ChatApprovalRequest, ChatProviderError,
    ChatProviderTurnRequest, ChatTurnEvent, CliCommandOutput, CliCommandSpec, CliLoginSpec,
    HarnessProvider, ManagedCodexChatProvider, ManagedCodexConfig, ManagedCodexProcess,
    ManagedCodexSupervisor, ManagedCodexTransport, McpBridgeConfig, PendingChatApproval,
    ProviderAuthError, ProviderAuthKiller, ProviderAuthManager, ProviderAuthProcess,
    ProviderAuthSessionState, ProviderCliTransport, RuntimeSecret, extract_device_code,
    extract_official_auth_url,
};
use dispatch_server::writing::config::AcpHarnessConfig;
use dispatch_server::{AppState, build_router};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;
use tower::ServiceExt;

// ---------------------------------------------------------------------------
// 1. SecretCipher AES-256-GCM & AAD Binding Tests
// ---------------------------------------------------------------------------

#[test]
fn secret_cipher_encrypts_with_unique_nonces_and_rejects_wrong_aad_or_tamper() {
    let cipher = SecretCipher::generate_ephemeral().expect("generate ephemeral key");
    let other_cipher = SecretCipher::generate_ephemeral().expect("generate other key");
    let aad = b"dispatch:provider-secret:v1:org_alpha:cursor_cloud";
    let wrong_aad = b"dispatch:provider-secret:v1:org_beta:cursor_cloud";
    let secret = b"cursor_live_super_secret_api_key_999";

    let (ct1, nonce1) = cipher.encrypt(aad, secret).expect("encrypt 1");
    let (ct2, nonce2) = cipher.encrypt(aad, secret).expect("encrypt 2");
    assert_eq!(nonce1.len(), 12);
    assert_eq!(nonce2.len(), 12);
    assert_ne!(nonce1, nonce2, "every write must use a fresh random nonce");
    assert_ne!(ct1, ct2, "ciphertexts must be randomized");
    assert_ne!(ct1, secret, "ciphertext must never equal plaintext");

    let plain = cipher
        .decrypt_token(aad, &ct1, &nonce1)
        .expect("decrypt valid ciphertext");
    assert_eq!(plain.expose(), std::str::from_utf8(secret).unwrap());
    assert_eq!(format!("{plain:?}"), "[REDACTED]");
    assert!(format!("{cipher:?}").contains("[REDACTED]"));

    // Wrong AAD (cross-org / cross-runtime) MUST fail authentication.
    assert!(cipher.decrypt(wrong_aad, &ct1, &nonce1).is_err());

    // Wrong key MUST fail authentication.
    assert!(other_cipher.decrypt(aad, &ct1, &nonce1).is_err());

    // Tampered ciphertext MUST fail authentication.
    let mut tampered = ct1.clone();
    tampered[0] ^= 0xff;
    assert!(cipher.decrypt(aad, &tampered, &nonce1).is_err());

    // Invalid nonce length MUST fail.
    assert!(cipher.decrypt(aad, &ct1, &[0u8; 8]).is_err());
}

// ---------------------------------------------------------------------------
// 2. Generic AcpChatProvider — Cursor Local ACP (`cursor-agent acp`) Parity
// ---------------------------------------------------------------------------

struct MockAcpConn {
    sent: Arc<Mutex<Vec<Value>>>,
    scripted: VecDeque<Value>,
    alive: Arc<AtomicBool>,
    terminated: Arc<AtomicBool>,
}

#[async_trait]
impl AcpChatConnection for MockAcpConn {
    async fn send_frame(&mut self, frame: Value) -> Result<(), ChatProviderError> {
        self.sent.lock().unwrap().push(frame);
        Ok(())
    }

    async fn recv_frame(&mut self) -> Result<Option<Value>, ChatProviderError> {
        Ok(self.scripted.pop_front())
    }

    fn drain_stale_frames(&mut self) {}

    fn is_alive(&self) -> bool {
        self.alive.load(Ordering::SeqCst)
    }

    async fn terminate(&mut self) {
        self.alive.store(false, Ordering::SeqCst);
        self.terminated.store(true, Ordering::SeqCst);
    }
}

struct MockAcpTransport {
    connections: Mutex<VecDeque<MockAcpConn>>,
    observed_cwds: Mutex<Vec<Option<PathBuf>>>,
}

#[async_trait]
impl AcpChatTransport for MockAcpTransport {
    async fn connect(
        &self,
        working_directory: Option<&Path>,
    ) -> Result<(Box<dyn AcpChatConnection>, PathBuf), ChatProviderError> {
        self.observed_cwds
            .lock()
            .unwrap()
            .push(working_directory.map(Path::to_path_buf));
        let conn = self
            .connections
            .lock()
            .unwrap()
            .pop_front()
            .expect("scripted mock ACP connection");
        let resolved = working_directory
            .map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from("/tmp/cursor-sandbox"));
        Ok((Box::new(conn), resolved))
    }
}

struct AutoApproveBridge {
    requests: Mutex<Vec<ChatApprovalRequest>>,
}

#[async_trait]
impl ChatApprovalBridge for AutoApproveBridge {
    async fn request_approval(&self, req: ChatApprovalRequest) -> Option<PendingChatApproval> {
        self.requests.lock().unwrap().push(req);
        let (tx, rx) = oneshot::channel();
        let card_id = DecisionCardId::new("card_cursor_acp_1").unwrap();
        let _ = tx.send(ChatApprovalDecision::Approved {
            decision_card_id: card_id.clone(),
            resolution: "Approved by owner".to_string(),
        });
        Some(PendingChatApproval::new(card_id, rx, || true))
    }

    async fn cancel_approval(
        &self,
        _decision_card_id: &DecisionCardId,
        _resolution: &str,
        _reason: &str,
    ) -> CancelApprovalOutcome {
        CancelApprovalOutcome::Cancelled
    }
}

#[tokio::test]
async fn acp_chat_provider_cursor_local_supports_streaming_resume_worktree_mcp_and_approvals() {
    let sent_turn1 = Arc::new(Mutex::new(Vec::new()));
    let conn1 = MockAcpConn {
        sent: Arc::clone(&sent_turn1),
        scripted: VecDeque::from(vec![
            json!({ "jsonrpc": "2.0", "id": 1, "result": { "agentCapabilities": { "loadSession": true } } }),
            json!({ "jsonrpc": "2.0", "id": 2, "result": { "sessionId": "cur_sess_42" } }),
            // Mid-turn permission request requiring owner Decision Inbox approval.
            json!({
                "jsonrpc": "2.0",
                "id": 99,
                "method": "session/request_permission",
                "params": {
                    "sessionId": "cur_sess_42",
                    "toolCall": {
                        "title": "Run cargo test",
                        "kind": "execute",
                        "rawInput": { "command": "cargo test" }
                    },
                    "options": [
                        { "optionId": "allow_once", "kind": "allow_once", "name": "Allow once" },
                        { "optionId": "reject_once", "kind": "reject_once", "name": "Reject" }
                    ]
                }
            }),
            // Streaming delta chunks.
            json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "update": {
                        "sessionUpdate": "agent_message_chunk",
                        "content": { "type": "text", "text": "Cursor ACP " }
                    }
                }
            }),
            json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "update": {
                        "sessionUpdate": "agent_message_chunk",
                        "content": { "type": "text", "text": "streaming parity!" }
                    }
                }
            }),
            json!({ "jsonrpc": "2.0", "id": 3, "result": { "stopReason": "end_turn", "model": "claude-4.5-sonnet" } }),
        ]),
        alive: Arc::new(AtomicBool::new(true)),
        terminated: Arc::new(AtomicBool::new(false)),
    };

    let sent_turn2 = Arc::new(Mutex::new(Vec::new()));
    let conn2 = MockAcpConn {
        sent: Arc::clone(&sent_turn2),
        scripted: VecDeque::from(vec![
            json!({ "jsonrpc": "2.0", "id": 1, "result": { "agentCapabilities": { "loadSession": true } } }),
            json!({ "jsonrpc": "2.0", "id": 2, "result": { "sessionId": "cur_sess_42" } }),
            json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "update": {
                        "sessionUpdate": "agent_message_chunk",
                        "content": { "type": "text", "text": "Resumed turn 2." }
                    }
                }
            }),
            json!({ "jsonrpc": "2.0", "id": 3, "result": { "stopReason": "end_turn" } }),
        ]),
        alive: Arc::new(AtomicBool::new(true)),
        terminated: Arc::new(AtomicBool::new(false)),
    };

    let transport = Arc::new(MockAcpTransport {
        connections: Mutex::new(VecDeque::from(vec![conn1, conn2])),
        observed_cwds: Mutex::new(Vec::new()),
    });

    let cfg = AcpHarnessConfig {
        binary: "cursor-agent".to_string(),
        args: vec!["acp".to_string()],
        inherit_user_home: true,
        ..AcpHarnessConfig::default()
    };
    let provider = AcpChatProvider::cursor_local_with_transport(
        cfg,
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    )
    .with_mcp_bin("/usr/local/bin/dispatch-mcp");

    let desc = provider.descriptor();
    assert_eq!(desc.runtime_kind, RuntimeKind::CursorCloud);
    assert_eq!(desc.provider_id, "cursor-acp");
    assert_eq!(desc.display_name, "Cursor Local ACP");
    assert!(desc.configured);
    assert!(desc.capabilities.supports_streaming);
    assert!(desc.capabilities.supports_session_resume);
    assert!(desc.capabilities.supports_mcp);
    assert!(desc.capabilities.supports_interrupt);
    assert!(desc.capabilities.supports_worktree_edits);

    let approval_bridge = Arc::new(AutoApproveBridge {
        requests: Mutex::new(Vec::new()),
    });

    let mcp_bridge = McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("dsp_wrk_cursor_ephemeral_token_1"),
    );

    let req1 = ChatProviderTurnRequest {
        org_id: OrgId::new("org_cursor").unwrap(),
        session_id: ChatSessionId::new("chat_cursor_1").unwrap(),
        turn_id: ChatTurnId::new("turn_1").unwrap(),
        turn_seq: 1,
        agent_id: AgentId::new("agt_cursor").unwrap(),
        agent_name: "Cursor Builder".to_string(),
        agent_role: "engineer".to_string(),
        model: Some("claude-4.5-sonnet".to_string()),
        profile: None,
        prompt: "Run tests in the worktree".to_string(),
        workspace_context: "repo: acme/dispatch".to_string(),
        history: Vec::new(),
        effective_autonomy: ChatAutonomyMode::ApprovalRequired,
        working_directory: Some("/tmp/dispatch-worktrees/chat_cursor_1".to_string()),
        repository: Some("acme/dispatch".to_string()),
        base_ref: Some("main".to_string()),
        existing_handle: None,
        mcp_bridge: Some(mcp_bridge.clone()),
        timeout: Duration::from_secs(5),
        approval_bridge: Some(Arc::clone(&approval_bridge) as Arc<dyn ChatApprovalBridge>),
        approval_timeout: Some(Duration::from_secs(5)),
    };

    let (tx1, mut rx1) = mpsc::channel(32);
    let out1 = provider
        .run_turn(req1.clone(), tx1)
        .await
        .expect("turn 1 should succeed");
    assert_eq!(
        out1.final_text.as_deref(),
        Some("Cursor ACP streaming parity!")
    );
    let handle = out1.new_handle.expect("turn 1 handle");
    assert_eq!(handle["provider"], "cursor_acp");
    assert_eq!(handle["session_id"], "cur_sess_42");
    assert_eq!(handle["has_mcp"], true);

    // Verify live approval bridge was invoked and ACP permission response was sent back.
    assert_eq!(approval_bridge.requests.lock().unwrap().len(), 1);
    {
        let sent1 = sent_turn1.lock().unwrap();
        assert!(sent1.iter().any(|f| f.get("method").and_then(Value::as_str)
            == Some("session/new")
            && f["params"]["mcpServers"][0]["command"] == "/usr/local/bin/dispatch-mcp"));
        assert!(
            sent1
                .iter()
                .any(|f| f.get("id").and_then(Value::as_u64) == Some(99)
                    && f["result"]["outcome"]["optionId"] == "allow_once")
        );
    }

    // Verify TurnStarted + DeltaText events emitted with RuntimeKind::CursorCloud.
    let mut saw_started = false;
    let mut deltas = String::new();
    while let Ok(ev) = rx1.try_recv() {
        match ev {
            ChatTurnEvent::TurnStarted {
                runtime_kind,
                resumed_session,
                ..
            } => {
                assert_eq!(runtime_kind, RuntimeKind::CursorCloud);
                assert!(!resumed_session);
                saw_started = true;
            }
            ChatTurnEvent::DeltaText { delta } => deltas.push_str(&delta),
            _ => {}
        }
    }
    assert!(saw_started);
    assert_eq!(deltas, "Cursor ACP streaming parity!");

    // Turn 2 resumes via `session/load` with the `cursor_acp` handle!
    let mut req2 = req1;
    req2.turn_id = ChatTurnId::new("turn_2").unwrap();
    req2.turn_seq = 2;
    req2.existing_handle = Some(handle);
    let (tx2, mut rx2) = mpsc::channel(32);
    let out2 = provider
        .run_turn(req2, tx2)
        .await
        .expect("turn 2 resume should succeed");
    assert_eq!(out2.final_text.as_deref(), Some("Resumed turn 2."));
    assert!(
        sent_turn2
            .lock()
            .unwrap()
            .iter()
            .any(
                |f| f.get("method").and_then(Value::as_str) == Some("session/load")
                    && f["params"]["sessionId"] == "cur_sess_42"
            )
    );
    let mut saw_resumed = false;
    while let Ok(ev) = rx2.try_recv() {
        if let ChatTurnEvent::TurnStarted {
            resumed_session: true,
            ..
        } = ev
        {
            saw_resumed = true;
        }
    }
    assert!(saw_resumed);
}

// ---------------------------------------------------------------------------
// 3. ManagedCodexSupervisor Lifecycle Tests (Lazy Spawn, Restart, Teardown)
// ---------------------------------------------------------------------------

struct MockManagedCodexProc {
    ws_url: String,
    alive: Arc<AtomicBool>,
    terminated_count: Arc<AtomicUsize>,
}

impl ManagedCodexProcess for MockManagedCodexProc {
    fn ws_url(&self) -> &str {
        &self.ws_url
    }

    fn is_alive(&self) -> bool {
        self.alive.load(Ordering::SeqCst)
    }

    fn terminate(&self) {
        self.alive.store(false, Ordering::SeqCst);
        self.terminated_count.fetch_add(1, Ordering::SeqCst);
    }
}

struct MockManagedCodexTransport {
    spawn_count: AtomicUsize,
    terminated_count: Arc<AtomicUsize>,
    current_alive: Mutex<Option<Arc<AtomicBool>>>,
}

#[async_trait]
impl ManagedCodexTransport for MockManagedCodexTransport {
    async fn spawn(
        &self,
        _config: &ManagedCodexConfig,
    ) -> Result<Box<dyn ManagedCodexProcess>, ChatProviderError> {
        let idx = self.spawn_count.fetch_add(1, Ordering::SeqCst) + 1;
        let alive = Arc::new(AtomicBool::new(true));
        *self.current_alive.lock().unwrap() = Some(Arc::clone(&alive));
        Ok(Box::new(MockManagedCodexProc {
            ws_url: format!("ws://127.0.0.1:{}", 45000 + idx),
            alive,
            terminated_count: Arc::clone(&self.terminated_count),
        }))
    }
}

#[tokio::test]
async fn managed_codex_supervisor_lazily_spawns_restarts_on_crash_and_cleans_up_on_drop() {
    let terminated_count = Arc::new(AtomicUsize::new(0));
    let transport = Arc::new(MockManagedCodexTransport {
        spawn_count: AtomicUsize::new(0),
        terminated_count: Arc::clone(&terminated_count),
        current_alive: Mutex::new(None),
    });

    {
        let supervisor = Arc::new(ManagedCodexSupervisor::with_transport(
            ManagedCodexConfig::default(),
            Arc::clone(&transport) as Arc<dyn ManagedCodexTransport>,
        ));
        let provider = ManagedCodexChatProvider::new(Arc::clone(&supervisor));
        assert!(provider.descriptor().configured);
        assert_eq!(provider.descriptor().provider_id, "codex-managed-local");

        // Lazy: zero spawns before first use.
        assert_eq!(transport.spawn_count.load(Ordering::SeqCst), 0);

        // First call spawns once.
        let _ = supervisor.ensure_provider().await.expect("spawn #1");
        assert_eq!(transport.spawn_count.load(Ordering::SeqCst), 1);
        assert_eq!(
            supervisor.current_ws_url().await.as_deref(),
            Some("ws://127.0.0.1:45001")
        );

        // Second call reuses live process without spawning.
        let _ = supervisor.ensure_provider().await.expect("reuse #1");
        assert_eq!(transport.spawn_count.load(Ordering::SeqCst), 1);

        // Simulate crash -> supervisor automatically restarts on next ensure_provider.
        transport
            .current_alive
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .store(false, Ordering::SeqCst);
        let _ = supervisor.ensure_provider().await.expect("respawn #2");
        assert_eq!(transport.spawn_count.load(Ordering::SeqCst), 2);
        assert_eq!(
            supervisor.current_ws_url().await.as_deref(),
            Some("ws://127.0.0.1:45002")
        );

        // Explicit shutdown terminates cleanly.
        supervisor.shutdown().await;
        assert!(supervisor.current_ws_url().await.is_none());

        // Spawn once more so Drop cleans it up.
        let _ = supervisor.ensure_provider().await.expect("spawn #3");
        assert_eq!(transport.spawn_count.load(Ordering::SeqCst), 3);
    }

    assert!(
        terminated_count.load(Ordering::SeqCst) >= 3,
        "all supervised instances must be terminated on crash/shutdown/Drop"
    );
}

// ---------------------------------------------------------------------------
// 4. ProviderAuthManager Tests (URL/Device Parse, Hard Cap, Code Stdin, Cancel, TTL)
// ---------------------------------------------------------------------------

struct MockAuthKiller {
    killed: Arc<AtomicBool>,
}

impl ProviderAuthKiller for MockAuthKiller {
    fn terminate(&self) {
        self.killed.store(true, Ordering::SeqCst);
    }
}

struct MockAuthProcess {
    received_codes: Arc<Mutex<Vec<String>>>,
    output_rx: Option<mpsc::Receiver<String>>,
    exit_rx: Option<oneshot::Receiver<Option<i32>>>,
    killed: Arc<AtomicBool>,
    complete_on_code: Option<oneshot::Sender<Option<i32>>>,
}

impl ProviderAuthProcess for MockAuthProcess {
    fn write_stdin_secret(&mut self, secret: &SecretToken) -> Result<(), ProviderAuthError> {
        self.received_codes
            .lock()
            .unwrap()
            .push(secret.expose().to_string());
        if let Some(tx) = self.complete_on_code.take() {
            let _ = tx.send(Some(0));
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
        Arc::new(MockAuthKiller {
            killed: Arc::clone(&self.killed),
        })
    }
}

type SpawnBehaviorFn = Box<
    dyn Fn(&CliLoginSpec) -> Result<Box<dyn ProviderAuthProcess>, ProviderAuthError> + Send + Sync,
>;

struct MockCliTransport {
    binaries: Mutex<HashMap<String, bool>>,
    status_outputs: Mutex<HashMap<String, CliCommandOutput>>,
    logout_calls: Mutex<Vec<CliCommandSpec>>,
    spawn_calls: Mutex<Vec<CliLoginSpec>>,
    on_spawn: Mutex<Option<SpawnBehaviorFn>>,
}

impl MockCliTransport {
    fn new() -> Self {
        let mut bins = HashMap::new();
        bins.insert("codex".to_string(), true);
        bins.insert("agy".to_string(), true);
        bins.insert("cursor-agent".to_string(), true);
        Self {
            binaries: Mutex::new(bins),
            status_outputs: Mutex::new(HashMap::new()),
            logout_calls: Mutex::new(Vec::new()),
            spawn_calls: Mutex::new(Vec::new()),
            on_spawn: Mutex::new(None),
        }
    }

    fn set_status_output(&self, binary: &str, out: CliCommandOutput) {
        self.status_outputs
            .lock()
            .unwrap()
            .insert(binary.to_string(), out);
    }

    fn set_spawn_behavior(&self, f: SpawnBehaviorFn) {
        *self.on_spawn.lock().unwrap() = Some(f);
    }
}

#[async_trait]
impl ProviderCliTransport for MockCliTransport {
    fn binary_exists(&self, binary: &str) -> bool {
        self.binaries
            .lock()
            .unwrap()
            .get(binary)
            .copied()
            .unwrap_or(false)
    }

    async fn run_command(
        &self,
        spec: CliCommandSpec,
    ) -> Result<CliCommandOutput, ProviderAuthError> {
        if spec.args.first().map(String::as_str) == Some("logout") {
            self.logout_calls.lock().unwrap().push(spec);
            return Ok(CliCommandOutput {
                exit_code: Some(0),
                stdout: "Logged out".to_string(),
                stderr: String::new(),
            });
        }
        if let Some(out) = self
            .status_outputs
            .lock()
            .unwrap()
            .get(&spec.binary)
            .cloned()
        {
            return Ok(out);
        }
        Ok(CliCommandOutput {
            exit_code: Some(1),
            stdout: "Not logged in".to_string(),
            stderr: String::new(),
        })
    }

    async fn spawn_login(
        &self,
        spec: CliLoginSpec,
    ) -> Result<Box<dyn ProviderAuthProcess>, ProviderAuthError> {
        self.spawn_calls.lock().unwrap().push(spec.clone());
        let guard = self.on_spawn.lock().unwrap();
        let Some(ref cb) = *guard else {
            return Err(ProviderAuthError::CommandFailed(
                "no mock spawn configured".to_string(),
            ));
        };
        cb(&spec)
    }
}

#[test]
fn auth_url_and_device_code_extractors_enforce_strict_https_hygiene() {
    assert_eq!(
        extract_official_auth_url(
            "\x1b[32mOpen https://auth.openai.com/codex/device to sign in.\x1b[0m"
        ),
        Some("https://auth.openai.com/codex/device".to_string())
    );
    assert_eq!(
        extract_official_auth_url("http://insecure.example.com/login"),
        None
    );
    assert_eq!(
        extract_official_auth_url("https://user:pass@evil.example.com/login"),
        None
    );
    assert_eq!(extract_official_auth_url("javascript:alert(1)"), None);

    assert_eq!(
        extract_device_code("Enter one-time code: ABCD-1234 in your browser"),
        Some("ABCD-1234".to_string())
    );
    assert_eq!(
        extract_device_code("Visit https://auth.example.com/ABCD-1234"),
        None
    );
}

#[tokio::test]
async fn provider_auth_manager_enforces_hard_cap_code_stdin_cancel_and_ttl_timeout() {
    let transport = Arc::new(MockCliTransport::new());
    let received_codes = Arc::new(Mutex::new(Vec::<String>::new()));
    let killed_flag = Arc::new(AtomicBool::new(false));
    let completed_calls = Arc::new(AtomicUsize::new(0));

    // 1. Antigravity `--no-browser` paste-code flow + hard cap + automatic completion callback.
    let codes_for_spawn = Arc::clone(&received_codes);
    let killed_for_spawn = Arc::clone(&killed_flag);
    transport.set_spawn_behavior(Box::new(move |_spec| {
        let (out_tx, out_rx) = mpsc::channel(8);
        let (exit_tx, exit_rx) = oneshot::channel();
        let _ = out_tx.try_send(
            "Visit https://accounts.google.com/o/oauth2/v2/auth?client_id=test and paste the code:"
                .to_string(),
        );
        Ok(Box::new(MockAuthProcess {
            received_codes: Arc::clone(&codes_for_spawn),
            output_rx: Some(out_rx),
            exit_rx: Some(exit_rx),
            killed: Arc::clone(&killed_for_spawn),
            complete_on_code: Some(exit_tx),
        }))
    }));

    let mgr = ProviderAuthManager::with_transport(
        Arc::clone(&transport) as Arc<dyn ProviderCliTransport>,
        Duration::from_secs(30),
    );
    let org_id = OrgId::new("org_auth_test").unwrap();
    let spec = dispatch_server::runtime::build_official_login_spec(
        RuntimeKind::Antigravity,
        "agy".to_string(),
        None,
    );
    assert!(spec.needs_code_input);
    assert_eq!(spec.args, vec!["login", "--no-browser"]);

    let done_counter = Arc::clone(&completed_calls);
    let snap = mgr
        .start_login(
            org_id.clone(),
            spec.clone(),
            Some(Arc::new(move |_, _| {
                let c = Arc::clone(&done_counter);
                Box::pin(async move {
                    c.fetch_add(1, Ordering::SeqCst);
                })
            })),
        )
        .await
        .expect("start antigravity auth");
    assert_eq!(snap.status, ProviderAuthSessionState::AwaitingCode);
    assert_eq!(
        snap.auth_url.as_deref(),
        Some("https://accounts.google.com/o/oauth2/v2/auth?client_id=test")
    );
    assert!(snap.needs_code_input);

    // Hard cap: second concurrent start for same `(org_id, runtime_kind)` MUST fail with SessionAlreadyActive.
    let dup = mgr.start_login(org_id.clone(), spec.clone(), None).await;
    assert!(matches!(dup, Err(ProviderAuthError::SessionAlreadyActive)));

    // Reject multiline / empty codes.
    assert!(matches!(
        mgr.submit_code(
            &org_id,
            RuntimeKind::Antigravity,
            SecretToken::new("bad\ncode")
        ),
        Err(ProviderAuthError::InvalidCode(_))
    ));

    // Submit valid code -> piped to stdin -> mock exits 0 -> completed callback runs.
    let submitted = mgr
        .submit_code(
            &org_id,
            RuntimeKind::Antigravity,
            SecretToken::new("4/0A-real-oauth-code"),
        )
        .expect("submit code");
    assert!(!format!("{submitted:?}").contains("4/0A-real-oauth-code"));
    assert_eq!(
        received_codes.lock().unwrap().as_slice(),
        &["4/0A-real-oauth-code"]
    );

    tokio::time::sleep(Duration::from_millis(80)).await;
    let final_snap = mgr
        .get_status(&org_id, RuntimeKind::Antigravity)
        .expect("final snapshot");
    assert_eq!(final_snap.status, ProviderAuthSessionState::Completed);
    assert_eq!(completed_calls.load(Ordering::SeqCst), 1);

    // 2. Cancellation terminates child cleanly.
    let cancel_killed = Arc::new(AtomicBool::new(false));
    let cancel_killed_ref = Arc::clone(&cancel_killed);
    transport.set_spawn_behavior(Box::new(move |_spec| {
        let (out_tx, out_rx) = mpsc::channel(8);
        let (_exit_tx, exit_rx) = oneshot::channel();
        let _ = out_tx.try_send("Code: WXYZ-9876 https://auth.openai.com/codex/device".to_string());
        // Keep `_exit_tx` alive by moving it into the process so it stays pending until cancelled.
        Ok(Box::new(MockAuthProcess {
            received_codes: Arc::new(Mutex::new(Vec::new())),
            output_rx: Some(out_rx),
            exit_rx: Some(exit_rx),
            killed: Arc::clone(&cancel_killed_ref),
            complete_on_code: Some(_exit_tx),
        }))
    }));
    let codex_spec = dispatch_server::runtime::build_official_login_spec(
        RuntimeKind::Codex,
        "codex".to_string(),
        None,
    );
    let codex_snap = mgr
        .start_login(org_id.clone(), codex_spec, None)
        .await
        .expect("start codex auth");
    assert_eq!(codex_snap.status, ProviderAuthSessionState::AwaitingBrowser);
    assert_eq!(codex_snap.device_code.as_deref(), Some("WXYZ-9876"));
    // Codex device flow does NOT accept pasted codes.
    assert!(matches!(
        mgr.submit_code(&org_id, RuntimeKind::Codex, SecretToken::new("abc")),
        Err(ProviderAuthError::CodeInputNotSupported)
    ));
    let cancelled = mgr
        .cancel(&org_id, RuntimeKind::Codex)
        .await
        .expect("cancel codex");
    assert_eq!(cancelled.status, ProviderAuthSessionState::Cancelled);
    assert!(cancel_killed.load(Ordering::SeqCst));

    // 3. Bounded TTL timeout terminates child automatically and transitions to Failed.
    let ttl_killed = Arc::new(AtomicBool::new(false));
    let ttl_killed_ref = Arc::clone(&ttl_killed);
    transport.set_spawn_behavior(Box::new(move |_spec| {
        let (_out_tx, out_rx) = mpsc::channel(8);
        let (_exit_tx, exit_rx) = oneshot::channel();
        Ok(Box::new(MockAuthProcess {
            received_codes: Arc::new(Mutex::new(Vec::new())),
            output_rx: Some(out_rx),
            exit_rx: Some(exit_rx),
            killed: Arc::clone(&ttl_killed_ref),
            complete_on_code: Some(_exit_tx),
        }))
    }));
    let short_ttl_mgr = ProviderAuthManager::with_transport(
        Arc::clone(&transport) as Arc<dyn ProviderCliTransport>,
        Duration::from_millis(60),
    );
    let cursor_spec = dispatch_server::runtime::build_official_login_spec(
        RuntimeKind::CursorCloud,
        "cursor-agent".to_string(),
        None,
    );
    assert_eq!(
        cursor_spec
            .extra_env
            .get("NO_OPEN_BROWSER")
            .map(String::as_str),
        Some("1")
    );
    let _ = short_ttl_mgr
        .start_login(org_id.clone(), cursor_spec, None)
        .await
        .expect("start short ttl cursor auth");
    tokio::time::sleep(Duration::from_millis(180)).await;
    let timed_out = short_ttl_mgr
        .get_status(&org_id, RuntimeKind::CursorCloud)
        .expect("timed out snapshot");
    assert_eq!(timed_out.status, ProviderAuthSessionState::Failed);
    assert!(ttl_killed.load(Ordering::SeqCst));
}

// ---------------------------------------------------------------------------
// 5. Full Owner HTTP API Integration Tests (`/api/v1/providers*` + Hot-Reload)
// ---------------------------------------------------------------------------

async fn build_test_app_with_owner_cookie(
    cli_transport: Arc<MockCliTransport>,
    codex_transport: Arc<dyn ManagedCodexTransport>,
) -> (Router, AppState, String, String) {
    let mut env = HashMap::new();
    env.insert(
        "OIDC_ISSUER_URL".into(),
        "https://id.example.internal".into(),
    );
    env.insert("OIDC_CLIENT_ID".into(), "dispatch-web".into());
    env.insert("OIDC_ALLOWED_SUBJECT".into(), "owner-sub-test".into());
    env.insert("DISPATCH_WEB_ORIGIN".into(), "http://localhost:5173".into());
    let config = Arc::new(ServerConfig::from_map(&env).expect("valid config"));

    let session_store = Arc::new(InMemorySessionStore::new());
    let worker_store = Arc::new(InMemoryWorkerTokenStore::new());
    let now = Utc::now();
    let web_cookie = format!("{WEB_SESSION_TOKEN_PREFIX}provider_test_cookie_001");
    let csrf_val = "csrf_provider_test_001".to_string();
    session_store
        .create(OwnerSession::new(
            "sess_provider_web_1".into(),
            hash_web_session_token(&web_cookie),
            SessionKind::WebCookie,
            "owner-sub-test".into(),
            Some("owner@example.test".into()),
            Some("Owner".into()),
            Some(hash_csrf_token(&csrf_val)),
            now,
            now + ChronoDuration::hours(8),
        ))
        .await
        .expect("insert web owner session");
    let auth = AuthService::new(
        Arc::clone(&config),
        session_store,
        worker_store,
        AuthPolicy::default(),
        system_clock(),
    );

    let backend = Arc::new(InMemoryOwnerBackend::new());
    backend
        .seed_organization(
            Organization::new(OrgId::new("org_alpha").unwrap(), "Alpha Org", "alpha").unwrap(),
        )
        .await
        .unwrap();
    backend
        .seed_organization(
            Organization::new(OrgId::new("org_beta").unwrap(), "Beta Org", "beta").unwrap(),
        )
        .await
        .unwrap();

    let auth_mgr = Arc::new(ProviderAuthManager::with_transport(
        cli_transport as Arc<dyn ProviderCliTransport>,
        Duration::from_secs(60),
    ));
    let provider_svc = ProviderSetupService::in_memory_default()
        .with_auth_manager(auth_mgr)
        .with_codex_transport(codex_transport);

    let state = AppState::with_auth(config, auth)
        .with_owner_backend(backend)
        .with_provider_setup_service(provider_svc);

    let cookie_val = format!("{SESSION_COOKIE_NAME}={web_cookie}");

    let router = build_router(state.clone()).expect("build router");
    (router, state, cookie_val, csrf_val)
}

async fn send_json_request(
    app: &Router,
    method: Method,
    uri: &str,
    cookie: &str,
    csrf: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::COOKIE, cookie)
        .header(header::ORIGIN, "http://localhost:5173");
    if let Some(tok) = csrf {
        builder = builder.header(CSRF_HEADER_NAME, tok);
    }
    let req = if let Some(b) = body {
        builder
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(b.to_string()))
            .unwrap()
    } else {
        builder.body(Body::empty()).unwrap()
    };
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    let parsed = serde_json::from_slice(&bytes).unwrap_or_else(|_| json!({}));
    (status, parsed)
}

#[tokio::test]
async fn owner_provider_api_enforces_csrf_encrypts_secrets_probes_transports_and_hot_reloads() {
    let cli_transport = Arc::new(MockCliTransport::new());
    cli_transport.set_status_output(
        "codex",
        CliCommandOutput {
            exit_code: Some(0),
            stdout: "Logged in using ChatGPT (dev@example.test)".to_string(),
            stderr: String::new(),
        },
    );
    cli_transport.set_status_output(
        "cursor-agent",
        CliCommandOutput {
            exit_code: Some(0),
            stdout: json!({ "loggedIn": true, "email": "cursor@example.test" }).to_string(),
            stderr: String::new(),
        },
    );

    let codex_transport = Arc::new(MockManagedCodexTransport {
        spawn_count: AtomicUsize::new(0),
        terminated_count: Arc::new(AtomicUsize::new(0)),
        current_alive: Mutex::new(None),
    });

    let (app, state, cookie, csrf) = build_test_app_with_owner_cookie(
        Arc::clone(&cli_transport),
        Arc::clone(&codex_transport) as Arc<dyn ManagedCodexTransport>,
    )
    .await;

    // 1. GET /api/v1/providers returns all 3 runtimes with honest defaults and zero secrets.
    let (status, list_body) = send_json_request(
        &app,
        Method::GET,
        "/api/v1/providers?org_id=org_alpha",
        &cookie,
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let providers = list_body["providers"].as_array().unwrap();
    assert_eq!(providers.len(), 3);
    assert_eq!(providers[0]["runtime_kind"], "codex");
    assert_eq!(providers[0]["mode"], MODE_MANAGED_LOCAL);
    assert_eq!(providers[1]["runtime_kind"], "antigravity");
    assert_eq!(providers[1]["mode"], MODE_LOCAL_ACP);
    assert_eq!(providers[2]["runtime_kind"], "cursor_cloud");
    assert_eq!(providers[2]["display_name"], "Cursor");
    assert_eq!(providers[2]["mode"], MODE_LOCAL_ACP);
    assert_eq!(providers[2]["capabilities"]["supports_streaming"], true);
    assert_eq!(
        providers[2]["capabilities"]["supports_live_approvals"],
        true
    );

    // 2. Mutations WITHOUT CSRF token must be rejected with 403 Forbidden.
    let (csrf_status, _) = send_json_request(
        &app,
        Method::PUT,
        "/api/v1/providers/codex?org_id=org_alpha",
        &cookie,
        None,
        Some(json!({ "mode": MODE_MANAGED_LOCAL })),
    )
    .await;
    assert_eq!(csrf_status, StatusCode::FORBIDDEN);

    // 3. Test Codex managed_local probe -> transitions to Connected + hot-reloads org_alpha ONLY.
    let (test_status, codex_tested) = send_json_request(
        &app,
        Method::POST,
        "/api/v1/providers/codex/test?org_id=org_alpha",
        &cookie,
        Some(&csrf),
        None,
    )
    .await;
    assert_eq!(test_status, StatusCode::OK);
    assert_eq!(codex_tested["status"], "connected");
    assert_eq!(
        codex_tested["account_hint"],
        "Logged in using ChatGPT (dev@example.test)"
    );
    assert!(codex_tested["last_verified_at"].is_string());

    // Verify hot-reloaded in ChatRuntimeEngine for org_alpha, while org_beta stays unconfigured!
    let alpha_org = OrgId::new("org_alpha").unwrap();
    let beta_org = OrgId::new("org_beta").unwrap();
    assert_eq!(
        state
            .chat_runtime
            .configured_provider_for_org(&alpha_org, RuntimeKind::Codex)
            .map(|p| p.descriptor().provider_id),
        Some("codex-managed-local".to_string())
    );
    assert!(
        state
            .chat_runtime
            .configured_provider_for_org(&beta_org, RuntimeKind::Codex)
            .is_none()
    );

    // 4. Test Cursor local_acp -> hot-reloads AcpChatProvider (`cursor-acp`) with full capabilities.
    let (cursor_test_status, cursor_tested) = send_json_request(
        &app,
        Method::POST,
        "/api/v1/providers/cursor_cloud/test?org_id=org_alpha",
        &cookie,
        Some(&csrf),
        None,
    )
    .await;
    assert_eq!(cursor_test_status, StatusCode::OK);
    assert_eq!(cursor_tested["status"], "connected");
    assert_eq!(cursor_tested["account_hint"], "cursor@example.test");
    assert_eq!(
        state
            .chat_runtime
            .configured_provider_for_org(&alpha_org, RuntimeKind::CursorCloud)
            .map(|p| p.descriptor().provider_id),
        Some("cursor-acp".to_string())
    );

    // 5. Switch Cursor to `cloud_api` against a mock loopback HTTP server with an encrypted API key.
    let secret_key = "cur_live_secret_token_do_not_echo_12345";
    let expected_auth = format!("Bearer {secret_key}");
    let mock_http = Router::new().route(
        "/v0/agents",
        get(move |headers: axum::http::HeaderMap| {
            let expected = expected_auth.clone();
            async move {
                let auth = headers
                    .get(header::AUTHORIZATION)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("");
                if auth == expected {
                    (StatusCode::OK, axum::Json(json!({ "agents": [] })))
                } else {
                    (
                        StatusCode::UNAUTHORIZED,
                        axum::Json(json!({ "error": format!("bad token {auth}") })),
                    )
                }
            }
        }),
    );
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_listener.local_addr().unwrap();
    let http_task = tokio::spawn(async move {
        let _ = axum::serve(http_listener, mock_http).await;
    });

    let (put_status, put_body) = send_json_request(
        &app,
        Method::PUT,
        "/api/v1/providers/cursor_cloud?org_id=org_alpha",
        &cookie,
        Some(&csrf),
        Some(json!({
            "mode": MODE_CLOUD_API,
            "api_base_url": format!("http://{http_addr}"),
            "secret": secret_key,
        })),
    )
    .await;
    assert_eq!(put_status, StatusCode::OK);
    assert_eq!(put_body["mode"], MODE_CLOUD_API);
    assert_eq!(put_body["has_saved_secret"], true);
    assert_eq!(put_body["capabilities"]["supports_streaming"], false);
    assert_eq!(put_body["capabilities"]["supports_live_approvals"], false);
    assert!(
        !put_body.to_string().contains(secret_key),
        "API response must NEVER contain plaintext secret"
    );

    // Confirm secret is encrypted in persistence (not stored in plaintext!).
    let stored_rec = state
        .owner
        .backend()
        .get_runtime_provider_config(&alpha_org, RuntimeKind::CursorCloud)
        .await
        .unwrap()
        .expect("persisted record");
    let ct = stored_rec
        .encrypted_secret_blob
        .as_ref()
        .expect("encrypted ciphertext");
    assert!(
        !ct.windows(secret_key.len())
            .any(|w| w == secret_key.as_bytes())
    );

    // Test Cursor Cloud API probe against loopback mock -> Connected + hot-reloaded!
    let (cloud_probe_status, cloud_probe_body) = send_json_request(
        &app,
        Method::POST,
        "/api/v1/providers/cursor_cloud/test?org_id=org_alpha",
        &cookie,
        Some(&csrf),
        None,
    )
    .await;
    assert_eq!(cloud_probe_status, StatusCode::OK);
    assert_eq!(cloud_probe_body["status"], "connected");
    assert_eq!(
        state
            .chat_runtime
            .configured_provider_for_org(&alpha_org, RuntimeKind::CursorCloud)
            .map(|p| p.descriptor().provider_id),
        Some("cursor-cloud-agents".to_string())
    );
    http_task.abort();

    // 6. Switch Codex to `external_ws` against a mock loopback WebSocket server and probe it!
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_addr = ws_listener.local_addr().unwrap();
    let ws_task = tokio::spawn(async move {
        if let Ok((stream, _)) = ws_listener.accept().await
            && let Ok(mut ws) = accept_async(stream).await
        {
            while let Some(Ok(Message::Text(txt))) = ws.next().await {
                if let Ok(req) = serde_json::from_str::<Value>(txt.as_str())
                    && req.get("method").and_then(Value::as_str) == Some("initialize")
                {
                    let id = req.get("id").cloned().unwrap_or(json!(1));
                    let _ = ws
                        .send(Message::Text(
                            json!({ "jsonrpc": "2.0", "id": id, "result": { "ok": true } })
                                .to_string()
                                .into(),
                        ))
                        .await;
                    break;
                }
            }
        }
    });

    let (ws_put_status, ws_put_body) = send_json_request(
        &app,
        Method::PUT,
        "/api/v1/providers/codex?org_id=org_alpha",
        &cookie,
        Some(&csrf),
        Some(json!({
            "mode": MODE_EXTERNAL_WS,
            "ws_url": format!("ws://{ws_addr}"),
            "secret": "codex_ws_secret_9876",
        })),
    )
    .await;
    assert_eq!(ws_put_status, StatusCode::OK);
    assert_eq!(ws_put_body["mode"], MODE_EXTERNAL_WS);
    assert_eq!(ws_put_body["has_saved_secret"], true);
    assert!(!ws_put_body.to_string().contains("codex_ws_secret_9876"));

    let (ws_probe_status, ws_probe_body) = send_json_request(
        &app,
        Method::POST,
        "/api/v1/providers/codex/test?org_id=org_alpha",
        &cookie,
        Some(&csrf),
        None,
    )
    .await;
    assert_eq!(ws_probe_status, StatusCode::OK);
    assert_eq!(ws_probe_body["status"], "connected");
    assert_eq!(
        state
            .chat_runtime
            .configured_provider_for_org(&alpha_org, RuntimeKind::Codex)
            .map(|p| p.descriptor().provider_id),
        Some("codex-app-server".to_string())
    );
    ws_task.abort();

    // 7. DELETE /api/v1/providers/cursor_cloud/credentials clears encrypted secret & hot-reloads to unconfigured.
    let (del_status, del_body) = send_json_request(
        &app,
        Method::DELETE,
        "/api/v1/providers/cursor_cloud/credentials?org_id=org_alpha",
        &cookie,
        Some(&csrf),
        None,
    )
    .await;
    assert_eq!(del_status, StatusCode::OK);
    assert_eq!(del_body["has_saved_secret"], false);
    assert_eq!(del_body["status"], "unconfigured");
    assert!(
        state
            .chat_runtime
            .configured_provider_for_org(&alpha_org, RuntimeKind::CursorCloud)
            .is_none()
    );
}
