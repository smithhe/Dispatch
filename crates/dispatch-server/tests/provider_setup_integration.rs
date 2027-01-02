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
    ProviderAuthSessionState, ProviderCliTransport, RuntimeSecret, extract_account_hint,
    extract_device_code, extract_official_auth_url, is_cli_authenticated,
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

type MockAcpFrameValidator = Box<dyn Fn(&Value) -> Result<(), String> + Send + Sync>;

struct MockAcpStep {
    wait_for_id: u64,
    wait_for_method: Option<&'static str>,
    validate: MockAcpFrameValidator,
    responses: Vec<Value>,
}

impl MockAcpStep {
    fn new<F>(
        wait_for_id: u64,
        wait_for_method: Option<&'static str>,
        validate: F,
        responses: Vec<Value>,
    ) -> Self
    where
        F: Fn(&Value) -> Result<(), String> + Send + Sync + 'static,
    {
        Self {
            wait_for_id,
            wait_for_method,
            validate: Box::new(validate),
            responses,
        }
    }
}

struct MockAcpPeerState {
    errors: Mutex<Vec<String>>,
    remaining_steps: AtomicUsize,
}

struct MockAcpPeerReport {
    state: Arc<MockAcpPeerState>,
    peer_task: tokio::task::JoinHandle<()>,
}

impl MockAcpPeerReport {
    async fn assert_clean_and_exhausted(self, label: &str) {
        tokio::time::timeout(Duration::from_secs(5), self.peer_task)
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "{label}: timed out waiting for MockAcpConn peer task to finish draining outbound frames"
                )
            })
            .unwrap_or_else(|err| panic!("{label}: MockAcpConn peer task panicked: {err}"));
        let errs = self.state.errors.lock().unwrap().clone();
        assert!(
            errs.is_empty(),
            "{label}: MockAcpConn peer recorded protocol validation errors: {errs:#?}"
        );
        let remaining = self.state.remaining_steps.load(Ordering::SeqCst);
        assert_eq!(
            remaining, 0,
            "{label}: MockAcpConn script was not completely exhausted ({remaining} step(s) left)"
        );
    }
}

struct MockAcpConn {
    sent: Arc<Mutex<Vec<Value>>>,
    outbound_tx: Option<mpsc::UnboundedSender<Value>>,
    inbound_rx: mpsc::UnboundedReceiver<Result<Value, String>>,
    alive: Arc<AtomicBool>,
    terminated: Arc<AtomicBool>,
}

impl MockAcpConn {
    fn new(sent: Arc<Mutex<Vec<Value>>>, steps: Vec<MockAcpStep>) -> (Self, MockAcpPeerReport) {
        let (outbound_tx, mut outbound_rx) = mpsc::unbounded_channel::<Value>();
        let (inbound_tx, inbound_rx) = mpsc::unbounded_channel::<Result<Value, String>>();
        let alive = Arc::new(AtomicBool::new(true));
        let terminated = Arc::new(AtomicBool::new(false));
        let state = Arc::new(MockAcpPeerState {
            errors: Mutex::new(Vec::new()),
            remaining_steps: AtomicUsize::new(steps.len()),
        });
        let peer_state = Arc::clone(&state);

        // Drain every frame pushed to `outbound_tx` until the sender is dropped so an extra
        // trailing `session/prompt` right before termination can never slip past exhaustion checks.
        let peer_task = tokio::spawn(async move {
            let mut remaining = VecDeque::from(steps);
            let mut step_index: usize = 0;
            while let Some(frame) = outbound_rx.recv().await {
                let Some(step) = remaining.pop_front() else {
                    let msg = format!(
                        "step #{step_index}: unexpected extra client frame after script exhaustion: {frame}"
                    );
                    peer_state.errors.lock().unwrap().push(msg.clone());
                    let _ = inbound_tx.send(Err(msg));
                    step_index += 1;
                    continue;
                };

                let jsonrpc_ok = frame.get("jsonrpc").and_then(Value::as_str) == Some("2.0");
                let actual_id = frame.get("id").and_then(Value::as_u64);
                let actual_method = frame.get("method").and_then(Value::as_str);

                if !jsonrpc_ok
                    || actual_id != Some(step.wait_for_id)
                    || actual_method != step.wait_for_method
                {
                    let msg = format!(
                        "step #{step_index}: protocol sequence mismatch: expected jsonrpc=2.0 id={} method={:?}, got id={:?} method={:?}; frame={frame}",
                        step.wait_for_id, step.wait_for_method, actual_id, actual_method
                    );
                    peer_state.errors.lock().unwrap().push(msg.clone());
                    let _ = inbound_tx.send(Err(msg));
                    return;
                }

                if let Err(err) = (step.validate)(&frame) {
                    let msg = format!(
                        "step #{step_index} (id={} method={:?}): payload validation failed: {err}; frame={frame}",
                        step.wait_for_id, step.wait_for_method
                    );
                    peer_state.errors.lock().unwrap().push(msg.clone());
                    let _ = inbound_tx.send(Err(msg));
                    return;
                }

                step_index += 1;
                peer_state
                    .remaining_steps
                    .store(remaining.len(), Ordering::SeqCst);

                for reply in step.responses {
                    if inbound_tx.send(Ok(reply)).is_err() {
                        break;
                    }
                }
            }
        });

        (
            Self {
                sent,
                outbound_tx: Some(outbound_tx),
                inbound_rx,
                alive,
                terminated,
            },
            MockAcpPeerReport { state, peer_task },
        )
    }
}

#[async_trait]
impl AcpChatConnection for MockAcpConn {
    async fn send_frame(&mut self, frame: Value) -> Result<(), ChatProviderError> {
        self.sent.lock().unwrap().push(frame.clone());
        let Some(ref tx) = self.outbound_tx else {
            return Err(ChatProviderError::Unavailable {
                reason: "mock ACP connection terminated".to_string(),
                retryable: true,
            });
        };
        tx.send(frame).map_err(|_| ChatProviderError::Unavailable {
            reason: "mock ACP peer closed".to_string(),
            retryable: true,
        })
    }

    async fn recv_frame(&mut self) -> Result<Option<Value>, ChatProviderError> {
        match self.inbound_rx.recv().await {
            Some(Ok(frame)) => Ok(Some(frame)),
            Some(Err(validation_err)) => Err(ChatProviderError::Unavailable {
                reason: format!("mock ACP peer validation error: {validation_err}"),
                retryable: false,
            }),
            None => Ok(None),
        }
    }

    fn drain_stale_frames(&mut self) {
        while self.inbound_rx.try_recv().is_ok() {}
    }

    fn is_alive(&self) -> bool {
        self.alive.load(Ordering::SeqCst)
    }

    async fn terminate(&mut self) {
        self.alive.store(false, Ordering::SeqCst);
        self.terminated.store(true, Ordering::SeqCst);
        self.outbound_tx.take();
        self.inbound_rx.close();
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
        _isolate_git_config: bool,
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

fn assert_eq_str_field(actual: Option<&str>, expected: &str, field: &str) -> Result<(), String> {
    if actual == Some(expected) {
        Ok(())
    } else {
        Err(format!("expected {field}={expected:?}, got {actual:?}"))
    }
}

fn validate_mcp_server_with_token_file(params: &Value) -> Result<(), String> {
    let servers = params
        .get("mcpServers")
        .and_then(Value::as_array)
        .ok_or_else(|| "missing params.mcpServers array".to_string())?;
    let first = servers
        .first()
        .ok_or_else(|| "params.mcpServers must not be empty".to_string())?;
    assert_eq_str_field(
        first.get("command").and_then(Value::as_str),
        "/usr/local/bin/dispatch-mcp",
        "params.mcpServers[0].command",
    )?;
    let env = first
        .get("env")
        .and_then(Value::as_array)
        .ok_or_else(|| "missing params.mcpServers[0].env array".to_string())?;
    if env
        .iter()
        .any(|e| e.get("name").and_then(Value::as_str) == Some("DISPATCH_WORKER_TOKEN"))
    {
        return Err("raw DISPATCH_WORKER_TOKEN must not appear in ACP mcpServers env".to_string());
    }
    let has_token_file = env.iter().any(|e| {
        e.get("name").and_then(Value::as_str) == Some("DISPATCH_WORKER_TOKEN_FILE")
            && e.get("value")
                .and_then(Value::as_str)
                .is_some_and(|v| !v.is_empty())
    });
    if !has_token_file {
        return Err("missing non-empty DISPATCH_WORKER_TOKEN_FILE in mcpServers env".to_string());
    }
    Ok(())
}

fn expected_cursor_prompt_blocks(expected_cwd: &str, owner_message: &str) -> Vec<Value> {
    let expected_text = format!(
        "Agent: Cursor Builder (agt_cursor) | Role: engineer | Effective Autonomy: approval_required\n\
         Repository: acme/dispatch\n\
         Working Directory: {expected_cwd}\n\
         \n\
         Workspace Context:\n\
         repo: acme/dispatch\n\
         \n\
         Owner Message:\n\
         {owner_message}"
    );
    vec![json!({
        "type": "text",
        "text": expected_text,
    })]
}

fn validate_prompt_frame(
    frame: &Value,
    expected_session_id: &str,
    expected_blocks: &[Value],
) -> Result<(), String> {
    let params = &frame["params"];
    assert_eq_str_field(
        params.get("sessionId").and_then(Value::as_str),
        expected_session_id,
        "params.sessionId",
    )?;
    let prompt_arr = params
        .get("prompt")
        .and_then(Value::as_array)
        .ok_or_else(|| "missing params.prompt array".to_string())?;
    if prompt_arr.len() != expected_blocks.len() {
        return Err(format!(
            "expected params.prompt to contain exactly {} block(s), got {}: {prompt_arr:?}",
            expected_blocks.len(),
            prompt_arr.len()
        ));
    }
    for (idx, (actual, expected)) in prompt_arr.iter().zip(expected_blocks.iter()).enumerate() {
        if actual != expected {
            return Err(format!(
                "params.prompt[{idx}] mismatch: expected {expected:?}, got {actual:?}"
            ));
        }
    }
    Ok(())
}

#[tokio::test]
async fn acp_chat_provider_cursor_local_supports_streaming_resume_worktree_mcp_and_approvals() {
    let expected_cwd = "/tmp/dispatch-worktrees/chat_cursor_1";

    let sent_turn1 = Arc::new(Mutex::new(Vec::new()));
    let (conn1, report1) = MockAcpConn::new(
        Arc::clone(&sent_turn1),
        vec![
            MockAcpStep::new(
                1,
                Some("initialize"),
                |frame| {
                    if frame["params"]["protocolVersion"].as_u64() != Some(1) {
                        return Err(format!(
                            "expected protocolVersion=1, got {:?}",
                            frame["params"]["protocolVersion"]
                        ));
                    }
                    assert_eq_str_field(
                        frame["params"]["clientInfo"]["name"].as_str(),
                        "dispatch-server",
                        "params.clientInfo.name",
                    )
                },
                vec![
                    json!({ "jsonrpc": "2.0", "id": 1, "result": { "agentCapabilities": { "loadSession": true } } }),
                ],
            ),
            MockAcpStep::new(
                2,
                Some("session/new"),
                move |frame| {
                    assert_eq_str_field(
                        frame["params"]["cwd"].as_str(),
                        expected_cwd,
                        "session/new params.cwd",
                    )?;
                    validate_mcp_server_with_token_file(&frame["params"])
                },
                vec![
                    json!({ "jsonrpc": "2.0", "id": 2, "result": { "sessionId": "cur_sess_42" } }),
                ],
            ),
            MockAcpStep::new(
                3,
                Some("session/set_config_option"),
                |frame| {
                    assert_eq_str_field(
                        frame["params"]["sessionId"].as_str(),
                        "cur_sess_42",
                        "set_config_option params.sessionId",
                    )?;
                    assert_eq_str_field(
                        frame["params"]["configId"].as_str(),
                        "model",
                        "set_config_option params.configId",
                    )?;
                    assert_eq_str_field(
                        frame["params"]["value"].as_str(),
                        "claude-4.5-sonnet",
                        "set_config_option params.value",
                    )
                },
                vec![json!({ "jsonrpc": "2.0", "id": 3, "result": {} })],
            ),
            // Prompt turn 1 triggers a mid-turn permission request; subsequent streaming frames
            // are strictly gated behind validating the client's permission response (`id: 99`).
            MockAcpStep::new(
                4,
                Some("session/prompt"),
                move |frame| {
                    validate_prompt_frame(
                        frame,
                        "cur_sess_42",
                        &expected_cursor_prompt_blocks(expected_cwd, "Run tests in the worktree"),
                    )
                },
                vec![json!({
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
                })],
            ),
            MockAcpStep::new(
                99,
                None,
                |frame| {
                    assert_eq_str_field(
                        frame["result"]["outcome"]["outcome"].as_str(),
                        "selected",
                        "permission result.outcome.outcome",
                    )?;
                    assert_eq_str_field(
                        frame["result"]["outcome"]["optionId"].as_str(),
                        "allow_once",
                        "permission result.outcome.optionId",
                    )
                },
                vec![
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
                    json!({ "jsonrpc": "2.0", "id": 4, "result": { "stopReason": "end_turn", "model": "claude-4.5-sonnet" } }),
                ],
            ),
            // Turn 2 warm reuse on the same pooled connection (prompt id = 5).
            MockAcpStep::new(
                5,
                Some("session/prompt"),
                move |frame| {
                    validate_prompt_frame(
                        frame,
                        "cur_sess_42",
                        &expected_cursor_prompt_blocks(expected_cwd, "Warm follow-up turn 2"),
                    )
                },
                vec![
                    json!({
                        "jsonrpc": "2.0",
                        "method": "session/update",
                        "params": {
                            "update": {
                                "sessionUpdate": "agent_message_chunk",
                                "content": { "type": "text", "text": "Warm pooled turn 2." }
                            }
                        }
                    }),
                    json!({ "jsonrpc": "2.0", "id": 5, "result": { "stopReason": "end_turn" } }),
                ],
            ),
        ],
    );

    let sent_turn3 = Arc::new(Mutex::new(Vec::new()));
    let (conn2, report2) = MockAcpConn::new(
        Arc::clone(&sent_turn3),
        vec![
            MockAcpStep::new(
                1,
                Some("initialize"),
                |frame| {
                    if frame["params"]["protocolVersion"].as_u64() != Some(1) {
                        return Err(format!(
                            "expected protocolVersion=1, got {:?}",
                            frame["params"]["protocolVersion"]
                        ));
                    }
                    assert_eq_str_field(
                        frame["params"]["clientInfo"]["name"].as_str(),
                        "dispatch-server",
                        "params.clientInfo.name",
                    )
                },
                vec![
                    json!({ "jsonrpc": "2.0", "id": 1, "result": { "agentCapabilities": { "loadSession": true } } }),
                ],
            ),
            MockAcpStep::new(
                2,
                Some("session/load"),
                move |frame| {
                    assert_eq_str_field(
                        frame["params"]["sessionId"].as_str(),
                        "cur_sess_42",
                        "session/load params.sessionId",
                    )?;
                    assert_eq_str_field(
                        frame["params"]["cwd"].as_str(),
                        expected_cwd,
                        "session/load params.cwd",
                    )?;
                    validate_mcp_server_with_token_file(&frame["params"])
                },
                vec![
                    json!({ "jsonrpc": "2.0", "id": 2, "result": { "sessionId": "cur_sess_42" } }),
                ],
            ),
            MockAcpStep::new(
                3,
                Some("session/set_config_option"),
                |frame| {
                    assert_eq_str_field(
                        frame["params"]["sessionId"].as_str(),
                        "cur_sess_42",
                        "set_config_option params.sessionId",
                    )?;
                    assert_eq_str_field(
                        frame["params"]["configId"].as_str(),
                        "model",
                        "set_config_option params.configId",
                    )?;
                    assert_eq_str_field(
                        frame["params"]["value"].as_str(),
                        "claude-4.5-sonnet",
                        "set_config_option params.value",
                    )
                },
                vec![json!({ "jsonrpc": "2.0", "id": 3, "result": {} })],
            ),
            MockAcpStep::new(
                4,
                Some("session/prompt"),
                move |frame| {
                    validate_prompt_frame(
                        frame,
                        "cur_sess_42",
                        &expected_cursor_prompt_blocks(
                            expected_cwd,
                            "Cold resumed follow-up turn 3",
                        ),
                    )
                },
                vec![
                    json!({
                        "jsonrpc": "2.0",
                        "method": "session/update",
                        "params": {
                            "update": {
                                "sessionUpdate": "agent_message_chunk",
                                "content": { "type": "text", "text": "Cold resumed turn 3." }
                            }
                        }
                    }),
                    json!({ "jsonrpc": "2.0", "id": 4, "result": { "stopReason": "end_turn" } }),
                ],
            ),
        ],
    );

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
    let token_file_path = {
        let sent1 = sent_turn1.lock().unwrap();
        let snew = sent1
            .iter()
            .find(|f| f.get("method").and_then(Value::as_str) == Some("session/new"))
            .expect("session/new frame");
        assert_eq!(
            snew["params"]["mcpServers"][0]["command"],
            "/usr/local/bin/dispatch-mcp"
        );
        let mcp_env = snew["params"]["mcpServers"][0]["env"]
            .as_array()
            .expect("mcp env array");
        assert!(
            !mcp_env.iter().any(|e| e["name"] == "DISPATCH_WORKER_TOKEN"),
            "ACP mcpServers must use DISPATCH_WORKER_TOKEN_FILE"
        );
        let tf = mcp_env
            .iter()
            .find(|e| e["name"] == "DISPATCH_WORKER_TOKEN_FILE")
            .and_then(|e| e["value"].as_str())
            .expect("DISPATCH_WORKER_TOKEN_FILE must be injected")
            .to_string();
        assert!(sent1.iter().any(|f| f.get("method").and_then(Value::as_str)
            == Some("session/set_config_option")
            && f["params"]["configId"] == "model"
            && f["params"]["value"] == "claude-4.5-sonnet"));
        assert!(
            sent1
                .iter()
                .any(|f| f.get("id").and_then(Value::as_u64) == Some(99)
                    && f["result"]["outcome"]["optionId"] == "allow_once")
        );
        tf
    };
    assert_eq!(
        std::fs::read(&token_file_path).expect("idle token file after turn 1"),
        b"",
        "token file must be wiped to 0 bytes while idle in pool"
    );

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

    // Turn 2 reuses the warm pooled Cursor ACP process directly (still only 1 connection)!
    let mut req2 = req1.clone();
    req2.turn_id = ChatTurnId::new("turn_2").unwrap();
    req2.turn_seq = 2;
    req2.prompt = "Warm follow-up turn 2".to_string();
    req2.existing_handle = Some(handle.clone());
    req2.mcp_bridge = Some(McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("dsp_wrk_cursor_ephemeral_token_2"),
    ));
    let (tx2, mut rx2) = mpsc::channel(32);
    let out2 = provider
        .run_turn(req2, tx2)
        .await
        .expect("turn 2 warm reuse should succeed");
    assert_eq!(out2.final_text.as_deref(), Some("Warm pooled turn 2."));
    assert_eq!(
        transport.observed_cwds.lock().unwrap().len(),
        1,
        "turn 2 must reuse warm pooled Cursor ACP process"
    );
    assert_eq!(
        std::fs::read(&token_file_path).expect("idle token file after turn 2"),
        b""
    );
    let mut saw_warm_resumed = false;
    while let Ok(ev) = rx2.try_recv() {
        if let ChatTurnEvent::TurnStarted {
            resumed_session: true,
            ..
        } = ev
        {
            saw_warm_resumed = true;
        }
    }
    assert!(saw_warm_resumed);

    // Evicting the pooled session cleans up the token dir, and Turn 3 cold-resumes via `session/load`!
    provider.evict_session(&req1.org_id, &req1.session_id).await;
    assert!(!std::path::Path::new(&token_file_path).exists());

    let mut req3 = req1;
    req3.turn_id = ChatTurnId::new("turn_3").unwrap();
    req3.turn_seq = 3;
    req3.prompt = "Cold resumed follow-up turn 3".to_string();
    req3.existing_handle = Some(handle);
    req3.mcp_bridge = Some(McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("dsp_wrk_cursor_ephemeral_token_3"),
    ));
    let (tx3, mut rx3) = mpsc::channel(32);
    let out3 = provider
        .run_turn(req3.clone(), tx3)
        .await
        .expect("turn 3 cold session/load resume should succeed");
    assert_eq!(out3.final_text.as_deref(), Some("Cold resumed turn 3."));
    assert!(
        sent_turn3
            .lock()
            .unwrap()
            .iter()
            .any(
                |f| f.get("method").and_then(Value::as_str) == Some("session/load")
                    && f["params"]["sessionId"] == "cur_sess_42"
            )
    );
    let mut saw_resumed = false;
    while let Ok(ev) = rx3.try_recv() {
        if let ChatTurnEvent::TurnStarted {
            resumed_session: true,
            ..
        } = ev
        {
            saw_resumed = true;
        }
    }
    assert!(saw_resumed);

    provider.evict_session(&req3.org_id, &req3.session_id).await;
    assert_eq!(
        *transport.observed_cwds.lock().unwrap(),
        vec![
            Some(PathBuf::from(expected_cwd)),
            Some(PathBuf::from(expected_cwd)),
        ]
    );
    report1
        .assert_clean_and_exhausted("conn1 (initial + warm pooled turn 2)")
        .await;
    report2
        .assert_clean_and_exhausted("conn2 (cold session/load resume turn 3)")
        .await;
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

    // Drop offloads termination to a dedicated OS thread; poll briefly until complete.
    wait_until(Duration::from_secs(2), || {
        terminated_count.load(Ordering::SeqCst) >= 3
    })
    .await;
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

async fn wait_until<F>(timeout_dur: Duration, mut pred: F)
where
    F: FnMut() -> bool,
{
    let deadline = tokio::time::Instant::now() + timeout_dur;
    while tokio::time::Instant::now() < deadline {
        if pred() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        pred(),
        "timed out after {timeout_dur:?} waiting for condition"
    );
}

struct MockCliTransport {
    binaries: Mutex<HashMap<String, bool>>,
    status_outputs: Mutex<HashMap<String, CliCommandOutput>>,
    logout_output: Mutex<Option<CliCommandOutput>>,
    logout_calls: Mutex<Vec<CliCommandSpec>>,
    status_calls: Mutex<Vec<CliCommandSpec>>,
    spawn_calls: Mutex<Vec<CliLoginSpec>>,
    on_spawn: Mutex<Option<SpawnBehaviorFn>>,
    status_gate: Mutex<Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>>,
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
            logout_output: Mutex::new(None),
            logout_calls: Mutex::new(Vec::new()),
            status_calls: Mutex::new(Vec::new()),
            spawn_calls: Mutex::new(Vec::new()),
            on_spawn: Mutex::new(None),
            status_gate: Mutex::new(None),
        }
    }

    fn set_status_output(&self, binary: &str, out: CliCommandOutput) {
        self.status_outputs
            .lock()
            .unwrap()
            .insert(binary.to_string(), out);
    }

    fn set_logout_output(&self, out: CliCommandOutput) {
        *self.logout_output.lock().unwrap() = Some(out);
    }

    fn set_spawn_behavior(&self, f: SpawnBehaviorFn) {
        *self.on_spawn.lock().unwrap() = Some(f);
    }

    fn set_status_gate(
        &self,
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    ) {
        *self.status_gate.lock().unwrap() = Some((entered, release));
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
            if let Some(custom) = self.logout_output.lock().unwrap().clone() {
                return Ok(custom);
            }
            return Ok(CliCommandOutput {
                exit_code: Some(0),
                stdout: "Logged out".to_string(),
                stderr: String::new(),
            });
        }
        self.status_calls.lock().unwrap().push(spec.clone());
        let gate = self.status_gate.lock().unwrap().take();
        if let Some((entered, release)) = gate {
            entered.notify_one();
            release.notified().await;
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
            RuntimeKind::Codex,
            "\x1b]8;;https://evil.example.com\x07\x1b[?25l\x1b[32mOpen https://auth.openai.com/codex/device to sign in.\x1b[0m"
        ),
        Some("https://auth.openai.com/codex/device".to_string())
    );
    // Per-runtime host allowlist blocks mismatched or third-party hosts, fragments, and HTTP.
    assert_eq!(
        extract_official_auth_url(RuntimeKind::Codex, "https://accounts.google.com/o/oauth2"),
        None
    );
    assert_eq!(
        extract_official_auth_url(
            RuntimeKind::Antigravity,
            "https://accounts.google.com/o/oauth2/v2/auth?client_id=1"
        ),
        Some("https://accounts.google.com/o/oauth2/v2/auth?client_id=1".to_string())
    );
    assert_eq!(
        extract_official_auth_url(
            RuntimeKind::CursorCloud,
            "https://authenticator.cursor.sh/login"
        ),
        Some("https://authenticator.cursor.sh/login".to_string())
    );
    assert_eq!(
        extract_official_auth_url(
            RuntimeKind::Codex,
            "https://auth.openai.com/codex/device#frag"
        ),
        None
    );
    assert_eq!(
        extract_official_auth_url(RuntimeKind::Codex, "http://auth.openai.com/login"),
        None
    );
    assert_eq!(
        extract_official_auth_url(
            RuntimeKind::Codex,
            "https://user:pass@auth.openai.com/login"
        ),
        None
    );
    assert_eq!(
        extract_official_auth_url(RuntimeKind::Codex, "javascript:alert(1)"),
        None
    );

    assert_eq!(
        extract_device_code("Enter one-time code: ABCD-1234 in your browser"),
        Some("ABCD-1234".to_string())
    );
    // Standalone all-letter code emitted by `codex login --device-auth`.
    assert_eq!(
        extract_device_code("   ABCD-EFGH  "),
        Some("ABCD-EFGH".to_string())
    );
    assert_eq!(
        extract_device_code("Visit https://auth.openai.com/ABCD-1234"),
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
                    Ok(())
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

    wait_until(Duration::from_secs(2), || {
        mgr.get_status(&org_id, RuntimeKind::Antigravity)
            .is_some_and(|s| s.status == ProviderAuthSessionState::Completed)
    })
    .await;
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
        .cancel(&org_id, RuntimeKind::Codex, None)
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
    wait_until(Duration::from_secs(2), || {
        short_ttl_mgr
            .get_status(&org_id, RuntimeKind::CursorCloud)
            .is_some_and(|s| s.status == ProviderAuthSessionState::Failed)
            && ttl_killed.load(Ordering::SeqCst)
    })
    .await;
}

async fn build_test_app_with_owner_cookie(
    cli_transport: Arc<MockCliTransport>,
    codex_transport: Arc<dyn ManagedCodexTransport>,
    allow_local_urls: bool,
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
    let mut provider_svc = ProviderSetupService::in_memory_default()
        .with_auth_manager(auth_mgr)
        .with_codex_transport(codex_transport);
    if allow_local_urls {
        provider_svc = provider_svc
            .with_allow_insecure_local_urls(true)
            .with_allow_local_external_ws(true);
    }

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
        true,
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

// ---------------------------------------------------------------------------
// 6. Audit Security, Concurrency, CLI Compatibility & Council Lifecycle Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn owner_provider_api_enforces_auth_csrf_rce_ssrf_origin_change_and_cross_org_isolation() {
    let cli_transport = Arc::new(MockCliTransport::new());
    let codex_transport = Arc::new(MockManagedCodexTransport {
        spawn_count: AtomicUsize::new(0),
        terminated_count: Arc::new(AtomicUsize::new(0)),
        current_alive: Mutex::new(None),
    });

    // Strict fail-closed policy (no local URLs, no custom binaries, no inherit_user_home).
    let (app, state, cookie, csrf) = build_test_app_with_owner_cookie(
        Arc::clone(&cli_transport),
        Arc::clone(&codex_transport) as Arc<dyn ManagedCodexTransport>,
        false,
    )
    .await;

    // 1. Unauthenticated requests return 401 across mutating & read routes.
    let unauth_req = Request::builder()
        .method(Method::PUT)
        .uri("/api/v1/providers/codex?org_id=org_alpha")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({ "mode": MODE_MANAGED_LOCAL }).to_string(),
        ))
        .unwrap();
    let unauth_resp = app.clone().oneshot(unauth_req).await.unwrap();
    assert_eq!(unauth_resp.status(), StatusCode::UNAUTHORIZED);

    // 2. Missing CSRF header returns 403 across all mutating endpoints.
    for (method, path) in [
        (
            Method::POST,
            "/api/v1/providers/codex/auth/start?org_id=org_alpha",
        ),
        (
            Method::POST,
            "/api/v1/providers/codex/auth/submit-code?org_id=org_alpha",
        ),
        (
            Method::POST,
            "/api/v1/providers/codex/auth/cancel?org_id=org_alpha",
        ),
        (
            Method::POST,
            "/api/v1/providers/codex/test?org_id=org_alpha",
        ),
        (
            Method::DELETE,
            "/api/v1/providers/codex/credentials?org_id=org_alpha",
        ),
    ] {
        let (st, _) = send_json_request(&app, method, path, &cookie, None, None).await;
        assert_eq!(
            st,
            StatusCode::FORBIDDEN,
            "expected 403 without CSRF for {path}"
        );
    }

    // 3. Unknown org on GET /api/v1/chat/providers returns 404.
    let (missing_org_status, _) = send_json_request(
        &app,
        Method::GET,
        "/api/v1/chat/providers?org_id=org_does_not_exist",
        &cookie,
        None,
        None,
    )
    .await;
    assert_eq!(missing_org_status, StatusCode::NOT_FOUND);

    // 4. RCE binary_path, custom args, path traversal, symlink escape, and inherit_user_home rejected with 400.
    for bad_body in [
        json!({ "binary_path": "/bin/sh" }),
        json!({ "binary_path": "../codex" }),
        json!({ "args": ["--eval", "id"] }),
        json!({ "app_data_dir": "/etc/passwd" }),
        json!({ "app_data_dir": "/tmp/../escape" }),
        json!({ "inherit_user_home": true }),
        json!({ "secret": "x".repeat(4097) }),
    ] {
        let (st, _) = send_json_request(
            &app,
            Method::PUT,
            "/api/v1/providers/antigravity?org_id=org_alpha",
            &cookie,
            Some(&csrf),
            Some(bad_body.clone()),
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "must reject {bad_body}");
    }

    // Symlink named `codex` pointing to `/bin/sh` MUST also be rejected by canonical basename check.
    #[cfg(unix)]
    {
        let symlink_dir = state.providers.data_dir().join("symlink-test");
        std::fs::create_dir_all(&symlink_dir).unwrap();
        let fake_codex = symlink_dir.join("codex");
        let _ = std::os::unix::fs::symlink("/bin/sh", &fake_codex);
        let (st, _) = send_json_request(
            &app,
            Method::PUT,
            "/api/v1/providers/codex?org_id=org_alpha",
            &cookie,
            Some(&csrf),
            Some(json!({ "binary_path": fake_codex.display().to_string() })),
        )
        .await;
        assert_eq!(
            st,
            StatusCode::BAD_REQUEST,
            "symlink to /bin/sh must be rejected"
        );
    }

    // Valid confined subdirectory inside org's isolated dir succeeds.
    let valid_sub = state
        .providers
        .data_dir()
        .join("providers")
        .join("org_alpha")
        .join("antigravity")
        .join("profile-a");
    let (ok_sub, _) = send_json_request(
        &app,
        Method::PUT,
        "/api/v1/providers/antigravity?org_id=org_alpha",
        &cookie,
        Some(&csrf),
        Some(json!({ "app_data_dir": valid_sub.display().to_string() })),
    )
    .await;
    assert_eq!(ok_sub, StatusCode::OK);

    // 5. SSRF rejected by default on api_base_url and ws_url.
    for bad_api in [
        "http://127.0.0.1:8080",
        "https://169.254.169.254",
        "https://evil.example.com",
    ] {
        let (st, _) = send_json_request(
            &app,
            Method::PUT,
            "/api/v1/providers/cursor_cloud?org_id=org_alpha",
            &cookie,
            Some(&csrf),
            Some(json!({ "mode": MODE_CLOUD_API, "api_base_url": bad_api })),
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "SSRF must reject {bad_api}");
    }
    for bad_ws in ["ws://127.0.0.1:4500", "wss://169.254.169.254/ws"] {
        let (st, _) = send_json_request(
            &app,
            Method::PUT,
            "/api/v1/providers/codex?org_id=org_alpha",
            &cookie,
            Some(&csrf),
            Some(json!({ "mode": MODE_EXTERNAL_WS, "ws_url": bad_ws })),
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "SSRF must reject {bad_ws}");
    }

    // 6. Origin-change secret exfiltration guard: saving a secret against api.cursor.com and then
    //    changing origin without `clear_secret: true` or a new `secret` MUST fail with 400.
    let (save_ok, _) = send_json_request(
        &app,
        Method::PUT,
        "/api/v1/providers/cursor_cloud?org_id=org_alpha",
        &cookie,
        Some(&csrf),
        Some(json!({
            "mode": MODE_CLOUD_API,
            "api_base_url": "https://api.cursor.com",
            "secret": "cur_origin_guard_secret",
        })),
    )
    .await;
    assert_eq!(save_ok, StatusCode::OK);

    let (exfil_status, _) = send_json_request(
        &app,
        Method::PUT,
        "/api/v1/providers/cursor_cloud?org_id=org_alpha",
        &cookie,
        Some(&csrf),
        Some(json!({
            "mode": MODE_CLOUD_API,
            "api_base_url": "https://staging.cursor.com",
        })),
    )
    .await;
    assert_eq!(
        exfil_status,
        StatusCode::BAD_REQUEST,
        "must reject origin change while preserving stored secret"
    );

    // 7. All 4 HTTP /auth/* routes + cross-org HTTP GET /providers & /auth/status isolation.
    cli_transport.set_spawn_behavior(Box::new(|spec| {
        let (out_tx, out_rx) = mpsc::channel(8);
        let (exit_tx, exit_rx) = oneshot::channel();
        if spec.runtime_kind == RuntimeKind::Antigravity {
            let _ = out_tx.try_send(
                "Visit https://accounts.google.com/o/oauth2/v2/auth?client_id=http_test"
                    .to_string(),
            );
        } else {
            let _ = out_tx.try_send(
                "Open https://auth.openai.com/codex/device and enter ABCD-EFGH".to_string(),
            );
        }
        Ok(Box::new(MockAuthProcess {
            received_codes: Arc::new(Mutex::new(Vec::new())),
            output_rx: Some(out_rx),
            exit_rx: Some(exit_rx),
            killed: Arc::new(AtomicBool::new(false)),
            complete_on_code: Some(exit_tx),
        }))
    }));

    let (start_st, start_body) = send_json_request(
        &app,
        Method::POST,
        "/api/v1/providers/antigravity/auth/start?org_id=org_alpha",
        &cookie,
        Some(&csrf),
        None,
    )
    .await;
    assert_eq!(start_st, StatusCode::OK);
    assert_eq!(start_body["status"], "awaiting_code");

    // Cross-org isolation: org_beta sees NO active auth session for org_alpha's login!
    let (beta_auth_st, beta_auth_body) = send_json_request(
        &app,
        Method::GET,
        "/api/v1/providers/antigravity/auth/status?org_id=org_beta",
        &cookie,
        None,
        None,
    )
    .await;
    assert_eq!(beta_auth_st, StatusCode::OK);
    assert!(beta_auth_body["session"].is_null());

    // Submit code on org_alpha -> completes and marks org_alpha connected, while org_beta stays auth_required.
    let (sub_st, _) = send_json_request(
        &app,
        Method::POST,
        "/api/v1/providers/antigravity/auth/submit-code?org_id=org_alpha",
        &cookie,
        Some(&csrf),
        Some(json!({ "code": "4/0A-http-route-code" })),
    )
    .await;
    assert_eq!(sub_st, StatusCode::OK);

    wait_until(Duration::from_secs(2), || {
        state
            .providers
            .auth_manager()
            .get_status(&OrgId::new("org_alpha").unwrap(), RuntimeKind::Antigravity)
            .is_some_and(|s| s.status == ProviderAuthSessionState::Completed)
    })
    .await;

    let (beta_list_st, beta_list_body) = send_json_request(
        &app,
        Method::GET,
        "/api/v1/providers?org_id=org_beta",
        &cookie,
        None,
        None,
    )
    .await;
    assert_eq!(beta_list_st, StatusCode::OK);
    assert_eq!(beta_list_body["providers"][1]["status"], "auth_required");

    // Start + cancel Codex auth via HTTP.
    let (c_start, _) = send_json_request(
        &app,
        Method::POST,
        "/api/v1/providers/codex/auth/start?org_id=org_alpha",
        &cookie,
        Some(&csrf),
        None,
    )
    .await;
    assert_eq!(c_start, StatusCode::OK);
    let (c_cancel, c_cancel_body) = send_json_request(
        &app,
        Method::POST,
        "/api/v1/providers/codex/auth/cancel?org_id=org_alpha",
        &cookie,
        Some(&csrf),
        None,
    )
    .await;
    assert_eq!(c_cancel, StatusCode::OK);
    assert_eq!(c_cancel_body["status"], "cancelled");
}

#[tokio::test]
async fn council_fixes_cover_cursor_json_unauthed_supervisor_reuse_logout_safety_and_non_resurrection()
 {
    // 1. Unauthenticated `cursor-agent status --format json` exits 0 with `isAuthenticated: false`.
    let unauth_cursor = CliCommandOutput {
        exit_code: Some(0),
        stdout: json!({
            "status": "unauthenticated",
            "isAuthenticated": false,
            "email": "stale@example.test"
        })
        .to_string(),
        stderr: String::new(),
    };
    assert!(!is_cli_authenticated(
        RuntimeKind::CursorCloud,
        &unauth_cursor
    ));
    assert_eq!(
        extract_account_hint(RuntimeKind::CursorCloud, &unauth_cursor),
        None
    );

    // 2. Relative DISPATCH_DATA_DIR resolves to an absolute path.
    let mut env = HashMap::new();
    env.insert(
        "DISPATCH_DATA_DIR".to_string(),
        "./.tmp-rel-data".to_string(),
    );
    env.insert(
        "DISPATCH_SECRETS_MASTER_KEY".to_string(),
        "test-master-key-material-for-relative-path".to_string(),
    );
    let rel_svc = ProviderSetupService::try_from_env_map(&env).expect("try_from_env_map");
    assert!(
        rel_svc.data_dir().is_absolute(),
        "relative DISPATCH_DATA_DIR must be resolved to absolute path"
    );

    // 3. `on_completed` failure transitions auth session to `Failed` (never `Completed`) AND
    //    subsequent lines after `submit_code` never regress `AwaitingBrowser` -> `AwaitingCode`.
    let fail_cb_transport = Arc::new(MockCliTransport::new());
    let late_line_tx_holder: Arc<Mutex<Option<mpsc::Sender<String>>>> = Arc::new(Mutex::new(None));
    let late_tx_ref = Arc::clone(&late_line_tx_holder);
    fail_cb_transport.set_spawn_behavior(Box::new(move |_| {
        let (out_tx, out_rx) = mpsc::channel(8);
        let (exit_tx, exit_rx) = oneshot::channel();
        let _ = out_tx.try_send(
            "Visit https://accounts.google.com/o/oauth2/v2/auth?client_id=first".to_string(),
        );
        *late_tx_ref.lock().unwrap() = Some(out_tx);
        Ok(Box::new(MockAuthProcess {
            received_codes: Arc::new(Mutex::new(Vec::new())),
            output_rx: Some(out_rx),
            exit_rx: Some(exit_rx),
            killed: Arc::new(AtomicBool::new(false)),
            complete_on_code: Some(exit_tx),
        }))
    }));
    let mgr = ProviderAuthManager::with_transport(
        Arc::clone(&fail_cb_transport) as Arc<dyn ProviderCliTransport>,
        Duration::from_secs(30),
    );
    let org_id = OrgId::new("org_cb_fail").unwrap();
    let spec = dispatch_server::runtime::build_official_login_spec(
        RuntimeKind::Antigravity,
        "agy".to_string(),
        None,
    );
    let _ = mgr
        .start_login(
            org_id.clone(),
            spec,
            Some(Arc::new(|_, _| {
                Box::pin(async { Err("simulated db persistence failure".to_string()) })
            })),
        )
        .await
        .expect("start auth");
    // Emit a second URL line after submit_code -> must not regress or overwrite auth_url.
    let submitted = mgr
        .submit_code(
            &org_id,
            RuntimeKind::Antigravity,
            SecretToken::new("code_123"),
        )
        .expect("submit");
    assert_eq!(submitted.status, ProviderAuthSessionState::AwaitingBrowser);
    if let Some(tx) = late_line_tx_holder.lock().unwrap().take() {
        let _ = tx
            .try_send("https://accounts.google.com/o/oauth2/v2/auth?client_id=second".to_string());
    }
    wait_until(Duration::from_secs(2), || {
        mgr.get_status(&org_id, RuntimeKind::Antigravity)
            .is_some_and(|s| s.status == ProviderAuthSessionState::Failed)
    })
    .await;
    let failed_snap = mgr.get_status(&org_id, RuntimeKind::Antigravity).unwrap();
    assert_eq!(
        failed_snap.auth_url.as_deref(),
        Some("https://accounts.google.com/o/oauth2/v2/auth?client_id=first")
    );
    assert!(
        failed_snap
            .error
            .as_deref()
            .unwrap_or("")
            .contains("simulated db persistence failure")
    );

    // 4. ManagedCodexSupervisor reuse on unchanged POST /test + logout calls & error surfacing +
    //    concurrent test_provider + DELETE /credentials non-resurrection + upstream 401 redaction.
    let cli_transport = Arc::new(MockCliTransport::new());
    cli_transport.set_status_output(
        "codex",
        CliCommandOutput {
            exit_code: Some(0),
            stdout: "Logged in as dev@example.test".to_string(),
            stderr: String::new(),
        },
    );
    cli_transport.set_status_output("cursor-agent", unauth_cursor);

    let terminated_count = Arc::new(AtomicUsize::new(0));
    let codex_transport = Arc::new(MockManagedCodexTransport {
        spawn_count: AtomicUsize::new(0),
        terminated_count: Arc::clone(&terminated_count),
        current_alive: Mutex::new(None),
    });

    let (app, state, cookie, csrf) = build_test_app_with_owner_cookie(
        Arc::clone(&cli_transport),
        Arc::clone(&codex_transport) as Arc<dyn ManagedCodexTransport>,
        true,
    )
    .await;
    let alpha_org = OrgId::new("org_alpha").unwrap();

    // Unauthenticated Cursor JSON returns `auth_required` via HTTP POST /test.
    let (cur_st, cur_body) = send_json_request(
        &app,
        Method::POST,
        "/api/v1/providers/cursor_cloud/test?org_id=org_alpha",
        &cookie,
        Some(&csrf),
        None,
    )
    .await;
    assert_eq!(cur_st, StatusCode::OK);
    assert_eq!(cur_body["status"], "auth_required");
    assert!(cur_body["account_hint"].is_null());

    // Connect Codex managed_local -> trigger lazy spawn -> re-test -> supervisor is REUSED (zero terminations!).
    let (t1, _) = send_json_request(
        &app,
        Method::POST,
        "/api/v1/providers/codex/test?org_id=org_alpha",
        &cookie,
        Some(&csrf),
        None,
    )
    .await;
    assert_eq!(t1, StatusCode::OK);
    let live_codex = state
        .chat_runtime
        .configured_provider_for_org(&alpha_org, RuntimeKind::Codex)
        .expect("live managed codex provider");
    let (dummy_tx, _dummy_rx) = mpsc::channel(4);
    let _ = live_codex
        .run_turn(
            ChatProviderTurnRequest {
                org_id: alpha_org.clone(),
                session_id: ChatSessionId::new("chat_sup_reuse").unwrap(),
                turn_id: ChatTurnId::new("turn_sup_reuse").unwrap(),
                turn_seq: 1,
                agent_id: AgentId::new("agt_sup_reuse").unwrap(),
                agent_name: "Codex".to_string(),
                agent_role: "engineer".to_string(),
                model: None,
                profile: None,
                prompt: "ping".to_string(),
                workspace_context: String::new(),
                history: Vec::new(),
                effective_autonomy: ChatAutonomyMode::ApprovalRequired,
                working_directory: None,
                repository: None,
                base_ref: None,
                existing_handle: None,
                mcp_bridge: None,
                timeout: Duration::from_millis(250),
                approval_bridge: None,
                approval_timeout: None,
            },
            dummy_tx,
        )
        .await;
    assert_eq!(
        codex_transport.spawn_count.load(Ordering::SeqCst),
        1,
        "lazy spawn must have created the managed codex process"
    );

    let (t2, _) = send_json_request(
        &app,
        Method::POST,
        "/api/v1/providers/codex/test?org_id=org_alpha",
        &cookie,
        Some(&csrf),
        None,
    )
    .await;
    assert_eq!(t2, StatusCode::OK);
    assert_eq!(
        terminated_count.load(Ordering::SeqCst),
        0,
        "re-testing unchanged Codex managed_local must reuse existing live supervisor without teardown"
    );

    // Verify DELETE /credentials calls CLI `logout` in isolated mode, tears down the live managed
    // Codex supervisor, AND surfaces logout errors honestly when follow-up status confirms the
    // CLI is still authenticated!
    let status_calls_before_failed_logout = cli_transport.status_calls.lock().unwrap().len();
    cli_transport.set_logout_output(CliCommandOutput {
        exit_code: Some(1),
        stdout: String::new(),
        stderr: "logout failed due to locked keyring".to_string(),
    });
    let (del_err_st, del_err_body) = send_json_request(
        &app,
        Method::DELETE,
        "/api/v1/providers/codex/credentials?org_id=org_alpha",
        &cookie,
        Some(&csrf),
        None,
    )
    .await;
    assert_eq!(del_err_st, StatusCode::OK);
    assert_eq!(cli_transport.logout_calls.lock().unwrap().len(), 1);
    assert_eq!(
        cli_transport.status_calls.lock().unwrap().len(),
        status_calls_before_failed_logout + 1,
        "non-zero CLI logout must trigger a follow-up status verification probe"
    );
    assert!(
        terminated_count.load(Ordering::SeqCst) >= 1,
        "DELETE /credentials must tear down active ManagedCodex supervisor"
    );
    assert_eq!(del_err_body["status"], "error");
    assert!(
        del_err_body["last_error"]
            .as_str()
            .unwrap_or("")
            .contains("logout failed"),
        "failed CLI logout must be surfaced honestly in last_error when status stays authenticated"
    );
    assert!(
        state
            .chat_runtime
            .configured_provider_for_org(&alpha_org, RuntimeKind::Codex)
            .is_none(),
        "failed logout must still disconnect live provider in ChatRuntimeEngine"
    );

    // Headless Linux `agy logout` case: logout exits 1 on secondary D-Bus keyring cleanup while
    // file-backed token removal succeeded -> follow-up status confirms `Error: not signed in`, so
    // DELETE /credentials cleanly disconnects to `auth_required` with `last_error: null`.
    cli_transport.set_status_output(
        "agy",
        CliCommandOutput {
            exit_code: Some(1),
            stdout: String::new(),
            stderr: "Error: not signed in".to_string(),
        },
    );
    cli_transport.set_logout_output(CliCommandOutput {
        exit_code: Some(1),
        stdout: String::new(),
        stderr: "Error: failed to remove saved credentials: The name org.freedesktop.secrets was not provided by any .service files".to_string(),
    });
    let status_calls_before_headless_logout = cli_transport.status_calls.lock().unwrap().len();
    let (agy_del_st, agy_del_body) = send_json_request(
        &app,
        Method::DELETE,
        "/api/v1/providers/antigravity/credentials?org_id=org_alpha",
        &cookie,
        Some(&csrf),
        None,
    )
    .await;
    assert_eq!(agy_del_st, StatusCode::OK);
    assert_eq!(cli_transport.logout_calls.lock().unwrap().len(), 2);
    assert_eq!(
        cli_transport.status_calls.lock().unwrap().len(),
        status_calls_before_headless_logout + 1,
        "headless non-zero agy logout must verify sign-out via follow-up status probe"
    );
    assert_eq!(
        agy_del_body["status"], "auth_required",
        "confirmed post-logout sign-out must transition cleanly to auth_required"
    );
    assert!(
        agy_del_body["last_error"].is_null(),
        "confirmed post-logout sign-out must clear last_error, got: {}",
        agy_del_body["last_error"]
    );

    // Fail-closed post-logout verification: if both `logout` AND follow-up `status` fail with an
    // unrelated keyring/D-Bus error (no explicit negated auth phrase), `delete_credentials` MUST
    // NOT treat the probe as confirmed sign-out — it must surface `status: "error"` and retain
    // `last_error`.
    cli_transport.set_status_output(
        "agy",
        CliCommandOutput {
            exit_code: Some(1),
            stdout: String::new(),
            stderr: "Error: failed to read keyring: org.freedesktop.secrets unavailable"
                .to_string(),
        },
    );
    cli_transport.set_logout_output(CliCommandOutput {
        exit_code: Some(1),
        stdout: String::new(),
        stderr: "Error: failed to remove saved credentials: org.freedesktop.secrets unavailable"
            .to_string(),
    });
    let (agy_inconclusive_st, agy_inconclusive_body) = send_json_request(
        &app,
        Method::DELETE,
        "/api/v1/providers/antigravity/credentials?org_id=org_alpha",
        &cookie,
        Some(&csrf),
        None,
    )
    .await;
    assert_eq!(agy_inconclusive_st, StatusCode::OK);
    assert_eq!(
        agy_inconclusive_body["status"], "error",
        "inconclusive follow-up status probe must fail closed to error"
    );
    assert!(
        agy_inconclusive_body["last_error"]
            .as_str()
            .unwrap_or("")
            .contains("CLI logout failed"),
        "inconclusive follow-up status probe must preserve logout error, got: {}",
        agy_inconclusive_body["last_error"]
    );

    // Inherited-home mode: DELETE /credentials MUST NOT invoke host CLI `logout`!
    let inherit_cli = Arc::new(MockCliTransport::new());
    let inherit_svc = ProviderSetupService::in_memory_default()
        .with_auth_manager(Arc::new(ProviderAuthManager::with_transport(
            Arc::clone(&inherit_cli) as Arc<dyn ProviderCliTransport>,
            Duration::from_secs(30),
        )))
        .with_allow_inherit_user_home(true);
    let _ = inherit_svc
        .update_provider(
            &state.owner,
            &state.chat_runtime,
            Some("org_beta"),
            RuntimeKind::Antigravity,
            dispatch_server::owner::UpdateRuntimeProviderRequest {
                inherit_user_home: Some(true),
                ..Default::default()
            },
        )
        .await
        .expect("enable inherit_user_home on org_beta");
    let _ = inherit_svc
        .delete_credentials(
            &state.owner,
            &state.chat_runtime,
            Some("org_beta"),
            RuntimeKind::Antigravity,
        )
        .await
        .expect("delete credentials in inherited-home mode");
    assert!(
        inherit_cli.logout_calls.lock().unwrap().is_empty(),
        "delete_credentials must NOT log out operator's host $HOME CLI when inherit_user_home is true"
    );

    // Concurrent test_provider + DELETE /credentials non-resurrection test.
    cli_transport.set_logout_output(CliCommandOutput {
        exit_code: Some(0),
        stdout: "Logged out".to_string(),
        stderr: String::new(),
    });
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    cli_transport.set_status_gate(Arc::clone(&entered), Arc::clone(&release));

    let app_for_test = app.clone();
    let cookie_for_test = cookie.clone();
    let csrf_for_test = csrf.clone();
    let slow_test = tokio::spawn(async move {
        send_json_request(
            &app_for_test,
            Method::POST,
            "/api/v1/providers/codex/test?org_id=org_alpha",
            &cookie_for_test,
            Some(&csrf_for_test),
            None,
        )
        .await
    });
    entered.notified().await;

    // Delete credentials while test probe is paused in flight.
    let (del_ok, _) = send_json_request(
        &app,
        Method::DELETE,
        "/api/v1/providers/codex/credentials?org_id=org_alpha",
        &cookie,
        Some(&csrf),
        None,
    )
    .await;
    assert_eq!(del_ok, StatusCode::OK);
    release.notify_one();
    let (slow_st, slow_body) = slow_test.await.unwrap();
    assert_eq!(slow_st, StatusCode::OK);
    assert_ne!(
        slow_body["status"], "connected",
        "in-flight test probe must NOT resurrect disconnected credentials"
    );

    // Upstream 401 secret redaction: mock Cursor HTTP echoes Bearer token in 401 body -> scrubbed!
    let leaked_secret = "cur_super_sensitive_401_echo_token";
    let echo_401_router = Router::new().route(
        "/v0/agents",
        get(|headers: axum::http::HeaderMap| async move {
            let auth = headers
                .get(header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_string();
            (
                StatusCode::UNAUTHORIZED,
                axum::Json(json!({ "error": format!("unauthorized header {auth}") })),
            )
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, echo_401_router).await;
    });
    let (p_st, _) = send_json_request(
        &app,
        Method::PUT,
        "/api/v1/providers/cursor_cloud?org_id=org_alpha",
        &cookie,
        Some(&csrf),
        Some(json!({
            "mode": MODE_CLOUD_API,
            "api_base_url": format!("http://{addr}"),
            "secret": leaked_secret,
        })),
    )
    .await;
    assert_eq!(p_st, StatusCode::OK);
    let (t401_st, t401_body) = send_json_request(
        &app,
        Method::POST,
        "/api/v1/providers/cursor_cloud/test?org_id=org_alpha",
        &cookie,
        Some(&csrf),
        None,
    )
    .await;
    srv.abort();
    assert_eq!(t401_st, StatusCode::OK);
    assert_eq!(t401_body["status"], "auth_required");
    let err_str = t401_body["last_error"].as_str().unwrap_or("");
    assert!(
        !err_str.contains(leaked_secret),
        "upstream 401 error must NEVER echo raw secret: {err_str}"
    );
    assert!(
        err_str.contains("[REDACTED]"),
        "upstream 401 error should scrub echoed secret to [REDACTED]: {err_str}"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn persistent_isolated_home_dir_succeeds_across_multiple_acp_connects_with_0700_perms() {
    use std::os::unix::fs::PermissionsExt as _;

    let base = std::env::temp_dir().join(format!(
        "dispatch-acp-persist-test-{}",
        dispatch_server::auth::crypto::generate_public_id("", 8).unwrap()
    ));
    let isolated_home = base.join("isolated-home");
    let script_path = base.join("mock-acp.sh");
    std::fs::create_dir_all(&base).unwrap();
    // Minimal deterministic mock ACP script speaking NDJSON over stdio.
    std::fs::write(
        &script_path,
        "#!/bin/sh\n\
         while IFS= read -r line; do\n\
           case \"$line\" in\n\
             *'\"method\":\"initialize\"'*) printf '{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"agentCapabilities\":{\"loadSession\":true}}}\\n' ;;\n\
             *'\"method\":\"session/new\"'*) printf '{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{\"sessionId\":\"sess_persist_1\"}}\\n' ;;\n\
             *'\"method\":\"session/prompt\"'*) printf '{\"jsonrpc\":\"2.0\",\"method\":\"session/update\",\"params\":{\"update\":{\"sessionUpdate\":\"agent_message_chunk\",\"content\":{\"type\":\"text\",\"text\":\"ok\"}}}}\\n{\"jsonrpc\":\"2.0\",\"id\":3,\"result\":{\"stopReason\":\"end_turn\"}}\\n' ;;\n\
           esac\n\
         done\n",
    )
    .unwrap();
    std::fs::set_permissions(&script_path, std::fs::Permissions::from_mode(0o700)).unwrap();

    let cfg = AcpHarnessConfig {
        binary: script_path.display().to_string(),
        args: vec![],
        inherit_user_home: false,
        isolated_home_dir: Some(isolated_home.clone()),
        ..AcpHarnessConfig::default()
    };
    let provider = AcpChatProvider::cursor_local(cfg).expect("build cursor local provider");

    for turn_num in 1..=2 {
        let req = ChatProviderTurnRequest {
            org_id: OrgId::new("org_persist").unwrap(),
            session_id: ChatSessionId::new(format!("chat_persist_{turn_num}")).unwrap(),
            turn_id: ChatTurnId::new(format!("turn_persist_{turn_num}")).unwrap(),
            turn_seq: turn_num,
            agent_id: AgentId::new("agt_persist").unwrap(),
            agent_name: "Persist Agent".to_string(),
            agent_role: "engineer".to_string(),
            model: None,
            profile: None,
            prompt: "ping".to_string(),
            workspace_context: String::new(),
            history: Vec::new(),
            effective_autonomy: ChatAutonomyMode::ApprovalRequired,
            working_directory: None,
            repository: None,
            base_ref: None,
            existing_handle: None,
            mcp_bridge: None,
            timeout: Duration::from_secs(5),
            approval_bridge: None,
            approval_timeout: None,
        };
        let (tx, _rx) = mpsc::channel(16);
        let out = provider
            .run_turn(req, tx)
            .await
            .expect("multi-turn connect on persistent isolated_home_dir must succeed");
        assert_eq!(out.final_text.as_deref(), Some("ok"));
    }

    let mode = std::fs::metadata(&isolated_home)
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(
        mode, 0o700,
        "isolated_home_dir must maintain 0700 permissions"
    );
    let _ = std::fs::remove_dir_all(&base);
}

#[tokio::test]
async fn round2_delta_and_council_regressions_cover_symlinks_ssrf_binary_policy_cancel_guard_and_env_probes()
 {
    let cli_transport = Arc::new(MockCliTransport::new());
    cli_transport.set_status_output(
        "codex",
        CliCommandOutput {
            exit_code: Some(0),
            stdout: "Logged in as dev@example.test".to_string(),
            stderr: String::new(),
        },
    );
    let codex_transport = Arc::new(MockManagedCodexTransport {
        spawn_count: AtomicUsize::new(0),
        terminated_count: Arc::new(AtomicUsize::new(0)),
        current_alive: Mutex::new(None),
    });

    // Strict default policy (allow_local_urls = false).
    let (app, state, cookie, csrf) = build_test_app_with_owner_cookie(
        Arc::clone(&cli_transport),
        Arc::clone(&codex_transport) as Arc<dyn ManagedCodexTransport>,
        false,
    )
    .await;

    // 1. Strict `api_base_url` rejects ?query, :0, and backslashes with 400 Bad Request.
    for bad_api in [
        "https://api.cursor.com?foo=bar",
        "https://api.cursor.com:0",
        "https://api.cursor.com\\evil",
    ] {
        let (st, _) = send_json_request(
            &app,
            Method::PUT,
            "/api/v1/providers/cursor_cloud?org_id=org_alpha",
            &cookie,
            Some(&csrf),
            Some(json!({ "mode": MODE_CLOUD_API, "api_base_url": bad_api })),
        )
        .await;
        assert_eq!(
            st,
            StatusCode::BAD_REQUEST,
            "strict api_base_url must reject {bad_api}"
        );
    }

    // 2. Unresolvable (NXDOMAIN) external_ws URL fails closed on PUT with 400 Bad Request.
    let (nx_st, _) = send_json_request(
        &app,
        Method::PUT,
        "/api/v1/providers/codex?org_id=org_alpha",
        &cookie,
        Some(&csrf),
        Some(json!({
            "mode": MODE_EXTERNAL_WS,
            "ws_url": "wss://nonexistent-dispatch-test-host.invalid/ws",
        })),
    )
    .await;
    assert_eq!(
        nx_st,
        StatusCode::BAD_REQUEST,
        "NXDOMAIN external_ws URL must fail closed on PUT"
    );

    // 3. Binary path policy: `/tmp/codex` (outside server PATH) is rejected with 400, whereas a
    //    PATH-resident directory path (e.g. `<first_path_dir>/codex`) is accepted if not a bad symlink.
    let (tmp_codex_st, _) = send_json_request(
        &app,
        Method::PUT,
        "/api/v1/providers/codex?org_id=org_alpha",
        &cookie,
        Some(&csrf),
        Some(json!({ "binary_path": "/tmp/codex" })),
    )
    .await;
    assert_eq!(
        tmp_codex_st,
        StatusCode::BAD_REQUEST,
        "/tmp/codex outside PATH must be rejected"
    );
    if let Some(first_path_dir) = std::env::var_os("PATH")
        .and_then(|p| std::env::split_paths(&p).find(|d| d.is_absolute() && d.is_dir()))
    {
        let candidate = first_path_dir.join("codex");
        // Only assert 200 when candidate doesn't exist as a symlink to a non-allowlisted binary.
        if std::fs::symlink_metadata(&candidate).is_err() {
            let (ok_path_st, _) = send_json_request(
                &app,
                Method::PUT,
                "/api/v1/providers/codex?org_id=org_alpha",
                &cookie,
                Some(&csrf),
                Some(json!({ "binary_path": candidate.display().to_string() })),
            )
            .await;
            assert_eq!(
                ok_path_st,
                StatusCode::OK,
                "PATH-resident codex path should be accepted"
            );
            // Reset back to bare default `codex`.
            let _ = send_json_request(
                &app,
                Method::PUT,
                "/api/v1/providers/codex?org_id=org_alpha",
                &cookie,
                Some(&csrf),
                Some(json!({ "clear_binary_path": true })),
            )
            .await;
        }
    }

    // 4. Dangling symlink inside org's isolated dir is rejected on PUT with 400 Bad Request.
    #[cfg(unix)]
    {
        let agy_base = state
            .providers
            .data_dir()
            .join("providers")
            .join("org_alpha")
            .join("antigravity");
        std::fs::create_dir_all(&agy_base).unwrap();
        let dangling = agy_base.join("dangling_profile");
        let _ = std::os::unix::fs::symlink("/nonexistent_dispatch_escape_target_xyz", &dangling);
        let (dang_st, _) = send_json_request(
            &app,
            Method::PUT,
            "/api/v1/providers/antigravity?org_id=org_alpha",
            &cookie,
            Some(&csrf),
            Some(json!({ "app_data_dir": dangling.display().to_string() })),
        )
        .await;
        assert_eq!(
            dang_st,
            StatusCode::BAD_REQUEST,
            "dangling symlink app_data_dir must be rejected on PUT"
        );
    }

    // 5. Symlinked ancestor parent directory (simulating macOS `/tmp -> /private/tmp` or symlinked
    //    Linux mount) resolves cleanly via `resolve_abs_dir` and `ensure_persistent_restricted_dir`.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;

        let base = std::env::temp_dir().join(format!(
            "dispatch-symlink-ancestor-{}",
            dispatch_server::auth::crypto::generate_public_id("", 8).unwrap()
        ));
        let real_root = base.join("real_root");
        let link_root = base.join("link_root");
        std::fs::create_dir_all(&real_root).unwrap();
        std::os::unix::fs::symlink(&real_root, &link_root).unwrap();

        let svc = ProviderSetupService::in_memory_default().with_data_dir(link_root.join("data"));
        let canonical_real = std::fs::canonicalize(&real_root).unwrap();
        assert_eq!(
            svc.data_dir(),
            canonical_real.join("data"),
            "resolve_abs_dir must canonicalize symlinked ancestor prefix"
        );

        // Also test ACP connect directly with an un-canonicalized path through `link_root`!
        let script_path = real_root.join("mock-acp-link.sh");
        std::fs::write(
            &script_path,
            "#!/bin/sh\n\
             while IFS= read -r line; do\n\
               case \"$line\" in\n\
                 *'\"method\":\"initialize\"'*) printf '{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"agentCapabilities\":{\"loadSession\":true}}}\\n' ;;\n\
                 *'\"method\":\"session/new\"'*) printf '{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{\"sessionId\":\"sess_link_1\"}}\\n' ;;\n\
                 *'\"method\":\"session/prompt\"'*) printf '{\"jsonrpc\":\"2.0\",\"method\":\"session/update\",\"params\":{\"update\":{\"sessionUpdate\":\"agent_message_chunk\",\"content\":{\"type\":\"text\",\"text\":\"symlink-ok\"}}}}\\n{\"jsonrpc\":\"2.0\",\"id\":3,\"result\":{\"stopReason\":\"end_turn\"}}\\n' ;;\n\
               esac\n\
             done\n",
        )
        .unwrap();
        std::fs::set_permissions(&script_path, std::fs::Permissions::from_mode(0o700)).unwrap();

        let provider = AcpChatProvider::cursor_local(AcpHarnessConfig {
            binary: script_path.display().to_string(),
            args: vec![],
            inherit_user_home: false,
            isolated_home_dir: Some(link_root.join("nested").join("home")),
            ..AcpHarnessConfig::default()
        })
        .expect("build provider");
        let (tx, _rx) = mpsc::channel(8);
        let out = provider
            .run_turn(
                ChatProviderTurnRequest {
                    org_id: OrgId::new("org_sym").unwrap(),
                    session_id: ChatSessionId::new("chat_sym_1").unwrap(),
                    turn_id: ChatTurnId::new("turn_sym_1").unwrap(),
                    turn_seq: 1,
                    agent_id: AgentId::new("agt_sym").unwrap(),
                    agent_name: "Sym".to_string(),
                    agent_role: "engineer".to_string(),
                    model: None,
                    profile: None,
                    prompt: "hi".to_string(),
                    workspace_context: String::new(),
                    history: Vec::new(),
                    effective_autonomy: ChatAutonomyMode::ApprovalRequired,
                    working_directory: None,
                    repository: None,
                    base_ref: None,
                    existing_handle: None,
                    mcp_bridge: None,
                    timeout: Duration::from_secs(5),
                    approval_bridge: None,
                    approval_timeout: None,
                },
                tx,
            )
            .await
            .expect("ACP connect through symlinked OS ancestor mount must succeed");
        assert_eq!(out.final_text.as_deref(), Some("symlink-ok"));
        let _ = std::fs::remove_dir_all(&base);
    }

    // 6. Effective-value `config_changed`: saving unchanged default `binary_path: "codex"` on a
    //    connected Codex provider preserves `connected`, `account_hint`, and `last_verified_at`.
    let (ct_st, ct_body) = send_json_request(
        &app,
        Method::POST,
        "/api/v1/providers/codex/test?org_id=org_alpha",
        &cookie,
        Some(&csrf),
        None,
    )
    .await;
    assert_eq!(ct_st, StatusCode::OK);
    assert_eq!(ct_body["status"], "connected");
    let orig_verified = ct_body["last_verified_at"].clone();
    let (noop_st, noop_body) = send_json_request(
        &app,
        Method::PUT,
        "/api/v1/providers/codex?org_id=org_alpha",
        &cookie,
        Some(&csrf),
        Some(json!({ "mode": MODE_MANAGED_LOCAL, "binary_path": "codex" })),
    )
    .await;
    assert_eq!(noop_st, StatusCode::OK);
    assert_eq!(noop_body["status"], "connected");
    assert_eq!(noop_body["last_verified_at"], orig_verified);
    assert_eq!(noop_body["account_hint"], "Logged in as dev@example.test");

    // 7. `POST /auth/cancel?session_id=<mismatch>` does NOT cancel a newer active session.
    let killed_guard = Arc::new(AtomicBool::new(false));
    let killed_ref = Arc::clone(&killed_guard);
    cli_transport.set_spawn_behavior(Box::new(move |_| {
        let (out_tx, out_rx) = mpsc::channel(8);
        let (_exit_tx, exit_rx) = oneshot::channel();
        let _ = out_tx.try_send("Open https://auth.openai.com/codex/device ABCD-EFGH".to_string());
        Ok(Box::new(MockAuthProcess {
            received_codes: Arc::new(Mutex::new(Vec::new())),
            output_rx: Some(out_rx),
            exit_rx: Some(exit_rx),
            killed: Arc::clone(&killed_ref),
            complete_on_code: Some(_exit_tx),
        }))
    }));
    let (s_st, s_body) = send_json_request(
        &app,
        Method::POST,
        "/api/v1/providers/codex/auth/start?org_id=org_alpha",
        &cookie,
        Some(&csrf),
        None,
    )
    .await;
    assert_eq!(s_st, StatusCode::OK);
    let active_sid = s_body["session_id"].as_str().unwrap().to_string();

    // Cancel with mismatched session_id -> active session remains alive!
    let (mis_st, mis_body) = send_json_request(
        &app,
        Method::POST,
        "/api/v1/providers/codex/auth/cancel?org_id=org_alpha&session_id=pauth_stale_other",
        &cookie,
        Some(&csrf),
        None,
    )
    .await;
    assert_eq!(mis_st, StatusCode::OK);
    assert_eq!(mis_body["session_id"], active_sid);
    assert_eq!(mis_body["status"], "awaiting_browser");
    assert!(!killed_guard.load(Ordering::SeqCst));

    // Cancel with matching session_id -> cancels cleanly!
    let (match_st, match_body) = send_json_request(
        &app,
        Method::POST,
        &format!("/api/v1/providers/codex/auth/cancel?org_id=org_alpha&session_id={active_sid}"),
        &cookie,
        Some(&csrf),
        None,
    )
    .await;
    assert_eq!(match_st, StatusCode::OK);
    assert_eq!(match_body["status"], "cancelled");
    assert!(killed_guard.load(Ordering::SeqCst));

    // 8. `DELETE /credentials` uninstalls `external_ws` from `chat_runtime` AND env-only
    //    `MODE_CLOUD_API` `test_provider` runs a real live HTTP probe without writing a DB row.
    let (local_app, local_state, local_cookie, local_csrf) = build_test_app_with_owner_cookie(
        Arc::clone(&cli_transport),
        Arc::clone(&codex_transport) as Arc<dyn ManagedCodexTransport>,
        true,
    )
    .await;
    let alpha_org = OrgId::new("org_alpha").unwrap();
    let (ws_put_st, _) = send_json_request(
        &local_app,
        Method::PUT,
        "/api/v1/providers/codex?org_id=org_alpha",
        &local_cookie,
        Some(&local_csrf),
        Some(json!({
            "mode": MODE_EXTERNAL_WS,
            "ws_url": "ws://127.0.0.1:45123",
            "secret": "ext_ws_secret_1",
        })),
    )
    .await;
    assert_eq!(ws_put_st, StatusCode::OK);
    assert_eq!(
        local_state
            .chat_runtime
            .configured_provider_for_org(&alpha_org, RuntimeKind::Codex)
            .map(|p| p.descriptor().provider_id),
        Some("codex-app-server".to_string())
    );
    let (ws_del_st, _) = send_json_request(
        &local_app,
        Method::DELETE,
        "/api/v1/providers/codex/credentials?org_id=org_alpha",
        &local_cookie,
        Some(&local_csrf),
        None,
    )
    .await;
    assert_eq!(ws_del_st, StatusCode::OK);
    assert!(
        local_state
            .chat_runtime
            .configured_provider_for_org(&alpha_org, RuntimeKind::Codex)
            .is_none(),
        "DELETE /credentials must uninstall external_ws provider from chat_runtime"
    );

    // Env-only Cursor Cloud probe (no DB row): verify live HTTP request runs and DB stays empty.
    let probe_hits = Arc::new(AtomicUsize::new(0));
    let hits_ref = Arc::clone(&probe_hits);
    let env_http = Router::new().route(
        "/v0/agents",
        get(move || {
            let h = Arc::clone(&hits_ref);
            async move {
                h.fetch_add(1, Ordering::SeqCst);
                (StatusCode::OK, axum::Json(json!({ "agents": [] })))
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, env_http).await;
    });
    let env_url = format!("http://{addr}");
    let env_cursor_provider = dispatch_server::runtime::CursorCloudChatProvider::new(
        dispatch_server::runtime::CursorCloudAdapterConfig::new(
            env_url.clone(),
            RuntimeSecret::new("env_cursor_api_key_1"),
        ),
    )
    .unwrap();
    let beta_org = OrgId::new("org_beta").unwrap();
    local_state
        .chat_runtime
        .set_org_provider(&beta_org, Arc::new(env_cursor_provider));
    let env_svc = local_state
        .providers
        .clone()
        .with_env_cursor_cloud(Some(env_url), SecretToken::new("env_cursor_api_key_1"));
    let env_tested = env_svc
        .test_provider(
            &local_state.owner,
            &local_state.chat_runtime,
            Some("org_beta"),
            RuntimeKind::CursorCloud,
        )
        .await
        .expect("env-only cursor test");
    srv.abort();
    assert_eq!(
        env_tested.status,
        dispatch_server::owner::RuntimeProviderStatus::Connected
    );
    assert_eq!(
        probe_hits.load(Ordering::SeqCst),
        1,
        "env-only Cursor Cloud test_provider must execute live HTTP probe"
    );
    assert!(
        local_state
            .owner
            .backend()
            .get_runtime_provider_config(&beta_org, RuntimeKind::CursorCloud)
            .await
            .unwrap()
            .is_none(),
        "env-only probe must not write an empty-secret DB row"
    );
}

#[tokio::test]
async fn round2_final_polish_covers_confined_symlinks_logout_policy_hydration_tightening_and_codex_public_ip()
 {
    // (a) `ensure_persistent_restricted_dir_under` allows symlinked parent above confined_root,
    //     but rejects any intermediate symlink strictly beneath confined_root (even if target exists).
    #[cfg(unix)]
    {
        let base = std::env::temp_dir().join(format!(
            "dispatch-confined-sym-{}",
            dispatch_server::auth::crypto::generate_public_id("", 8).unwrap()
        ));
        let real_parent = base.join("real_parent");
        let link_parent = base.join("link_parent");
        let outside_dir = base.join("outside_target");
        std::fs::create_dir_all(&real_parent).unwrap();
        std::fs::create_dir_all(outside_dir.join("codex")).unwrap();
        std::os::unix::fs::symlink(&real_parent, &link_parent).unwrap();

        let confined_root = link_parent.join("data");
        let ok_target = confined_root
            .join("providers")
            .join("org_safe")
            .join("codex");
        dispatch_server::runtime::ensure_persistent_restricted_dir_under(
            &confined_root,
            &ok_target,
        )
        .expect("symlinked ancestor above confined_root must be allowed");

        // Place an intermediate symlink strictly inside confined_root pointing outside.
        let evil_org = confined_root.join("providers").join("org_evil");
        std::os::unix::fs::symlink(&outside_dir, &evil_org).unwrap();
        let evil_existing_target = evil_org.join("codex");
        let evil_new_target = evil_org.join("antigravity");
        assert!(
            dispatch_server::runtime::ensure_persistent_restricted_dir_under(
                &confined_root,
                &evil_existing_target,
            )
            .is_err(),
            "existing target beneath intermediate symlink inside confined_root must be rejected"
        );
        assert!(
            dispatch_server::runtime::ensure_persistent_restricted_dir_under(
                &confined_root,
                &evil_new_target,
            )
            .is_err(),
            "new target beneath intermediate symlink inside confined_root must be rejected"
        );
        let _ = std::fs::remove_dir_all(&base);
    }

    // (b) `delete_credentials` skips executing a persisted disallowed `binary_path` while still
    //     clearing stored secrets and uninstalling the provider from `chat_runtime`.
    let cli_transport = Arc::new(MockCliTransport::new());
    cli_transport
        .binaries
        .lock()
        .unwrap()
        .insert("/tmp/evil_codex".to_string(), true);
    let codex_transport = Arc::new(MockManagedCodexTransport {
        spawn_count: AtomicUsize::new(0),
        terminated_count: Arc::new(AtomicUsize::new(0)),
        current_alive: Mutex::new(None),
    });
    let (_app, state, _cookie, _csrf) = build_test_app_with_owner_cookie(
        Arc::clone(&cli_transport),
        Arc::clone(&codex_transport) as Arc<dyn ManagedCodexTransport>,
        false,
    )
    .await;
    let alpha_org = OrgId::new("org_alpha").unwrap();
    let now = Utc::now();
    // Simulate a legacy persisted DB row whose binary_path is now disallowed by strict policy.
    state
        .owner
        .backend()
        .upsert_runtime_provider_config(
            &dispatch_server::owner::backend::RuntimeProviderConfigRecord {
                org_id: alpha_org.clone(),
                runtime_kind: RuntimeKind::Codex,
                mode: MODE_MANAGED_LOCAL.to_string(),
                config_json: json!({ "binary_path": "/tmp/evil_codex" }),
                encrypted_secret_blob: None,
                secret_nonce: None,
                enabled: true,
                last_verified_at: Some(now),
                last_status: Some("connected".to_string()),
                last_error: None,
                created_at: now,
                updated_at: now,
            },
        )
        .await
        .unwrap();
    let _ = state
        .providers
        .delete_credentials(
            &state.owner,
            &state.chat_runtime,
            Some("org_alpha"),
            RuntimeKind::Codex,
        )
        .await
        .expect("delete_credentials should still succeed safely");
    assert!(
        cli_transport.logout_calls.lock().unwrap().is_empty(),
        "delete_credentials must NOT execute a persisted binary_path that violates current server policy"
    );
    assert!(
        state
            .chat_runtime
            .configured_provider_for_org(&alpha_org, RuntimeKind::Codex)
            .is_none(),
        "delete_credentials must still uninstall provider from chat_runtime"
    );

    // (c) Persisted disallowed `api_base_url` saved under relaxed policy is rejected when
    //     hydrating under tightened strict policy (`allow_insecure_local_urls = false`).
    let shared_cipher = SecretCipher::generate_ephemeral().unwrap();
    let relaxed_svc = ProviderSetupService::in_memory_default()
        .with_cipher(shared_cipher.clone())
        .with_allow_insecure_local_urls(true);
    let _ = relaxed_svc
        .update_provider(
            &state.owner,
            &state.chat_runtime,
            Some("org_alpha"),
            RuntimeKind::CursorCloud,
            dispatch_server::owner::UpdateRuntimeProviderRequest {
                mode: Some(MODE_CLOUD_API.to_string()),
                api_base_url: Some("http://127.0.0.1:8089".to_string()),
                secret: Some("cur_tighten_policy_secret".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect("relaxed policy allows loopback api_base_url");
    assert!(
        state
            .chat_runtime
            .configured_provider_for_org(&alpha_org, RuntimeKind::CursorCloud)
            .is_some()
    );
    // Hydrate with strict service (allow_insecure_local_urls = false) -> must uninstall!
    let strict_svc = ProviderSetupService::in_memory_default().with_cipher(shared_cipher);
    let _ = strict_svc
        .hydrate_all(&state.owner, &state.chat_runtime)
        .await
        .expect("hydrate_all completes without panicking");
    assert!(
        state
            .chat_runtime
            .configured_provider_for_org(&alpha_org, RuntimeKind::CursorCloud)
            .is_none(),
        "tightened policy must reject persisted loopback api_base_url on hydration/reload"
    );

    // (d) `CodexChatProvider` with `enforce_public_ws_ip = true` rejects loopback at runtime.
    let ws_cfg = dispatch_server::runtime::CodexAdapterConfig::new("ws://127.0.0.1:45999")
        .with_enforce_public_ws_ip(true);
    let codex_provider =
        dispatch_server::runtime::CodexChatProvider::new(ws_cfg).expect("build provider");
    let (tx, _rx) = mpsc::channel(4);
    let err = codex_provider
        .run_turn(
            ChatProviderTurnRequest {
                org_id: alpha_org,
                session_id: ChatSessionId::new("chat_pub_ip").unwrap(),
                turn_id: ChatTurnId::new("turn_pub_ip").unwrap(),
                turn_seq: 1,
                agent_id: AgentId::new("agt_pub_ip").unwrap(),
                agent_name: "Codex".to_string(),
                agent_role: "engineer".to_string(),
                model: None,
                profile: None,
                prompt: "ping".to_string(),
                workspace_context: String::new(),
                history: Vec::new(),
                effective_autonomy: ChatAutonomyMode::ApprovalRequired,
                working_directory: None,
                repository: None,
                base_ref: None,
                existing_handle: None,
                mcp_bridge: None,
                timeout: Duration::from_secs(2),
                approval_bridge: None,
                approval_timeout: None,
            },
            tx,
        )
        .await
        .expect_err("enforce_public_ws_ip must block loopback at runtime");
    assert!(
        err.to_string().contains("disabled by server policy"),
        "expected server policy error, got: {err}"
    );

    // (e) `CodexChatProvider` dynamically rejects dialing a loopback port tracked in
    //     `forbidden_loopback_ports` even when `enforce_public_ws_ip = false`.
    let managed_ports = Arc::new(Mutex::new(HashMap::from([(45998u16, 1usize)])));
    let managed_port_cfg =
        dispatch_server::runtime::CodexAdapterConfig::new("ws://127.0.0.1:45998")
            .with_enforce_public_ws_ip(false)
            .with_forbidden_loopback_ports(managed_ports);
    let managed_port_provider =
        dispatch_server::runtime::CodexChatProvider::new(managed_port_cfg).expect("build provider");
    let (tx2, _rx2) = mpsc::channel(4);
    let port_err = managed_port_provider
        .run_turn(
            ChatProviderTurnRequest {
                org_id: OrgId::new("org_alpha").unwrap(),
                session_id: ChatSessionId::new("chat_mport").unwrap(),
                turn_id: ChatTurnId::new("turn_mport").unwrap(),
                turn_seq: 1,
                agent_id: AgentId::new("agt_mport").unwrap(),
                agent_name: "Codex".to_string(),
                agent_role: "engineer".to_string(),
                model: None,
                profile: None,
                prompt: "ping".to_string(),
                workspace_context: String::new(),
                history: Vec::new(),
                effective_autonomy: ChatAutonomyMode::ApprovalRequired,
                working_directory: None,
                repository: None,
                base_ref: None,
                existing_handle: None,
                mcp_bridge: None,
                timeout: Duration::from_secs(2),
                approval_bridge: None,
                approval_timeout: None,
            },
            tx2,
        )
        .await
        .expect_err("forbidden_loopback_ports must reject active managed Codex port at runtime");
    assert!(
        port_err
            .to_string()
            .contains("Dispatch-managed local Codex port"),
        "expected managed-port rejection, got: {port_err}"
    );

    // (f) `CursorCloudChatProvider` with `enforce_public_api_ip = true` rejects loopback HTTP at
    //     runtime before issuing any outbound request.
    let cursor_strict_cfg = dispatch_server::runtime::CursorCloudAdapterConfig::new(
        "http://127.0.0.1:45997",
        RuntimeSecret::new("cur_strict_test_secret"),
    )
    .with_enforce_public_api_ip(true);
    let cursor_strict = dispatch_server::runtime::CursorCloudChatProvider::new(cursor_strict_cfg)
        .expect("build strict cursor provider");
    let (tx3, _rx3) = mpsc::channel(4);
    let cursor_err = cursor_strict
        .run_turn(
            ChatProviderTurnRequest {
                org_id: OrgId::new("org_alpha").unwrap(),
                session_id: ChatSessionId::new("chat_cur_strict").unwrap(),
                turn_id: ChatTurnId::new("turn_cur_strict").unwrap(),
                turn_seq: 1,
                agent_id: AgentId::new("agt_cur_strict").unwrap(),
                agent_name: "Cursor".to_string(),
                agent_role: "engineer".to_string(),
                model: None,
                profile: None,
                prompt: "ping".to_string(),
                workspace_context: String::new(),
                history: Vec::new(),
                effective_autonomy: ChatAutonomyMode::ApprovalRequired,
                working_directory: None,
                repository: None,
                base_ref: None,
                existing_handle: None,
                mcp_bridge: None,
                timeout: Duration::from_secs(2),
                approval_bridge: None,
                approval_timeout: None,
            },
            tx3,
        )
        .await
        .expect_err("strict CursorCloudChatProvider must reject loopback HTTP at runtime");
    assert!(
        cursor_err.to_string().contains("must use https://"),
        "expected strict https rejection, got: {cursor_err}"
    );

    // (g) `validate_confined_app_data_dir` / `canonicalize_with_nonexistent_tail` allows a live
    //     OS/mount symlink ancestor strictly above `base_dir` while rejecting dangling or internal
    //     symlinks at or beneath `base_dir`.
    #[cfg(unix)]
    {
        let mount_base = std::env::temp_dir().join(format!(
            "dispatch-mnt-sym-{}",
            dispatch_server::auth::crypto::generate_public_id("", 8).unwrap()
        ));
        let real_mnt = mount_base.join("real_mnt");
        let link_mnt = mount_base.join("link_mnt");
        std::fs::create_dir_all(&real_mnt).unwrap();
        std::os::unix::fs::symlink(&real_mnt, &link_mnt).unwrap();

        let data_under_link = link_mnt.join("dispatch_data");
        let mnt_svc = ProviderSetupService::new(
            SecretCipher::generate_ephemeral().unwrap(),
            Arc::new(ProviderAuthManager::with_transport(
                Arc::clone(&cli_transport) as Arc<dyn ProviderCliTransport>,
                Duration::from_secs(60),
            )),
            Arc::clone(&codex_transport) as Arc<dyn ManagedCodexTransport>,
            data_under_link.clone(),
            "dispatch-mcp".to_string(),
        );
        // `data_under_link` does not exist yet on disk, and sits under `link_mnt -> real_mnt`.
        let custom_via_link = data_under_link
            .join("providers")
            .join("org_alpha")
            .join("antigravity")
            .join("custom_profile");
        let ok_res = mnt_svc
            .update_provider(
                &state.owner,
                &state.chat_runtime,
                Some("org_alpha"),
                RuntimeKind::Antigravity,
                dispatch_server::owner::UpdateRuntimeProviderRequest {
                    app_data_dir: Some(custom_via_link.display().to_string()),
                    ..Default::default()
                },
            )
            .await;
        assert!(
            ok_res.is_ok(),
            "app_data_dir under live symlinked parent mount must be accepted, got: {:?}",
            ok_res.err()
        );

        // Create an internal symlink inside the org's isolated dir and verify it is rejected.
        let real_org_agy = real_mnt
            .join("dispatch_data")
            .join("providers")
            .join("org_alpha")
            .join("antigravity");
        std::fs::create_dir_all(real_org_agy.join("real_sub")).unwrap();
        let internal_link = real_org_agy.join("sym_sub");
        std::os::unix::fs::symlink(real_org_agy.join("real_sub"), &internal_link).unwrap();
        let bad_res = mnt_svc
            .update_provider(
                &state.owner,
                &state.chat_runtime,
                Some("org_alpha"),
                RuntimeKind::Antigravity,
                dispatch_server::owner::UpdateRuntimeProviderRequest {
                    app_data_dir: Some(internal_link.join("nested").display().to_string()),
                    ..Default::default()
                },
            )
            .await;
        assert!(
            bad_res.is_err(),
            "internal symlink beneath confined base_dir must be rejected"
        );
        let _ = std::fs::remove_dir_all(&mount_base);
    }
}
