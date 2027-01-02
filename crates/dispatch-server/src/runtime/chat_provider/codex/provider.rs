//! Codex App-Server v2 WebSocket [`HarnessProvider`] implementation.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use dispatch_core::{ChatAutonomyMode, ChatSessionId, ChatTurnId, RuntimeKind};
use futures_util::{SinkExt, StreamExt};
use http::header::{AUTHORIZATION, HeaderValue};
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;

use super::super::super::codex::CodexAdapterConfig;
use super::super::super::{DEFAULT_MAX_RESPONSE_BYTES, redact_secrets};
use super::super::contract::{
    HarnessProvider, MAX_PAUSED_BUFFERED_BYTES, MAX_PAUSED_BUFFERED_FRAMES, MapEntryGuard,
};
use super::super::normalization::{
    build_harness_prompt, extract_codex_token_usage, normalize_codex_notification_with_secrets,
    paragraph_break_separator, push_bounded_accumulated, sanitize_provider_event,
    sanitize_provider_text,
};
use super::super::permissions::{
    classify_codex_approval_request, codex_autonomy_params, codex_file_change_paths_confined,
    comms_room_scoped_bridge_room_id, is_privileged_or_deploy_action,
    is_safe_read_only_codex_command_approval_for_turn,
    is_workspace_confined_codex_command_approval_for_turn, should_accept_codex_mcp_elicitation,
    should_auto_approve_in_auto_edit,
};
use super::super::sandbox::AcpChatSandboxDir;
use super::super::types::{
    CancelApprovalOutcome, ChatApprovalDecision, ChatApprovalRequest, ChatProviderError,
    ChatProviderTurnOutput, ChatProviderTurnRequest, ChatSessionCompactOutput,
    ChatSessionCompactRequest, ChatTurnEvent, HarnessCapabilities, HarnessProviderDescriptor,
};
use super::compact::{CodexCompactTracker, CompactEvent};
use super::protocol::{
    ActiveCodexControls, CodexControlCmd, CodexServiceTierPreference, build_codex_mcp_config,
    extract_codex_notif_turn_id, is_codex_context_compaction_item, is_codex_handle_expired_error,
    parse_codex_model_request, read_codex_compact_rpc_response, read_codex_rpc_response,
    send_codex_json,
};

pub struct CodexChatProvider {
    config: Option<CodexAdapterConfig>,
    models: Vec<String>,
    pub(in crate::runtime::chat_provider) active_turns: ActiveCodexControls,
}

impl fmt::Debug for CodexChatProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CodexChatProvider")
            .field("config", &self.config)
            .field("models", &self.models)
            .finish()
    }
}

impl CodexChatProvider {
    pub fn unconfigured() -> Self {
        Self {
            config: None,
            models: vec!["gpt-5.3-codex".to_string(), "o3".to_string()],
            active_turns: Arc::new(StdMutex::new(HashMap::new())),
        }
    }

    pub fn new(config: CodexAdapterConfig) -> Result<Self, ChatProviderError> {
        config
            .validate()
            .map_err(|err| ChatProviderError::Unavailable {
                reason: err.to_string(),
                retryable: false,
            })?;
        Ok(Self {
            config: Some(config),
            models: vec!["gpt-5.3-codex".to_string(), "o3".to_string()],
            active_turns: Arc::new(StdMutex::new(HashMap::new())),
        })
    }

    pub const CAPABILITIES: HarnessCapabilities = HarnessCapabilities {
        supports_streaming: true,
        supports_session_resume: true,
        supports_mcp: true,
        supports_steer: true,
        supports_interrupt: true,
        supports_worktree_edits: true,
        supports_native_compact: true,
    };
}

#[async_trait]
impl HarnessProvider for CodexChatProvider {
    fn runtime_kind(&self) -> RuntimeKind {
        RuntimeKind::Codex
    }

    fn descriptor(&self) -> HarnessProviderDescriptor {
        HarnessProviderDescriptor {
            runtime_kind: RuntimeKind::Codex,
            provider_id: "codex-app-server".to_string(),
            display_name: "Codex".to_string(),
            configured: self.config.is_some(),
            models: self.models.clone(),
            capabilities: Self::CAPABILITIES,
        }
    }

    async fn run_turn(
        &self,
        req: ChatProviderTurnRequest,
        event_tx: mpsc::Sender<ChatTurnEvent>,
    ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
        let Some(cfg) = self.config.clone() else {
            return Err(ChatProviderError::Unconfigured);
        };

        // Borrow secret slices directly from `RuntimeSecret` rather than cloning into a
        // non-zeroizing `Vec<String>`.
        let mut secret_refs: Vec<&str> = Vec::with_capacity(2);
        if let Some(ref tok) = cfg.auth_token {
            secret_refs.push(tok.expose());
        }
        if let Some(ref bridge) = req.mcp_bridge {
            secret_refs.push(bridge.worker_token.expose());
        }

        let parsed_ws = super::super::super::validate_ws_endpoint_url("codex.ws_url", &cfg.ws_url)
            .map_err(|err| ChatProviderError::Unavailable {
                reason: redact_secrets(&err.to_string(), &secret_refs),
                retryable: false,
            })?;
        let forbidden_ports: Vec<u16> = cfg
            .forbidden_loopback_ports
            .as_ref()
            .map(|map| {
                map.lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .keys()
                    .copied()
                    .collect()
            })
            .unwrap_or_default();
        let validated_addrs = super::super::super::resolve_and_validate_ws_addrs(
            &parsed_ws,
            !cfg.enforce_public_ws_ip,
            &forbidden_ports,
        )
        .await
        .map_err(|reason| ChatProviderError::Unavailable {
            reason: redact_secrets(&reason, &secret_refs),
            retryable: false,
        })?;

        let mut ws_req = parsed_ws.as_str().into_client_request().map_err(|err| {
            ChatProviderError::Unavailable {
                reason: redact_secrets(&err.to_string(), &secret_refs),
                retryable: false,
            }
        })?;
        if let Some(ref token) = cfg.auth_token {
            let mut val = HeaderValue::from_str(&token.bearer_header_value()).map_err(|_| {
                ChatProviderError::Unavailable {
                    reason: "invalid codex auth header".to_string(),
                    retryable: false,
                }
            })?;
            val.set_sensitive(true);
            ws_req.headers_mut().insert(AUTHORIZATION, val);
        }

        let mut ws_cfg = WebSocketConfig::default();
        ws_cfg.max_message_size = Some(cfg.max_frame_bytes);
        ws_cfg.max_frame_size = Some(cfg.max_frame_bytes);

        let mut ws = super::super::super::connect_pinned_ws(
            ws_req,
            &validated_addrs,
            ws_cfg,
            cfg.connect_timeout,
        )
        .await
        .map_err(|reason| ChatProviderError::Unavailable {
            reason: redact_secrets(&reason, &secret_refs),
            retryable: true,
        })?;

        // 1. JSON-RPC initialize + initialized handshake.
        let init_msg = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "clientInfo": { "name": "dispatch-server", "version": env!("CARGO_PKG_VERSION") }
            }
        });
        send_codex_json(&mut ws, &init_msg, cfg.request_timeout, &secret_refs).await?;
        let _ =
            read_codex_rpc_response(&mut ws, 1, cfg.request_timeout, &secret_refs, false).await?;
        let initialized_note = json!({ "jsonrpc": "2.0", "method": "initialized", "params": {} });
        send_codex_json(
            &mut ws,
            &initialized_note,
            cfg.request_timeout,
            &secret_refs,
        )
        .await?;

        // 2. Resume existing thread (refreshing ephemeral MCP credentials) or start a new thread
        //    whenever `working_directory`, MCP attachment, `effective_autonomy`, or
        //    `comms_room_scoped` changed so a resumed thread never inherits an earlier turn's
        //    approval mode. Under `PlanReadOnly`, strip any non-room-scoped (or malformed
        //    room-scoped) MCP bridge fail-closed to match `AcpChatProvider`.
        let (sandbox_mode, approval_policy) =
            codex_autonomy_params(req.effective_autonomy, req.working_directory.is_some());
        let effective_mcp_bridge = match req.effective_autonomy {
            ChatAutonomyMode::PlanReadOnly => req
                .mcp_bridge
                .as_ref()
                .filter(|b| comms_room_scoped_bridge_room_id(b).is_some()),
            _ => req.mcp_bridge.as_ref(),
        };
        let desired_has_mcp = effective_mcp_bridge.is_some();
        let is_comms_room_scoped_mcp = effective_mcp_bridge
            .and_then(comms_room_scoped_bridge_room_id)
            .is_some();
        let has_malformed_comms_bridge =
            effective_mcp_bridge.is_some_and(|b| b.comms_room_scoped) && !is_comms_room_scoped_mcp;

        // When an unbound turn runs under `ApprovalRequired` or `AutoEdit`, provision a fresh
        // ephemeral `0700` sandbox directory kept alive for the lifetime of this turn so Codex has
        // a real confined working directory for safe read-only inspection without elevating
        // `has_worktree` or persisting a thread handle tied to a deleted temp directory.
        let _codex_ephemeral_sandbox = if req.working_directory.is_none()
            && !has_malformed_comms_bridge
            && matches!(
                req.effective_autonomy,
                ChatAutonomyMode::ApprovalRequired | ChatAutonomyMode::AutoEdit
            ) {
            Some(AcpChatSandboxDir::create()?)
        } else {
            None
        };
        let ephemeral_codex_cwd = match _codex_ephemeral_sandbox.as_ref() {
            Some(sandbox) => {
                let canon_work =
                    std::fs::canonicalize(&sandbox.work).unwrap_or_else(|_| sandbox.work.clone());
                Some(canon_work.to_str().map(str::to_string).ok_or_else(|| {
                    ChatProviderError::Unavailable {
                        reason: "Codex ephemeral sandbox path is not valid UTF-8".to_string(),
                        retryable: false,
                    }
                })?)
            }
            None => None,
        };
        // Ephemeral comms rooms keep `ephemeral: true` and do not persist a thread handle;
        // unbound personal `/chat` keeps multi-turn resume (`ephemeral: false`, logical handle
        // `"cwd": null`) while passing each turn's fresh confined sandbox `cwd` on `thread/start`,
        // `thread/resume`, and `turn/start`.
        let ephemeral_codex_thread = is_comms_room_scoped_mcp && ephemeral_codex_cwd.is_some();
        let existing_thread_id = if ephemeral_codex_thread {
            None
        } else {
            req.existing_handle.as_ref().and_then(|v| {
                let tid = v.get("thread_id").and_then(Value::as_str)?;
                let handle_cwd = v.get("cwd").and_then(Value::as_str);
                let cwd_matches = handle_cwd == req.working_directory.as_deref();
                let mcp_matches =
                    v.get("has_mcp").and_then(Value::as_bool) == Some(desired_has_mcp);
                let autonomy_matches = v.get("autonomy").and_then(Value::as_str)
                    == Some(req.effective_autonomy.as_str());
                let comms_scoped_matches = v.get("comms_room_scoped").and_then(Value::as_bool)
                    == Some(is_comms_room_scoped_mcp);
                (cwd_matches && mcp_matches && autonomy_matches && comms_scoped_matches)
                    .then(|| tid.to_string())
            })
        };

        let parsed_codex = parse_codex_model_request(req.model.as_deref());
        let executed_model = parsed_codex.configured_model.map(str::to_string);

        let mcp_config = effective_mcp_bridge
            .map(|bridge| build_codex_mcp_config(&cfg, bridge, req.effective_autonomy));
        let thread_config = {
            let mut merged = match mcp_config {
                Some(Value::Object(map)) => map,
                _ => serde_json::Map::new(),
            };
            if let Some(ctx_tokens) = parsed_codex.model_context_window {
                merged.insert("model_context_window".to_string(), json!(ctx_tokens));
            }
            (!merged.is_empty()).then_some(Value::Object(merged))
        };

        let (thread_id, resumed_session) = if let Some(tid) = existing_thread_id {
            let mut resume_params = serde_json::Map::new();
            resume_params.insert("threadId".to_string(), json!(tid));
            resume_params.insert("sandbox".to_string(), json!(sandbox_mode));
            resume_params.insert("approvalPolicy".to_string(), json!(approval_policy));
            if let Some(cwd) = ephemeral_codex_cwd.as_deref() {
                resume_params.insert("cwd".to_string(), json!(cwd));
            }
            // Always explicitly clear `serviceTier` to `null` on resumed non-priority turns so
            // an earlier priority turn (including an interrupted/failed one whose handle was not
            // updated, or a legacy handle without `service_tier` metadata) can never leave
            // priority billing sticky on the resumed Codex thread.
            if parsed_codex.service_tier == CodexServiceTierPreference::Priority {
                resume_params.insert("serviceTier".to_string(), json!("priority"));
            } else {
                resume_params.insert("serviceTier".to_string(), Value::Null);
            }
            if let Some(ref config_val) = thread_config {
                resume_params.insert("config".to_string(), config_val.clone());
            }
            let resume_req = json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "thread/resume",
                "params": Value::Object(resume_params),
            });
            send_codex_json(&mut ws, &resume_req, cfg.request_timeout, &secret_refs).await?;
            match read_codex_rpc_response(&mut ws, 2, cfg.request_timeout, &secret_refs, true).await
            {
                Ok(result) => {
                    let resolved = result
                        .get("thread")
                        .and_then(|t| t.get("id"))
                        .and_then(Value::as_str)
                        .unwrap_or(&tid)
                        .to_string();
                    (resolved, true)
                }
                Err(ChatProviderError::HandleExpired { reason }) => {
                    return Err(ChatProviderError::HandleExpired { reason });
                }
                Err(other) => return Err(other),
            }
        } else {
            let mut start_params = serde_json::Map::new();
            start_params.insert("ephemeral".to_string(), Value::Bool(ephemeral_codex_thread));
            start_params.insert("sandbox".to_string(), json!(sandbox_mode));
            start_params.insert("approvalPolicy".to_string(), json!(approval_policy));
            if let Some(cwd) = req
                .working_directory
                .as_deref()
                .or(ephemeral_codex_cwd.as_deref())
            {
                start_params.insert("cwd".to_string(), json!(cwd));
            }
            if let Some(base_model) = parsed_codex.base_model {
                start_params.insert("model".to_string(), json!(base_model));
            }
            if parsed_codex.service_tier == CodexServiceTierPreference::Priority {
                start_params.insert("serviceTier".to_string(), json!("priority"));
            }
            if let Some(ref config_val) = thread_config {
                start_params.insert("config".to_string(), config_val.clone());
            }
            let start_req = json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "thread/start",
                "params": Value::Object(start_params),
            });
            send_codex_json(&mut ws, &start_req, cfg.request_timeout, &secret_refs).await?;
            let result =
                read_codex_rpc_response(&mut ws, 2, cfg.request_timeout, &secret_refs, false)
                    .await?;
            let tid = result
                .get("thread")
                .and_then(|t| t.get("id"))
                .and_then(Value::as_str)
                .or_else(|| result.get("threadId").and_then(Value::as_str))
                .ok_or_else(|| ChatProviderError::Unavailable {
                    reason: "codex thread/start response omitted thread id".to_string(),
                    retryable: true,
                })?
                .to_string();
            (tid, false)
        };

        let _ = event_tx
            .send(ChatTurnEvent::TurnStarted {
                runtime_kind: RuntimeKind::Codex,
                model: executed_model.clone(),
                resumed_session,
            })
            .await;

        // 3. Start turn and register live steer/interrupt control channel with RAII cleanup guard.
        let (ctrl_tx, mut ctrl_rx) = mpsc::unbounded_channel::<CodexControlCmd>();
        let key = (req.session_id.clone(), req.turn_id.clone());
        {
            let mut map = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            map.insert(key.clone(), ctrl_tx);
        }
        let _active_guard = MapEntryGuard {
            map: Arc::clone(&self.active_turns),
            key,
        };

        let mut turn_params = serde_json::Map::new();
        turn_params.insert("threadId".to_string(), json!(thread_id));
        turn_params.insert("approvalPolicy".to_string(), json!(approval_policy));
        if let Some(cwd) = ephemeral_codex_cwd.as_deref() {
            turn_params.insert("cwd".to_string(), json!(cwd));
        }
        if let Some(base_model) = parsed_codex.base_model {
            turn_params.insert("model".to_string(), json!(base_model));
        }
        if let Some(effort) = parsed_codex.effort {
            turn_params.insert("effort".to_string(), json!(effort));
        }
        if parsed_codex.service_tier == CodexServiceTierPreference::Priority {
            turn_params.insert("serviceTier".to_string(), json!("priority"));
        } else if resumed_session {
            turn_params.insert("serviceTier".to_string(), Value::Null);
        }
        turn_params.insert(
            "input".to_string(),
            json!([{ "type": "text", "text": build_harness_prompt(&req) }]),
        );
        let turn_start = json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "turn/start",
            "params": Value::Object(turn_params),
        });
        send_codex_json(&mut ws, &turn_start, cfg.request_timeout, &secret_refs).await?;

        let mut next_rpc_id: u64 = 10;
        let mut remote_turn_id: Option<String> = None;
        let mut pending_controls: VecDeque<CodexControlCmd> = VecDeque::new();
        let mut pending_acks: HashMap<u64, oneshot::Sender<Result<(), ChatProviderError>>> =
            HashMap::new();
        let mut accumulated = String::new();
        let mut needs_paragraph_break = false;
        let mut last_agent_message_item_id: Option<String> = None;
        let mut buffered_ws_frames: VecDeque<String> = VecDeque::new();
        let mut buffered_ws_bytes: usize = 0;
        let mut final_model = executed_model;
        let mut interrupted_reason: Option<String> = None;
        let mut deadline = tokio::time::Instant::now() + req.timeout;
        let approval_timeout = req.approval_timeout;

        let dispatch_control =
            |cmd: CodexControlCmd,
             next_id: &mut u64,
             tid: &str,
             remote_tid: &str,
             interrupted_reason: &mut Option<String>|
             -> (u64, Value, oneshot::Sender<Result<(), ChatProviderError>>) {
                *next_id += 1;
                let rpc_id = *next_id;
                match cmd {
                    CodexControlCmd::Steer { guidance, ack } => (
                        rpc_id,
                        json!({
                            "jsonrpc": "2.0",
                            "id": rpc_id,
                            "method": "turn/steer",
                            "params": {
                                "threadId": tid,
                                "expectedTurnId": remote_tid,
                                "input": [{ "type": "text", "text": guidance }],
                            }
                        }),
                        ack,
                    ),
                    CodexControlCmd::Interrupt { reason, ack } => {
                        *interrupted_reason = Some(reason.clone());
                        (
                            rpc_id,
                            json!({
                                "jsonrpc": "2.0",
                                "id": rpc_id,
                                "method": "turn/interrupt",
                                "params": {
                                    "threadId": tid,
                                    "turnId": remote_tid,
                                    "reason": reason,
                                }
                            }),
                            ack,
                        )
                    }
                }
            };

        let outcome: Result<ChatProviderTurnOutput, ChatProviderError> = loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                if let Some(ref rtid) = remote_turn_id {
                    next_rpc_id += 1;
                    let timeout_int = json!({
                        "jsonrpc": "2.0",
                        "id": next_rpc_id,
                        "method": "turn/interrupt",
                        "params": {
                            "threadId": thread_id,
                            "turnId": rtid,
                            "reason": "turn timed out",
                        }
                    });
                    let _ = send_codex_json(
                        &mut ws,
                        &timeout_int,
                        Duration::from_secs(2),
                        &secret_refs,
                    )
                    .await;
                }
                break Err(ChatProviderError::Unavailable {
                    reason: "codex chat turn timed out".to_string(),
                    retryable: true,
                });
            }

            let next_text_frame: Option<String> = if let Some(buffered) =
                buffered_ws_frames.pop_front()
            {
                buffered_ws_bytes = buffered_ws_bytes.saturating_sub(buffered.len());
                Some(buffered)
            } else {
                tokio::select! {
                    Some(cmd) = ctrl_rx.recv() => {
                        if cmd.is_stale_steer() {
                            continue;
                        }
                        if let Some(ref rtid) = remote_turn_id {
                            let (rpc_id, payload, ack) = dispatch_control(
                                cmd,
                                &mut next_rpc_id,
                                &thread_id,
                                rtid,
                                &mut interrupted_reason,
                            );
                            match send_codex_json(&mut ws, &payload, cfg.request_timeout, &secret_refs).await {
                                Ok(()) => {
                                    pending_acks.insert(rpc_id, ack);
                                }
                                Err(err) => {
                                    let _ = ack.send(Err(err));
                                }
                            }
                        } else {
                            pending_controls.push_back(cmd);
                        }
                        None
                    }
                    frame = timeout(remaining, ws.next()) => {
                        match frame {
                            Err(_) => {
                                if let Some(ref rtid) = remote_turn_id {
                                    next_rpc_id += 1;
                                    let timeout_int = json!({
                                        "jsonrpc": "2.0",
                                        "id": next_rpc_id,
                                        "method": "turn/interrupt",
                                        "params": {
                                            "threadId": thread_id,
                                            "turnId": rtid,
                                            "reason": "turn timed out",
                                        }
                                    });
                                    let _ = send_codex_json(
                                        &mut ws,
                                        &timeout_int,
                                        Duration::from_secs(2),
                                        &secret_refs,
                                    )
                                    .await;
                                }
                                break Err(ChatProviderError::Unavailable {
                                    reason: "codex chat turn timed out".to_string(),
                                    retryable: true,
                                });
                            }
                            Ok(None) | Ok(Some(Ok(Message::Close(_)))) => {
                                if let Some(reason) = interrupted_reason {
                                    let safe_partial = sanitize_provider_text(&accumulated, &secret_refs);
                                    break Err(ChatProviderError::Interrupted {
                                        partial_text: (!safe_partial.trim().is_empty())
                                            .then_some(safe_partial),
                                        reason: sanitize_provider_text(&reason, &secret_refs),
                                    });
                                }
                                break Err(ChatProviderError::Unavailable {
                                    reason: "codex websocket closed before turn completed".to_string(),
                                    retryable: true,
                                });
                            }
                            Ok(Some(Err(err))) => {
                                break Err(ChatProviderError::Unavailable {
                                    reason: sanitize_provider_text(&err.to_string(), &secret_refs),
                                    retryable: true,
                                });
                            }
                            Ok(Some(Ok(Message::Ping(payload)))) => {
                                let _ = timeout(Duration::from_secs(2), ws.send(Message::Pong(payload))).await;
                                None
                            }
                            Ok(Some(Ok(Message::Text(text)))) => Some(text.to_string()),
                            Ok(Some(Ok(_))) => None,
                        }
                    }
                }
            };

            let Some(text) = next_text_frame else {
                continue;
            };

            let Ok(val) = serde_json::from_str::<Value>(&text) else {
                continue;
            };
            // Client-bound JSON-RPC responses carry `id` and NO `method`.
            // Server-to-client requests carry both `method` and `id` and must
            // fall through to the request handler even if `id` collides (e.g. 3).
            if val.get("method").is_none()
                && let Some(resp_id) = val.get("id").and_then(Value::as_u64)
            {
                if resp_id == 3 {
                    if let Some(err) = val.get("error") {
                        let msg = err
                            .get("message")
                            .and_then(Value::as_str)
                            .unwrap_or("codex turn/start failed");
                        break Err(ChatProviderError::Unavailable {
                            reason: sanitize_provider_text(msg, &secret_refs),
                            retryable: true,
                        });
                    }
                    if let Some(tid) = val
                        .get("result")
                        .and_then(|r| r.get("turn"))
                        .and_then(|t| t.get("id"))
                        .and_then(Value::as_str)
                    {
                        remote_turn_id = Some(tid.to_string());
                        while let Some(queued_cmd) = pending_controls.pop_front() {
                            if queued_cmd.is_stale_steer() {
                                continue;
                            }
                            let (rpc_id, payload, ack) = dispatch_control(
                                queued_cmd,
                                &mut next_rpc_id,
                                &thread_id,
                                tid,
                                &mut interrupted_reason,
                            );
                            match send_codex_json(
                                &mut ws,
                                &payload,
                                cfg.request_timeout,
                                &secret_refs,
                            )
                            .await
                            {
                                Ok(()) => {
                                    pending_acks.insert(rpc_id, ack);
                                }
                                Err(err) => {
                                    let _ = ack.send(Err(err));
                                }
                            }
                        }
                    }
                    continue;
                }
                if let Some(ack) = pending_acks.remove(&resp_id) {
                    if let Some(err) = val.get("error") {
                        let msg = err
                            .get("message")
                            .and_then(Value::as_str)
                            .unwrap_or("codex control RPC failed");
                        let _ = ack.send(Err(ChatProviderError::Unavailable {
                            reason: sanitize_provider_text(msg, &secret_refs),
                            retryable: false,
                        }));
                    } else {
                        let _ = ack.send(Ok(()));
                    }
                    continue;
                }
            }
            if let Some(method) = val.get("method").and_then(Value::as_str) {
                let params = val.get("params").cloned().unwrap_or_else(|| json!({}));
                // Server-to-client JSON-RPC requests carry both `method` and `id`.
                if let Some(rpc_req_id) = val.get("id").filter(|v| !v.is_null()) {
                    let lower_method = method.to_ascii_lowercase();
                    if lower_method == "mcpserver/elicitation/request" {
                        let accepted = should_accept_codex_mcp_elicitation(
                            &params,
                            req.effective_autonomy,
                            effective_mcp_bridge,
                            &thread_id,
                            remote_turn_id.as_deref(),
                        );
                        let (result_payload, resolution, reason) = if accepted {
                            (
                                json!({ "action": "accept", "content": {} }),
                                "auto_approved_dispatch_mcp",
                                "permitted Dispatch MCP tool-call elicitation",
                            )
                        } else {
                            (
                                json!({ "action": "decline" }),
                                "declined_mcp_elicitation",
                                "declined non-allowlisted or unsupported MCP elicitation request",
                            )
                        };
                        let _ = event_tx
                            .send(ChatTurnEvent::ApprovalResolved {
                                decision_card_id: None,
                                approved: accepted,
                                resolution: resolution.to_string(),
                                reason: Some(reason.to_string()),
                            })
                            .await;
                        let reply = json!({
                            "jsonrpc": "2.0",
                            "id": rpc_req_id,
                            "result": result_payload
                        });
                        if let Err(err) =
                            send_codex_json(&mut ws, &reply, cfg.request_timeout, &secret_refs)
                                .await
                        {
                            break Err(err);
                        }
                    } else if lower_method.contains("approval") {
                        let (action, summary) =
                            classify_codex_approval_request(method, &params, &secret_refs);

                        let mut interrupt_cmd_during_approval: Option<CodexControlCmd> = None;
                        let mut ws_closed_during_approval: Option<ChatProviderError> = None;
                        let mut timed_out_during_approval = false;
                        let mut waited_on_approval_bridge = false;
                        let mut suspended_turn_budget: Option<Duration> = None;
                        let has_grant_root = params.get("grantRoot").is_some_and(|v| match v {
                            Value::Null => false,
                            Value::String(s) => !s.trim().is_empty(),
                            _ => true,
                        });
                        let decision = match req.effective_autonomy {
                            ChatAutonomyMode::PlanReadOnly => {
                                let _ = event_tx
                                    .send(ChatTurnEvent::ApprovalResolved {
                                        decision_card_id: None,
                                        approved: false,
                                        resolution: "declined_read_only".to_string(),
                                        reason: Some(
                                            "approval request blocked under plan_read_only autonomy"
                                                .to_string(),
                                        ),
                                    })
                                    .await;
                                "decline"
                            }
                            ChatAutonomyMode::ApprovalRequired
                                if !has_grant_root
                                    && !has_malformed_comms_bridge
                                    && !is_privileged_or_deploy_action(action)
                                    && remote_turn_id.is_some()
                                    && matches!(
                                        lower_method.as_str(),
                                        "item/commandexecution/requestapproval"
                                            | "item/command_execution/requestapproval"
                                    )
                                    && is_safe_read_only_codex_command_approval_for_turn(
                                        &params,
                                        req.working_directory
                                            .as_deref()
                                            .or(ephemeral_codex_cwd.as_deref()),
                                        Some(thread_id.as_str()),
                                        remote_turn_id.as_deref(),
                                        cfg.isolated_home,
                                        cfg.isolated_home,
                                    ) =>
                            {
                                let _ = event_tx
                                    .send(ChatTurnEvent::ApprovalResolved {
                                        decision_card_id: None,
                                        approved: true,
                                        resolution: "auto_approved_read_only_inspection"
                                            .to_string(),
                                        reason: Some(
                                            "safe read-only inspection command permitted under approval_required autonomy"
                                                .to_string(),
                                        ),
                                    })
                                    .await;
                                "accept"
                            }
                            ChatAutonomyMode::FullAccess
                                if !is_privileged_or_deploy_action(action) =>
                            {
                                let _ = event_tx
                                    .send(ChatTurnEvent::ApprovalResolved {
                                        decision_card_id: None,
                                        approved: true,
                                        resolution: "auto_approved_full_access".to_string(),
                                        reason: Some(
                                            "permitted under full_access autonomy".to_string(),
                                        ),
                                    })
                                    .await;
                                "accept"
                            }
                            ChatAutonomyMode::AutoApprove
                                if !has_grant_root
                                    && !is_privileged_or_deploy_action(action)
                                    && req.working_directory.is_some()
                                    && matches!(
                                        lower_method.as_str(),
                                        "item/filechange/requestapproval"
                                            | "item/file_change/requestapproval"
                                            | "applypatchapproval"
                                    )
                                    && codex_file_change_paths_confined(
                                        &params,
                                        req.working_directory.as_deref(),
                                    ) =>
                            {
                                let _ = event_tx
                                    .send(ChatTurnEvent::ApprovalResolved {
                                        decision_card_id: None,
                                        approved: true,
                                        resolution: "auto_approved".to_string(),
                                        reason: Some(
                                            "permitted under auto_approve workspace autonomy"
                                                .to_string(),
                                        ),
                                    })
                                    .await;
                                "accept"
                            }
                            ChatAutonomyMode::AutoEdit
                                if !has_grant_root
                                    && !has_malformed_comms_bridge
                                    && should_auto_approve_in_auto_edit(
                                        method,
                                        action,
                                        req.working_directory.is_some(),
                                    )
                                    && codex_file_change_paths_confined(
                                        &params,
                                        req.working_directory.as_deref(),
                                    ) =>
                            {
                                let _ = event_tx
                                    .send(ChatTurnEvent::ApprovalResolved {
                                        decision_card_id: None,
                                        approved: true,
                                        resolution: "auto_approved".to_string(),
                                        reason: Some(
                                            "permitted under auto_edit workspace autonomy"
                                                .to_string(),
                                        ),
                                    })
                                    .await;
                                "accept"
                            }
                            ChatAutonomyMode::AutoEdit
                                if !has_grant_root
                                    && !has_malformed_comms_bridge
                                    && !is_privileged_or_deploy_action(action)
                                    && req.working_directory.is_some()
                                    && remote_turn_id.is_some()
                                    && matches!(
                                        lower_method.as_str(),
                                        "item/commandexecution/requestapproval"
                                            | "item/command_execution/requestapproval"
                                    )
                                    && is_workspace_confined_codex_command_approval_for_turn(
                                        &params,
                                        req.working_directory.as_deref(),
                                        Some(thread_id.as_str()),
                                        remote_turn_id.as_deref(),
                                    ) =>
                            {
                                let _ = event_tx
                                    .send(ChatTurnEvent::ApprovalResolved {
                                        decision_card_id: None,
                                        approved: true,
                                        resolution: "auto_approved_workspace_command".to_string(),
                                        reason: Some(
                                            "workspace-confined command permitted under auto_edit autonomy"
                                                .to_string(),
                                        ),
                                    })
                                    .await;
                                "accept"
                            }
                            ChatAutonomyMode::AutoEdit
                                if !has_grant_root
                                    && !has_malformed_comms_bridge
                                    && !is_privileged_or_deploy_action(action)
                                    && req.working_directory.is_none()
                                    && remote_turn_id.is_some()
                                    && matches!(
                                        lower_method.as_str(),
                                        "item/commandexecution/requestapproval"
                                            | "item/command_execution/requestapproval"
                                    )
                                    && is_safe_read_only_codex_command_approval_for_turn(
                                        &params,
                                        ephemeral_codex_cwd.as_deref(),
                                        Some(thread_id.as_str()),
                                        remote_turn_id.as_deref(),
                                        cfg.isolated_home,
                                        cfg.isolated_home,
                                    ) =>
                            {
                                let _ = event_tx
                                    .send(ChatTurnEvent::ApprovalResolved {
                                        decision_card_id: None,
                                        approved: true,
                                        resolution: "auto_approved_read_only_inspection"
                                            .to_string(),
                                        reason: Some(
                                            "safe read-only inspection command permitted under unbound auto_edit autonomy"
                                                .to_string(),
                                        ),
                                    })
                                    .await;
                                "accept"
                            }
                            _ => {
                                while let Ok(cmd) = ctrl_rx.try_recv() {
                                    if !cmd.is_stale_steer() {
                                        pending_controls.push_back(cmd);
                                    }
                                }
                                let has_pending_interrupt = interrupted_reason.is_some()
                                    || pending_controls
                                        .iter()
                                        .any(|c| matches!(c, CodexControlCmd::Interrupt { .. }));
                                if has_pending_interrupt {
                                    "decline"
                                } else if deadline
                                    .saturating_duration_since(tokio::time::Instant::now())
                                    .is_zero()
                                {
                                    timed_out_during_approval = true;
                                    "decline"
                                } else if let Some(ref bridge) = req.approval_bridge {
                                    match bridge
                                        .request_approval(ChatApprovalRequest {
                                            action,
                                            summary: summary.clone(),
                                            repository: req.repository.clone(),
                                        })
                                        .await
                                    {
                                        None => "decline",
                                        Some(mut pending) => {
                                            let card_id = pending.decision_card_id().clone();
                                            let remaining_turn_budget = deadline
                                                .saturating_duration_since(
                                                    tokio::time::Instant::now(),
                                                );
                                            if remaining_turn_budget.is_zero() {
                                                let _ = bridge
                                                    .cancel_approval(
                                                        &card_id,
                                                        "timed_out",
                                                        "approval request timed out",
                                                    )
                                                    .await;
                                                let removed_waiter = pending.take_waiter();
                                                drop(pending);
                                                if removed_waiter {
                                                    let _ = event_tx
                                                        .send(ChatTurnEvent::ApprovalResolved {
                                                            decision_card_id: Some(card_id),
                                                            approved: false,
                                                            resolution: "timed_out".to_string(),
                                                            reason: Some(
                                                                "approval request timed out"
                                                                    .to_string(),
                                                            ),
                                                        })
                                                        .await;
                                                }
                                                timed_out_during_approval = true;
                                                "decline"
                                            } else {
                                                waited_on_approval_bridge = true;
                                                suspended_turn_budget = Some(remaining_turn_budget);
                                                let appr_deadline = approval_timeout
                                                    .map(|d| tokio::time::Instant::now() + d);
                                                enum CodexApprovalWaitOutcome {
                                                    Decided(&'static str),
                                                    TimedOut,
                                                    Interrupted(CodexControlCmd),
                                                    WsClosed(ChatProviderError),
                                                }
                                                let wait_outcome = loop {
                                                    match ctrl_rx.try_recv() {
                                                        Ok(
                                                            cmd @ CodexControlCmd::Interrupt {
                                                                ..
                                                            },
                                                        ) => {
                                                            break CodexApprovalWaitOutcome::Interrupted(cmd);
                                                        }
                                                        Ok(CodexControlCmd::Steer {
                                                            ack, ..
                                                        }) => {
                                                            let _ = ack.send(Err(ChatProviderError::Unavailable {
                                                            reason: "cannot steer while awaiting approval".to_string(),
                                                            retryable: true,
                                                        }));
                                                            continue;
                                                        }
                                                        Err(_) => {}
                                                    }
                                                    if appr_deadline.is_some_and(|dl| {
                                                        tokio::time::Instant::now() >= dl
                                                    }) {
                                                        break CodexApprovalWaitOutcome::TimedOut;
                                                    }
                                                    let approval_sleep = async {
                                                        match appr_deadline {
                                                            Some(dl) => {
                                                                tokio::time::sleep_until(dl).await
                                                            }
                                                            None => {
                                                                std::future::pending::<()>().await
                                                            }
                                                        }
                                                    };
                                                    tokio::select! {
                                                        res = pending.receiver_mut() => {
                                                            match res {
                                                                Ok(ChatApprovalDecision::Approved { .. }) => {
                                                                    break CodexApprovalWaitOutcome::Decided("accept");
                                                                }
                                                                Ok(ChatApprovalDecision::Rejected { .. })
                                                                | Err(_) => {
                                                                    break CodexApprovalWaitOutcome::Decided("decline");
                                                                }
                                                            }
                                                        }
                                                        _ = approval_sleep => {
                                                            break CodexApprovalWaitOutcome::TimedOut;
                                                        }
                                                        Some(cmd) = ctrl_rx.recv() => {
                                                            match cmd {
                                                                cmd @ CodexControlCmd::Interrupt { .. } => {
                                                                    break CodexApprovalWaitOutcome::Interrupted(cmd);
                                                                }
                                                                CodexControlCmd::Steer { ack, .. } => {
                                                                    let _ = ack.send(Err(ChatProviderError::Unavailable {
                                                                        reason: "cannot steer while awaiting approval".to_string(),
                                                                        retryable: true,
                                                                    }));
                                                                }
                                                            }
                                                        }
                                                        ws_ev = ws.next() => {
                                                            match ws_ev {
                                                                Some(Ok(Message::Ping(payload))) => {
                                                                    let _ = timeout(
                                                                        Duration::from_secs(2),
                                                                        ws.send(Message::Pong(payload)),
                                                                    )
                                                                    .await;
                                                                }
                                                                Some(Ok(Message::Text(txt))) => {
                                                                    if buffered_ws_frames.len() >= MAX_PAUSED_BUFFERED_FRAMES
                                                                        || buffered_ws_bytes.saturating_add(txt.len())
                                                                            > MAX_PAUSED_BUFFERED_BYTES
                                                                    {
                                                                        break CodexApprovalWaitOutcome::WsClosed(
                                                                            ChatProviderError::Unavailable {
                                                                                reason: "codex websocket buffered frame/byte limit exceeded while awaiting approval".to_string(),
                                                                                retryable: true,
                                                                            },
                                                                        );
                                                                    }
                                                                    buffered_ws_bytes =
                                                                        buffered_ws_bytes.saturating_add(txt.len());
                                                                    buffered_ws_frames.push_back(txt.to_string());
                                                                }
                                                                None | Some(Ok(Message::Close(_))) => {
                                                                    break CodexApprovalWaitOutcome::WsClosed(
                                                                        ChatProviderError::Unavailable {
                                                                            reason: "codex websocket closed while awaiting approval".to_string(),
                                                                            retryable: true,
                                                                        },
                                                                    );
                                                                }
                                                                Some(Err(err)) => {
                                                                    break CodexApprovalWaitOutcome::WsClosed(
                                                                        ChatProviderError::Unavailable {
                                                                            reason: sanitize_provider_text(&err.to_string(), &secret_refs),
                                                                            retryable: true,
                                                                        },
                                                                    );
                                                                }
                                                                Some(Ok(_)) => {}
                                                            }
                                                        }
                                                    }
                                                };
                                                match wait_outcome {
                                                    CodexApprovalWaitOutcome::Decided(d) => {
                                                        let _ = pending.take_waiter();
                                                        drop(pending);
                                                        d
                                                    }
                                                    CodexApprovalWaitOutcome::TimedOut => {
                                                        // Use DB CAS (`cancel_approval`) as the single
                                                        // source of truth: drain on `AlreadyResolved`,
                                                        // or on `Failed` when `!pending.take_waiter()`
                                                        // proves the owner resolution already claimed
                                                        // the waiter in-flight.
                                                        let cancel_outcome = bridge
                                                            .cancel_approval(
                                                                &card_id,
                                                                "timed_out",
                                                                "approval request timed out",
                                                            )
                                                            .await;
                                                        let (removed_early, should_drain) =
                                                        match cancel_outcome {
                                                            CancelApprovalOutcome::AlreadyResolved => {
                                                                (None, true)
                                                            }
                                                            CancelApprovalOutcome::Failed => {
                                                                let removed = pending.take_waiter();
                                                                (Some(removed), !removed)
                                                            }
                                                            CancelApprovalOutcome::Cancelled => {
                                                                (Some(pending.take_waiter()), false)
                                                            }
                                                        };
                                                        let owner_decision = if should_drain {
                                                            let drain_deadline =
                                                                if suspended_turn_budget.is_some() {
                                                                    tokio::time::Instant::now()
                                                                        + Duration::from_secs(10)
                                                                } else {
                                                                    (tokio::time::Instant::now()
                                                                        + Duration::from_secs(10))
                                                                    .min(deadline)
                                                                };
                                                            loop {
                                                                let wait = drain_deadline
                                                                    .saturating_duration_since(
                                                                        tokio::time::Instant::now(),
                                                                    );
                                                                if wait.is_zero() {
                                                                    break None;
                                                                }
                                                                tokio::select! {
                                                                    res = timeout(wait, pending.receiver_mut()) => {
                                                                        break res.ok().and_then(Result::ok);
                                                                    }
                                                                    Some(cmd) = ctrl_rx.recv() => {
                                                                        match cmd {
                                                                            cmd @ CodexControlCmd::Interrupt { .. } => {
                                                                                interrupt_cmd_during_approval = Some(cmd);
                                                                                break None;
                                                                            }
                                                                            CodexControlCmd::Steer { ack, .. } => {
                                                                                let _ = ack.send(Err(ChatProviderError::Unavailable {
                                                                                    reason: "cannot steer while awaiting approval".to_string(),
                                                                                    retryable: true,
                                                                                }));
                                                                            }
                                                                        }
                                                                    }
                                                                }
                                                            }
                                                        } else {
                                                            None
                                                        };
                                                        let removed_waiter = removed_early
                                                            .unwrap_or_else(|| {
                                                                pending.take_waiter()
                                                            });
                                                        drop(pending);
                                                        let within_turn_deadline =
                                                            suspended_turn_budget.is_some()
                                                                || tokio::time::Instant::now()
                                                                    < deadline;
                                                        if interrupt_cmd_during_approval.is_some() {
                                                            if removed_waiter {
                                                                let _ = event_tx
                                                                .send(ChatTurnEvent::ApprovalResolved {
                                                                    decision_card_id: Some(card_id),
                                                                    approved: false,
                                                                    resolution: "cancelled"
                                                                        .to_string(),
                                                                    reason: Some(
                                                                        "approval cancelled because turn was interrupted"
                                                                            .to_string(),
                                                                    ),
                                                                })
                                                                .await;
                                                            }
                                                            "decline"
                                                        } else if let Some(decision) =
                                                            owner_decision
                                                            && within_turn_deadline
                                                        {
                                                            if decision.is_approved() {
                                                                "accept"
                                                            } else {
                                                                "decline"
                                                            }
                                                        } else {
                                                            if removed_waiter {
                                                                let _ = event_tx
                                                                .send(
                                                                    ChatTurnEvent::ApprovalResolved {
                                                                        decision_card_id: Some(
                                                                            card_id,
                                                                        ),
                                                                        approved: false,
                                                                        resolution: "timed_out"
                                                                            .to_string(),
                                                                        reason: Some(
                                                                            "approval request timed out"
                                                                                .to_string(),
                                                                        ),
                                                                    },
                                                                )
                                                                .await;
                                                            }
                                                            "decline"
                                                        }
                                                    }
                                                    CodexApprovalWaitOutcome::Interrupted(cmd) => {
                                                        let _ = bridge
                                                        .cancel_approval(
                                                            &card_id,
                                                            "cancelled",
                                                            "approval cancelled because turn was interrupted",
                                                        )
                                                        .await;
                                                        let removed_waiter = pending.take_waiter();
                                                        drop(pending);
                                                        if removed_waiter {
                                                            let _ = event_tx
                                                            .send(ChatTurnEvent::ApprovalResolved {
                                                                decision_card_id: Some(card_id),
                                                                approved: false,
                                                                resolution: "cancelled".to_string(),
                                                                reason: Some(
                                                                    "approval cancelled because turn was interrupted"
                                                                        .to_string(),
                                                                ),
                                                            })
                                                            .await;
                                                        }
                                                        interrupt_cmd_during_approval = Some(cmd);
                                                        "decline"
                                                    }
                                                    CodexApprovalWaitOutcome::WsClosed(err) => {
                                                        let _ = bridge
                                                        .cancel_approval(
                                                            &card_id,
                                                            "cancelled",
                                                            "approval cancelled because codex websocket closed",
                                                        )
                                                        .await;
                                                        let removed_waiter = pending.take_waiter();
                                                        drop(pending);
                                                        if removed_waiter {
                                                            let _ = event_tx
                                                            .send(ChatTurnEvent::ApprovalResolved {
                                                                decision_card_id: Some(card_id),
                                                                approved: false,
                                                                resolution: "cancelled".to_string(),
                                                                reason: Some(
                                                                    "approval cancelled because codex websocket closed"
                                                                        .to_string(),
                                                                ),
                                                            })
                                                            .await;
                                                        }
                                                        ws_closed_during_approval = Some(err);
                                                        "decline"
                                                    }
                                                }
                                            }
                                        }
                                    }
                                } else {
                                    let _ = event_tx
                                        .send(ChatTurnEvent::ApprovalRequested {
                                            action,
                                            summary,
                                            repository: req.repository.clone(),
                                            decision_card_id: None,
                                        })
                                        .await;
                                    "decline"
                                }
                            }
                        };

                        if let Some(ws_err) = ws_closed_during_approval {
                            break Err(ws_err);
                        }

                        let mut lease_lost_on_resume = false;
                        if waited_on_approval_bridge
                            && interrupt_cmd_during_approval.is_none()
                            && !timed_out_during_approval
                            && let Some(ref bridge) = req.approval_bridge
                            && !bridge.on_approval_wait_finished().await
                        {
                            lease_lost_on_resume = true;
                        }
                        let effective_decision = if lease_lost_on_resume {
                            "decline"
                        } else {
                            decision
                        };

                        let reply = json!({
                            "jsonrpc": "2.0",
                            "id": rpc_req_id,
                            "result": { "decision": effective_decision }
                        });
                        if let Err(err) =
                            send_codex_json(&mut ws, &reply, cfg.request_timeout, &secret_refs)
                                .await
                        {
                            if let Some(int_cmd) = interrupt_cmd_during_approval {
                                match int_cmd {
                                    CodexControlCmd::Interrupt { ack, .. }
                                    | CodexControlCmd::Steer { ack, .. } => {
                                        let _ = ack.send(Err(ChatProviderError::TurnNotRunning));
                                    }
                                }
                            }
                            break Err(err);
                        }
                        if timed_out_during_approval {
                            if let Some(ref rtid) = remote_turn_id {
                                next_rpc_id += 1;
                                let timeout_int = json!({
                                    "jsonrpc": "2.0",
                                    "id": next_rpc_id,
                                    "method": "turn/interrupt",
                                    "params": {
                                        "threadId": thread_id,
                                        "turnId": rtid,
                                        "reason": "turn timed out",
                                    }
                                });
                                let _ = send_codex_json(
                                    &mut ws,
                                    &timeout_int,
                                    Duration::from_secs(2),
                                    &secret_refs,
                                )
                                .await;
                            }
                            break Err(ChatProviderError::Unavailable {
                                reason: "codex chat turn timed out".to_string(),
                                retryable: true,
                            });
                        }
                        if lease_lost_on_resume {
                            if let Some(ref rtid) = remote_turn_id {
                                let interrupt_payload = json!({
                                    "jsonrpc": "2.0",
                                    "id": next_rpc_id,
                                    "method": "turn/interrupt",
                                    "params": {
                                        "threadId": thread_id,
                                        "turnId": rtid,
                                    }
                                });
                                let _ = send_codex_json(
                                    &mut ws,
                                    &interrupt_payload,
                                    cfg.request_timeout,
                                    &secret_refs,
                                )
                                .await;
                            }
                            break Err(ChatProviderError::Interrupted {
                                partial_text: (!accumulated.trim().is_empty())
                                    .then(|| sanitize_provider_text(&accumulated, &secret_refs)),
                                reason: "Turn lease lost when resuming after approval".to_string(),
                            });
                        }
                        if let Some(remaining_budget) = suspended_turn_budget {
                            deadline = tokio::time::Instant::now() + remaining_budget;
                        }

                        let interrupted_during_approval = interrupt_cmd_during_approval.is_some();
                        if let Some(int_cmd) = interrupt_cmd_during_approval {
                            if let Some(ref rtid) = remote_turn_id {
                                let (rpc_id, payload, ack) = dispatch_control(
                                    int_cmd,
                                    &mut next_rpc_id,
                                    &thread_id,
                                    rtid,
                                    &mut interrupted_reason,
                                );
                                match send_codex_json(
                                    &mut ws,
                                    &payload,
                                    cfg.request_timeout,
                                    &secret_refs,
                                )
                                .await
                                {
                                    Ok(()) => {
                                        pending_acks.insert(rpc_id, ack);
                                    }
                                    Err(err) => {
                                        let _ = ack.send(Err(err));
                                    }
                                }
                            } else {
                                pending_controls.push_back(int_cmd);
                            }
                        }
                        let has_queued_interrupt = pending_controls
                            .iter()
                            .any(|c| matches!(c, CodexControlCmd::Interrupt { .. }));
                        if interrupted_during_approval
                            || interrupted_reason.is_some()
                            || has_queued_interrupt
                        {
                            // Reject any queued Steer commands instead of flushing them after an
                            // interrupt arrived before or during the approval pause.
                            let mut kept = VecDeque::new();
                            while let Some(queued_cmd) = pending_controls.pop_front() {
                                match queued_cmd {
                                    CodexControlCmd::Steer { ack, .. } => {
                                        let _ = ack.send(Err(ChatProviderError::Unavailable {
                                            reason: "cannot steer an interrupted turn".to_string(),
                                            retryable: false,
                                        }));
                                    }
                                    other => kept.push_back(other),
                                }
                            }
                            pending_controls = kept;
                        }
                        if let Some(ref rtid) = remote_turn_id {
                            while let Some(queued_cmd) = pending_controls.pop_front() {
                                if queued_cmd.is_stale_steer() {
                                    continue;
                                }
                                let (rpc_id, payload, ack) = dispatch_control(
                                    queued_cmd,
                                    &mut next_rpc_id,
                                    &thread_id,
                                    rtid,
                                    &mut interrupted_reason,
                                );
                                match send_codex_json(
                                    &mut ws,
                                    &payload,
                                    cfg.request_timeout,
                                    &secret_refs,
                                )
                                .await
                                {
                                    Ok(()) => {
                                        pending_acks.insert(rpc_id, ack);
                                    }
                                    Err(err) => {
                                        let _ = ack.send(Err(err));
                                    }
                                }
                            }
                        }
                    } else {
                        let unsupported = json!({
                            "jsonrpc": "2.0",
                            "id": rpc_req_id,
                            "error": {
                                "code": -32601,
                                "message": "server-to-client method not supported by dispatch chat runtime"
                            }
                        });
                        let _ = send_codex_json(
                            &mut ws,
                            &unsupported,
                            cfg.request_timeout,
                            &secret_refs,
                        )
                        .await;
                    }
                    continue;
                }
                if matches!(
                    method,
                    "item/started"
                        | "item/completed"
                        | "item/reasoning/summaryTextDelta"
                        | "item/reasoning/textDelta"
                        | "item/reasoning/summaryPartAdded"
                        | "item/plan/delta"
                ) {
                    if !accumulated.is_empty() {
                        needs_paragraph_break = true;
                    }
                    if method == "item/started"
                        && let Some(item) = params.get("item")
                        && item.get("type").and_then(Value::as_str) == Some("agentMessage")
                        && let Some(id) = item
                            .get("id")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                    {
                        last_agent_message_item_id = Some(id.to_string());
                    }
                }
                if matches!(method, "item/agentMessage/delta" | "turn/delta")
                    && let Some(id) = params
                        .get("itemId")
                        .or_else(|| params.get("item_id"))
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                {
                    if last_agent_message_item_id
                        .as_deref()
                        .is_some_and(|prev| prev != id)
                        && !accumulated.is_empty()
                    {
                        needs_paragraph_break = true;
                    }
                    last_agent_message_item_id = Some(id.to_string());
                }
                match normalize_codex_notification_with_secrets(method, &params, &secret_refs) {
                    Some(ChatTurnEvent::DeltaText { delta }) => {
                        let mut safe_delta = sanitize_provider_text(&delta, &secret_refs);
                        if !safe_delta.is_empty() {
                            if needs_paragraph_break {
                                let sep = paragraph_break_separator(&accumulated, &safe_delta);
                                if !sep.is_empty() {
                                    safe_delta = format!("{sep}{safe_delta}");
                                }
                                needs_paragraph_break = false;
                            }
                            push_bounded_accumulated(
                                &mut accumulated,
                                &safe_delta,
                                DEFAULT_MAX_RESPONSE_BYTES,
                            );
                            let _ = event_tx
                                .send(ChatTurnEvent::DeltaText { delta: safe_delta })
                                .await;
                        }
                    }
                    Some(ChatTurnEvent::TurnCompleted { final_text, model }) => {
                        if final_model.is_none() {
                            final_model = model;
                        }
                        let resolved_text = if final_text.trim().is_empty() {
                            sanitize_provider_text(&accumulated, &secret_refs)
                        } else {
                            sanitize_provider_text(&final_text, &secret_refs)
                        };
                        let new_handle = if ephemeral_codex_thread {
                            None
                        } else {
                            Some(json!({
                                "provider": "codex",
                                "thread_id": thread_id,
                                "cwd": req.working_directory,
                                "has_mcp": desired_has_mcp,
                                "autonomy": req.effective_autonomy.as_str(),
                                "comms_room_scoped": is_comms_room_scoped_mcp,
                                "service_tier": (parsed_codex.service_tier
                                    == CodexServiceTierPreference::Priority)
                                    .then_some("priority"),
                            }))
                        };
                        break Ok(ChatProviderTurnOutput {
                            new_handle,
                            final_text: (!resolved_text.trim().is_empty()).then_some(resolved_text),
                            model: final_model,
                            interrupted: false,
                        });
                    }
                    Some(ChatTurnEvent::TurnInterrupted {
                        partial_text,
                        reason,
                    }) => {
                        let resolved = partial_text
                            .map(|t| sanitize_provider_text(&t, &secret_refs))
                            .filter(|t| !t.trim().is_empty())
                            .or_else(|| {
                                let safe = sanitize_provider_text(&accumulated, &secret_refs);
                                (!safe.trim().is_empty()).then_some(safe)
                            });
                        break Err(ChatProviderError::Interrupted {
                            partial_text: resolved,
                            reason: sanitize_provider_text(&reason, &secret_refs),
                        });
                    }
                    Some(ChatTurnEvent::TurnFailed { error, retryable }) => {
                        break Err(ChatProviderError::Unavailable {
                            reason: sanitize_provider_text(&error, &secret_refs),
                            retryable,
                        });
                    }
                    Some(other_ev) => {
                        let _ = event_tx
                            .send(sanitize_provider_event(other_ev, &secret_refs))
                            .await;
                    }
                    None => {}
                }
            }
        };

        for (_, ack) in pending_acks.drain() {
            let _ = ack.send(Err(ChatProviderError::TurnNotRunning));
        }
        while let Some(cmd) = pending_controls.pop_front() {
            match cmd {
                CodexControlCmd::Steer { ack, .. } | CodexControlCmd::Interrupt { ack, .. } => {
                    let _ = ack.send(Err(ChatProviderError::TurnNotRunning));
                }
            }
        }
        outcome
    }

    async fn steer_turn(
        &self,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        guidance: &str,
    ) -> Result<(), ChatProviderError> {
        let wait = self
            .config
            .as_ref()
            .map(|c| c.request_timeout)
            .unwrap_or_else(|| Duration::from_secs(10));
        let tx = {
            let map = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            map.get(&(session_id.clone(), turn_id.clone())).cloned()
        };
        let Some(tx) = tx else {
            return Err(ChatProviderError::TurnNotRunning);
        };
        let (ack_tx, ack_rx) = oneshot::channel();
        tx.send(CodexControlCmd::Steer {
            guidance: guidance.to_string(),
            ack: ack_tx,
        })
        .map_err(|_| ChatProviderError::TurnNotRunning)?;
        timeout(wait, ack_rx)
            .await
            .map_err(|_| ChatProviderError::Unavailable {
                reason: "codex turn/steer ack timed out".to_string(),
                retryable: true,
            })?
            .map_err(|_| ChatProviderError::TurnNotRunning)?
    }

    async fn interrupt_turn(
        &self,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        reason: &str,
    ) -> Result<(), ChatProviderError> {
        let wait = self
            .config
            .as_ref()
            .map(|c| c.request_timeout)
            .unwrap_or_else(|| Duration::from_secs(10));
        let tx = {
            let map = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            map.get(&(session_id.clone(), turn_id.clone())).cloned()
        };
        let Some(tx) = tx else {
            return Err(ChatProviderError::TurnNotRunning);
        };
        let (ack_tx, ack_rx) = oneshot::channel();
        tx.send(CodexControlCmd::Interrupt {
            reason: reason.to_string(),
            ack: ack_tx,
        })
        .map_err(|_| ChatProviderError::TurnNotRunning)?;
        timeout(wait, ack_rx)
            .await
            .map_err(|_| ChatProviderError::Unavailable {
                reason: "codex turn/interrupt ack timed out".to_string(),
                retryable: true,
            })?
            .map_err(|_| ChatProviderError::TurnNotRunning)?
    }

    async fn compact_session(
        &self,
        req: ChatSessionCompactRequest,
    ) -> Result<ChatSessionCompactOutput, ChatProviderError> {
        let Some(cfg) = self.config.clone() else {
            return Err(ChatProviderError::Unconfigured);
        };

        let tid = req
            .existing_handle
            .get("thread_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| ChatProviderError::HandleExpired {
                reason: "persisted codex runtime handle is missing thread_id".to_string(),
            })?
            .to_string();

        let mut secret_refs: Vec<&str> = Vec::with_capacity(1);
        if let Some(ref tok) = cfg.auth_token {
            secret_refs.push(tok.expose());
        }

        let deadline = tokio::time::Instant::now() + req.timeout;
        let remaining_step = |cap: Duration| -> Result<Duration, ChatProviderError> {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            if rem.is_zero() {
                Err(ChatProviderError::Unavailable {
                    reason: "codex compaction timed out".to_string(),
                    retryable: true,
                })
            } else {
                Ok(rem.min(cap))
            }
        };

        let parsed_ws = super::super::super::validate_ws_endpoint_url("codex.ws_url", &cfg.ws_url)
            .map_err(|err| ChatProviderError::Unavailable {
                reason: redact_secrets(&err.to_string(), &secret_refs),
                retryable: false,
            })?;
        let forbidden_ports: Vec<u16> = cfg
            .forbidden_loopback_ports
            .as_ref()
            .map(|map| {
                map.lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .keys()
                    .copied()
                    .collect()
            })
            .unwrap_or_default();
        let validated_addrs = super::super::super::resolve_and_validate_ws_addrs(
            &parsed_ws,
            !cfg.enforce_public_ws_ip,
            &forbidden_ports,
        )
        .await
        .map_err(|reason| ChatProviderError::Unavailable {
            reason: redact_secrets(&reason, &secret_refs),
            retryable: false,
        })?;

        let mut ws_req = parsed_ws.as_str().into_client_request().map_err(|err| {
            ChatProviderError::Unavailable {
                reason: redact_secrets(&err.to_string(), &secret_refs),
                retryable: false,
            }
        })?;
        if let Some(ref token) = cfg.auth_token {
            let mut val = HeaderValue::from_str(&token.bearer_header_value()).map_err(|_| {
                ChatProviderError::Unavailable {
                    reason: "invalid codex auth header".to_string(),
                    retryable: false,
                }
            })?;
            val.set_sensitive(true);
            ws_req.headers_mut().insert(AUTHORIZATION, val);
        }

        let mut ws_cfg = WebSocketConfig::default();
        ws_cfg.max_message_size = Some(cfg.max_frame_bytes);
        ws_cfg.max_frame_size = Some(cfg.max_frame_bytes);

        let connect_wait = remaining_step(cfg.connect_timeout)?;
        let mut ws =
            super::super::super::connect_pinned_ws(ws_req, &validated_addrs, ws_cfg, connect_wait)
                .await
                .map_err(|reason| ChatProviderError::Unavailable {
                    reason: redact_secrets(&reason, &secret_refs),
                    retryable: true,
                })?;

        // 1. JSON-RPC initialize (with experimentalApi enabled) + initialized handshake.
        let init_msg = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "clientInfo": { "name": "dispatch-server", "version": env!("CARGO_PKG_VERSION") },
                "capabilities": { "experimentalApi": true }
            }
        });
        send_codex_json(
            &mut ws,
            &init_msg,
            remaining_step(cfg.request_timeout)?,
            &secret_refs,
        )
        .await?;
        let _ = read_codex_compact_rpc_response(
            &mut ws,
            1,
            remaining_step(cfg.request_timeout)?,
            &secret_refs,
            false,
        )
        .await?;
        let initialized_note = json!({ "jsonrpc": "2.0", "method": "initialized", "params": {} });
        send_codex_json(
            &mut ws,
            &initialized_note,
            remaining_step(cfg.request_timeout)?,
            &secret_refs,
        )
        .await?;

        // 2. Resume the thread in read-only/untrusted mode first so this WebSocket connection is
        //    subscribed to the thread's notifications. Ignore any pre-compaction token usage
        //    notifications emitted during `thread/resume`, while explicitly rejecting any
        //    unexpected server-to-client RPC requests so the server never stalls waiting for a reply.
        let explicit_cwd = req
            .working_directory
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let _ephemeral_sandbox = if explicit_cwd.is_none() {
            Some(AcpChatSandboxDir::create()?)
        } else {
            None
        };
        let resume_cwd = match explicit_cwd {
            Some(dir) => dir.to_string(),
            None => {
                let sandbox = _ephemeral_sandbox
                    .as_ref()
                    .expect("ephemeral sandbox created when working_directory is absent");
                let canon_work =
                    std::fs::canonicalize(&sandbox.work).unwrap_or_else(|_| sandbox.work.clone());
                canon_work.to_str().map(str::to_string).ok_or_else(|| {
                    ChatProviderError::Unavailable {
                        reason: "Codex ephemeral sandbox path is not valid UTF-8".to_string(),
                        retryable: false,
                    }
                })?
            }
        };
        let resume_req = json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "thread/resume",
            "params": {
                "threadId": tid,
                "sandbox": "read-only",
                "approvalPolicy": "untrusted",
                "cwd": resume_cwd,
            }
        });
        send_codex_json(
            &mut ws,
            &resume_req,
            remaining_step(cfg.request_timeout)?,
            &secret_refs,
        )
        .await?;
        let resume_result = read_codex_compact_rpc_response(
            &mut ws,
            2,
            remaining_step(cfg.request_timeout)?,
            &secret_refs,
            true,
        )
        .await?;
        let resolved_thread_id = resume_result
            .get("thread")
            .and_then(|t| t.get("id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(&tid)
            .to_string();

        // 3. Trigger native context compaction and stream notifications without dropping frames
        //    that arrive before or immediately after the `id: 3` RPC response, while strictly
        //    correlating outcomes and post-compaction token usage by `compact_turn_id`.
        let compact_req = json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "thread/compact/start",
            "params": {
                "threadId": resolved_thread_id,
            }
        });
        send_codex_json(
            &mut ws,
            &compact_req,
            remaining_step(cfg.request_timeout)?,
            &secret_refs,
        )
        .await?;

        const COMPACT_UNCORRELATED_GRACE: Duration = Duration::from_millis(300);

        let mut tracker = CodexCompactTracker::default();
        let mut grace_deadline: Option<tokio::time::Instant> = None;

        let compact_outcome: Result<(), ChatProviderError> = loop {
            if tracker.should_arm_grace() {
                grace_deadline.get_or_insert_with(|| {
                    (tokio::time::Instant::now() + COMPACT_UNCORRELATED_GRACE).min(deadline)
                });
            } else {
                grace_deadline = None;
            }

            let effective_deadline = grace_deadline.map_or(deadline, |g| g.min(deadline));
            let remaining =
                effective_deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break tracker.resolve_on_exit(
                    false,
                    ChatProviderError::Unavailable {
                        reason: "codex compaction timed out".to_string(),
                        retryable: true,
                    },
                );
            }
            match tokio::time::timeout_at(effective_deadline, ws.next()).await {
                Err(_) => {
                    break tracker.resolve_on_exit(
                        false,
                        ChatProviderError::Unavailable {
                            reason: "codex compaction timed out".to_string(),
                            retryable: true,
                        },
                    );
                }
                Ok(None) | Ok(Some(Ok(Message::Close(_)))) => {
                    break tracker.resolve_on_exit(
                        true,
                        ChatProviderError::Unavailable {
                            reason: "codex compaction stream closed before completion".to_string(),
                            retryable: true,
                        },
                    );
                }
                Ok(Some(Err(err))) => {
                    break Err(tracker.resolve_on_transport_error(
                        ChatProviderError::Unavailable {
                            reason: sanitize_provider_text(&err.to_string(), &secret_refs),
                            retryable: true,
                        },
                    ));
                }
                Ok(Some(Ok(Message::Ping(payload)))) => {
                    let _ = timeout(
                        Duration::from_secs(2).min(remaining),
                        ws.send(Message::Pong(payload)),
                    )
                    .await;
                }
                Ok(Some(Ok(Message::Text(text)))) => {
                    let Ok(val) = serde_json::from_str::<Value>(&text) else {
                        continue;
                    };
                    // Client-bound JSON-RPC response for `thread/compact/start` (`id: 3`).
                    if val.get("method").is_none()
                        && val.get("id").and_then(Value::as_u64) == Some(3)
                    {
                        if let Some(err) = val.get("error") {
                            if err.get("code").and_then(Value::as_i64) == Some(-32601) {
                                break Err(ChatProviderError::UnsupportedCapability(
                                    "thread/compact/start",
                                ));
                            }
                            let msg = err
                                .get("message")
                                .and_then(Value::as_str)
                                .unwrap_or("codex thread/compact/start failed");
                            if is_codex_handle_expired_error(err) {
                                break Err(ChatProviderError::HandleExpired {
                                    reason: redact_secrets(msg, &secret_refs),
                                });
                            }
                            break Err(ChatProviderError::Unavailable {
                                reason: sanitize_provider_text(msg, &secret_refs),
                                retryable: true,
                            });
                        }
                        let ack_turn_id = val
                            .get("result")
                            .and_then(|r| {
                                r.get("turn")
                                    .and_then(|t| t.get("id"))
                                    .or_else(|| r.get("turnId"))
                                    .or_else(|| r.get("turn_id"))
                            })
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_string);
                        if let Some(res) = tracker.on_compact_ack(ack_turn_id) {
                            break res;
                        }
                        continue;
                    }

                    let Some(method) = val.get("method").and_then(Value::as_str) else {
                        continue;
                    };

                    // Fail closed immediately on any unexpected server-to-client RPC request
                    // during compaction so the server never hangs awaiting a client reply.
                    if let Some(rpc_req_id) = val.get("id").filter(|v| !v.is_null()) {
                        let reply = json!({
                            "jsonrpc": "2.0",
                            "id": rpc_req_id,
                            "error": {
                                "code": -32601,
                                "message": "server-to-client requests are declined during context compaction"
                            }
                        });
                        if let Err(err) = send_codex_json(
                            &mut ws,
                            &reply,
                            remaining.min(cfg.request_timeout),
                            &secret_refs,
                        )
                        .await
                        {
                            break Err(err);
                        }
                        continue;
                    }

                    let params = val.get("params").cloned().unwrap_or_else(|| json!({}));
                    let notif_thread_id = params
                        .get("threadId")
                        .or_else(|| params.get("thread_id"))
                        .or_else(|| {
                            params
                                .get("turn")
                                .and_then(|t| t.get("threadId").or_else(|| t.get("thread_id")))
                        })
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty());
                    if let Some(ntid) = notif_thread_id
                        && ntid != resolved_thread_id
                    {
                        continue;
                    }

                    let event = match method {
                        "turn/started" => {
                            extract_codex_notif_turn_id(&params).map(CompactEvent::TurnStarted)
                        }
                        "item/started" | "item/completed"
                            if is_codex_context_compaction_item(&params) =>
                        {
                            Some(CompactEvent::CompactionItem {
                                turn_id: extract_codex_notif_turn_id(&params),
                                completed: method == "item/completed",
                            })
                        }
                        "thread/compacted" => Some(CompactEvent::ThreadCompacted(
                            extract_codex_notif_turn_id(&params),
                        )),
                        "thread/tokenUsage/updated" => {
                            extract_codex_token_usage(&params).map(|usage| {
                                CompactEvent::TokenUsage {
                                    turn_id: extract_codex_notif_turn_id(&params),
                                    usage,
                                }
                            })
                        }
                        "turn/completed" => {
                            let status = params
                                .get("turn")
                                .and_then(|t| t.get("status"))
                                .or_else(|| params.get("status"))
                                .and_then(Value::as_str)
                                .unwrap_or("completed");
                            let turn_error = params
                                .get("turn")
                                .and_then(|t| t.get("error"))
                                .or_else(|| params.get("error"))
                                .filter(|v| !v.is_null());
                            let outcome =
                                if matches!(status, "failed" | "interrupted" | "cancelled")
                                    || turn_error.is_some()
                                {
                                    let err_msg = turn_error
                                        .and_then(|e| {
                                            e.as_str().or_else(|| {
                                                e.get("message").and_then(Value::as_str)
                                            })
                                        })
                                        .map(str::trim)
                                        .filter(|s| !s.is_empty())
                                        .map(str::to_string)
                                        .unwrap_or_else(|| {
                                            format!("codex compaction turn {status}")
                                        });
                                    Err(ChatProviderError::Unavailable {
                                        reason: sanitize_provider_text(&err_msg, &secret_refs),
                                        retryable: true,
                                    })
                                } else {
                                    Ok(())
                                };
                            Some(CompactEvent::TurnOutcome {
                                turn_id: extract_codex_notif_turn_id(&params),
                                outcome,
                            })
                        }
                        "turn/failed" | "turn/interrupted" => {
                            let msg = params
                                .get("error")
                                .or_else(|| params.get("reason"))
                                .and_then(Value::as_str)
                                .unwrap_or("codex compaction turn failed");
                            Some(CompactEvent::TurnOutcome {
                                turn_id: extract_codex_notif_turn_id(&params),
                                outcome: Err(ChatProviderError::Unavailable {
                                    reason: sanitize_provider_text(msg, &secret_refs),
                                    retryable: true,
                                }),
                            })
                        }
                        _ => None,
                    };
                    if let Some(ev) = event
                        && let Some(res) = tracker.on_event(ev)
                    {
                        break res;
                    }
                }
                Ok(Some(Ok(_))) => {}
            }
        };

        let _ = timeout(Duration::from_secs(1), ws.close(None)).await;
        compact_outcome?;

        let (used_tokens, max_tokens) = tracker
            .resolved_usage()
            .map(|(used, max)| (Some(used), max))
            .unwrap_or((None, None));

        let mut updated_handle = req.existing_handle;
        if let Value::Object(ref mut map) = updated_handle {
            map.insert("thread_id".to_string(), json!(resolved_thread_id));
        }
        Ok(ChatSessionCompactOutput {
            updated_handle: Some(updated_handle),
            used_tokens,
            max_tokens,
        })
    }
}
