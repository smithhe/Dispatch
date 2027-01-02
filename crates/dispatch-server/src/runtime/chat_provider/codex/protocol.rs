//! Codex App-Server v2 WebSocket control commands, MCP config, model parsing, and RPC readers.

use std::collections::HashMap;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use dispatch_core::ChatAutonomyMode;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;

use super::super::super::codex::CodexAdapterConfig;
use super::super::super::redact_secrets;
use super::super::super::types::McpBridgeConfig;
use super::super::contract::ActiveTurnKey;
use super::super::permissions::{
    ALLOWED_COMMS_ROOM_MCP_TOOLS, ALLOWED_DISPATCH_CHAT_MCP_TOOLS, comms_room_scoped_bridge_room_id,
};
use super::super::types::ChatProviderError;

pub(in crate::runtime::chat_provider) type ActiveCodexControls =
    Arc<StdMutex<HashMap<ActiveTurnKey, mpsc::UnboundedSender<CodexControlCmd>>>>;

pub(in crate::runtime::chat_provider) enum CodexControlCmd {
    Steer {
        guidance: String,
        ack: oneshot::Sender<Result<(), ChatProviderError>>,
    },
    Interrupt {
        reason: String,
        ack: oneshot::Sender<Result<(), ChatProviderError>>,
    },
}

impl CodexControlCmd {
    /// Returns `true` ONLY for a `Steer` whose caller has already dropped its ack receiver.
    /// Never skips `Interrupt` commands so owner cancellations are always dispatched even if the
    /// HTTP caller disconnected or its ack wait timed out.
    pub(super) fn is_stale_steer(&self) -> bool {
        matches!(self, Self::Steer { ack, .. } if ack.is_closed())
    }
}

pub(super) async fn send_codex_json<S>(
    ws: &mut S,
    payload: &Value,
    wait: Duration,
    secrets: &[&str],
) -> Result<(), ChatProviderError>
where
    S: SinkExt<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    timeout(wait, ws.send(Message::Text(payload.to_string().into())))
        .await
        .map_err(|_| ChatProviderError::Unavailable {
            reason: "timed out sending message to codex app-server".to_string(),
            retryable: true,
        })?
        .map_err(|err| ChatProviderError::Unavailable {
            reason: redact_secrets(&err.to_string(), secrets),
            retryable: true,
        })
}

pub(in crate::runtime::chat_provider) fn build_codex_mcp_config(
    cfg: &CodexAdapterConfig,
    bridge: &McpBridgeConfig,
    effective_autonomy: ChatAutonomyMode,
) -> Value {
    let mut env_obj = serde_json::Map::new();
    for (k, v) in &bridge.extra_env {
        if !k.eq_ignore_ascii_case("DISPATCH_MCP_BIN")
            && !k.eq_ignore_ascii_case("DISPATCH_MCP_URL")
            && !k.eq_ignore_ascii_case("DISPATCH_SERVER_URL")
            && !k.eq_ignore_ascii_case("DISPATCH_WORKER_TOKEN")
            && !k.eq_ignore_ascii_case("DISPATCH_WORKER_TOKEN_FILE")
        {
            env_obj.insert(k.clone(), Value::String(v.clone()));
        }
    }
    env_obj.insert(
        "DISPATCH_SERVER_URL".to_string(),
        Value::String(bridge.endpoint_url.clone()),
    );
    env_obj.insert(
        "DISPATCH_WORKER_TOKEN".to_string(),
        Value::String(bridge.worker_token.expose().to_string()),
    );

    let enabled_tools = if bridge.comms_room_scoped {
        ALLOWED_COMMS_ROOM_MCP_TOOLS
    } else {
        ALLOWED_DISPATCH_CHAT_MCP_TOOLS
    };
    let auto_approve_tools = if bridge.comms_room_scoped {
        comms_room_scoped_bridge_room_id(bridge).is_some()
    } else {
        effective_autonomy != ChatAutonomyMode::PlanReadOnly
    };

    let mut dispatch_server = serde_json::Map::new();
    dispatch_server.insert(
        "command".to_string(),
        Value::String(cfg.mcp_bin.trim().to_string()),
    );
    dispatch_server.insert("args".to_string(), json!([]));
    dispatch_server.insert("env".to_string(), Value::Object(env_obj));
    dispatch_server.insert("enabled_tools".to_string(), json!(enabled_tools));
    dispatch_server.insert(
        "default_tools_approval_mode".to_string(),
        Value::String(
            if auto_approve_tools {
                "approve"
            } else {
                "prompt"
            }
            .to_string(),
        ),
    );

    json!({
        "mcp_servers": {
            "dispatch": Value::Object(dispatch_server),
        }
    })
}

/// First-class Codex `app-server` v2 WebSocket chat provider supporting streaming, session resume
/// (`thread/resume`), scoped stdio MCP bridge config, mid-turn `turn/steer`, and `turn/interrupt`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) enum CodexServiceTierPreference {
    #[default]
    Unset,
    Standard,
    Priority,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct ParsedCodexModelRequest<'a> {
    pub(super) configured_model: Option<&'a str>,
    pub(super) base_model: Option<&'a str>,
    pub(super) effort: Option<&'a str>,
    pub(super) service_tier: CodexServiceTierPreference,
    pub(super) model_context_window: Option<u64>,
}

fn parse_context_window_param(raw: &str) -> Option<u64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(n) = trimmed.parse::<u64>() {
        return (n > 0).then_some(n);
    }
    let lower = trimmed.to_ascii_lowercase();
    let (num_str, multiplier) = if let Some(prefix) = lower.strip_suffix('k') {
        (prefix, 1_000.0_f64)
    } else {
        let prefix = lower.strip_suffix('m')?;
        (prefix, 1_000_000.0_f64)
    };
    let num: f64 = num_str.parse().ok()?;
    if !num.is_finite() || num <= 0.0 {
        return None;
    }
    let scaled = (num * multiplier).round();
    if !scaled.is_finite() || scaled <= 0.0 || scaled > (u64::MAX as f64) {
        return None;
    }
    Some(scaled as u64)
}

pub(super) fn parse_codex_model_request(raw: Option<&str>) -> ParsedCodexModelRequest<'_> {
    let Some(trimmed) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return ParsedCodexModelRequest::default();
    };
    let (base_id, params) = crate::hosts::parse_parameterized_model_id(trimmed);
    let mut out = ParsedCodexModelRequest {
        configured_model: Some(trimmed),
        base_model: Some(base_id),
        ..Default::default()
    };
    for (k, v) in params {
        let dim = crate::hosts::canonical_model_param_dimension(k);
        match dim.as_str() {
            "effort" => {
                out.effort = Some(v);
            }
            "fast" => {
                let norm = crate::hosts::canonical_model_param_value("fast", v);
                if norm == "true" {
                    out.service_tier = CodexServiceTierPreference::Priority;
                } else if norm == "false" {
                    out.service_tier = CodexServiceTierPreference::Standard;
                }
            }
            "context" => {
                out.model_context_window = parse_context_window_param(v);
            }
            _ => {}
        }
    }
    out
}

pub(super) fn is_codex_context_compaction_item(params: &Value) -> bool {
    params
        .get("item")
        .and_then(|i| i.get("type"))
        .and_then(Value::as_str)
        .is_some_and(|t| {
            t.eq_ignore_ascii_case("contextCompaction")
                || t.eq_ignore_ascii_case("context_compaction")
        })
}

pub(super) fn extract_codex_notif_turn_id(params: &Value) -> Option<String> {
    params
        .get("turn")
        .and_then(|t| t.get("id"))
        .or_else(|| params.get("turnId"))
        .or_else(|| params.get("turn_id"))
        .or_else(|| {
            params
                .get("item")
                .and_then(|i| i.get("turnId").or_else(|| i.get("turn_id")))
        })
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

pub(in crate::runtime::chat_provider) fn is_codex_handle_expired_error(err: &Value) -> bool {
    let code = err.get("code").and_then(Value::as_i64);
    if code == Some(-32601) {
        return false;
    }
    let msg = err
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let lower = msg.to_ascii_lowercase();
    if lower.contains("method not found") {
        return false;
    }
    let data_str = err
        .get("data")
        .map(|d| d.to_string().to_ascii_lowercase())
        .unwrap_or_default();
    if data_str.contains("thread_not_found")
        || data_str.contains("threadnotfound")
        || data_str.contains("session_not_found")
        || data_str.contains("sessionnotfound")
    {
        return true;
    }
    let has_handle_subject = lower.contains("thread")
        || lower.contains("session")
        || lower.contains("conversation")
        || lower.contains("rollout");
    if matches!(code, Some(-32002 | -32001)) && (lower.is_empty() || has_handle_subject) {
        return true;
    }
    if lower.contains("no rollout found") {
        return true;
    }
    let has_missing_or_expired_reason = lower.contains("not found")
        || lower.contains("expired")
        || lower.contains("unknown")
        || lower.contains("invalid")
        || lower.contains("missing")
        || lower.contains("no such")
        || lower.contains("does not exist");
    has_handle_subject && has_missing_or_expired_reason
}

pub(super) async fn read_codex_compact_rpc_response<S>(
    ws: &mut S,
    expected_id: u64,
    wait: Duration,
    secrets: &[&str],
    allow_handle_expired: bool,
) -> Result<Value, ChatProviderError>
where
    S: StreamExt<Item = Result<Message, tokio_tungstenite::tungstenite::Error>>
        + SinkExt<Message, Error = tokio_tungstenite::tungstenite::Error>
        + Unpin,
{
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(ChatProviderError::Unavailable {
                reason: "codex RPC timed out".to_string(),
                retryable: true,
            });
        }
        match timeout(remaining, ws.next()).await {
            Err(_) => {
                return Err(ChatProviderError::Unavailable {
                    reason: "codex RPC timed out".to_string(),
                    retryable: true,
                });
            }
            Ok(Some(Ok(Message::Ping(payload)))) => {
                let _ = timeout(
                    Duration::from_secs(2).min(remaining),
                    ws.send(Message::Pong(payload)),
                )
                .await;
            }
            Ok(Some(Ok(Message::Close(_)))) | Ok(None) => {
                return Err(ChatProviderError::Unavailable {
                    reason: "codex websocket closed unexpectedly".to_string(),
                    retryable: true,
                });
            }
            Ok(Some(Ok(Message::Text(text)))) => {
                let Ok(val) = serde_json::from_str::<Value>(&text) else {
                    continue;
                };
                if val.get("method").is_some() {
                    // Fail closed immediately on any unexpected server-to-client RPC request
                    // during handshake so an upstream server awaiting a reply never stalls.
                    if let Some(rpc_req_id) = val.get("id").filter(|v| !v.is_null()) {
                        let reply = json!({
                            "jsonrpc": "2.0",
                            "id": rpc_req_id,
                            "error": {
                                "code": -32601,
                                "message": "server-to-client requests are declined during context compaction"
                            }
                        });
                        send_codex_json(ws, &reply, remaining, secrets).await?;
                    }
                    continue;
                }
                if val.get("id").and_then(Value::as_u64) != Some(expected_id) {
                    continue;
                }
                if let Some(err) = val.get("error") {
                    let msg = err
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("codex RPC error");
                    if allow_handle_expired && is_codex_handle_expired_error(err) {
                        return Err(ChatProviderError::HandleExpired {
                            reason: redact_secrets(msg, secrets),
                        });
                    }
                    return Err(ChatProviderError::Unavailable {
                        reason: redact_secrets(msg, secrets),
                        retryable: true,
                    });
                }
                return Ok(val.get("result").cloned().unwrap_or_else(|| json!({})));
            }
            Ok(Some(Ok(_))) => continue,
            Ok(Some(Err(err))) => {
                return Err(ChatProviderError::Unavailable {
                    reason: redact_secrets(&err.to_string(), secrets),
                    retryable: true,
                });
            }
        }
    }
}

pub(super) async fn read_codex_rpc_response<S>(
    ws: &mut S,
    expected_id: u64,
    wait: Duration,
    secrets: &[&str],
    allow_handle_expired: bool,
) -> Result<Value, ChatProviderError>
where
    S: StreamExt<Item = Result<Message, tokio_tungstenite::tungstenite::Error>> + Unpin,
{
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(ChatProviderError::Unavailable {
                reason: "codex RPC timed out".to_string(),
                retryable: true,
            });
        }
        match timeout(remaining, ws.next()).await {
            Err(_) => {
                return Err(ChatProviderError::Unavailable {
                    reason: "codex RPC timed out".to_string(),
                    retryable: true,
                });
            }
            Ok(Some(Ok(Message::Text(text)))) => {
                let Ok(val) = serde_json::from_str::<Value>(&text) else {
                    continue;
                };
                if val.get("method").is_some()
                    || val.get("id").and_then(Value::as_u64) != Some(expected_id)
                {
                    continue;
                }
                if let Some(err) = val.get("error") {
                    let msg = err
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("codex RPC error");
                    if allow_handle_expired && is_codex_handle_expired_error(err) {
                        return Err(ChatProviderError::HandleExpired {
                            reason: redact_secrets(msg, secrets),
                        });
                    }
                    return Err(ChatProviderError::Unavailable {
                        reason: redact_secrets(msg, secrets),
                        retryable: true,
                    });
                }
                return Ok(val.get("result").cloned().unwrap_or_else(|| json!({})));
            }
            Ok(Some(Ok(_))) => continue,
            Ok(Some(Err(err))) => {
                return Err(ChatProviderError::Unavailable {
                    reason: redact_secrets(&err.to_string(), secrets),
                    retryable: true,
                });
            }
            Ok(None) => {
                return Err(ChatProviderError::Unavailable {
                    reason: "codex websocket closed unexpectedly".to_string(),
                    retryable: true,
                });
            }
        }
    }
}
