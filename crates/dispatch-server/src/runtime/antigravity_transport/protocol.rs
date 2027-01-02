//! ACP request routing, heartbeat tracking, and prompt outcome classification.

use std::sync::mpsc::{Sender, SyncSender, TrySendError};
use std::sync::{Arc, Mutex as StdMutex};

use chrono::{DateTime, Utc};
use dispatch_core::TerminalOutcome;
use serde_json::{Value, json};
use zeroize::Zeroizing;

use super::types::{AcpPermissionPolicy, ProcessProbeState};
use crate::runtime::redact_secrets;
use crate::runtime::types::RuntimeClock;

pub(super) const ACP_INIT_RPC_ID: u64 = 1;
pub(super) const ACP_SESSION_NEW_RPC_ID: u64 = 2;
pub(super) const ACP_SESSION_PROMPT_RPC_ID: u64 = 3;

pub(super) type SharedHeartbeat = Arc<StdMutex<Option<(DateTime<Utc>, Option<String>)>>>;
pub(super) type SharedPromptOutcome = Arc<StdMutex<Option<PromptTurnOutcome>>>;
pub(super) type SharedStdinTx = Arc<StdMutex<Option<SyncSender<String>>>>;

/// Terminal outcome reported by the ACP `session/prompt` JSON-RPC response on stdio.
#[derive(Debug, Clone)]
pub(super) enum PromptTurnOutcome {
    Completed { summary: Option<String> },
    Cancelled { reason: Option<String> },
    Failed { reason: String },
}

impl PromptTurnOutcome {
    pub(super) fn tombstone_label(&self) -> &'static str {
        match self {
            Self::Completed { .. } => "exited_success",
            Self::Cancelled { .. } => "exited_cancelled",
            Self::Failed { .. } => "exited_failure",
        }
    }

    pub(super) fn terminal_outcome(&self) -> TerminalOutcome {
        match self {
            Self::Completed { .. } => TerminalOutcome::Completed,
            Self::Cancelled { .. } => TerminalOutcome::Cancelled,
            Self::Failed { .. } => TerminalOutcome::Failed,
        }
    }

    pub(super) fn detail(&self) -> Option<String> {
        match self {
            Self::Completed { summary } => summary.clone(),
            Self::Cancelled { reason } => reason.clone(),
            Self::Failed { reason } => Some(reason.clone()),
        }
    }

    pub(super) fn into_probe_state(self) -> ProcessProbeState {
        match self {
            Self::Completed { summary } => ProcessProbeState::ExitedSuccess { summary },
            Self::Cancelled { reason } => ProcessProbeState::ExitedCancelled { reason },
            Self::Failed { reason } => ProcessProbeState::ExitedFailure { reason },
        }
    }

    /// Normalizes an ACP prompt outcome observed after graceful cancellation was requested:
    /// natural in-flight `Completed` (`end_turn`) is preserved, while `Cancelled` and
    /// cancel-induced `Failed` outcomes normalize to `Cancelled`.
    pub(super) fn normalize_after_cancel(self, fallback_reason: impl Into<String>) -> Self {
        match self {
            completed @ Self::Completed { .. } => completed,
            Self::Cancelled { reason } => Self::Cancelled {
                reason: reason.or_else(|| Some(fallback_reason.into())),
            },
            Self::Failed { .. } => Self::Cancelled {
                reason: Some(fallback_reason.into()),
            },
        }
    }
}

fn build_acp_permission_response(id: &Value, params: &Value, policy: AcpPermissionPolicy) -> Value {
    let preferred_kinds: &[&str] = match policy {
        AcpPermissionPolicy::Reject => &["reject_once", "reject_always"],
        AcpPermissionPolicy::AllowOnce => &["allow_once", "allow_always"],
    };
    let selected_id = params
        .get("options")
        .and_then(Value::as_array)
        .and_then(|opts| {
            preferred_kinds.iter().find_map(|wanted| {
                opts.iter().find_map(|opt| {
                    let kind = opt.get("kind").and_then(Value::as_str)?;
                    if kind == *wanted {
                        opt.get("optionId")
                            .and_then(Value::as_str)
                            .map(str::to_string)
                    } else {
                        None
                    }
                })
            })
        });
    let outcome = match selected_id {
        Some(option_id) => json!({
            "outcome": "selected",
            "optionId": option_id,
        }),
        None => json!({ "outcome": "cancelled" }),
    };
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": { "outcome": outcome },
    })
}

/// Returns `true` when the processed line dispatched the `ACP_SESSION_NEW_RPC_ID` handshake
/// response.
#[allow(clippy::too_many_arguments)]
pub(super) fn process_acp_stdout_line(
    raw_line: &[u8],
    handshake_tx: &Sender<Value>,
    stdin_reply_tx: &SharedStdinTx,
    permission_policy: AcpPermissionPolicy,
    last_heartbeat: &SharedHeartbeat,
    prompt_outcome: &SharedPromptOutcome,
    clock: &Arc<dyn RuntimeClock>,
    secret_values: &[Zeroizing<String>],
) -> bool {
    let Ok(line) = std::str::from_utf8(raw_line) else {
        return false;
    };
    let Ok(parsed) = serde_json::from_str::<Value>(line.trim()) else {
        return false;
    };

    let secret_refs: Vec<&str> = secret_values.iter().map(|s| s.as_str()).collect();

    // 1. JSON-RPC responses (no `"method"` field) for `initialize`, `session/new`, and `session/prompt`.
    if parsed.get("method").is_none()
        && let Some(id) = parsed.get("id").and_then(Value::as_u64)
    {
        match id {
            ACP_INIT_RPC_ID | ACP_SESSION_NEW_RPC_ID => {
                let _ = handshake_tx.send(parsed);
                return id == ACP_SESSION_NEW_RPC_ID;
            }
            ACP_SESSION_PROMPT_RPC_ID => {
                let outcome = parse_acp_prompt_response(&parsed, &secret_refs);
                let mut guard = prompt_outcome.lock().unwrap_or_else(|e| e.into_inner());
                if guard.is_none() {
                    *guard = Some(outcome);
                }
                return false;
            }
            _ => {}
        }
    }

    let method = parsed.get("method").and_then(Value::as_str);

    // 2. Agent-initiated JSON-RPC requests (both `"method"` AND non-null `"id"`): always answer
    //    promptly so the ACP agent never deadlocks waiting on permission or tool callbacks. If the
    //    stdin queue is full or closed, record a terminal failure (first-writer-wins) so the next
    //    status probe tears down the wedged session cleanly instead of hanging silently.
    if let (Some(req_method), Some(req_id)) = (method, parsed.get("id").filter(|v| !v.is_null())) {
        let reply = if req_method == "session/request_permission" {
            build_acp_permission_response(
                req_id,
                parsed.get("params").unwrap_or(&Value::Null),
                permission_policy,
            )
        } else {
            json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {
                    "code": -32601,
                    "message": format!("method not supported by dispatch acp client: {req_method}"),
                }
            })
        };
        let send_err = {
            let guard = stdin_reply_tx.lock().unwrap_or_else(|e| e.into_inner());
            match guard.as_ref() {
                Some(tx) => match tx.try_send(reply.to_string()) {
                    Ok(()) => None,
                    Err(TrySendError::Full(_)) => Some("worker stdin queue is full"),
                    Err(TrySendError::Disconnected(_)) => Some("worker stdin writer exited"),
                },
                None => Some("worker stdin is closed"),
            }
        };
        if let Some(reason) = send_err {
            let safe_method: String = redact_secrets(req_method, &secret_refs)
                .chars()
                .take(128)
                .collect();
            let mut outcome_guard = prompt_outcome.lock().unwrap_or_else(|e| e.into_inner());
            if outcome_guard.is_none() {
                *outcome_guard = Some(PromptTurnOutcome::Failed {
                    reason: format!("failed to deliver acp reply for `{safe_method}`: {reason}"),
                });
            }
        }
        return false;
    }

    // 3. Notifications / liveness heartbeats.
    let is_heartbeat = matches!(
        method,
        Some("session/update" | "session/heartbeat" | "heartbeat" | "session/progress")
    ) || matches!(
        parsed.get("state").and_then(Value::as_str),
        Some("heartbeat")
    );
    if is_heartbeat {
        let detail = parsed
            .pointer("/params/update/sessionUpdate")
            .or_else(|| parsed.pointer("/params/detail"))
            .or_else(|| parsed.get("detail"))
            .and_then(Value::as_str)
            .map(|s| redact_secrets(s, &secret_refs).chars().take(256).collect());
        *last_heartbeat.lock().unwrap_or_else(|e| e.into_inner()) = Some((clock.now_utc(), detail));
    }
    false
}

pub(super) fn parse_acp_prompt_response(parsed: &Value, secret_refs: &[&str]) -> PromptTurnOutcome {
    if let Some(err_val) = parsed.get("error").filter(|v| !v.is_null()) {
        let raw_msg = err_val
            .get("message")
            .and_then(Value::as_str)
            .map(str::to_string)
            .unwrap_or_else(|| err_val.to_string());
        let clean: String = redact_secrets(&raw_msg, secret_refs)
            .chars()
            .take(256)
            .collect();
        return PromptTurnOutcome::Failed {
            reason: format!("acp session/prompt error: {clean}"),
        };
    }

    let Some(result_obj) = parsed.get("result").and_then(Value::as_object) else {
        return PromptTurnOutcome::Failed {
            reason: "acp session/prompt response missing result object".to_string(),
        };
    };

    match result_obj.get("stopReason").and_then(Value::as_str) {
        Some("end_turn") => PromptTurnOutcome::Completed {
            summary: Some("acp prompt finished (end_turn)".to_string()),
        },
        Some("cancelled") => PromptTurnOutcome::Cancelled {
            reason: Some("acp session cancelled".to_string()),
        },
        Some("refusal") => PromptTurnOutcome::Failed {
            reason: "acp session refused prompt".to_string(),
        },
        Some(limit @ ("max_tokens" | "max_turn_requests")) => PromptTurnOutcome::Failed {
            reason: format!("acp session stopped due to limit ({limit})"),
        },
        Some(other) => {
            let clean: String = redact_secrets(other, secret_refs)
                .chars()
                .take(128)
                .collect();
            PromptTurnOutcome::Failed {
                reason: format!("acp session returned unexpected stopReason `{clean}`"),
            }
        }
        None => PromptTurnOutcome::Failed {
            reason: "acp session/prompt result missing stopReason".to_string(),
        },
    }
}
