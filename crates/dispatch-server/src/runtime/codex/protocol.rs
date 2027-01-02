//! Codex `app-server` v2 JSON-RPC wire payloads and thread/turn status mapping.

use dispatch_core::{RuntimeKind, TerminalOutcome};
use serde::Deserialize;
use serde_json::Value;

use super::super::redact_secrets;
use super::super::types::{RuntimeError, RuntimeSessionStatus, RuntimeStopVerification};

#[derive(Deserialize)]
pub(super) struct RpcErrorBody {
    pub(super) code: i64,
    pub(super) message: String,
}

#[derive(Deserialize)]
pub(super) struct CodexThreadEnvelope {
    pub(super) thread: CodexThreadWire,
}

#[derive(Deserialize)]
pub(super) struct CodexThreadWire {
    pub(super) id: String,
    pub(super) status: Option<CodexThreadStatusWire>,
    #[serde(default)]
    pub(super) turns: Vec<CodexTurnWire>,
}

#[derive(Deserialize)]
pub(super) struct CodexThreadStatusWire {
    #[serde(rename = "type")]
    pub(super) kind: String,
    #[serde(default)]
    pub(super) error: Option<Value>,
}

#[derive(Deserialize)]
pub(super) struct CodexTurnEnvelope {
    pub(super) turn: CodexTurnWire,
}

#[derive(Deserialize)]
pub(super) struct CodexTurnWire {
    pub(super) id: String,
    pub(super) status: String,
    #[serde(default)]
    pub(super) items: Vec<Value>,
    #[serde(default)]
    pub(super) error: Option<Value>,
}

pub(super) fn parse_thread_envelope(
    val: Value,
    secrets: &[&str],
) -> Result<CodexThreadWire, RuntimeError> {
    let env: CodexThreadEnvelope =
        serde_json::from_value(val).map_err(|err| RuntimeError::Protocol {
            runtime: RuntimeKind::Codex,
            message: redact_secrets(&format!("invalid codex thread payload: {err}"), secrets),
        })?;
    Ok(env.thread)
}

pub(super) fn latest_in_progress_turn_id(turns: &[CodexTurnWire]) -> Option<String> {
    turns
        .iter()
        .rev()
        .find(|t| t.status == "inProgress")
        .map(|t| t.id.clone())
}

fn extract_error_text(err: &Option<Value>, fallback: &str, secrets: &[&str]) -> String {
    let raw = match err {
        Some(Value::String(s)) if !s.trim().is_empty() => s.trim().to_string(),
        Some(Value::Object(map)) => map
            .get("message")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| fallback.to_string()),
        _ => fallback.to_string(),
    };
    redact_secrets(&raw, secrets)
}

pub(super) fn map_codex_turn_status(
    turn: &CodexTurnWire,
    secrets: &[&str],
) -> RuntimeSessionStatus {
    match turn.status.as_str() {
        "inProgress" => RuntimeSessionStatus::Running,
        "completed" => RuntimeSessionStatus::Succeeded { summary: None },
        "interrupted" => RuntimeSessionStatus::Cancelled {
            reason: Some("codex turn interrupted".to_string()),
        },
        "failed" => RuntimeSessionStatus::Failed {
            reason: extract_error_text(&turn.error, "codex turn failed", secrets),
        },
        other => RuntimeSessionStatus::Unknown {
            reason: format!(
                "unrecognized codex turn status `{}`",
                redact_secrets(other, secrets)
            ),
        },
    }
}

pub(super) fn map_codex_thread_status(
    thread: &CodexThreadWire,
    secrets: &[&str],
) -> RuntimeSessionStatus {
    let status_type = thread.status.as_ref().map(|s| s.kind.as_str());
    let latest_turn = thread.turns.last();

    // 1. Thread-level fatal errors take precedence over stale turn statuses.
    if status_type == Some("systemError") {
        let reason = thread
            .status
            .as_ref()
            .map(|s| extract_error_text(&s.error, "codex thread system error", secrets))
            .unwrap_or_else(|| "codex thread system error".to_string());
        return RuntimeSessionStatus::Failed { reason };
    }
    // 2. Active threads are running.
    if status_type == Some("active") {
        return RuntimeSessionStatus::Running;
    }
    // 3. Unloaded threads without a terminal latest turn report `Disconnected` so the supervisor
    //    triggers `reattach()` (`thread/resume`) instead of waiting out the stall timeout.
    if status_type == Some("notLoaded") && latest_turn.is_none_or(|t| t.status == "inProgress") {
        return RuntimeSessionStatus::Disconnected {
            reason: "codex thread is not loaded".to_string(),
        };
    }

    // 4. Fail closed on missing or unrecognized thread statuses before inspecting prior turns,
    //    matching `verify_thread_already_stopped`.
    if !matches!(status_type, Some("idle" | "notLoaded")) {
        return match status_type {
            Some(other) => RuntimeSessionStatus::Unknown {
                reason: format!(
                    "unrecognized codex thread status `{}`",
                    redact_secrets(other, secrets)
                ),
            },
            None => RuntimeSessionStatus::Unknown {
                reason: "codex thread payload missing status".to_string(),
            },
        };
    }

    if let Some(turn) = latest_turn {
        return map_codex_turn_status(turn, secrets);
    }

    RuntimeSessionStatus::Unknown {
        reason: "codex thread is idle with no turns".to_string(),
    }
}

pub(super) fn verify_thread_already_stopped(
    thread: &CodexThreadWire,
    secrets: &[&str],
) -> Option<RuntimeStopVerification> {
    let status_type = thread.status.as_ref().map(|s| s.kind.as_str());
    if status_type == Some("active") {
        return None;
    }
    if status_type == Some("systemError") {
        let detail = thread
            .status
            .as_ref()
            .map(|s| extract_error_text(&s.error, "codex thread system error", secrets));
        return Some(RuntimeStopVerification::AlreadyTerminal {
            outcome: TerminalOutcome::Failed,
            detail,
        });
    }
    if !matches!(status_type, Some("idle" | "notLoaded")) {
        return None;
    }
    let latest = thread.turns.last()?;
    match latest.status.as_str() {
        "interrupted" => Some(RuntimeStopVerification::ConfirmedStopped {
            detail: Some("codex turn interrupted".to_string()),
        }),
        "completed" => Some(RuntimeStopVerification::AlreadyTerminal {
            outcome: TerminalOutcome::Completed,
            detail: Some("codex turn already completed".to_string()),
        }),
        "failed" => Some(RuntimeStopVerification::AlreadyTerminal {
            outcome: TerminalOutcome::Failed,
            detail: Some(extract_error_text(
                &latest.error,
                "codex turn failed",
                secrets,
            )),
        }),
        _ => None,
    }
}
