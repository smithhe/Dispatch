//! Worker launch environment, process IDs, MCP configuration, and ACP handshake waits.

use std::sync::atomic::Ordering;
use std::sync::mpsc::{self, Receiver};
use std::time::{Duration, Instant};

use dispatch_core::{ExecutionId, RuntimeKind};
use rand::RngCore as _;
use serde_json::{Value, json};
use zeroize::Zeroizing;

use super::managed::ManagedEntry;
use super::process::{UnreapedGroupProbe, can_reap_unreaped_leader};
use super::protocol::PromptTurnOutcome;
use super::stdio::MAX_DRAIN_LINE_BYTES;
use crate::runtime::redact_secrets;
use crate::runtime::types::RuntimeError;

/// Explicit allowlist of non-secret environment variables inherited by worker processes when
/// spawning via [`StdAcpProcessTransport`](super::transport::StdAcpProcessTransport) after `Command::env_clear()`.
pub(super) const SAFE_INHERITED_ENV_ALLOWLIST: &[&str] = &[
    "PATH",
    "HOME",
    "USER",
    "LANG",
    "LC_ALL",
    "TERM",
    "TMPDIR",
    "XDG_CONFIG_HOME",
    "XDG_CACHE_HOME",
    "XDG_RUNTIME_DIR",
];

/// Default timeout for the ACP `initialize` + `session/new` stdio handshake during spawn.
pub(super) const DEFAULT_ACP_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);

const ACP_HANDSHAKE_POLL_INTERVAL: Duration = Duration::from_millis(25);

pub(super) fn generate_unique_process_id(execution_id: &ExecutionId) -> String {
    let mut nonce = [0u8; 12];
    rand::rng().fill_bytes(&mut nonce);
    let mut hex = String::with_capacity(24);
    for byte in nonce {
        hex.push_str(&format!("{byte:02x}"));
    }
    let exec_prefix: String = execution_id.as_str().chars().take(64).collect();
    format!("agy-{exec_prefix}-{hex}")
}

/// Builds an ACP stdio `mcpServers` entry launching `mcp_bin` (since `dispatch-server`
/// exposes REST APIs and MCP is served over stdio via the `dispatch-mcp` binary).
pub(super) fn build_acp_mcp_servers(env: &[(String, Zeroizing<String>)], mcp_bin: &str) -> Value {
    let mut server_url: Option<&str> = None;
    let mut worker_token: Option<&str> = None;
    let mut extra_pairs: Vec<(&str, &str)> = Vec::new();

    for (k, v) in env {
        if k.eq_ignore_ascii_case("DISPATCH_MCP_URL") {
            if !v.is_empty() {
                server_url = Some(v.as_str());
            }
        } else if k.eq_ignore_ascii_case("DISPATCH_WORKER_TOKEN") {
            if !v.is_empty() {
                worker_token = Some(v.as_str());
            }
        } else if k.eq_ignore_ascii_case("DISPATCH_MCP_BIN")
            || k.eq_ignore_ascii_case("DISPATCH_SERVER_URL")
            || k.eq_ignore_ascii_case("DISPATCH_WORKER_TOKEN_FILE")
        {
            // Never allow untrusted launch env pairs to override the MCP binary path,
            // authoritative Dispatch server URL, or token file source.
        } else {
            extra_pairs.push((k.as_str(), v.as_str()));
        }
    }
    let Some(endpoint_url) = server_url else {
        return json!([]);
    };
    let resolved_bin = {
        let trimmed = mcp_bin.trim();
        if trimmed.is_empty() {
            "dispatch-mcp"
        } else {
            trimmed
        }
    };
    let mut env_entries: Vec<Value> = extra_pairs
        .into_iter()
        .map(|(name, value)| json!({ "name": name, "value": value }))
        .collect();
    env_entries.push(json!({
        "name": "DISPATCH_SERVER_URL",
        "value": endpoint_url,
    }));
    if let Some(tok) = worker_token {
        env_entries.push(json!({
            "name": "DISPATCH_WORKER_TOKEN",
            "value": tok,
        }));
    }
    json!([
        {
            "name": "dispatch",
            "command": resolved_bin,
            "args": [],
            "env": env_entries,
        }
    ])
}

pub(super) fn wait_for_acp_response(
    rx: &Receiver<Value>,
    entry: &ManagedEntry,
    expected_id: u64,
    operation: &'static str,
    deadline: Instant,
    secret_refs: &[&str],
) -> Result<Value, RuntimeError> {
    loop {
        let now = Instant::now();
        if now >= deadline {
            return Err(RuntimeError::Timeout {
                runtime: RuntimeKind::Antigravity,
                operation,
            });
        }
        let wait_slice = deadline
            .saturating_duration_since(now)
            .min(ACP_HANDSHAKE_POLL_INTERVAL);
        match rx.recv_timeout(wait_slice) {
            Ok(msg) => {
                if msg.get("id").and_then(Value::as_u64) != Some(expected_id) {
                    continue;
                }
                if let Some(err_val) = msg.get("error").filter(|v| !v.is_null()) {
                    let raw = err_val
                        .get("message")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                        .unwrap_or_else(|| err_val.to_string());
                    return Err(RuntimeError::Protocol {
                        runtime: RuntimeKind::Antigravity,
                        message: format!(
                            "acp `{operation}` returned error: {}",
                            redact_secrets(&raw, secret_refs)
                        ),
                    });
                }
                if let Some(result) = msg.get("result") {
                    return Ok(result.clone());
                }
                return Err(RuntimeError::Protocol {
                    runtime: RuntimeKind::Antigravity,
                    message: format!("acp `{operation}` response missing result field"),
                });
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                if let Some(PromptTurnOutcome::Failed { reason }) = entry
                    .prompt_outcome
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone()
                {
                    return Err(RuntimeError::Protocol {
                        runtime: RuntimeKind::Antigravity,
                        message: reason,
                    });
                }
                let mut child = entry.child.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(status) = child.reaped_status() {
                    return Err(RuntimeError::Transport {
                        runtime: RuntimeKind::Antigravity,
                        message: format!(
                            "acp process exited with {status} before completing `{operation}`"
                        ),
                    });
                }
                let probe = entry.probe_unreaped_group_state();
                if can_reap_unreaped_leader(probe) {
                    if let Ok(Some(status)) = child.try_wait() {
                        return Err(RuntimeError::Transport {
                            runtime: RuntimeKind::Antigravity,
                            message: format!(
                                "acp process exited with {status} before completing `{operation}`"
                            ),
                        });
                    }
                } else if probe == UnreapedGroupProbe::LeaderZombieGroupAlive {
                    // Do not reap the leader while descendants linger so `abort_spawn` can
                    // safely `SIGKILL -pgid` while `pgid` remains POSIX-pinned.
                    return Err(RuntimeError::Transport {
                        runtime: RuntimeKind::Antigravity,
                        message: format!("acp process exited before completing `{operation}`"),
                    });
                }
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                if let Some(PromptTurnOutcome::Failed { reason }) = entry
                    .prompt_outcome
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone()
                {
                    return Err(RuntimeError::Protocol {
                        runtime: RuntimeKind::Antigravity,
                        message: reason,
                    });
                }
                if entry.saw_oversized_frame.load(Ordering::SeqCst) {
                    return Err(RuntimeError::Protocol {
                        runtime: RuntimeKind::Antigravity,
                        message: format!(
                            "acp stdout closed before completing `{operation}` after oversized stdout frame exceeded {MAX_DRAIN_LINE_BYTES} bytes"
                        ),
                    });
                }
                let exit_detail = {
                    let mut child = entry.child.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(status) = child.reaped_status() {
                        format!(" (exited with {status})")
                    } else if can_reap_unreaped_leader(entry.probe_unreaped_group_state()) {
                        match child.try_wait() {
                            Ok(Some(status)) => format!(" (exited with {status})"),
                            _ => String::new(),
                        }
                    } else {
                        String::new()
                    }
                };
                return Err(RuntimeError::Transport {
                    runtime: RuntimeKind::Antigravity,
                    message: format!(
                        "acp stdout closed before completing `{operation}`{exit_detail}"
                    ),
                });
            }
        }
    }
}
