//! ACP session handshake parsing, model/mode extraction, error classification, and frame reader.

use dispatch_core::RuntimeKind;
use serde_json::{Value, json};
use tokio::sync::watch;
use tokio::time::timeout;

use super::super::normalization::{extract_acp_usage_update, sanitize_provider_text};
use super::super::permissions::build_acp_chat_permission_response;
use super::super::types::ChatProviderError;
use super::transport::AcpChatConnection;

#[derive(Default)]
pub(super) struct AcpHandshakeObservations {
    pub(super) observed_model: Option<String>,
    pub(super) observed_mode: Option<String>,
    pub(super) observed_usage: Option<(u64, u64)>,
}

pub(super) fn acp_init_advertises_auth_method(init_result: &Value, method_id: &str) -> bool {
    init_result
        .get("authMethods")
        .or_else(|| init_result.get("auth_methods"))
        .and_then(Value::as_array)
        .is_some_and(|methods| {
            methods.iter().any(|entry| {
                entry
                    .get("id")
                    .or_else(|| entry.get("methodId"))
                    .and_then(Value::as_str)
                    == Some(method_id)
            })
        })
}

pub(super) fn extract_acp_model_from_config_options(val: &Value) -> (Option<String>, bool) {
    let options = val
        .get("configOptions")
        .or_else(|| val.get("config_options"))
        .and_then(Value::as_array)
        .or_else(|| val.as_array());
    let Some(options) = options else {
        return (None, false);
    };
    for opt in options {
        let is_model = opt
            .get("id")
            .or_else(|| opt.get("configId"))
            .and_then(Value::as_str)
            == Some("model");
        if is_model {
            let current = opt
                .get("currentValue")
                .or_else(|| opt.get("current_value"))
                .or_else(|| opt.get("value"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            return (current, true);
        }
    }
    (None, false)
}

pub(super) fn extract_acp_session_model_info(session_res: &Value) -> (Option<String>, bool) {
    let models_current = session_res
        .pointer("/models/currentModelId")
        .or_else(|| session_res.pointer("/models/current_model_id"))
        .or_else(|| session_res.get("currentModelId"))
        .or_else(|| session_res.get("current_model_id"))
        .or_else(|| session_res.get("modelId"))
        .or_else(|| session_res.get("model_id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let (cfg_model, supports_cfg) = extract_acp_model_from_config_options(session_res);
    (models_current.or(cfg_model), supports_cfg)
}

pub(super) fn extract_acp_update_model(update: &Value) -> Option<String> {
    let kind = update.get("sessionUpdate").and_then(Value::as_str)?;
    match kind {
        "current_model_update" | "model_update" => update
            .get("modelId")
            .or_else(|| update.get("model_id"))
            .or_else(|| update.get("currentModelId"))
            .or_else(|| update.get("current_model_id"))
            .or_else(|| update.get("model"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string),
        "config_option_update" => {
            let is_direct_model = update
                .get("id")
                .or_else(|| update.get("configId"))
                .and_then(Value::as_str)
                == Some("model");
            if is_direct_model {
                update
                    .get("currentValue")
                    .or_else(|| update.get("current_value"))
                    .or_else(|| update.get("value"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
            } else {
                extract_acp_model_from_config_options(update).0
            }
        }
        _ => None,
    }
}

fn collect_acp_config_option_values(opt: &Value, out: &mut Vec<String>) {
    let Some(entries) = opt.get("options").and_then(Value::as_array) else {
        return;
    };
    for entry in entries {
        if let Some(val) = entry
            .get("value")
            .or_else(|| entry.get("id"))
            .or_else(|| entry.get("modeId"))
            .or_else(|| entry.get("mode_id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            && !out.iter().any(|existing| existing == val)
        {
            out.push(val.to_string());
        }
        if entry.get("options").and_then(Value::as_array).is_some() {
            collect_acp_config_option_values(entry, out);
        }
    }
}

pub(super) fn extract_acp_mode_from_config_options(
    val: &Value,
) -> (Option<String>, Vec<String>, bool) {
    let options = val
        .get("configOptions")
        .or_else(|| val.get("config_options"))
        .and_then(Value::as_array)
        .or_else(|| val.as_array());
    let Some(options) = options else {
        return (None, Vec::new(), false);
    };
    for opt in options {
        let is_mode = opt
            .get("id")
            .or_else(|| opt.get("configId"))
            .and_then(Value::as_str)
            == Some("mode");
        if is_mode {
            let current = opt
                .get("currentValue")
                .or_else(|| opt.get("current_value"))
                .or_else(|| opt.get("value"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            let mut available = Vec::new();
            collect_acp_config_option_values(opt, &mut available);
            return (current, available, true);
        }
    }
    (None, Vec::new(), false)
}

pub(super) fn extract_acp_session_mode_info(
    session_res: &Value,
) -> (Option<String>, Vec<String>, bool) {
    let modes_current = session_res
        .pointer("/modes/currentModeId")
        .or_else(|| session_res.pointer("/modes/current_mode_id"))
        .or_else(|| session_res.get("currentModeId"))
        .or_else(|| session_res.get("current_mode_id"))
        .or_else(|| session_res.get("modeId"))
        .or_else(|| session_res.get("mode_id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let mut available_modes = Vec::new();
    let advertised = session_res
        .pointer("/modes/availableModes")
        .or_else(|| session_res.pointer("/modes/available_modes"))
        .or_else(|| session_res.get("availableModes"))
        .or_else(|| session_res.get("available_modes"))
        .and_then(Value::as_array);
    if let Some(entries) = advertised {
        for entry in entries {
            let mode_id = entry
                .as_str()
                .or_else(|| {
                    entry
                        .get("id")
                        .or_else(|| entry.get("modeId"))
                        .or_else(|| entry.get("mode_id"))
                        .or_else(|| entry.get("value"))
                        .and_then(Value::as_str)
                })
                .map(str::trim)
                .filter(|s| !s.is_empty());
            if let Some(mode_id) = mode_id
                && !available_modes.iter().any(|existing| existing == mode_id)
            {
                available_modes.push(mode_id.to_string());
            }
        }
    }

    let (cfg_mode, cfg_available, supports_cfg) = extract_acp_mode_from_config_options(session_res);
    for mode_id in cfg_available {
        if !available_modes.iter().any(|existing| existing == &mode_id) {
            available_modes.push(mode_id);
        }
    }
    (modes_current.or(cfg_mode), available_modes, supports_cfg)
}

pub(super) fn extract_acp_update_mode(update: &Value) -> Option<String> {
    let kind = update.get("sessionUpdate").and_then(Value::as_str)?;
    match kind {
        "current_mode_update" | "mode_update" => update
            .get("currentModeId")
            .or_else(|| update.get("current_mode_id"))
            .or_else(|| update.get("modeId"))
            .or_else(|| update.get("mode_id"))
            .or_else(|| update.get("mode"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string),
        "config_option_update" => {
            let is_direct_mode = update
                .get("id")
                .or_else(|| update.get("configId"))
                .and_then(Value::as_str)
                == Some("mode");
            if is_direct_mode {
                update
                    .get("currentValue")
                    .or_else(|| update.get("current_value"))
                    .or_else(|| update.get("value"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
            } else {
                extract_acp_mode_from_config_options(update).0
            }
        }
        _ => None,
    }
}

/// Honest ACP `clientCapabilities`: Dispatch returns `-32601` for client-side `fs/*` and
/// `terminal/*` RPCs and enforces autonomy via `cwd`, `mcpServers`, and `session/request_permission`.
/// For Cursor ACP, advertises `_meta.parameterizedModelPicker = true` so base model selection and
/// per-option `session/set_config_option` calls are supported.
pub(super) fn build_acp_chat_client_capabilities(runtime_kind: RuntimeKind) -> Value {
    if runtime_kind == RuntimeKind::CursorCloud {
        json!({
            "fs": {
                "readTextFile": false,
                "writeTextFile": false,
            },
            "terminal": false,
            "_meta": {
                "parameterizedModelPicker": true,
            },
        })
    } else {
        json!({
            "fs": {
                "readTextFile": false,
                "writeTextFile": false,
            },
            "terminal": false,
        })
    }
}

fn is_acp_session_expired_error(code: Option<i64>, message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    matches!(code, Some(-32601 | -32002 | -32001))
        || lower.contains("not found")
        || lower.contains("expired")
        || lower.contains("unknown session")
        || lower.contains("does not exist")
        || lower.contains("invalid session")
        || lower.contains("no such session")
        || lower.contains("unsupported")
}

pub(in crate::runtime::chat_provider) fn is_acp_set_model_session_expired_error(
    code: Option<i64>,
    message: &str,
) -> bool {
    if matches!(code, Some(-32601 | -32602)) {
        return false;
    }
    let lower = message.trim().to_ascii_lowercase();
    if lower.contains("unknown session")
        || lower.contains("session not found")
        || lower.contains("session expired")
        || lower.contains("no such session")
        || lower.contains("invalid session")
        || lower.contains("session does not exist")
        || lower.contains("expired session")
    {
        return true;
    }
    if matches!(code, Some(-32001 | -32002)) {
        return lower.is_empty() || (lower.contains("session") && !lower.contains("auth"));
    }
    false
}

pub(in crate::runtime::chat_provider) fn is_acp_model_rejection_error(
    code: Option<i64>,
    message: &str,
) -> bool {
    if code == Some(-32603) || is_acp_set_model_session_expired_error(code, message) {
        return false;
    }
    if code == Some(-32602) {
        return true;
    }
    let lower = message.to_ascii_lowercase();
    if lower.contains("invalid model")
        || lower.contains("unknown model")
        || lower.contains("unsupported model")
        || lower.contains("model not found")
        || lower.contains("model not allowed")
        || lower.contains("unrecognized model")
        || lower.contains("invalid config")
        || lower.contains("invalid option")
        || lower.contains("invalid value")
        || lower.contains("unsupported option")
        || lower.contains("unknown option")
    {
        return true;
    }
    lower.contains("model")
        && (lower.contains("invalid")
            || lower.contains("unsupported")
            || lower.contains("unknown")
            || lower.contains("not found")
            || lower.contains("not allowed")
            || lower.contains("unrecognized")
            || lower.contains("rejected")
            || lower.contains("disallowed")
            || lower.contains("no such"))
}

pub(in crate::runtime::chat_provider) fn classify_acp_set_model_error(
    diagnostic_label: &str,
    requested: &str,
    resumed_session: bool,
    code: Option<i64>,
    message: &str,
    secrets: &[&str],
) -> ChatProviderError {
    let safe_msg = sanitize_provider_text(message, secrets);
    if resumed_session && is_acp_set_model_session_expired_error(code, &safe_msg) {
        return ChatProviderError::HandleExpired { reason: safe_msg };
    }
    if is_acp_model_rejection_error(code, &safe_msg) {
        return ChatProviderError::Unavailable {
            reason: format!(
                "{diagnostic_label} ACP rejected requested model `{}`: {safe_msg}. Choose an available model in Agent Settings.",
                sanitize_provider_text(requested, secrets),
            ),
            retryable: false,
        };
    }
    ChatProviderError::Unavailable {
        reason: format!("{diagnostic_label} ACP `session/set_model` error: {safe_msg}"),
        retryable: true,
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn read_acp_handshake_response_raw(
    conn: &mut dyn AcpChatConnection,
    diagnostic_label: &'static str,
    expected_id: u64,
    operation: &'static str,
    deadline: tokio::time::Instant,
    cancel_rx: &mut watch::Receiver<Option<String>>,
    secrets: &[&str],
    mut handshake_obs: Option<&mut AcpHandshakeObservations>,
) -> Result<Result<Value, (Option<i64>, String)>, ChatProviderError> {
    loop {
        let pending_cancel = cancel_rx.borrow().clone();
        if let Some(reason) = pending_cancel {
            return Err(ChatProviderError::Interrupted {
                partial_text: None,
                reason: sanitize_provider_text(&reason, secrets),
            });
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(ChatProviderError::Unavailable {
                reason: format!("{diagnostic_label} ACP `{operation}` timed out"),
                retryable: true,
            });
        }
        let next_frame = tokio::select! {
            _ = cancel_rx.changed() => {
                let reason = cancel_rx
                    .borrow()
                    .clone()
                    .unwrap_or_else(|| "interrupted by owner".to_string());
                return Err(ChatProviderError::Interrupted {
                    partial_text: None,
                    reason: sanitize_provider_text(&reason, secrets),
                });
            }
            res = timeout(remaining, conn.recv_frame()) => match res {
                Err(_) => {
                    return Err(ChatProviderError::Unavailable {
                        reason: format!("{diagnostic_label} ACP `{operation}` timed out"),
                        retryable: true,
                    });
                }
                Ok(inner) => inner?,
            }
        };

        let Some(val) = next_frame else {
            return Err(ChatProviderError::Unavailable {
                reason: format!(
                    "{diagnostic_label} ACP stdout closed before `{operation}` completed"
                ),
                retryable: true,
            });
        };

        // Server-to-client requests during handshake (method + non-null id) must be answered
        // fail-closed so the subprocess never hangs during initialize/session setup.
        if let (Some(req_method), Some(req_id)) = (
            val.get("method").and_then(Value::as_str),
            val.get("id").filter(|v| !v.is_null()),
        ) {
            let reply = if req_method == "session/request_permission" {
                build_acp_chat_permission_response(
                    req_id,
                    val.get("params").unwrap_or(&Value::Null),
                    false,
                )
            } else {
                json!({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {
                        "code": -32601,
                        "message": format!("method not supported during handshake: {req_method}"),
                    }
                })
            };
            let _ = conn.send_frame(reply).await;
            continue;
        }

        // Observe model & usage notifications emitted during handshake while skipping replayed
        // history deltas.
        if let Some(method) = val.get("method").and_then(Value::as_str) {
            if method == "session/update"
                && let Some(obs) = handshake_obs.as_deref_mut()
                && let Some(update) = val.pointer("/params/update")
            {
                if let Some(model) = extract_acp_update_model(update) {
                    obs.observed_model = Some(sanitize_provider_text(&model, secrets));
                }
                if let Some(mode) = extract_acp_update_mode(update) {
                    obs.observed_mode = Some(sanitize_provider_text(&mode, secrets));
                }
                if update.get("sessionUpdate").and_then(Value::as_str) == Some("usage_update")
                    && let Some(usage) = extract_acp_usage_update(update)
                {
                    obs.observed_usage = Some(usage);
                }
            }
            continue;
        }

        if val.get("id").and_then(Value::as_u64) != Some(expected_id) {
            continue;
        }

        if let Some(err_val) = val.get("error").filter(|v| !v.is_null()) {
            let code = err_val.get("code").and_then(Value::as_i64);
            let raw_msg = err_val
                .get("message")
                .and_then(Value::as_str)
                .map(str::to_string)
                .unwrap_or_else(|| err_val.to_string());
            let clean_msg = sanitize_provider_text(&raw_msg, secrets);
            return Ok(Err((code, clean_msg)));
        }

        return Ok(Ok(val.get("result").cloned().unwrap_or_else(|| json!({}))));
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn read_acp_handshake_response(
    conn: &mut dyn AcpChatConnection,
    diagnostic_label: &'static str,
    expected_id: u64,
    operation: &'static str,
    deadline: tokio::time::Instant,
    cancel_rx: &mut watch::Receiver<Option<String>>,
    secrets: &[&str],
    allow_handle_expired: bool,
    handshake_obs: Option<&mut AcpHandshakeObservations>,
) -> Result<Value, ChatProviderError> {
    match read_acp_handshake_response_raw(
        conn,
        diagnostic_label,
        expected_id,
        operation,
        deadline,
        cancel_rx,
        secrets,
        handshake_obs,
    )
    .await?
    {
        Ok(res) => Ok(res),
        Err((code, clean_msg)) => {
            if allow_handle_expired && is_acp_session_expired_error(code, &clean_msg) {
                return Err(ChatProviderError::HandleExpired { reason: clean_msg });
            }
            Err(ChatProviderError::Unavailable {
                reason: format!("{diagnostic_label} ACP `{operation}` error: {clean_msg}"),
                retryable: true,
            })
        }
    }
}
