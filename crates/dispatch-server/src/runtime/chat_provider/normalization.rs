//! Provider prompt construction, text/event sanitization, usage extraction, and ACP/Codex
//! notification normalization into canonical [`ChatTurnEvent`] values.

use std::collections::HashMap;

use serde_json::Value;

use crate::storage::Redactor;

use super::super::redact_secrets;
use super::types::{ChatProviderTurnRequest, ChatTurnEvent};

pub(super) fn build_harness_prompt(req: &ChatProviderTurnRequest) -> String {
    let mut prompt = String::new();
    prompt.push_str(&format!(
        "Agent: {} ({}) | Role: {} | Effective Autonomy: {}\n",
        req.agent_name,
        req.agent_id,
        req.agent_role,
        req.effective_autonomy.as_str()
    ));
    if let Some(ref repo) = req.repository {
        prompt.push_str(&format!("Repository: {repo}\n"));
    }
    if let Some(ref cwd) = req.working_directory {
        prompt.push_str(&format!("Working Directory: {cwd}\n"));
    }
    if !req.workspace_context.trim().is_empty() {
        prompt.push_str("\nWorkspace Context:\n");
        prompt.push_str(req.workspace_context.trim());
        prompt.push('\n');
    }
    if !req.history.is_empty() {
        prompt.push_str("\nRecent History:\n");
        for (role, text) in &req.history {
            prompt.push_str(&format!("{role}: {}\n", text.trim()));
        }
    }
    prompt.push_str("\nOwner Message:\n");
    prompt.push_str(req.prompt.trim());
    prompt
}

/// Redacts explicit provider secrets and heuristic credential patterns (`Redactor`), and strips
/// NUL (`\0`) bytes before emitting streamed text or persisting errors.
pub(crate) fn sanitize_provider_text(text: &str, secrets: &[&str]) -> String {
    let first = redact_secrets(text, secrets);
    let second =
        String::from_utf8_lossy(&Redactor::new().redact_str(&first).redacted_bytes).into_owned();
    second.replace('\0', "")
}

/// Appends `chunk` onto `accumulated` while capping total buffered bytes at `max_bytes` on a
/// valid UTF-8 character boundary to prevent runaway stream OOMs.
pub(super) fn push_bounded_accumulated(accumulated: &mut String, chunk: &str, max_bytes: usize) {
    let remaining = max_bytes.saturating_sub(accumulated.len());
    if remaining == 0 || chunk.is_empty() {
        return;
    }
    if chunk.len() <= remaining {
        accumulated.push_str(chunk);
        return;
    }
    let mut end = remaining;
    while end > 0 && !chunk.is_char_boundary(end) {
        end -= 1;
    }
    accumulated.push_str(&chunk[..end]);
}

/// Computes the minimal newline separator needed to place `next_delta` in a distinct paragraph
/// after `accumulated` when a non-text boundary (tool call, reasoning block, plan update, or new
/// assistant message item) occurred between streamed text blocks.
pub(super) fn paragraph_break_separator(accumulated: &str, next_delta: &str) -> &'static str {
    if accumulated.is_empty() || next_delta.is_empty() {
        return "";
    }
    if accumulated.ends_with("\n\n")
        || next_delta.starts_with("\n\n")
        || (accumulated.ends_with('\n') && next_delta.starts_with('\n'))
    {
        return "";
    }
    if accumulated.ends_with('\n') || next_delta.starts_with('\n') {
        return "\n";
    }
    "\n\n"
}

pub(super) fn extract_acp_usage_update(update: &Value) -> Option<(u64, u64)> {
    let max_tokens = update
        .get("size")
        .or_else(|| update.get("maxTokens"))
        .or_else(|| update.get("max_tokens"))
        .or_else(|| update.get("contextWindow"))
        .or_else(|| update.get("context_window"))
        .or_else(|| update.get("modelContextWindow"))
        .or_else(|| update.get("model_context_window"))
        .and_then(Value::as_u64)
        .filter(|&v| v > 0)?;

    let used_tokens = update
        .get("used")
        .or_else(|| update.get("usedTokens"))
        .or_else(|| update.get("used_tokens"))
        .or_else(|| update.get("totalTokens"))
        .or_else(|| update.get("total_tokens"))
        .or_else(|| update.pointer("/_meta/antigravity/turnUsage/totalTokens"))
        .or_else(|| update.pointer("/_meta/antigravity/turnUsage/total_tokens"))
        .and_then(Value::as_u64)
        .or_else(|| {
            let turn_usage = update
                .pointer("/_meta/antigravity/turnUsage")
                .unwrap_or(update);
            let input = turn_usage
                .get("inputTokens")
                .or_else(|| turn_usage.get("input_tokens"))
                .and_then(Value::as_u64);
            let output = turn_usage
                .get("outputTokens")
                .or_else(|| turn_usage.get("output_tokens"))
                .and_then(Value::as_u64);
            match (input, output) {
                (Some(i), Some(o)) => Some(i.saturating_add(o)),
                (Some(i), None) => Some(i),
                (None, Some(o)) => Some(o),
                (None, None) => None,
            }
        })?;

    Some((used_tokens, max_tokens))
}

pub(super) fn extract_acp_prompt_result_used_tokens(result: &Value) -> Option<u64> {
    let usage = result.get("usage")?;
    usage
        .get("totalTokens")
        .or_else(|| usage.get("total_tokens"))
        .or_else(|| usage.get("usedTokens"))
        .or_else(|| usage.get("used_tokens"))
        .and_then(Value::as_u64)
        .or_else(|| {
            let input = usage
                .get("inputTokens")
                .or_else(|| usage.get("input_tokens"))
                .and_then(Value::as_u64);
            let output = usage
                .get("outputTokens")
                .or_else(|| usage.get("output_tokens"))
                .and_then(Value::as_u64);
            match (input, output) {
                (Some(i), Some(o)) => Some(i.saturating_add(o)),
                (Some(i), None) => Some(i),
                (None, Some(o)) => Some(o),
                (None, None) => None,
            }
        })
}

pub(super) fn extract_acp_content_text(val: &Value) -> Option<String> {
    if let Some(text) = val.as_str() {
        return Some(text.to_string());
    }
    if let Some(text) = val.get("text").and_then(Value::as_str) {
        return Some(text.to_string());
    }
    if let Some(items) = val.as_array() {
        let mut out = String::new();
        for item in items {
            if let Some(t) = item.get("text").and_then(Value::as_str) {
                out.push_str(t);
            } else if let Some(inner) = item.get("content").and_then(extract_acp_content_text) {
                out.push_str(&inner);
            }
        }
        if !out.is_empty() {
            return Some(out);
        }
    }
    None
}

pub(super) const MAX_TOOL_FAILURE_SUMMARY_CHARS: usize = 500;
const MAX_TRACKED_ACP_TOOL_NAMES: usize = 256;

fn is_failed_tool_status(status: &str) -> bool {
    matches!(
        status.trim().to_ascii_lowercase().as_str(),
        "failed" | "error" | "cancelled" | "canceled" | "declined" | "rejected" | "blocked"
    )
}

fn is_acp_failed_tool_status(status: &str) -> bool {
    matches!(
        status.trim().to_ascii_lowercase().as_str(),
        "failed" | "error" | "cancelled" | "canceled" | "declined" | "rejected"
    )
}

fn is_terminal_tool_status(status: &str) -> bool {
    matches!(
        status.trim().to_ascii_lowercase().as_str(),
        "completed" | "succeeded"
    ) || is_acp_failed_tool_status(status)
}

fn is_generic_tool_label(label: &str) -> bool {
    let lower = label.trim().to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "" | "tool"
            | "mcp"
            | "mcp tool"
            | "mcp_tool"
            | "mcptoolcall"
            | "mcp_tool_call"
            | "call_mcp_tool"
            | "execute"
            | "other"
    )
}

fn format_mcp_tool_name(server: Option<&str>, tool: &str) -> String {
    let tool = tool.trim();
    let server = server.map(str::trim).filter(|s| !s.is_empty());
    match server {
        Some(srv)
            if !srv.eq_ignore_ascii_case("dispatch")
                && !tool
                    .split_once(':')
                    .is_some_and(|(prefix, _)| prefix.eq_ignore_ascii_case(srv)) =>
        {
            format!("{srv}:{tool}")
        }
        _ => tool.to_string(),
    }
}

pub(super) fn extract_mcp_title_tool_name(title: &str) -> Option<String> {
    let trimmed = title.trim();
    let prefix_len = "mcp tool".len();
    if !trimmed
        .get(..prefix_len)
        .is_some_and(|p| p.eq_ignore_ascii_case("mcp tool"))
    {
        return None;
    }
    let after_prefix = &trimmed[prefix_len..];
    if !after_prefix.starts_with([' ', ':', '-', '/']) {
        return None;
    }
    let rest = after_prefix.trim_start_matches([' ', ':', '-', '/']).trim();
    if rest.is_empty() || rest.chars().any(char::is_whitespace) {
        return None;
    }
    if let Some((srv, tool)) = rest.split_once(':') {
        let tool = tool.trim();
        if tool.is_empty() {
            return None;
        }
        return Some(format_mcp_tool_name(Some(srv), tool));
    }
    Some(rest.to_string())
}

fn extract_tool_error_text(val: &Value) -> Option<String> {
    extract_tool_error_text_bounded(val, 0)
}

fn extract_tool_error_text_bounded(val: &Value, depth: u8) -> Option<String> {
    if depth >= 4 {
        return None;
    }
    match val {
        Value::String(s) => {
            let trimmed = s.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_string())
        }
        Value::Object(map) => {
            if let Some(err) = map.get("error")
                && let Some(text) = extract_tool_error_text_bounded(err, depth + 1)
            {
                return Some(text);
            }
            for key in [
                "message",
                "detail",
                "reason",
                "errorMessage",
                "error_message",
                "stderr",
                "text",
                "summary",
                "aggregatedOutput",
                "aggregated_output",
                "output",
            ] {
                if let Some(v) = map.get(key)
                    && let Some(text) = extract_tool_error_text_bounded(v, depth + 1)
                {
                    return Some(text);
                }
            }
            if let Some(content) = map.get("content")
                && let Some(text) = extract_acp_content_text(content)
            {
                let trimmed = text.trim();
                if !trimmed.is_empty() {
                    return Some(trimmed.to_string());
                }
            }
            if let Some(data) = map.get("data")
                && let Some(text) = extract_tool_error_text_bounded(data, depth + 1)
            {
                return Some(text);
            }
            if let Some(code) = map.get("code").and_then(Value::as_str) {
                let trimmed = code.trim();
                if !trimmed.is_empty() {
                    return Some(trimmed.to_string());
                }
            }
            None
        }
        Value::Array(items) => {
            if let Some(text) = extract_acp_content_text(val) {
                let trimmed = text.trim();
                if !trimmed.is_empty() {
                    return Some(trimmed.to_string());
                }
            }
            let parts: Vec<String> = items
                .iter()
                .filter_map(|item| extract_tool_error_text_bounded(item, depth + 1))
                .collect();
            if parts.is_empty() {
                None
            } else {
                Some(parts.join("\n"))
            }
        }
        _ => None,
    }
}

fn sanitize_failure_summary_uncapped(raw: &str, secrets: &[&str]) -> Option<String> {
    let sanitized = sanitize_provider_text(raw, secrets);
    let trimmed = sanitized.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_string())
}

fn sanitize_and_cap_failure_summary(raw: &str, secrets: &[&str]) -> Option<String> {
    let trimmed = sanitize_failure_summary_uncapped(raw, secrets)?;
    let mut chars = trimmed.chars();
    let capped: String = chars
        .by_ref()
        .take(MAX_TOOL_FAILURE_SUMMARY_CHARS)
        .collect();
    if chars.next().is_some() {
        let prefix: String = capped
            .chars()
            .take(MAX_TOOL_FAILURE_SUMMARY_CHARS.saturating_sub(3))
            .collect();
        Some(format!("{prefix}..."))
    } else {
        Some(capped)
    }
}

pub(super) fn extract_acp_mcp_tool_name(update: &Value) -> Option<String> {
    let name_str = update.get("name").and_then(Value::as_str).map(str::trim);
    let title_str = update.get("title").and_then(Value::as_str).map(str::trim);
    let kind_str = update.get("kind").and_then(Value::as_str).map(str::trim);

    let is_mcp_wrapper = name_str.is_some_and(|n| {
        n.eq_ignore_ascii_case("call_mcp_tool")
            || n.eq_ignore_ascii_case("mcpToolCall")
            || n.eq_ignore_ascii_case("mcp_tool_call")
    }) || kind_str.is_some_and(|k| {
        k.eq_ignore_ascii_case("mcp")
            || k.eq_ignore_ascii_case("mcp_tool")
            || k.eq_ignore_ascii_case("mcpToolCall")
            || k.eq_ignore_ascii_case("mcp_tool_call")
    }) || title_str.is_some_and(|t| {
        let prefix_len = "mcp tool".len();
        (t.get(..prefix_len)
            .is_some_and(|p| p.eq_ignore_ascii_case("mcp tool"))
            && (t.len() == prefix_len || t[prefix_len..].starts_with([' ', ':', '-', '/'])))
            || t.eq_ignore_ascii_case("call_mcp_tool")
    });

    let server_keys = [
        "ServerName",
        "serverName",
        "server_name",
        "server",
        "mcpServer",
        "mcp_server",
    ];
    let top_server = first_non_empty_str(update, &server_keys);

    for key in ["rawInput", "raw_input", "args", "arguments", "input"] {
        if let Some(obj) = update.get(key).filter(|v| v.is_object()) {
            let tool = if is_mcp_wrapper {
                first_non_empty_str(obj, &["ToolName", "toolName", "tool_name", "tool"])
            } else {
                first_non_empty_str(obj, &["ToolName"]).or_else(|| {
                    first_non_empty_str(obj, &server_keys)
                        .and_then(|_| first_non_empty_str(obj, &["toolName", "tool_name", "tool"]))
                })
            };
            if let Some(tool) = tool {
                let server = first_non_empty_str(obj, &server_keys).or_else(|| top_server.clone());
                return Some(format_mcp_tool_name(server.as_deref(), &tool));
            }
        }
    }

    if is_mcp_wrapper
        && let Some(tool) =
            first_non_empty_str(update, &["ToolName", "toolName", "tool_name", "tool"])
    {
        return Some(format_mcp_tool_name(top_server.as_deref(), &tool));
    }

    if let Some(title) = title_str
        && let Some(title_tool) = extract_mcp_title_tool_name(title)
    {
        return Some(format_mcp_tool_name(top_server.as_deref(), &title_tool));
    }

    None
}

pub(super) fn extract_acp_tool_name(update: &Value, tracked_name: Option<&str>) -> String {
    if let Some(mcp_tool) = extract_acp_mcp_tool_name(update) {
        return mcp_tool;
    }

    if let Some(tracked) = tracked_name.map(str::trim).filter(|s| !s.is_empty()) {
        return tracked.to_string();
    }

    let title = update
        .get("title")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let name = update
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let kind = update
        .get("kind")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());

    if let Some(t) = title.filter(|s| !is_generic_tool_label(s)) {
        return t.to_string();
    }
    if let Some(n) = name.filter(|s| !is_generic_tool_label(s)) {
        return n.to_string();
    }

    title.or(name).or(kind).unwrap_or("tool").to_string()
}

fn extract_acp_tool_summary(
    update: &Value,
    succeeded: bool,
    allow_content_on_success: bool,
    secrets: &[&str],
) -> Option<String> {
    let non_generic_title = || {
        update
            .get("title")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| {
                !s.is_empty()
                    && !is_generic_tool_label(s)
                    && extract_mcp_title_tool_name(s).is_none()
            })
            .map(str::to_string)
    };

    if !succeeded {
        let raw = update
            .get("error")
            .and_then(extract_tool_error_text)
            .or_else(|| first_non_empty_str(update, &["reason", "message"]))
            .or_else(|| {
                update
                    .get("summary")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty() && !is_generic_tool_label(s))
                    .map(str::to_string)
            })
            .or_else(|| {
                ["rawOutput", "raw_output", "output", "result"]
                    .into_iter()
                    .find_map(|k| update.get(k).and_then(extract_tool_error_text))
            })
            .or_else(|| {
                update
                    .get("content")
                    .and_then(extract_acp_content_text)
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
            })
            .or_else(non_generic_title)?;
        return sanitize_failure_summary_uncapped(&raw, secrets);
    }

    update
        .get("summary")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(non_generic_title)
        .or_else(|| {
            allow_content_on_success
                .then(|| {
                    update
                        .get("content")
                        .and_then(extract_acp_content_text)
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                })
                .flatten()
        })
}

fn acp_update_indicates_failure(update: &Value, status: Option<&str>) -> bool {
    if status.is_some_and(is_acp_failed_tool_status) {
        return true;
    }
    if update
        .get("error")
        .and_then(extract_tool_error_text)
        .is_some()
    {
        return true;
    }
    ["rawOutput", "raw_output", "result"]
        .into_iter()
        .any(|key| {
            update
                .get(key)
                .and_then(|v| v.get("isError").or_else(|| v.get("is_error")))
                .and_then(Value::as_bool)
                == Some(true)
        })
}

/// Normalizes an ACP v1 `session/update` JSON-RPC notification into a [`ChatTurnEvent`].
pub fn normalize_acp_notification(method: &str, params: &Value) -> Option<ChatTurnEvent> {
    let mut active_subagents = HashMap::new();
    let mut active_tool_names = HashMap::new();
    normalize_acp_notification_with_state(
        method,
        params,
        &mut active_subagents,
        &mut active_tool_names,
    )
}

/// Stateful per-turn ACP `session/update` normalizer that tracks active sub-agent
/// `toolCallId -> role` entries so sparse `tool_call_update` frames (omitting `kind`/`name`/`title`)
/// still resolve cleanly to [`ChatTurnEvent::SubAgentUpdated`].
pub fn normalize_acp_notification_with_subagents(
    method: &str,
    params: &Value,
    active_subagents: &mut HashMap<String, String>,
) -> Option<ChatTurnEvent> {
    let mut active_tool_names = HashMap::new();
    normalize_acp_notification_with_state(method, params, active_subagents, &mut active_tool_names)
}

pub(super) fn normalize_acp_notification_with_state(
    method: &str,
    params: &Value,
    active_subagents: &mut HashMap<String, String>,
    active_tool_names: &mut HashMap<String, String>,
) -> Option<ChatTurnEvent> {
    normalize_acp_notification_with_state_and_secrets(
        method,
        params,
        active_subagents,
        active_tool_names,
        &[],
    )
}

pub(super) fn normalize_acp_notification_with_state_and_secrets(
    method: &str,
    params: &Value,
    active_subagents: &mut HashMap<String, String>,
    active_tool_names: &mut HashMap<String, String>,
    secrets: &[&str],
) -> Option<ChatTurnEvent> {
    if method != "session/update" {
        return None;
    }
    let update = params.get("update")?;
    let kind = update.get("sessionUpdate").and_then(Value::as_str)?;
    match kind {
        "agent_message_chunk" => {
            let delta = update
                .get("content")
                .and_then(extract_acp_content_text)
                .or_else(|| {
                    update
                        .get("text")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                })?;
            Some(ChatTurnEvent::DeltaText { delta })
        }
        "tool_call" => {
            let call_id = update
                .get("toolCallId")
                .or_else(|| update.get("id"))
                .and_then(Value::as_str)
                .unwrap_or("tool_call")
                .to_string();
            let tool_name =
                extract_acp_tool_name(update, active_tool_names.get(&call_id).map(String::as_str));
            let status = update.get("status").and_then(Value::as_str);
            let is_terminal = status.is_some_and(is_terminal_tool_status);
            let failed = is_terminal && acp_update_indicates_failure(update, status);
            let summary = extract_acp_tool_summary(update, !failed, false, secrets);
            if is_subagent_descriptor(
                update.get("kind").and_then(Value::as_str),
                update.get("name").and_then(Value::as_str),
                update.get("title").and_then(Value::as_str),
            ) {
                let role = extract_subagent_role(update, &tool_name);
                let sub_status = if failed {
                    "failed"
                } else if is_terminal {
                    "completed"
                } else {
                    "running"
                };
                if sub_status == "running" {
                    active_subagents.insert(call_id.clone(), role.clone());
                } else {
                    active_subagents.remove(&call_id);
                }
                return Some(ChatTurnEvent::SubAgentUpdated {
                    sub_agent_id: call_id,
                    role,
                    status: sub_status.to_string(),
                    summary,
                });
            }
            if is_terminal {
                active_tool_names.remove(&call_id);
                Some(ChatTurnEvent::ToolCallCompleted {
                    call_id,
                    tool_name,
                    succeeded: !failed,
                    summary,
                })
            } else {
                if !is_generic_tool_label(&tool_name)
                    && (active_tool_names.contains_key(&call_id)
                        || active_tool_names.len() < MAX_TRACKED_ACP_TOOL_NAMES)
                {
                    active_tool_names.insert(call_id.clone(), tool_name.clone());
                }
                Some(ChatTurnEvent::ToolCallStarted {
                    call_id,
                    tool_name,
                    summary,
                })
            }
        }
        "tool_call_update" => {
            let status = update.get("status").and_then(Value::as_str)?;
            let call_id = update
                .get("toolCallId")
                .or_else(|| update.get("id"))
                .and_then(Value::as_str)
                .unwrap_or("tool_call")
                .to_string();
            let tool_name =
                extract_acp_tool_name(update, active_tool_names.get(&call_id).map(String::as_str));
            let is_terminal = is_terminal_tool_status(status);
            let failed = is_terminal && acp_update_indicates_failure(update, Some(status));
            let summary = extract_acp_tool_summary(update, !failed, true, secrets);
            let tracked_role = active_subagents.get(&call_id).cloned();
            if tracked_role.is_some()
                || is_subagent_descriptor(
                    update.get("kind").and_then(Value::as_str),
                    update.get("name").and_then(Value::as_str),
                    update.get("title").and_then(Value::as_str),
                )
            {
                let role = if let Some(ref existing_role) = tracked_role {
                    extract_explicit_subagent_role(update).unwrap_or_else(|| existing_role.clone())
                } else {
                    extract_subagent_role(update, &tool_name)
                };
                let sub_status = if failed {
                    "failed"
                } else if is_terminal {
                    "completed"
                } else {
                    match status.trim().to_ascii_lowercase().as_str() {
                        "running" | "in_progress" | "queued" | "started" => "running",
                        _ => return None,
                    }
                };
                if sub_status == "running" {
                    active_subagents.insert(call_id.clone(), role.clone());
                } else {
                    active_subagents.remove(&call_id);
                }
                return Some(ChatTurnEvent::SubAgentUpdated {
                    sub_agent_id: call_id,
                    role,
                    status: sub_status.to_string(),
                    summary,
                });
            }
            if !is_terminal {
                if !is_generic_tool_label(&tool_name)
                    && (active_tool_names.contains_key(&call_id)
                        || active_tool_names.len() < MAX_TRACKED_ACP_TOOL_NAMES)
                {
                    active_tool_names.insert(call_id.clone(), tool_name);
                }
                return None;
            }
            active_tool_names.remove(&call_id);
            Some(ChatTurnEvent::ToolCallCompleted {
                call_id,
                tool_name,
                succeeded: !failed,
                summary,
            })
        }
        "usage_update" => {
            let (used_tokens, max_tokens) = extract_acp_usage_update(update)?;
            Some(ChatTurnEvent::ContextUsageUpdated {
                used_tokens,
                max_tokens,
            })
        }
        _ => None,
    }
}

/// Scrubs every string field on a provider-emitted [`ChatTurnEvent`] against ephemeral secrets
/// (including MCP worker bearer tokens and provider API keys) before emitting onto the session bus.
pub fn sanitize_provider_event(ev: ChatTurnEvent, secrets: &[&str]) -> ChatTurnEvent {
    match ev {
        ChatTurnEvent::TurnStarted {
            runtime_kind,
            model,
            resumed_session,
        } => ChatTurnEvent::TurnStarted {
            runtime_kind,
            model: model.map(|m| sanitize_provider_text(&m, secrets)),
            resumed_session,
        },
        ChatTurnEvent::DeltaText { delta } => ChatTurnEvent::DeltaText {
            delta: sanitize_provider_text(&delta, secrets),
        },
        ChatTurnEvent::ToolCallStarted {
            call_id,
            tool_name,
            summary,
        } => ChatTurnEvent::ToolCallStarted {
            call_id: sanitize_provider_text(&call_id, secrets),
            tool_name: sanitize_provider_text(&tool_name, secrets),
            summary: summary.map(|s| sanitize_provider_text(&s, secrets)),
        },
        ChatTurnEvent::ToolCallCompleted {
            call_id,
            tool_name,
            succeeded,
            summary,
        } => ChatTurnEvent::ToolCallCompleted {
            call_id: sanitize_provider_text(&call_id, secrets),
            tool_name: sanitize_provider_text(&tool_name, secrets),
            succeeded,
            summary: summary.and_then(|s| {
                if succeeded {
                    Some(sanitize_provider_text(&s, secrets))
                } else {
                    sanitize_and_cap_failure_summary(&s, secrets)
                }
            }),
        },
        ChatTurnEvent::ApprovalRequested {
            decision_card_id,
            action,
            summary,
            repository,
        } => ChatTurnEvent::ApprovalRequested {
            decision_card_id,
            action,
            summary: sanitize_provider_text(&summary, secrets),
            repository: repository.map(|r| sanitize_provider_text(&r, secrets)),
        },
        ChatTurnEvent::ApprovalResolved {
            decision_card_id,
            approved,
            resolution,
            reason,
        } => ChatTurnEvent::ApprovalResolved {
            decision_card_id,
            approved,
            resolution: sanitize_provider_text(&resolution, secrets),
            reason: reason.map(|r| sanitize_provider_text(&r, secrets)),
        },
        ChatTurnEvent::CheckpointCreated {
            checkpoint_ref,
            commit_sha,
            summary,
        } => ChatTurnEvent::CheckpointCreated {
            checkpoint_ref: sanitize_provider_text(&checkpoint_ref, secrets),
            commit_sha: commit_sha.map(|s| sanitize_provider_text(&s, secrets)),
            summary: summary.map(|s| sanitize_provider_text(&s, secrets)),
        },
        ChatTurnEvent::ContextUsageUpdated {
            used_tokens,
            max_tokens,
        } => ChatTurnEvent::ContextUsageUpdated {
            used_tokens,
            max_tokens,
        },
        ChatTurnEvent::ContextCompacted {
            used_tokens,
            max_tokens,
            compacted_at,
            summary,
            compacted_through_message_seq,
            preserve_runtime_handle,
        } => ChatTurnEvent::ContextCompacted {
            used_tokens,
            max_tokens,
            compacted_at,
            summary: summary.map(|s| sanitize_provider_text(&s, secrets)),
            compacted_through_message_seq,
            preserve_runtime_handle,
        },
        ChatTurnEvent::SubAgentUpdated {
            sub_agent_id,
            role,
            status,
            summary,
        } => {
            let safe_status = sanitize_provider_text(&status, secrets);
            let is_failed = is_failed_tool_status(&safe_status);
            ChatTurnEvent::SubAgentUpdated {
                sub_agent_id: sanitize_provider_text(&sub_agent_id, secrets),
                role: sanitize_provider_text(&role, secrets),
                status: safe_status,
                summary: summary.and_then(|s| {
                    if is_failed {
                        sanitize_and_cap_failure_summary(&s, secrets)
                    } else {
                        Some(sanitize_provider_text(&s, secrets))
                    }
                }),
            }
        }
        ChatTurnEvent::CommsRoomOpened {
            room_id,
            title,
            topic,
            participant_agent_ids,
        } => ChatTurnEvent::CommsRoomOpened {
            room_id,
            title: sanitize_provider_text(&title, secrets),
            topic: sanitize_provider_text(&topic, secrets),
            participant_agent_ids,
        },
        ChatTurnEvent::CommsRoomClosed {
            room_id,
            title,
            summary,
            closed_by_agent_name,
        } => ChatTurnEvent::CommsRoomClosed {
            room_id,
            title: sanitize_provider_text(&title, secrets),
            summary: summary.map(|s| sanitize_provider_text(&s, secrets)),
            closed_by_agent_name: closed_by_agent_name.map(|s| sanitize_provider_text(&s, secrets)),
        },
        ChatTurnEvent::QuestionRequested {
            question_id,
            source_kind,
            comms_room_id,
            comms_room_title,
            title,
        } => ChatTurnEvent::QuestionRequested {
            question_id,
            source_kind,
            comms_room_id,
            comms_room_title: comms_room_title.map(|s| sanitize_provider_text(&s, secrets)),
            title: sanitize_provider_text(&title, secrets),
        },
        ChatTurnEvent::QuestionAnswered {
            question_id,
            source_kind,
            comms_room_id,
            status,
        } => ChatTurnEvent::QuestionAnswered {
            question_id,
            source_kind,
            comms_room_id,
            status,
        },
        ChatTurnEvent::TurnCompleted { final_text, model } => ChatTurnEvent::TurnCompleted {
            final_text: sanitize_provider_text(&final_text, secrets),
            model: model.map(|m| sanitize_provider_text(&m, secrets)),
        },
        ChatTurnEvent::TurnInterrupted {
            partial_text,
            reason,
        } => ChatTurnEvent::TurnInterrupted {
            partial_text: partial_text.map(|t| sanitize_provider_text(&t, secrets)),
            reason: sanitize_provider_text(&reason, secrets),
        },
        ChatTurnEvent::TurnFailed { error, retryable } => ChatTurnEvent::TurnFailed {
            error: sanitize_provider_text(&error, secrets),
            retryable,
        },
    }
}

fn is_subagent_descriptor(kind: Option<&str>, name: Option<&str>, title: Option<&str>) -> bool {
    let matches_token = |raw: &str| {
        let lower = raw.trim().to_ascii_lowercase();
        matches!(
            lower.as_str(),
            "collabagenttoolcall"
                | "collab_agent_tool_call"
                | "subagent"
                | "sub_agent"
                | "sub-agent"
                | "agent"
                | "invoke_subagent"
                | "spawn_agent"
                | "delegate_task"
        )
    };
    kind.is_some_and(matches_token)
        || name.is_some_and(matches_token)
        || title.is_some_and(matches_token)
}

fn first_non_empty_str(obj: &Value, keys: &[&str]) -> Option<String> {
    keys.iter()
        .filter_map(|key| obj.get(*key).and_then(Value::as_str))
        .map(str::trim)
        .find(|s| !s.is_empty())
        .map(str::to_string)
}

pub(super) fn extract_explicit_subagent_role(obj: &Value) -> Option<String> {
    first_non_empty_str(
        obj,
        &[
            "role",
            "agentRole",
            "agent_role",
            "receiverRole",
            "receiver_role",
            "subagentRole",
        ],
    )
}

pub(super) fn extract_subagent_role(obj: &Value, fallback: &str) -> String {
    extract_explicit_subagent_role(obj)
        .or_else(|| first_non_empty_str(obj, &["title", "name"]))
        .unwrap_or_else(|| fallback.to_string())
}

fn extract_codex_tool_name(item: &Value) -> String {
    let item_type = item.get("type").and_then(Value::as_str).map(str::trim);
    if item_type.is_some_and(|t| {
        t.eq_ignore_ascii_case("mcpToolCall") || t.eq_ignore_ascii_case("mcp_tool_call")
    }) && let Some(tool) = first_non_empty_str(item, &["tool", "toolName", "tool_name", "name"])
    {
        let server = first_non_empty_str(
            item,
            &[
                "server",
                "serverName",
                "server_name",
                "mcpServer",
                "mcp_server",
            ],
        );
        return format_mcp_tool_name(server.as_deref(), &tool);
    }
    first_non_empty_str(item, &["name", "type"]).unwrap_or_else(|| "tool".to_string())
}

fn extract_codex_failure_summary(
    item: &Value,
    params: &Value,
    explicit_error: Option<String>,
    result_is_error: bool,
    secrets: &[&str],
) -> Option<String> {
    let raw = explicit_error
        .or_else(|| {
            result_is_error
                .then(|| item.get("result").and_then(extract_tool_error_text))
                .flatten()
        })
        .or_else(|| {
            first_non_empty_str(
                item,
                &[
                    "reason",
                    "message",
                    "stderr",
                    "aggregatedOutput",
                    "aggregated_output",
                    "summary",
                    "output",
                ],
            )
        })
        .or_else(|| item.get("result").and_then(extract_tool_error_text))
        .or_else(|| first_non_empty_str(params, &["reason", "message"]))?;
    sanitize_failure_summary_uncapped(&raw, secrets)
}

pub(super) fn extract_codex_token_usage(params: &Value) -> Option<(u64, Option<u64>)> {
    let usage_obj = params
        .get("tokenUsage")
        .or_else(|| params.get("token_usage"))
        .unwrap_or(params);
    let used_tokens = usage_obj
        .get("last")
        .and_then(|l| l.get("totalTokens").or_else(|| l.get("total_tokens")))
        .or_else(|| {
            usage_obj
                .get("total")
                .and_then(|t| t.get("totalTokens").or_else(|| t.get("total_tokens")))
        })
        .or_else(|| usage_obj.get("usedTokens"))
        .or_else(|| usage_obj.get("used_tokens"))
        .or_else(|| usage_obj.get("totalTokens"))
        .or_else(|| usage_obj.get("total_tokens"))
        .and_then(Value::as_u64)
        .or_else(|| {
            let input = usage_obj
                .get("inputTokens")
                .or_else(|| usage_obj.get("input_tokens"))
                .and_then(Value::as_u64)?;
            let output = usage_obj
                .get("outputTokens")
                .or_else(|| usage_obj.get("output_tokens"))
                .and_then(Value::as_u64)
                .unwrap_or(0);
            Some(input.saturating_add(output))
        })?;
    let max_tokens = usage_obj
        .get("modelContextWindow")
        .or_else(|| usage_obj.get("model_context_window"))
        .or_else(|| params.get("modelContextWindow"))
        .or_else(|| params.get("model_context_window"))
        .or_else(|| usage_obj.get("maxContextTokens"))
        .or_else(|| usage_obj.get("max_tokens"))
        .or_else(|| usage_obj.get("contextWindow"))
        .and_then(Value::as_u64)
        .filter(|v| *v > 0);
    Some((used_tokens, max_tokens))
}

/// Normalizes a Codex `app-server` v2 JSON-RPC notification into a [`ChatTurnEvent`].
pub fn normalize_codex_notification(method: &str, params: &Value) -> Option<ChatTurnEvent> {
    normalize_codex_notification_with_secrets(method, params, &[])
}

pub(super) fn normalize_codex_notification_with_secrets(
    method: &str,
    params: &Value,
    secrets: &[&str],
) -> Option<ChatTurnEvent> {
    match method {
        "item/agentMessage/delta" | "turn/delta" => {
            let delta = params
                .get("delta")
                .or_else(|| params.get("text"))
                .and_then(Value::as_str)?;
            Some(ChatTurnEvent::DeltaText {
                delta: delta.to_string(),
            })
        }
        "item/started" => {
            let item = params.get("item")?;
            let call_id = item
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or("tool_call")
                .to_string();
            let tool_name = extract_codex_tool_name(item);
            let summary = item
                .get("summary")
                .or_else(|| item.get("command"))
                .or_else(|| item.get("prompt"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            if is_subagent_descriptor(
                item.get("type").and_then(Value::as_str),
                item.get("name").and_then(Value::as_str),
                None,
            ) {
                return Some(ChatTurnEvent::SubAgentUpdated {
                    sub_agent_id: call_id,
                    role: extract_subagent_role(item, "Sub-agent"),
                    status: "running".to_string(),
                    summary,
                });
            }
            Some(ChatTurnEvent::ToolCallStarted {
                call_id,
                tool_name,
                summary,
            })
        }
        "item/completed" => {
            let item = params.get("item")?;
            let call_id = item
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or("tool_call")
                .to_string();
            let tool_name = extract_codex_tool_name(item);
            let status_failed = item
                .get("status")
                .and_then(Value::as_str)
                .is_some_and(is_failed_tool_status);
            let explicit_error = item
                .get("error")
                .and_then(extract_tool_error_text)
                .or_else(|| params.get("error").and_then(extract_tool_error_text));
            let result_is_error = item
                .get("result")
                .and_then(|r| r.get("isError").or_else(|| r.get("is_error")))
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let succeeded = !status_failed && explicit_error.is_none() && !result_is_error;
            let summary = if succeeded {
                item.get("summary")
                    .or_else(|| item.get("output"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
            } else {
                extract_codex_failure_summary(
                    item,
                    params,
                    explicit_error,
                    result_is_error,
                    secrets,
                )
            };
            if is_subagent_descriptor(
                item.get("type").and_then(Value::as_str),
                item.get("name").and_then(Value::as_str),
                None,
            ) {
                return Some(ChatTurnEvent::SubAgentUpdated {
                    sub_agent_id: call_id,
                    role: extract_subagent_role(item, "Sub-agent"),
                    status: if succeeded { "completed" } else { "failed" }.to_string(),
                    summary,
                });
            }
            Some(ChatTurnEvent::ToolCallCompleted {
                call_id,
                tool_name,
                succeeded,
                summary,
            })
        }
        "thread/tokenUsage/updated" => {
            let (used_tokens, explicit_max_tokens) = extract_codex_token_usage(params)?;
            let max_tokens = explicit_max_tokens.unwrap_or(200_000);
            Some(ChatTurnEvent::ContextUsageUpdated {
                used_tokens,
                max_tokens,
            })
        }
        "turn/completed" => {
            let status = params
                .get("turn")
                .and_then(|t| t.get("status"))
                .or_else(|| params.get("status"))
                .and_then(Value::as_str)
                .unwrap_or("completed");
            if matches!(status, "interrupted" | "cancelled") {
                return Some(ChatTurnEvent::TurnInterrupted {
                    partial_text: params
                        .get("partialText")
                        .and_then(Value::as_str)
                        .map(str::to_string),
                    reason: "turn interrupted".to_string(),
                });
            }
            if status == "failed" {
                return Some(ChatTurnEvent::TurnFailed {
                    error: params
                        .get("error")
                        .and_then(Value::as_str)
                        .unwrap_or("codex turn failed")
                        .to_string(),
                    retryable: true,
                });
            }
            let final_text = params
                .get("finalText")
                .or_else(|| params.get("text"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let model = params
                .get("model")
                .and_then(Value::as_str)
                .map(str::to_string);
            Some(ChatTurnEvent::TurnCompleted { final_text, model })
        }
        "turn/interrupted" => Some(ChatTurnEvent::TurnInterrupted {
            partial_text: params
                .get("partialText")
                .and_then(Value::as_str)
                .map(str::to_string),
            reason: params
                .get("reason")
                .and_then(Value::as_str)
                .unwrap_or("interrupted")
                .to_string(),
        }),
        "turn/failed" => Some(ChatTurnEvent::TurnFailed {
            error: params
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("codex turn failed")
                .to_string(),
            retryable: params
                .get("retryable")
                .and_then(Value::as_bool)
                .unwrap_or(true),
        }),
        _ => None,
    }
}
