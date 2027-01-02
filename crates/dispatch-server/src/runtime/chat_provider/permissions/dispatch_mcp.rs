//! Fail-closed verification and detection of Dispatch MCP tool calls across ACP
//! `session/request_permission` and Codex `mcpServer/elicitation/request` flows.

use dispatch_core::{
    AgentId, ChatAutonomyMode, ChatSessionId, ProductId, ProjectId, RoomId, RuntimeKind, TicketId,
};
use serde_json::Value;

use super::super::super::types::McpBridgeConfig;
use super::facts::{
    collect_object_values, contains_whitespace_padded_key, normalize_acp_raw_input_objects,
};
use super::paths::collect_acp_target_paths_and_cwds;

pub(in super::super) const ALLOWED_COMMS_ROOM_MCP_TOOLS: &[&str] = &[
    "list_reachable_agents",
    "post_room_message",
    "invite_to_room",
    "escalate_to_owner",
    "close_agent_room",
    "ask_question",
];

/// Exact allowlist of real MCP tools registered by `crates/dispatch-mcp/src/server.rs`
/// for non-`PlanReadOnly` `/chat` turns.
pub(in super::super) const ALLOWED_DISPATCH_CHAT_MCP_TOOLS: &[&str] = &[
    "dispatch_status",
    "dispatch_get_task_context",
    "dispatch_report_progress",
    "dispatch_ask_question",
    "dispatch_consult_agent",
    "dispatch_create_child_ticket",
    "dispatch_upload_artifact",
    "dispatch_report_pr",
    "list_reachable_agents",
    "open_agent_room",
    "post_room_message",
    "invite_to_room",
    "escalate_to_owner",
    "close_agent_room",
    "ask_question",
];

pub(in super::super) fn comms_room_scoped_bridge_room_id(bridge: &McpBridgeConfig) -> Option<&str> {
    if !bridge.comms_room_scoped {
        return None;
    }
    bridge
        .extra_env
        .get("DISPATCH_COMMS_ROOM_ID")
        .map(String::as_str)
        .map(str::trim)
        .filter(|rid| RoomId::new(*rid).is_ok())
}

fn parse_verified_dispatch_mcp_tool_name(
    raw: &str,
    allowed_tools: &[&'static str],
) -> Option<&'static str> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let normalized = trimmed.to_ascii_lowercase();
    let after_label = normalized
        .strip_prefix("mcp tool:")
        .or_else(|| normalized.strip_prefix("mcp tool "))
        .or_else(|| normalized.strip_prefix("mcp_tool "))
        .or_else(|| normalized.strip_prefix("mcp: "))
        .map(str::trim_start)
        .unwrap_or(normalized.as_str());
    let candidate = if let Some((left, right)) = after_label.split_once(": ") {
        let left_trimmed = left.trim();
        let right_trimmed = right.trim();
        if let Some(left_tool) = left_trimmed.strip_prefix("dispatch-") {
            if left_tool == right_trimmed {
                right_trimmed
            } else {
                return None;
            }
        } else if left_trimmed == "dispatch" {
            right_trimmed
        } else {
            return None;
        }
    } else {
        after_label
            .strip_prefix("mcp__dispatch__")
            .or_else(|| after_label.strip_prefix("mcp_dispatch_"))
            .or_else(|| after_label.strip_prefix("dispatch__"))
            .or_else(|| after_label.strip_prefix("dispatch-"))
            .or_else(|| after_label.strip_prefix("dispatch:").map(str::trim_start))
            .or_else(|| after_label.strip_prefix("dispatch/"))
            .or_else(|| after_label.strip_prefix("dispatch."))
            .or_else(|| after_label.strip_prefix("mcp:dispatch:"))
            .or_else(|| after_label.strip_prefix("mcp/dispatch/"))
            .unwrap_or(after_label)
    };
    allowed_tools
        .iter()
        .copied()
        .find(|allowed| *allowed == candidate)
}

fn parse_verified_comms_room_mcp_tool_name(raw: &str) -> Option<&'static str> {
    parse_verified_dispatch_mcp_tool_name(raw, ALLOWED_COMMS_ROOM_MCP_TOOLS)
}

fn has_interior_sep(s: &str, sep: char) -> bool {
    s.match_indices(sep)
        .any(|(idx, _)| idx > 0 && idx + sep.len_utf8() < s.len())
}

fn is_conflicting_dispatch_tool_ident(ident: &str) -> bool {
    const CONFLICTING_DISPATCH_TOOLS: &[&str] = &[
        "open_agent_room",
        "get_task_context",
        "create_child_ticket",
        "report_progress",
        "ask_owner_question",
        "consult_agent",
        "request_consultation",
        "upload_artifact",
        "report_pr",
    ];
    ident.starts_with("dispatch_")
        || ident.starts_with("mcp__")
        || ident.starts_with("mcp_dispatch_")
        || CONFLICTING_DISPATCH_TOOLS.contains(&ident)
}

fn has_camel_case_boundary(ident: &str) -> bool {
    let bytes = ident.as_bytes();
    for i in 1..bytes.len() {
        let prev = bytes[i - 1];
        let curr = bytes[i];
        if prev.is_ascii_lowercase() && curr.is_ascii_uppercase() {
            return true;
        }
        if prev.is_ascii_uppercase()
            && curr.is_ascii_uppercase()
            && i + 1 < bytes.len()
            && bytes[i + 1].is_ascii_lowercase()
            && !(i + 2 == bytes.len() && bytes[i + 1] == b's')
        {
            return true;
        }
    }
    false
}

fn split_camel_case_words_lowercase(ident: &str) -> Vec<String> {
    let bytes = ident.as_bytes();
    if bytes.is_empty() {
        return Vec::new();
    }
    let mut words = Vec::new();
    let mut start = 0usize;
    for i in 1..bytes.len() {
        let prev = bytes[i - 1];
        let curr = bytes[i];
        let is_boundary = (prev.is_ascii_lowercase() && curr.is_ascii_uppercase())
            || (prev.is_ascii_uppercase()
                && curr.is_ascii_uppercase()
                && i + 1 < bytes.len()
                && bytes[i + 1].is_ascii_lowercase()
                && !(i + 2 == bytes.len() && bytes[i + 1] == b's'));
        if is_boundary {
            words.push(ident[start..i].to_ascii_lowercase());
            start = i;
        }
    }
    words.push(ident[start..].to_ascii_lowercase());
    words
}

fn is_canonical_comms_arg_id(value: &str, prefix: &str) -> bool {
    let Some(suffix) = value.strip_prefix(prefix) else {
        return false;
    };
    !suffix.is_empty()
        && suffix
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

fn collect_verified_comms_room_arg_values<'a>(
    matched_tool: &str,
    raw_input_objs: &'a [Value],
    expected_room_id: Option<&'a str>,
) -> Vec<&'a str> {
    let allows_room_id = matches!(
        matched_tool,
        "post_room_message"
            | "invite_to_room"
            | "escalate_to_owner"
            | "close_agent_room"
            | "ask_question"
    );
    let allows_agent_id = matched_tool == "invite_to_room";
    let allows_mentioned_agent_ids = matched_tool == "post_room_message";

    let expected_room_id = expected_room_id
        .map(str::trim)
        .filter(|rid| !rid.is_empty());

    let mut values = Vec::new();
    let mut saw_raw_room_id = false;
    let mut raw_room_id_mismatch = false;

    for obj in raw_input_objs {
        let Some(map) = obj.as_object() else {
            continue;
        };
        if allows_room_id
            && let Some(room_id_val) = map.get("room_id")
            && !room_id_val.is_null()
        {
            saw_raw_room_id = true;
            match room_id_val.as_str() {
                Some(room_id)
                    if expected_room_id.is_none_or(|expected| room_id == expected)
                        && RoomId::new(room_id).is_ok()
                        && is_canonical_comms_arg_id(room_id, "room_") =>
                {
                    if !values.contains(&room_id) {
                        values.push(room_id);
                    }
                }
                _ => {
                    raw_room_id_mismatch = true;
                }
            }
        }
        if allows_agent_id
            && let Some(agent_id) = map.get("agent_id").and_then(Value::as_str)
            && AgentId::new(agent_id).is_ok()
            && is_canonical_comms_arg_id(agent_id, "agent_")
            && !values.contains(&agent_id)
        {
            values.push(agent_id);
        }
        if allows_mentioned_agent_ids
            && let Some(mentioned) = map.get("mentioned_agent_ids").and_then(Value::as_array)
        {
            for item in mentioned {
                if let Some(agent_id) = item.as_str()
                    && AgentId::new(agent_id).is_ok()
                    && is_canonical_comms_arg_id(agent_id, "agent_")
                    && !values.contains(&agent_id)
                {
                    values.push(agent_id);
                }
            }
        }
    }

    if allows_room_id
        && !saw_raw_room_id
        && !raw_room_id_mismatch
        && let Some(expected) = expected_room_id
        && RoomId::new(expected).is_ok()
        && is_canonical_comms_arg_id(expected, "room_")
        && !values.contains(&expected)
    {
        values.push(expected);
    }

    values
}

fn collect_verified_dispatch_chat_arg_values<'a>(
    matched_tool: &str,
    raw_input_objs: &'a [Value],
) -> Vec<&'a str> {
    let allows_room_id = matches!(
        matched_tool,
        "post_room_message"
            | "invite_to_room"
            | "escalate_to_owner"
            | "close_agent_room"
            | "ask_question"
    );
    let allows_agent_id = matched_tool == "invite_to_room";
    let allows_target_agent_id = matched_tool == "dispatch_consult_agent";
    let allows_assigned_agent_id = matched_tool == "dispatch_create_child_ticket";
    let allows_mentioned_agent_ids =
        matches!(matched_tool, "post_room_message" | "open_agent_room");
    let allows_participant_agent_ids = matched_tool == "open_agent_room";
    let allows_ticket_id = matches!(
        matched_tool,
        "dispatch_get_task_context"
            | "dispatch_report_progress"
            | "dispatch_ask_question"
            | "dispatch_consult_agent"
            | "dispatch_create_child_ticket"
            | "dispatch_upload_artifact"
            | "dispatch_report_pr"
            | "open_agent_room"
    );
    let allows_product_id = matched_tool == "open_agent_room";
    let allows_project_id = matched_tool == "open_agent_room";
    let allows_parent_chat_session_id = matched_tool == "open_agent_room";
    let allows_chat_session_id = matched_tool == "ask_question";

    let mut values = Vec::new();
    let mut push_unique = |val: &'a str| {
        if !values.contains(&val) {
            values.push(val);
        }
    };

    for obj in raw_input_objs {
        let Some(map) = obj.as_object() else {
            continue;
        };
        if allows_room_id
            && let Some(room_id) = map.get("room_id").and_then(Value::as_str)
            && RoomId::new(room_id).is_ok()
            && is_canonical_comms_arg_id(room_id, "room_")
        {
            push_unique(room_id);
        }
        if allows_agent_id
            && let Some(agent_id) = map.get("agent_id").and_then(Value::as_str)
            && AgentId::new(agent_id).is_ok()
            && is_canonical_comms_arg_id(agent_id, "agent_")
        {
            push_unique(agent_id);
        }
        if allows_target_agent_id
            && let Some(agent_id) = map.get("target_agent_id").and_then(Value::as_str)
            && AgentId::new(agent_id).is_ok()
            && is_canonical_comms_arg_id(agent_id, "agent_")
        {
            push_unique(agent_id);
        }
        if allows_assigned_agent_id
            && let Some(agent_id) = map.get("assigned_agent_id").and_then(Value::as_str)
            && AgentId::new(agent_id).is_ok()
            && is_canonical_comms_arg_id(agent_id, "agent_")
        {
            push_unique(agent_id);
        }
        if allows_mentioned_agent_ids
            && let Some(mentioned) = map.get("mentioned_agent_ids").and_then(Value::as_array)
        {
            for item in mentioned {
                if let Some(agent_id) = item.as_str()
                    && AgentId::new(agent_id).is_ok()
                    && is_canonical_comms_arg_id(agent_id, "agent_")
                {
                    push_unique(agent_id);
                }
            }
        }
        if allows_participant_agent_ids
            && let Some(participants) = map.get("participant_agent_ids").and_then(Value::as_array)
        {
            for item in participants {
                if let Some(agent_id) = item.as_str()
                    && AgentId::new(agent_id).is_ok()
                    && is_canonical_comms_arg_id(agent_id, "agent_")
                {
                    push_unique(agent_id);
                }
            }
        }
        if allows_ticket_id
            && let Some(ticket_id) = map.get("ticket_id").and_then(Value::as_str)
            && TicketId::new(ticket_id).is_ok()
            && is_canonical_comms_arg_id(ticket_id, "ticket_")
        {
            push_unique(ticket_id);
        }
        if allows_product_id
            && let Some(product_id) = map.get("product_id").and_then(Value::as_str)
            && ProductId::new(product_id).is_ok()
            && is_canonical_comms_arg_id(product_id, "prod_")
        {
            push_unique(product_id);
        }
        if allows_project_id
            && let Some(project_id) = map.get("project_id").and_then(Value::as_str)
            && ProjectId::new(project_id).is_ok()
            && is_canonical_comms_arg_id(project_id, "proj_")
        {
            push_unique(project_id);
        }
        if allows_parent_chat_session_id
            && let Some(chat_id) = map.get("parent_chat_session_id").and_then(Value::as_str)
            && ChatSessionId::new(chat_id).is_ok()
            && is_canonical_comms_arg_id(chat_id, "chat_")
        {
            push_unique(chat_id);
        }
        if allows_chat_session_id
            && let Some(chat_id) = map.get("chat_session_id").and_then(Value::as_str)
            && ChatSessionId::new(chat_id).is_ok()
            && is_canonical_comms_arg_id(chat_id, "chat_")
        {
            push_unique(chat_id);
        }
    }

    values
}

/// Returns `true` when a non-empty `toolCall.title` conflicts with an already-verified structured
/// Dispatch MCP tool identifier (`matched_tool`).
///
/// Human-readable labels and Dispatch MCP descriptions (including an explicit allowlist of
/// recognized Dispatch MCP `snake_case` parameter/status names, exact canonical lowercase ID
/// argument values scoped to `matched_tool`'s parameters, literal `room_*` schema globs, and label
/// prefixes like `"Dispatch: Post message to room"`) are allowed, while titles that identify a
/// different tool (single-token non-matching identifiers, other Dispatch tools, any unrecognized
/// `_`-containing identifier outside `allowed_arg_values`, any camelCase/PascalCase identifier,
/// `mcp__*` / non-`dispatch` namespaced tools, interior namespace/path separators like `/bin/bash`,
/// `Edit/Write`, `github:delete`, or shell/filesystem/edit keywords) are rejected fail-closed.
fn title_conflicts_with_dispatch_mcp_tool(
    title: &str,
    matched_tool: &str,
    allowed_tools: &[&'static str],
    allowed_snake_identifiers: &[&str],
    allowed_slash_tokens: &[&str],
    allowed_arg_values: &[&str],
) -> bool {
    let trimmed = title.trim();
    if trimmed.is_empty() {
        return false;
    }
    if let Some(parsed) = parse_verified_dispatch_mcp_tool_name(trimmed, allowed_tools) {
        return parsed != matched_tool;
    }
    // Any single-token title (no whitespace) that did not parse as `matched_tool` is treated as
    // a conflicting tool identifier (e.g., "open_agent_room", "mcp__dispatch__open_agent_room",
    // "Bash", "Edit", "dispatch:foo").
    if !trimmed.chars().any(char::is_whitespace) {
        return true;
    }

    const FORBIDDEN_TITLE_TOOL_KEYWORDS: &[&str] = &[
        "bash",
        "sh",
        "zsh",
        "shell",
        "terminal",
        "exec",
        "execute",
        "powershell",
        "cmd",
        "edit",
        "write",
        "delete",
        "patch",
        "curl",
        "wget",
        "sudo",
        "rm",
        "filesystem",
    ];
    const NAMESPACED_TOOL_PREFIXES: &[&str] = &[
        "mcp__",
        "mcp_dispatch_",
        "mcp:",
        "mcp/",
        "dispatch__",
        "dispatch:",
        "dispatch/",
        "dispatch.",
    ];
    let is_wrapper = |c: char| {
        matches!(
            c,
            '`' | '\'' | '"' | '(' | ')' | '[' | ']' | '{' | '}' | ',' | ';' | '!' | '?'
        )
    };

    for raw_token in trimmed.split_whitespace() {
        let cleaned = raw_token.trim_matches(is_wrapper);
        if cleaned.is_empty() {
            continue;
        }
        let raw_token_core = cleaned
            .trim_end_matches([':', '.'])
            .trim_matches(is_wrapper);
        if raw_token_core.is_empty() {
            continue;
        }
        let token_core = raw_token_core.to_ascii_lowercase();
        if let Some(parsed) = parse_verified_dispatch_mcp_tool_name(&token_core, allowed_tools) {
            if parsed != matched_tool {
                return true;
            }
            continue;
        }
        if NAMESPACED_TOOL_PREFIXES.iter().any(|prefix| {
            token_core
                .strip_prefix(prefix)
                .is_some_and(|rest| !rest.is_empty())
        }) {
            return true;
        }
        // Permit exact prose slash tokens from Dispatch's own MCP tool descriptions (e.g.
        // `"stop/hold"` on `dispatch_get_task_context`, `"stop/hold/checkpoint"` on
        // `dispatch_report_progress`) without weakening general interior-slash rejection.
        if allowed_slash_tokens.contains(&token_core.as_str()) {
            continue;
        }
        // Reject interior namespace/path separators (`:` or `/` with non-empty left and right
        // segments, e.g. `/bin/bash`, `Edit/Write`, `github:delete`, `other:post_room_message`)
        // and double-underscore MCP separators (`other__post_room_message`), while allowing
        // trailing label colons (`"Dispatch:"`) and standalone `"/"` (`"lead / executive"`).
        if has_interior_sep(&token_core, ':')
            || has_interior_sep(&token_core, '/')
            || token_core.contains("__")
        {
            return true;
        }
        // Reject non-dispatch dot-namespaced or hyphen-namespaced tool identifiers (e.g.
        // `other.post_room_message`, `other-post_room_message`, `dispatch-run_command`,
        // `github.create_issue`), since valid `dispatch.<tool>` and `dispatch-<tool>` tokens
        // already matched above.
        if has_interior_sep(&token_core, '.')
            && token_core.split('.').skip(1).any(|seg| {
                parse_verified_dispatch_mcp_tool_name(seg, allowed_tools).is_some()
                    || is_conflicting_dispatch_tool_ident(seg)
                    || seg.contains('_')
            })
        {
            return true;
        }
        if has_interior_sep(&token_core, '-')
            && token_core.split('-').skip(1).any(|seg| {
                parse_verified_dispatch_mcp_tool_name(seg, allowed_tools).is_some()
                    || is_conflicting_dispatch_tool_ident(seg)
                    || seg.contains('_')
            })
        {
            return true;
        }
        // Permit literal `room_*` schema glob text (e.g. "Communication room identifier (room_*)").
        if token_core == "room_*" {
            continue;
        }

        // Split on non-alphanumeric separators (preserving `_` and original case for identifier
        // and camelCase matching) so separator-joined forbidden keywords (`shell-exec`, `'bash':`),
        // conflicting Dispatch tool identifiers (`open_agent_room`, `dispatch_report_pr`), and
        // camelCase/PascalCase tool identifiers (`runCommand`, `writeFile`, `execShell`) cannot
        // slip through.
        for raw_ident in raw_token_core.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_')) {
            if raw_ident.is_empty() {
                continue;
            }
            let ident = raw_ident.to_ascii_lowercase();
            if let Some(parsed) = parse_verified_dispatch_mcp_tool_name(&ident, allowed_tools) {
                if parsed != matched_tool {
                    return true;
                }
                continue;
            }
            if is_conflicting_dispatch_tool_ident(&ident) {
                return true;
            }
            if raw_ident.split('_').any(|segment| {
                let lower_segment = segment.to_ascii_lowercase();
                FORBIDDEN_TITLE_TOOL_KEYWORDS.contains(&lower_segment.as_str())
                    || split_camel_case_words_lowercase(segment)
                        .iter()
                        .any(|word| FORBIDDEN_TITLE_TOOL_KEYWORDS.contains(&word.as_str()))
            }) {
                return true;
            }
            let is_exact_allowed_arg = allowed_arg_values.contains(&raw_ident);
            if ident.contains('_')
                && !allowed_snake_identifiers.contains(&ident.as_str())
                && !is_exact_allowed_arg
            {
                return true;
            }
            if has_camel_case_boundary(raw_ident) {
                return true;
            }
        }
    }
    false
}

fn title_conflicts_with_comms_room_tool(
    title: &str,
    matched_tool: &str,
    allowed_arg_values: &[&str],
) -> bool {
    const ALLOWED_COMMS_TITLE_SNAKE_IDENTIFIERS: &[&str] = &[
        "room_id",
        "mentioned_agent_ids",
        "needs_owner_input",
        "agent_id",
        "turn_id",
        "turn_count",
        "turn_limit",
        "pause_reason",
        "recommended_option",
        "comms_room_id",
        "chat_session_id",
        "multi_select",
        "allow_custom",
        "question_id",
        "awaiting_owner_answer",
        "source_kind",
        "comms_room_title",
    ];
    title_conflicts_with_dispatch_mcp_tool(
        title,
        matched_tool,
        ALLOWED_COMMS_ROOM_MCP_TOOLS,
        ALLOWED_COMMS_TITLE_SNAKE_IDENTIFIERS,
        &[],
        allowed_arg_values,
    )
}

fn title_conflicts_with_dispatch_chat_tool(
    title: &str,
    matched_tool: &str,
    allowed_arg_values: &[&str],
) -> bool {
    const ALLOWED_DISPATCH_CHAT_TITLE_SNAKE_IDENTIFIERS: &[&str] = &[
        "room_id",
        "mentioned_agent_ids",
        "needs_owner_input",
        "agent_id",
        "turn_id",
        "turn_count",
        "turn_limit",
        "pause_reason",
        "recommended_option",
        "comms_room_id",
        "chat_session_id",
        "multi_select",
        "allow_custom",
        "question_id",
        "awaiting_owner_answer",
        "source_kind",
        "comms_room_title",
        "participant_agent_ids",
        "initial_message",
        "parent_chat_session_id",
        "product_id",
        "project_id",
        "ticket_id",
        "execution_id",
        "target_agent_id",
        "assigned_agent_id",
        "required_actions",
        "elapsed_secs_delta",
        "percent_complete",
        "idempotency_key",
        "non_code",
        "verbose_log",
        "content_type",
        "pr_number",
        "head_sha",
        "base_branch",
        "pr_url",
    ];
    let allowed_slash_tokens: &[&str] = match matched_tool {
        "dispatch_get_task_context" => &["stop/hold"],
        "dispatch_report_progress" => &["stop/hold/checkpoint"],
        _ => &[],
    };
    title_conflicts_with_dispatch_mcp_tool(
        title,
        matched_tool,
        ALLOWED_DISPATCH_CHAT_MCP_TOOLS,
        ALLOWED_DISPATCH_CHAT_TITLE_SNAKE_IDENTIFIERS,
        allowed_slash_tokens,
        allowed_arg_values,
    )
}

fn is_verified_dispatch_mcp_permission_request_inner(
    params: &Value,
    allowed_tools: &[&'static str],
    expected_room_id: Option<&str>,
    comms_room_only: bool,
    runtime_kind: RuntimeKind,
) -> bool {
    if contains_whitespace_padded_key(params) {
        return false;
    }
    let Some(params_obj) = params.as_object() else {
        return false;
    };
    let Some(tool_call_val) = params_obj.get("toolCall") else {
        return false;
    };
    let Some(tool_call) = tool_call_val.as_object() else {
        return false;
    };

    let antigravity_mcp_title_tool =
        tool_call
            .get("title")
            .and_then(Value::as_str)
            .and_then(|title| {
                let trimmed = title.trim();
                let starts_with_mcp_tool = trimmed
                    .get(.."mcp tool ".len())
                    .is_some_and(|prefix| prefix.eq_ignore_ascii_case("mcp tool "));
                starts_with_mcp_tool
                    .then(|| parse_verified_dispatch_mcp_tool_name(trimmed, allowed_tools))
                    .flatten()
            });

    let is_antigravity_call_mcp_tool = runtime_kind == RuntimeKind::Antigravity
        && tool_call
            .get("name")
            .and_then(Value::as_str)
            .map(str::trim)
            .is_some_and(|name| name.eq_ignore_ascii_case("call_mcp_tool"));

    if is_antigravity_call_mcp_tool && antigravity_mcp_title_tool.is_none() {
        return false;
    }

    // Antigravity ACP emits `kind: "execute"` for MCP tool calls alongside either a structured
    // direct `name` (e.g. `mcp_dispatch_<tool>` or `<tool>`) or its `call_mcp_tool` wrapper
    // (`name: "call_mcp_tool"` with verified `ServerName`/`ToolName`/`Arguments`) plus an
    // `"MCP Tool <tool>"` title. Permit `"execute"` ONLY when the runtime is Antigravity AND
    // `title` (prefixed with `"MCP Tool "`) and the structured tool identifier resolve to the exact
    // same allowlisted Dispatch MCP tool.
    let allow_execute_kind = runtime_kind == RuntimeKind::Antigravity
        && if is_antigravity_call_mcp_tool {
            antigravity_mcp_title_tool.is_some()
        } else {
            antigravity_mcp_title_tool
                .zip(
                    tool_call
                        .get("name")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|name| !name.is_empty())
                        .and_then(|name| {
                            parse_verified_dispatch_mcp_tool_name(name, allowed_tools)
                        }),
                )
                .is_some_and(|(title_tool, name_tool)| title_tool == name_tool)
        };

    for container in [params_obj, tool_call] {
        if let Some(kind_val) = container.get("kind")
            && !kind_val.is_null()
        {
            let Some(kind_str) = kind_val.as_str() else {
                return false;
            };
            let normalized_kind = kind_str.trim().to_ascii_lowercase();
            let is_allowed_kind = matches!(
                normalized_kind.as_str(),
                "" | "other" | "mcp" | "tool" | "mcp_tool"
            ) || (normalized_kind == "execute" && allow_execute_kind);
            if !is_allowed_kind {
                return false;
            }
        }
    }

    for container in [params_obj, tool_call] {
        for server_key in [
            "ServerName",
            "serverName",
            "server",
            "mcpServer",
            "server_name",
            "mcp_server",
        ] {
            if let Some(val) = container.get(server_key)
                && !val.is_null()
            {
                let Some(server_str) = val.as_str() else {
                    return false;
                };
                if !server_str.trim().eq_ignore_ascii_case("dispatch") {
                    return false;
                }
            }
        }
    }

    let mut paths = Vec::new();
    let mut cwds = Vec::new();
    if collect_acp_target_paths_and_cwds("", params, &mut paths, &mut cwds).is_err() {
        return false;
    }
    if !paths.is_empty() || !cwds.is_empty() {
        return false;
    }

    let mut input_objs: Vec<Value> = Vec::new();
    for container in [tool_call, params_obj] {
        for input_key in ["rawInput", "input", "args"] {
            if let Some(raw_input) = container.get(input_key)
                && !raw_input.is_null()
            {
                let valid_raw_input_shape = raw_input.is_object()
                    || raw_input.as_str().is_some_and(|s| {
                        serde_json::from_str::<Value>(s)
                            .map(|v| v.is_object())
                            .unwrap_or(false)
                    });
                if !valid_raw_input_shape {
                    return false;
                }
            }

            let (objs, input_err) = normalize_acp_raw_input_objects(container.get(input_key));
            if input_err || objs.iter().any(contains_whitespace_padded_key) {
                return false;
            }
            input_objs.extend(objs);
        }
    }

    for input_obj in &input_objs {
        if collect_acp_target_paths_and_cwds("", input_obj, &mut paths, &mut cwds).is_err() {
            return false;
        }
        if !paths.is_empty() || !cwds.is_empty() {
            return false;
        }
    }

    let mut matched_tool: Option<&'static str> = None;
    let mut nested_arg_objs: Vec<Value> = Vec::new();

    if is_antigravity_call_mcp_tool {
        if input_objs.is_empty() {
            return false;
        }
        let Some(title_tool) = antigravity_mcp_title_tool else {
            return false;
        };

        let mut wrapper_tool: Option<&'static str> = None;
        for wrapper_val in &input_objs {
            let Some(wrapper_map) = wrapper_val.as_object() else {
                return false;
            };

            const ALLOWED_WRAPPER_KEYS: &[&str] = &[
                "ServerName",
                "serverName",
                "server_name",
                "server",
                "ToolName",
                "toolName",
                "tool_name",
                "tool",
                "Arguments",
                "arguments",
                "input",
            ];
            if wrapper_map
                .keys()
                .any(|k| !ALLOWED_WRAPPER_KEYS.contains(&k.as_str()))
            {
                return false;
            }

            let mut found_server = false;
            for server_key in ["ServerName", "serverName", "server_name", "server"] {
                if let Some(val) = wrapper_map.get(server_key) {
                    let Some(server_str) = val.as_str() else {
                        return false;
                    };
                    if !server_str.trim().eq_ignore_ascii_case("dispatch") {
                        return false;
                    }
                    found_server = true;
                }
            }
            if !found_server {
                return false;
            }

            let mut found_tool = false;
            for tool_key in ["ToolName", "toolName", "tool_name", "tool"] {
                if let Some(val) = wrapper_map.get(tool_key) {
                    let Some(tool_str) = val.as_str() else {
                        return false;
                    };
                    let trimmed = tool_str.trim();
                    if trimmed.is_empty() {
                        return false;
                    }
                    let Some(parsed) =
                        parse_verified_dispatch_mcp_tool_name(trimmed, allowed_tools)
                    else {
                        return false;
                    };
                    match wrapper_tool {
                        None => wrapper_tool = Some(parsed),
                        Some(prev) if prev == parsed => {}
                        Some(_) => return false,
                    }
                    found_tool = true;
                }
            }
            if !found_tool {
                return false;
            }

            for args_key in ["Arguments", "arguments", "input"] {
                if let Some(nested_val) = wrapper_map.get(args_key)
                    && !nested_val.is_null()
                {
                    let valid_nested_shape = nested_val.is_object()
                        || nested_val.as_str().is_some_and(|s| {
                            serde_json::from_str::<Value>(s)
                                .map(|v| v.is_object())
                                .unwrap_or(false)
                        });
                    if !valid_nested_shape {
                        return false;
                    }
                    let (objs, nested_err) = normalize_acp_raw_input_objects(Some(nested_val));
                    if nested_err || objs.iter().any(contains_whitespace_padded_key) {
                        return false;
                    }
                    for nested_obj in &objs {
                        let mut nested_paths = Vec::new();
                        let mut nested_cwds = Vec::new();
                        if collect_acp_target_paths_and_cwds(
                            "",
                            nested_obj,
                            &mut nested_paths,
                            &mut nested_cwds,
                        )
                        .is_err()
                        {
                            return false;
                        }
                        if !nested_paths.is_empty() || !nested_cwds.is_empty() {
                            return false;
                        }
                    }
                    nested_arg_objs.extend(objs);
                }
            }
        }

        if wrapper_tool != Some(title_tool) {
            return false;
        }
        matched_tool = wrapper_tool;
    }

    for container in std::iter::once(params)
        .chain(std::iter::once(tool_call_val))
        .chain(input_objs.iter())
        .chain(nested_arg_objs.iter())
    {
        if let Some(map) = container.as_object() {
            for (k, v) in map {
                if matches!(
                    k.to_ascii_lowercase().as_str(),
                    "command"
                        | "cmd"
                        | "commandline"
                        | "command_line"
                        | "parsedcmd"
                        | "parsed_cmd"
                        | "shell"
                        | "script"
                        | "argv"
                        | "locations"
                        | "changes"
                ) {
                    let is_empty_collection = matches!(v, Value::Null)
                        || v.as_array().is_some_and(Vec::is_empty)
                        || v.as_object().is_some_and(serde_json::Map::is_empty);
                    if !is_empty_collection {
                        return false;
                    }
                }
            }
        }
    }

    let mut check_ident = |val: Option<&Value>| -> bool {
        let Some(v) = val else {
            return true;
        };
        if v.is_null() {
            return true;
        }
        let Some(s) = v.as_str() else {
            return false;
        };
        if s.trim().is_empty() {
            return true;
        }
        let Some(parsed) = parse_verified_dispatch_mcp_tool_name(s, allowed_tools) else {
            return false;
        };
        match matched_tool {
            None => {
                matched_tool = Some(parsed);
                true
            }
            Some(prev) => prev == parsed,
        }
    };

    for key in ["toolName", "name", "tool"] {
        if is_antigravity_call_mcp_tool && key == "name" {
            continue;
        }
        if !check_ident(tool_call.get(key)) {
            return false;
        }
    }
    for key in ["toolName", "name", "tool"] {
        if !check_ident(params_obj.get(key)) {
            return false;
        }
    }
    drop(check_ident);

    let normalized_expected_room_id = expected_room_id
        .map(str::trim)
        .filter(|rid| !rid.is_empty());
    if let Some(expected_rid) = normalized_expected_room_id {
        for obj in input_objs.iter().chain(nested_arg_objs.iter()) {
            if let Some(room_id_val) = obj.as_object().and_then(|map| map.get("room_id"))
                && !room_id_val.is_null()
                && room_id_val.as_str() != Some(expected_rid)
            {
                return false;
            }
        }
    }

    if let Some(title_val) = tool_call.get("title")
        && !title_val.is_null()
    {
        let Some(title_str) = title_val.as_str() else {
            return false;
        };
        if !title_str.trim().is_empty() {
            match matched_tool {
                Some(structured_tool) => {
                    let arg_objs_slice: &[Value] = if is_antigravity_call_mcp_tool {
                        &nested_arg_objs
                    } else {
                        &input_objs
                    };
                    let conflicts = if comms_room_only {
                        let allowed_arg_values = collect_verified_comms_room_arg_values(
                            structured_tool,
                            arg_objs_slice,
                            normalized_expected_room_id,
                        );
                        title_conflicts_with_comms_room_tool(
                            title_str,
                            structured_tool,
                            &allowed_arg_values,
                        )
                    } else {
                        let allowed_arg_values = collect_verified_dispatch_chat_arg_values(
                            structured_tool,
                            arg_objs_slice,
                        );
                        title_conflicts_with_dispatch_chat_tool(
                            title_str,
                            structured_tool,
                            &allowed_arg_values,
                        )
                    };
                    if conflicts {
                        return false;
                    }
                }
                None => {
                    let Some(parsed) =
                        parse_verified_dispatch_mcp_tool_name(title_str, allowed_tools)
                    else {
                        return false;
                    };
                    matched_tool = Some(parsed);
                }
            }
        }
    }

    matched_tool.is_some()
}

/// Fail-closed verifier for ACP `session/request_permission` requests during a room-scoped
/// `PlanReadOnly` comms turn (`effective_mcp_bridge.comms_room_scoped == true`).
///
/// Permits ONLY verified Dispatch room MCP tools (`list_reachable_agents`, `post_room_message`,
/// `invite_to_room`, `escalate_to_owner`, `close_agent_room`). Strictly rejects `open_agent_room`,
/// filesystem, terminal, command, edit, write, read, non-`dispatch` MCP servers, whitespace-padded
/// keys, non-object rawInput/args, or any unknown/ambiguous request.
pub(in super::super) fn is_verified_comms_room_mcp_permission_request_for_runtime(
    params: &Value,
    expected_room_id: Option<&str>,
    runtime_kind: RuntimeKind,
) -> bool {
    is_verified_dispatch_mcp_permission_request_inner(
        params,
        ALLOWED_COMMS_ROOM_MCP_TOOLS,
        expected_room_id,
        true,
        runtime_kind,
    )
}

#[cfg(test)]
pub(in super::super) fn is_verified_comms_room_mcp_permission_request(
    params: &Value,
    expected_room_id: Option<&str>,
) -> bool {
    is_verified_comms_room_mcp_permission_request_for_runtime(
        params,
        expected_room_id,
        RuntimeKind::CursorCloud,
    )
}

/// Fail-closed verifier for ACP `session/request_permission` requests during non-`PlanReadOnly`
/// `/chat` turns with an attached Dispatch MCP bridge.
///
/// Permits ONLY verified Dispatch MCP tools registered in `crates/dispatch-mcp/src/server.rs`.
/// Strictly rejects non-MCP/privileged `kind` values, non-`dispatch` MCP servers, whitespace-padded
/// keys, filesystem/command fields, non-object `rawInput`/`args`, mismatched identifiers,
/// conflicting titles, or any unknown/ambiguous request.
pub(in super::super) fn is_verified_dispatch_chat_mcp_permission_request_for_runtime(
    params: &Value,
    runtime_kind: RuntimeKind,
) -> bool {
    is_verified_dispatch_mcp_permission_request_inner(
        params,
        ALLOWED_DISPATCH_CHAT_MCP_TOOLS,
        None,
        false,
        runtime_kind,
    )
}

#[cfg(test)]
pub(in super::super) fn is_verified_dispatch_chat_mcp_permission_request(params: &Value) -> bool {
    is_verified_dispatch_chat_mcp_permission_request_for_runtime(params, RuntimeKind::CursorCloud)
}

fn tool_name_looks_like_mcp(raw: &str) -> bool {
    let lower = raw.trim().to_ascii_lowercase();
    if lower.is_empty() {
        return false;
    }
    lower == "call_mcp_tool"
        || lower == "dispatch"
        || lower.starts_with("mcp_")
        || lower.starts_with("mcp:")
        || lower.starts_with("mcp-")
        || lower.starts_with("mcp/")
        || lower.starts_with("dispatch-")
        || lower.starts_with("dispatch_")
        || lower.starts_with("dispatch:")
        || lower.starts_with("dispatch/")
        || lower.contains("mcp")
}

fn title_looks_like_mcp(raw: &str) -> bool {
    let lower = raw.trim().to_ascii_lowercase();
    if lower.is_empty() {
        return false;
    }
    lower == "call_mcp_tool"
        || lower.contains("call_mcp_tool")
        || lower.starts_with("mcp")
        || lower.contains("mcp_")
        || lower.contains("mcp:")
        || lower.contains("mcp/")
        || lower.contains(" mcp ")
        || lower.ends_with(" mcp")
        || lower.starts_with("dispatch:")
        || lower.starts_with("dispatch-")
        || lower.starts_with("dispatch_")
        || lower.starts_with("dispatch/")
        || lower.contains("dispatch-mcp")
        || lower.contains("dispatch_mcp")
}

pub(in super::super) fn acp_permission_looks_like_mcp(params: &Value, tool_kind: &str) -> bool {
    let lower_kind = tool_kind.trim().to_ascii_lowercase();
    if matches!(lower_kind.as_str(), "mcp" | "mcp_tool" | "tool" | "other") {
        return true;
    }
    let mut containers: Vec<Value> = vec![params.clone()];
    for input_key in ["rawInput", "input", "args"] {
        let (objs, _) = normalize_acp_raw_input_objects(params.get(input_key));
        containers.extend(objs);
    }
    if let Some(tc_val) = params.get("toolCall") {
        let mut tool_calls = Vec::new();
        collect_object_values(Some(tc_val), &mut tool_calls);
        for tc in tool_calls {
            containers.push(tc.clone());
            for input_key in ["rawInput", "input", "args"] {
                let (objs, _) = normalize_acp_raw_input_objects(tc.get(input_key));
                containers.extend(objs);
            }
        }
    }

    for container in &containers {
        let Some(map) = container.as_object() else {
            continue;
        };
        for (k, v) in map {
            if v.is_null() {
                continue;
            }
            let key_lower = k.trim().to_ascii_lowercase();
            if matches!(
                key_lower.as_str(),
                "servername"
                    | "server"
                    | "mcpserver"
                    | "server_name"
                    | "mcp_server"
                    | "mcptool"
                    | "mcp_tool"
            ) {
                return true;
            }
            if matches!(
                key_lower.as_str(),
                "toolname" | "name" | "tool" | "tool_name"
            ) && v.as_str().is_some_and(tool_name_looks_like_mcp)
            {
                return true;
            }
            if key_lower == "title" && v.as_str().is_some_and(title_looks_like_mcp) {
                return true;
            }
        }
        // Detect Antigravity's `call_mcp_tool` wrapper body (`ToolName` + `Arguments`).
        if map.get("ToolName").is_some_and(|v| !v.is_null())
            && map.get("Arguments").is_some_and(|v| !v.is_null())
        {
            return true;
        }
    }
    false
}

/// Strictly fail-closed gate for Codex `mcpServer/elicitation/request` server-to-client RPCs.
///
/// Codex (`feature.tool_call_mcp_elicitation = true`) sends an empty-schema form elicitation
/// before executing MCP tool calls under `on-request` / `untrusted` approval policies. Dispatch
/// ONLY auto-accepts empty-schema form elicitations targeting its own attached `"dispatch"` MCP
/// bridge on the active Codex thread (and matching `turnId` once known). Whenever the bridge is
/// room-scoped (`comms_room_scoped == true`) or `effective_autonomy == PlanReadOnly`, Dispatch
/// enforces a valid non-empty `DISPATCH_COMMS_ROOM_ID` plus room-scoped `_meta` tool and `room_id`
/// checks across all autonomy modes.
pub(in super::super) fn should_accept_codex_mcp_elicitation(
    params: &Value,
    effective_autonomy: ChatAutonomyMode,
    mcp_bridge: Option<&McpBridgeConfig>,
    active_thread_id: &str,
    active_turn_id: Option<&str>,
) -> bool {
    let Some(bridge) = mcp_bridge else {
        return false;
    };

    // Only allow Dispatch's own attached `"dispatch"` MCP server (never third-party or `codex_apps`).
    let Some(server_name) = params.get("serverName").and_then(Value::as_str) else {
        return false;
    };
    if server_name.trim() != "dispatch" {
        return false;
    }

    // If `threadId` is present and non-null, it must be a non-blank string matching the active
    // Codex thread.
    if let Some(tid_val) = params.get("threadId")
        && !tid_val.is_null()
    {
        let Some(tid_str) = tid_val.as_str() else {
            return false;
        };
        let trimmed_tid = tid_str.trim();
        if trimmed_tid.is_empty() || trimmed_tid != active_thread_id {
            return false;
        }
    }

    // If `turnId` is present and non-null, it must be a non-blank string and match `active_turn_id`
    // once known.
    if let Some(turn_val) = params.get("turnId")
        && !turn_val.is_null()
    {
        let Some(turn_str) = turn_val.as_str() else {
            return false;
        };
        let trimmed_turn = turn_str.trim();
        if trimmed_turn.is_empty() {
            return false;
        }
        if let Some(expected_turn_id) = active_turn_id
            && trimmed_turn != expected_turn_id
        {
            return false;
        }
    }

    // Only accept form-mode MCP tool-call approvals; never auto-accept `"url"` OAuth/browser
    // elicitations or unknown modes.
    let Some(mode) = params.get("mode").and_then(Value::as_str).map(str::trim) else {
        return false;
    };
    if !matches!(mode, "form" | "openai/form" | "openaiForm") {
        return false;
    }
    if params.get("url").is_some_and(|v| !v.is_null()) {
        return false;
    }

    // Never auto-accept interactive forms requesting user-supplied fields; `dispatch-mcp` never
    // asks for form input and Codex tool-call approvals use an empty schema.
    if let Some(schema) = params.get("requestedSchema")
        && !schema.is_null()
    {
        let Some(schema_obj) = schema.as_object() else {
            return false;
        };
        if let Some(props) = schema_obj.get("properties")
            && !props.is_null()
        {
            let Some(props_obj) = props.as_object() else {
                return false;
            };
            if !props_obj.is_empty() {
                return false;
            }
        }
        if let Some(required) = schema_obj.get("required")
            && !required.is_null()
        {
            let Some(required_arr) = required.as_array() else {
                return false;
            };
            if !required_arr.is_empty() {
                return false;
            }
        }
    }

    // Validate optional `_meta`: if `codex_approval_kind` is present, it must be `"mcp_tool_call"`.
    let meta_obj = match params.get("_meta") {
        None | Some(Value::Null) => None,
        Some(Value::Object(obj)) => Some(obj),
        Some(_) => return false,
    };
    if let Some(meta) = meta_obj
        && let Some(kind_val) = meta.get("codex_approval_kind")
        && !kind_val.is_null()
        && kind_val.as_str().map(str::trim) != Some("mcp_tool_call")
    {
        return false;
    }

    if bridge.comms_room_scoped || effective_autonomy == ChatAutonomyMode::PlanReadOnly {
        let Some(expected_room_id) = comms_room_scoped_bridge_room_id(bridge) else {
            return false;
        };
        if let Some(meta) = meta_obj {
            for key in ["tool_name", "toolName", "name", "tool"] {
                if let Some(val) = meta.get(key)
                    && !val.is_null()
                {
                    let tool_str = val.as_str().or_else(|| {
                        val.as_object()
                            .and_then(|obj| {
                                obj.get("name")
                                    .or_else(|| obj.get("tool_name"))
                                    .or_else(|| obj.get("toolName"))
                            })
                            .and_then(Value::as_str)
                    });
                    let Some(raw_tool) = tool_str else {
                        return false;
                    };
                    if parse_verified_comms_room_mcp_tool_name(raw_tool).is_none() {
                        return false;
                    }
                }
            }
            for args_key in ["tool_params", "toolParams", "arguments", "input"] {
                if let Some(args_val) = meta.get(args_key)
                    && !args_val.is_null()
                {
                    let parsed_owned: Option<serde_json::Map<String, Value>> = match args_val {
                        Value::Object(_) => None,
                        Value::String(raw) => match serde_json::from_str::<Value>(raw) {
                            Ok(Value::Object(obj)) => Some(obj),
                            _ => return false,
                        },
                        _ => return false,
                    };
                    let args_obj = match (args_val, parsed_owned.as_ref()) {
                        (Value::Object(obj), _) => obj,
                        (_, Some(obj)) => obj,
                        _ => return false,
                    };
                    for rid_key in ["room_id", "roomId"] {
                        if let Some(rid_val) = args_obj.get(rid_key)
                            && !rid_val.is_null()
                        {
                            let Some(rid) = rid_val.as_str().map(str::trim) else {
                                return false;
                            };
                            if rid != expected_room_id {
                                return false;
                            }
                        }
                    }
                }
            }
        }
    }
    true
}
