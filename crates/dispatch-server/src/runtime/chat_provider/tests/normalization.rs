use super::super::*;
use super::helpers::{ScriptedAcpTransport, sample_turn_request};

#[test]
fn first_class_providers_declare_honest_capabilities_and_degrade_when_unconfigured() {
    let reg = HarnessProviderRegistry::default_unconfigured();
    let descriptors = reg.list_descriptors();
    assert_eq!(descriptors.len(), 3);

    let codex = reg.get(RuntimeKind::Codex).unwrap().descriptor();
    assert!(!codex.configured);
    assert!(codex.capabilities.supports_streaming);
    assert!(codex.capabilities.supports_session_resume);
    assert!(codex.capabilities.supports_mcp);
    assert!(codex.capabilities.supports_steer);
    assert!(codex.capabilities.supports_interrupt);
    assert!(codex.capabilities.supports_worktree_edits);
    assert!(codex.capabilities.supports_native_compact);

    let cursor = reg.get(RuntimeKind::CursorCloud).unwrap().descriptor();
    assert!(!cursor.configured);
    assert!(!cursor.capabilities.supports_streaming);
    assert!(cursor.capabilities.supports_session_resume);
    assert!(!cursor.capabilities.supports_mcp);
    assert!(!cursor.capabilities.supports_steer);
    assert!(cursor.capabilities.supports_interrupt);
    assert!(!cursor.capabilities.supports_worktree_edits);
    assert!(!cursor.capabilities.supports_native_compact);

    let agy = reg.get(RuntimeKind::Antigravity).unwrap().descriptor();
    assert!(!agy.configured);
    assert!(agy.capabilities.supports_streaming);
    assert!(agy.capabilities.supports_session_resume);
    assert!(agy.capabilities.supports_mcp);
    assert!(agy.capabilities.supports_steer);
    assert!(agy.capabilities.supports_interrupt);
    assert!(agy.capabilities.supports_worktree_edits);
    assert!(!agy.capabilities.supports_native_compact);

    let cursor_acp = AcpChatProvider::cursor_local_unconfigured().descriptor();
    assert!(!cursor_acp.configured);
    assert!(cursor_acp.capabilities.supports_streaming);
    assert!(cursor_acp.capabilities.supports_session_resume);
    assert!(cursor_acp.capabilities.supports_mcp);
    assert!(cursor_acp.capabilities.supports_steer);
    assert!(cursor_acp.capabilities.supports_interrupt);
    assert!(cursor_acp.capabilities.supports_worktree_edits);
    assert!(!cursor_acp.capabilities.supports_native_compact);
}

#[test]
fn codex_notification_normalization_covers_delta_tools_and_terminal_events() {
    let delta =
        normalize_codex_notification("item/agentMessage/delta", &json!({ "delta": "hello " }))
            .unwrap();
    assert_eq!(delta.kind(), ChatTurnEventKind::DeltaText);
    assert_eq!(delta.to_payload_json()["delta"], "hello ");

    let started = normalize_codex_notification(
        "item/started",
        &json!({ "item": { "id": "tc_1", "name": "read_file", "summary": "README.md" } }),
    )
    .unwrap();
    assert_eq!(started.kind(), ChatTurnEventKind::ToolCallStarted);

    let completed = normalize_codex_notification(
        "item/completed",
        &json!({ "item": { "id": "tc_1", "name": "read_file", "status": "completed" } }),
    )
    .unwrap();
    assert_eq!(completed.kind(), ChatTurnEventKind::ToolCallCompleted);

    let done = normalize_codex_notification(
        "turn/completed",
        &json!({ "status": "completed", "finalText": "Done.", "model": "gpt-5.3-codex" }),
    )
    .unwrap();
    assert_eq!(done.kind(), ChatTurnEventKind::TurnCompleted);

    let interrupted = normalize_codex_notification(
        "turn/completed",
        &json!({ "status": "interrupted", "partialText": "Half" }),
    )
    .unwrap();
    assert_eq!(interrupted.kind(), ChatTurnEventKind::TurnInterrupted);

    let failed = normalize_codex_notification(
        "turn/failed",
        &json!({ "error": "upstream timeout", "retryable": true }),
    )
    .unwrap();
    assert_eq!(failed.kind(), ChatTurnEventKind::TurnFailed);

    let usage = normalize_codex_notification(
        "thread/tokenUsage/updated",
        &json!({
            "tokenUsage": {
                "last": { "totalTokens": 84_000 },
                "modelContextWindow": 200_000
            }
        }),
    )
    .unwrap();
    assert_eq!(usage.kind(), ChatTurnEventKind::ContextUsageUpdated);
    let usage_payload = usage.to_payload_json();
    assert_eq!(usage_payload["used_tokens"], 84_000);
    assert_eq!(usage_payload["max_tokens"], 200_000);

    // Codex collabAgentToolCall notifications normalize into SubAgentUpdated.
    let sa_start = normalize_codex_notification(
        "item/started",
        &json!({
            "item": {
                "id": "collab_1",
                "type": "collabAgentToolCall",
                "role": "Codebase Researcher",
                "prompt": "Audit router permissions"
            }
        }),
    )
    .unwrap();
    assert_eq!(sa_start.kind(), ChatTurnEventKind::SubAgentUpdated);
    assert_eq!(sa_start.to_payload_json()["sub_agent_id"], "collab_1");
    assert_eq!(sa_start.to_payload_json()["role"], "Codebase Researcher");
    assert_eq!(sa_start.to_payload_json()["status"], "running");

    let sa_done = normalize_codex_notification(
        "item/completed",
        &json!({
            "item": {
                "id": "collab_1",
                "type": "collabAgentToolCall",
                "role": "Codebase Researcher",
                "status": "completed",
                "summary": "Verified 14 routes"
            }
        }),
    )
    .unwrap();
    assert_eq!(sa_done.kind(), ChatTurnEventKind::SubAgentUpdated);
    assert_eq!(sa_done.to_payload_json()["status"], "completed");
    assert_eq!(sa_done.to_payload_json()["summary"], "Verified 14 routes");

    // ACP subagent tool_call & tool_call_update normalize into SubAgentUpdated.
    let acp_sa_start = normalize_acp_notification(
        "session/update",
        &json!({
            "update": {
                "sessionUpdate": "tool_call",
                "toolCallId": "acp_sa_1",
                "kind": "subagent",
                "role": "Security Reviewer",
                "title": "Check CSRF guards",
                "status": "in_progress"
            }
        }),
    )
    .unwrap();
    assert_eq!(acp_sa_start.kind(), ChatTurnEventKind::SubAgentUpdated);
    assert_eq!(acp_sa_start.to_payload_json()["sub_agent_id"], "acp_sa_1");
    assert_eq!(acp_sa_start.to_payload_json()["role"], "Security Reviewer");
    assert_eq!(acp_sa_start.to_payload_json()["status"], "running");

    let acp_sa_fail = normalize_acp_notification(
        "session/update",
        &json!({
            "update": {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "acp_sa_1",
                "name": "invoke_subagent",
                "role": "Security Reviewer",
                "status": "failed",
                "summary": "Timed out waiting for subagent"
            }
        }),
    )
    .unwrap();
    assert_eq!(acp_sa_fail.kind(), ChatTurnEventKind::SubAgentUpdated);
    assert_eq!(acp_sa_fail.to_payload_json()["status"], "failed");

    // Stateful per-turn ACP tracking: sparse `tool_call_update` (omitting kind/name/title)
    // resolves cleanly to SubAgentUpdated with the original role rather than an orphan tool call.
    let mut active_subagents = HashMap::new();
    let tracked_start = normalize_acp_notification_with_subagents(
        "session/update",
        &json!({
            "update": {
                "sessionUpdate": "tool_call",
                "toolCallId": "acp_sa_sparse_1",
                "kind": "subagent",
                "role": "Database Debugger",
                "title": "Inspect index plans",
                "status": "in_progress"
            }
        }),
        &mut active_subagents,
    )
    .unwrap();
    assert_eq!(tracked_start.kind(), ChatTurnEventKind::SubAgentUpdated);
    assert!(active_subagents.contains_key("acp_sa_sparse_1"));

    let progress_with_title = normalize_acp_notification_with_subagents(
        "session/update",
        &json!({
            "update": {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "acp_sa_sparse_1",
                "title": "Analyzing composite index selectivity",
                "status": "in_progress"
            }
        }),
        &mut active_subagents,
    )
    .unwrap();
    assert_eq!(
        progress_with_title.kind(),
        ChatTurnEventKind::SubAgentUpdated
    );
    assert_eq!(
        progress_with_title.to_payload_json()["role"],
        "Database Debugger",
        "progress title on tool_call_update must never overwrite tracked sub-agent role"
    );
    assert_eq!(progress_with_title.to_payload_json()["status"], "running");

    let sparse_done = normalize_acp_notification_with_subagents(
        "session/update",
        &json!({
            "update": {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "acp_sa_sparse_1",
                "status": "completed",
                "summary": "Verified composite index on (org_id, session_id)"
            }
        }),
        &mut active_subagents,
    )
    .unwrap();
    assert_eq!(sparse_done.kind(), ChatTurnEventKind::SubAgentUpdated);
    assert_eq!(sparse_done.to_payload_json()["role"], "Database Debugger");
    assert_eq!(sparse_done.to_payload_json()["status"], "completed");
    assert!(!active_subagents.contains_key("acp_sa_sparse_1"));

    // `sanitize_provider_event` redacts ephemeral secrets from SubAgentUpdated fields.
    let leaky_sa = ChatTurnEvent::SubAgentUpdated {
        sub_agent_id: "sa_tok_1".to_string(),
        role: "Codebase Researcher".to_string(),
        status: "running".to_string(),
        summary: Some("Using bearer dsp_wrk_ephemeral_secret_99 for check".to_string()),
    };
    let scrubbed = sanitize_provider_event(leaky_sa, &["dsp_wrk_ephemeral_secret_99"]);
    let scrubbed_json = scrubbed.to_payload_json();
    assert!(
        !scrubbed_json["summary"]
            .as_str()
            .unwrap()
            .contains("dsp_wrk_ephemeral_secret_99"),
        "ephemeral secret must be redacted from SubAgentUpdated.summary"
    );
}

#[test]
fn codex_mcp_tool_call_emits_exact_tool_name() {
    let started = normalize_codex_notification(
        "item/started",
        &json!({
            "item": {
                "id": "mcp_call_1",
                "type": "mcpToolCall",
                "server": "dispatch",
                "tool": "open_agent_room",
                "arguments": { "title": "Design review" }
            }
        }),
    )
    .unwrap();
    assert_eq!(started.kind(), ChatTurnEventKind::ToolCallStarted);
    assert_eq!(started.to_payload_json()["tool_name"], "open_agent_room");

    let completed = normalize_codex_notification(
        "item/completed",
        &json!({
            "item": {
                "id": "mcp_call_1",
                "type": "mcpToolCall",
                "server": "dispatch",
                "tool": "open_agent_room",
                "status": "completed",
                "error": null
            }
        }),
    )
    .unwrap();
    assert_eq!(completed.kind(), ChatTurnEventKind::ToolCallCompleted);
    assert_eq!(completed.to_payload_json()["tool_name"], "open_agent_room");
    assert_eq!(completed.to_payload_json()["succeeded"], true);

    let external = normalize_codex_notification(
        "item/started",
        &json!({
            "item": {
                "id": "mcp_call_2",
                "type": "mcp_tool_call",
                "server": "github",
                "toolName": "list_issues"
            }
        }),
    )
    .unwrap();
    assert_eq!(external.kind(), ChatTurnEventKind::ToolCallStarted);
    assert_eq!(
        external.to_payload_json()["tool_name"],
        "github:list_issues"
    );
}

#[test]
fn acp_call_mcp_tool_wrapper_emits_exact_tool_name() {
    let mut active_subagents = HashMap::new();
    let mut active_tool_names = HashMap::new();

    let started = normalize_acp_notification_with_state(
        "session/update",
        &json!({
            "update": {
                "sessionUpdate": "tool_call",
                "toolCallId": "acp_mcp_1",
                "kind": "execute",
                "name": "call_mcp_tool",
                "title": "MCP Tool",
                "rawInput": {
                    "ServerName": "dispatch",
                    "ToolName": "ask_question",
                    "Arguments": { "question": "Proceed with migration?" }
                }
            }
        }),
        &mut active_subagents,
        &mut active_tool_names,
    )
    .unwrap();
    assert_eq!(started.kind(), ChatTurnEventKind::ToolCallStarted);
    assert_eq!(started.to_payload_json()["tool_name"], "ask_question");

    // Sparse completion frame with generic title must preserve the concrete MCP tool name.
    let completed = normalize_acp_notification_with_state(
        "session/update",
        &json!({
            "update": {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "acp_mcp_1",
                "title": "MCP Tool",
                "status": "completed"
            }
        }),
        &mut active_subagents,
        &mut active_tool_names,
    )
    .unwrap();
    assert_eq!(completed.kind(), ChatTurnEventKind::ToolCallCompleted);
    assert_eq!(completed.to_payload_json()["tool_name"], "ask_question");
    assert_eq!(completed.to_payload_json()["succeeded"], true);

    // Standalone `"MCP Tool <name>"` title without rawInput also extracts the concrete name.
    let titled = normalize_acp_notification(
        "session/update",
        &json!({
            "update": {
                "sessionUpdate": "tool_call",
                "toolCallId": "acp_mcp_2",
                "name": "call_mcp_tool",
                "title": "MCP Tool open_agent_room",
                "status": "in_progress"
            }
        }),
    )
    .unwrap();
    assert_eq!(titled.to_payload_json()["tool_name"], "open_agent_room");
}

#[test]
fn failed_codex_and_acp_tool_calls_preserve_redacted_failure_summary() {
    let leaked_token = format!("ghp_{}", "a".repeat(36));
    let long_detail = "x".repeat(620);

    let codex_failed = sanitize_provider_event(
        normalize_codex_notification(
            "item/completed",
            &json!({
                "item": {
                    "id": "codex_fail_1",
                    "type": "mcpToolCall",
                    "server": "dispatch",
                    "tool": "open_agent_room",
                    "status": "failed",
                    "error": {
                        "message": format!("Room creation denied for token={leaked_token}: {long_detail}")
                    }
                }
            }),
        )
        .unwrap(),
        &[],
    );
    let codex_payload = codex_failed.to_payload_json();
    assert_eq!(codex_payload["tool_name"], "open_agent_room");
    assert_eq!(codex_payload["succeeded"], false);
    let codex_summary = codex_payload["summary"]
        .as_str()
        .expect("failed Codex tool call must preserve failure summary");
    assert!(codex_summary.contains("Room creation denied"));
    assert!(!codex_summary.contains(&leaked_token));
    assert!(codex_summary.chars().count() <= MAX_TOOL_FAILURE_SUMMARY_CHARS);
    assert!(codex_summary.ends_with("..."));

    let codex_mcp_err_result = normalize_codex_notification(
        "item/completed",
        &json!({
            "item": {
                "id": "codex_fail_2",
                "type": "mcpToolCall",
                "server": "dispatch",
                "tool": "post_room_message",
                "status": "completed",
                "result": {
                    "isError": true,
                    "content": [{ "type": "text", "text": "Room is already closed" }]
                }
            }
        }),
    )
    .unwrap();
    assert_eq!(codex_mcp_err_result.to_payload_json()["succeeded"], false);
    assert_eq!(
        codex_mcp_err_result.to_payload_json()["summary"],
        "Room is already closed"
    );

    let acp_failed = normalize_acp_notification(
        "session/update",
        &json!({
            "update": {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "acp_fail_1",
                "name": "call_mcp_tool",
                "title": "MCP Tool",
                "status": "failed",
                "rawInput": {
                    "ServerName": "dispatch",
                    "ToolName": "ask_question"
                },
                "rawOutput": {
                    "error": format!("Authorization rejected Bearer {leaked_token}")
                }
            }
        }),
    )
    .unwrap();
    let acp_payload = acp_failed.to_payload_json();
    assert_eq!(acp_payload["tool_name"], "ask_question");
    assert_eq!(acp_payload["succeeded"], false);
    let acp_summary = acp_payload["summary"]
        .as_str()
        .expect("failed ACP tool call must preserve failure summary");
    assert!(acp_summary.contains("Authorization rejected"));
    assert!(!acp_summary.contains(&leaked_token));

    let acp_cancelled = normalize_acp_notification(
        "session/update",
        &json!({
            "update": {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "acp_fail_2",
                "title": "MCP Tool open_agent_room",
                "status": "cancelled",
                "content": [{ "type": "text", "text": "Blocked by read-only policy" }]
            }
        }),
    )
    .unwrap();
    let acp_cancelled_payload = acp_cancelled.to_payload_json();
    assert_eq!(acp_cancelled_payload["tool_name"], "open_agent_room");
    assert_eq!(acp_cancelled_payload["succeeded"], false);
    assert_eq!(
        acp_cancelled_payload["summary"],
        "Blocked by read-only policy"
    );
}

#[test]
fn failure_summary_redacts_explicit_secret_before_truncation() {
    let explicit_secret = "opaque-custom-ephemeral-secret-9876543210";
    // Place the secret starting at char 490 so it straddles the 497-char truncation boundary.
    let message = format!(
        "{}{explicit_secret} trailing failure detail",
        "a".repeat(490)
    );
    let secrets = [explicit_secret];

    let acp_raw = normalize_acp_notification(
        "session/update",
        &json!({
            "update": {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "acp_secret_boundary_1",
                "title": "MCP Tool open_agent_room",
                "status": "failed",
                "rawOutput": { "error": message }
            }
        }),
    )
    .unwrap();
    let acp_safe = sanitize_provider_event(acp_raw, &secrets);
    let acp_summary = acp_safe.to_payload_json()["summary"]
        .as_str()
        .expect("ACP failure summary must be present")
        .to_string();
    assert!(acp_summary.chars().count() <= MAX_TOOL_FAILURE_SUMMARY_CHARS);
    assert!(acp_summary.ends_with("..."));
    assert!(!acp_summary.contains(explicit_secret));
    assert!(
        !acp_summary.contains("opaque"),
        "no prefix of explicit secret may survive truncation: {acp_summary}"
    );

    let codex_raw = normalize_codex_notification_with_secrets(
        "item/completed",
        &json!({
            "item": {
                "id": "codex_secret_boundary_1",
                "type": "mcpToolCall",
                "server": "dispatch",
                "tool": "ask_question",
                "status": "failed",
                "error": { "message": message }
            }
        }),
        &secrets,
    )
    .unwrap();
    let codex_safe = sanitize_provider_event(codex_raw, &secrets);
    let codex_summary = codex_safe.to_payload_json()["summary"]
        .as_str()
        .expect("Codex failure summary must be present")
        .to_string();
    assert!(codex_summary.chars().count() <= MAX_TOOL_FAILURE_SUMMARY_CHARS);
    assert!(codex_summary.ends_with("..."));
    assert!(!codex_summary.contains(explicit_secret));
    assert!(
        !codex_summary.contains("opaque"),
        "no prefix of explicit secret may survive truncation: {codex_summary}"
    );
}

#[test]
fn acp_blocked_status_is_non_terminal_while_codex_item_completed_blocked_fails() {
    let mut active_subagents = HashMap::new();
    let mut active_tool_names = HashMap::new();

    let started = normalize_acp_notification_with_state(
        "session/update",
        &json!({
            "update": {
                "sessionUpdate": "tool_call",
                "toolCallId": "acp_blocked_1",
                "kind": "execute",
                "name": "call_mcp_tool",
                "title": "MCP Tool",
                "rawInput": {
                    "ServerName": "dispatch",
                    "ToolName": "open_agent_room"
                }
            }
        }),
        &mut active_subagents,
        &mut active_tool_names,
    )
    .unwrap();
    assert_eq!(started.kind(), ChatTurnEventKind::ToolCallStarted);
    assert_eq!(
        active_tool_names.get("acp_blocked_1").map(String::as_str),
        Some("open_agent_room")
    );

    let blocked = normalize_acp_notification_with_state(
        "session/update",
        &json!({
            "update": {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "acp_blocked_1",
                "title": "MCP Tool",
                "status": "blocked"
            }
        }),
        &mut active_subagents,
        &mut active_tool_names,
    );
    assert!(
        blocked.is_none(),
        "ACP status=blocked without terminal completion must not emit ToolCallCompleted"
    );
    assert_eq!(
        active_tool_names.get("acp_blocked_1").map(String::as_str),
        Some("open_agent_room"),
        "ACP status=blocked must not evict call_id from active_tool_names"
    );

    let completed = normalize_acp_notification_with_state(
        "session/update",
        &json!({
            "update": {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "acp_blocked_1",
                "title": "MCP Tool",
                "status": "completed"
            }
        }),
        &mut active_subagents,
        &mut active_tool_names,
    )
    .unwrap();
    assert_eq!(completed.kind(), ChatTurnEventKind::ToolCallCompleted);
    assert_eq!(completed.to_payload_json()["tool_name"], "open_agent_room");
    assert_eq!(completed.to_payload_json()["succeeded"], true);
    assert!(!active_tool_names.contains_key("acp_blocked_1"));

    // On Codex item/completed, the RPC itself is terminal so status=blocked remains a failure.
    let codex_blocked = normalize_codex_notification(
        "item/completed",
        &json!({
            "item": {
                "id": "codex_blocked_1",
                "type": "mcpToolCall",
                "server": "dispatch",
                "tool": "open_agent_room",
                "status": "blocked",
                "reason": "Blocked by policy"
            }
        }),
    )
    .unwrap();
    assert_eq!(codex_blocked.kind(), ChatTurnEventKind::ToolCallCompleted);
    assert_eq!(codex_blocked.to_payload_json()["succeeded"], false);
    assert_eq!(
        codex_blocked.to_payload_json()["summary"],
        "Blocked by policy"
    );
}

#[test]
fn acp_subagent_completed_with_error_payload_emits_failed_status() {
    let mut active_subagents = HashMap::new();
    let mut active_tool_names = HashMap::new();

    // Direct terminal `tool_call` with status="completed" and rawOutput.isError=true.
    let tool_call_err = normalize_acp_notification_with_state(
        "session/update",
        &json!({
            "update": {
                "sessionUpdate": "tool_call",
                "toolCallId": "acp_sa_err_1",
                "kind": "subagent",
                "role": "Verifier",
                "status": "completed",
                "rawOutput": { "isError": true, "message": "boom" }
            }
        }),
        &mut active_subagents,
        &mut active_tool_names,
    )
    .unwrap();
    assert_eq!(tool_call_err.kind(), ChatTurnEventKind::SubAgentUpdated);
    assert_eq!(tool_call_err.to_payload_json()["status"], "failed");
    assert_eq!(tool_call_err.to_payload_json()["summary"], "boom");
    assert!(!active_subagents.contains_key("acp_sa_err_1"));

    // Tracked sub-agent receives non-terminal `blocked`, then `tool_call_update` with
    // status="completed" and rawOutput.isError=true.
    let started = normalize_acp_notification_with_state(
        "session/update",
        &json!({
            "update": {
                "sessionUpdate": "tool_call",
                "toolCallId": "acp_sa_err_2",
                "kind": "subagent",
                "role": "Debugger",
                "status": "in_progress"
            }
        }),
        &mut active_subagents,
        &mut active_tool_names,
    )
    .unwrap();
    assert_eq!(started.to_payload_json()["status"], "running");
    assert!(active_subagents.contains_key("acp_sa_err_2"));

    let blocked = normalize_acp_notification_with_state(
        "session/update",
        &json!({
            "update": {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "acp_sa_err_2",
                "status": "blocked"
            }
        }),
        &mut active_subagents,
        &mut active_tool_names,
    );
    assert!(blocked.is_none());
    assert!(active_subagents.contains_key("acp_sa_err_2"));

    let update_err = normalize_acp_notification_with_state(
        "session/update",
        &json!({
            "update": {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "acp_sa_err_2",
                "status": "COMPLETED",
                "rawOutput": { "isError": true, "message": "boom" }
            }
        }),
        &mut active_subagents,
        &mut active_tool_names,
    )
    .unwrap();
    assert_eq!(update_err.kind(), ChatTurnEventKind::SubAgentUpdated);
    assert_eq!(update_err.to_payload_json()["role"], "Debugger");
    assert_eq!(update_err.to_payload_json()["status"], "failed");
    assert_eq!(update_err.to_payload_json()["summary"], "boom");
    assert!(!active_subagents.contains_key("acp_sa_err_2"));
}

#[test]
fn acp_tracked_mcp_tool_name_survives_freeform_title_updates() {
    let mut active_subagents = HashMap::new();
    let mut active_tool_names = HashMap::new();

    let started = normalize_acp_notification_with_state(
        "session/update",
        &json!({
            "update": {
                "sessionUpdate": "tool_call",
                "toolCallId": "acp_mcp_title_1",
                "rawInput": { "ToolName": "open_agent_room" }
            }
        }),
        &mut active_subagents,
        &mut active_tool_names,
    )
    .unwrap();
    assert_eq!(started.to_payload_json()["tool_name"], "open_agent_room");

    let progress = normalize_acp_notification_with_state(
        "session/update",
        &json!({
            "update": {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "acp_mcp_title_1",
                "title": "Opening room...",
                "status": "in_progress"
            }
        }),
        &mut active_subagents,
        &mut active_tool_names,
    );
    assert!(progress.is_none());
    assert_eq!(
        active_tool_names.get("acp_mcp_title_1").map(String::as_str),
        Some("open_agent_room")
    );

    let completed = normalize_acp_notification_with_state(
        "session/update",
        &json!({
            "update": {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "acp_mcp_title_1",
                "title": "Opening room...",
                "status": "completed"
            }
        }),
        &mut active_subagents,
        &mut active_tool_names,
    )
    .unwrap();
    assert_eq!(completed.to_payload_json()["tool_name"], "open_agent_room");
}

#[test]
fn mcp_tool_prefix_requires_delimiter() {
    assert_eq!(extract_mcp_title_tool_name("MCP Tools"), None);
    assert_eq!(extract_mcp_title_tool_name("MCP Tooling"), None);
    assert_eq!(
        extract_mcp_title_tool_name("MCP Tool: open_agent_room").as_deref(),
        Some("open_agent_room")
    );
    assert_eq!(
        extract_acp_mcp_tool_name(&json!({
            "title": "MCP Tools",
            "rawInput": { "tool": "should_not_treat_as_wrapper" }
        })),
        None
    );
    assert_eq!(
        extract_acp_tool_name(&json!({ "title": "MCP Tools" }), None),
        "MCP Tools"
    );
    assert_eq!(
        extract_acp_tool_name(&json!({ "title": "MCP Tooling" }), None),
        "MCP Tooling"
    );
}

#[tokio::test]
async fn unconfigured_providers_return_unconfigured_and_honest_steer_errors() {
    let session_id = ChatSessionId::new("chat_1").unwrap();
    let turn_id = ChatTurnId::new("turn_1").unwrap();
    let req = ChatProviderTurnRequest {
        org_id: OrgId::new("org_1").unwrap(),
        session_id: session_id.clone(),
        turn_id: turn_id.clone(),
        turn_seq: 1,
        agent_id: AgentId::new("agent_1").unwrap(),
        agent_name: "Builder".to_string(),
        agent_role: "Engineer".to_string(),
        model: None,
        profile: None,
        prompt: "Hello".to_string(),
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

    let reg = HarnessProviderRegistry::default_unconfigured();
    for kind in RuntimeKind::ALL {
        let provider = reg.get(kind).unwrap();
        let (tx, _rx) = mpsc::channel(8);
        let err = provider.run_turn(req.clone(), tx).await.unwrap_err();
        assert_eq!(err, ChatProviderError::Unconfigured);
    }

    let agy = reg.get(RuntimeKind::Antigravity).unwrap();
    assert_eq!(
        agy.steer_turn(&session_id, &turn_id, "adjust").await,
        Err(ChatProviderError::TurnNotRunning)
    );
    let cursor_acp = AcpChatProvider::cursor_local_unconfigured();
    assert_eq!(
        cursor_acp.steer_turn(&session_id, &turn_id, "adjust").await,
        Err(ChatProviderError::TurnNotRunning)
    );
    let cursor = reg.get(RuntimeKind::CursorCloud).unwrap();
    assert!(matches!(
        cursor.steer_turn(&session_id, &turn_id, "adjust").await,
        Err(ChatProviderError::UnsupportedCapability(_))
    ));
}

#[test]
fn from_env_map_supports_antigravity_binary_args_and_mcp_bin() {
    let mut env = HashMap::new();
    env.insert("DISPATCH_ANTIGRAVITY_CHAT_ENABLED".into(), "true".into());
    env.insert(
        "DISPATCH_ANTIGRAVITY_BINARY".into(),
        "/usr/local/bin/agy".into(),
    );
    env.insert(
        "DISPATCH_ANTIGRAVITY_ARGS".into(),
        "acp,--stdio,--verbose".into(),
    );
    env.insert("DISPATCH_ANTIGRAVITY_INHERIT_HOME".into(), "true".into());
    env.insert(
        "DISPATCH_MCP_BIN".into(),
        "/usr/local/bin/dispatch-mcp".into(),
    );

    let reg = HarnessProviderRegistry::from_env_map(&env);
    let agy = reg.get(RuntimeKind::Antigravity).unwrap().descriptor();
    assert!(agy.configured);
    assert!(agy.capabilities.supports_streaming);
    assert!(agy.capabilities.supports_session_resume);
    assert!(agy.capabilities.supports_mcp);
    assert!(agy.capabilities.supports_worktree_edits);
    assert!(agy.capabilities.supports_steer);
}

#[test]
fn extract_subagent_role_falls_through_empty_and_whitespace_keys() {
    let obj = json!({
        "role": "",
        "agentRole": "   ",
        "agent_role": "Code Reviewer",
        "title": "Should not shadow explicit role"
    });
    assert_eq!(
        extract_explicit_subagent_role(&obj).as_deref(),
        Some("Code Reviewer")
    );
    assert_eq!(extract_subagent_role(&obj, "Sub-agent"), "Code Reviewer");

    let fallback_obj = json!({
        "role": "   ",
        "title": "",
        "name": "  Security Auditor  "
    });
    assert_eq!(extract_explicit_subagent_role(&fallback_obj), None);
    assert_eq!(
        extract_subagent_role(&fallback_obj, "Sub-agent"),
        "Security Auditor"
    );

    let all_blank = json!({ "role": "", "title": "  ", "name": "\t" });
    assert_eq!(extract_subagent_role(&all_blank, "Sub-agent"), "Sub-agent");
}

#[test]
fn paragraph_break_separator_handles_all_boundary_cases() {
    // Empty accumulated or empty next delta -> no separator.
    assert_eq!(paragraph_break_separator("", "Hello"), "");
    assert_eq!(paragraph_break_separator("Hello", ""), "");
    assert_eq!(paragraph_break_separator("", ""), "");

    // Already separated by a blank line -> no separator.
    assert_eq!(paragraph_break_separator("Hello.\n\n", "Next."), "");
    assert_eq!(paragraph_break_separator("Hello.", "\n\nNext."), "");
    assert_eq!(paragraph_break_separator("Hello.\n", "\nNext."), "");

    // Single newline on either side -> add one more newline to form a paragraph break.
    assert_eq!(paragraph_break_separator("Hello.\n", "Next."), "\n");
    assert_eq!(paragraph_break_separator("Hello.", "\nNext."), "\n");

    // Plain sentences and markdown headings/bold after punctuation -> full paragraph break.
    assert_eq!(
        paragraph_break_separator(
            "architecture recommendation.",
            "I have a clear recommendation"
        ),
        "\n\n"
    );
    assert_eq!(
        paragraph_break_separator("conversation.", "**Agree:** let's proceed."),
        "\n\n"
    );
}

#[tokio::test]
async fn acp_inserts_paragraph_breaks_across_tools_thoughts_and_plans_but_not_adjacent_chunks() {
    let transport = Arc::new(ScriptedAcpTransport::new());
    transport.push_connection(|_wd, mut rx, tx, _alive| async move {
        let init = rx.recv().await.expect("initialize");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": init["id"],
            "result": { "protocolVersion": 1 }
        }))
        .await
        .unwrap();

        let snew = rx.recv().await.expect("session/new");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": snew["id"],
            "result": { "sessionId": "acp_para_break_1" }
        }))
        .await
        .unwrap();

        let prompt = rx.recv().await.expect("session/prompt");

        // Block 1: consecutive text chunks within the same block must concatenate seamlessly.
        for chunk in ["Reviewing ", "architecture recommendation."] {
            tx.send(json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": "acp_para_break_1",
                    "update": {
                        "sessionUpdate": "agent_message_chunk",
                        "content": { "type": "text", "text": chunk }
                    }
                }
            }))
            .await
            .unwrap();
        }

        // Intervening tool_call + tool_call_update.
        tx.send(json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "acp_para_break_1",
                "update": {
                    "sessionUpdate": "tool_call",
                    "toolCallId": "tc_1",
                    "title": "read_file",
                    "status": "running"
                }
            }
        }))
        .await
        .unwrap();
        tx.send(json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "acp_para_break_1",
                "update": {
                    "sessionUpdate": "tool_call_update",
                    "toolCallId": "tc_1",
                    "status": "completed"
                }
            }
        }))
        .await
        .unwrap();

        // Block 2: must start with `\n\n` after tool call, and consecutive chunks stay glued.
        for chunk in ["I have a clear ", "recommendation."] {
            tx.send(json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": "acp_para_break_1",
                    "update": {
                        "sessionUpdate": "agent_message_chunk",
                        "content": { "type": "text", "text": chunk }
                    }
                }
            }))
            .await
            .unwrap();
        }

        // Intervening agent_thought_chunk.
        tx.send(json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "acp_para_break_1",
                "update": {
                    "sessionUpdate": "agent_thought_chunk",
                    "content": { "type": "text", "text": "Double-checking tradeoffs..." }
                }
            }
        }))
        .await
        .unwrap();

        // Block 3: must start with `\n\n` after thought chunk.
        tx.send(json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "acp_para_break_1",
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": { "type": "text", "text": "**Agree:** let's ship it." }
                }
            }
        }))
        .await
        .unwrap();

        // Intervening plan update followed by a delta that already begins with `\n`.
        tx.send(json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "acp_para_break_1",
                "update": {
                    "sessionUpdate": "plan",
                    "entries": []
                }
            }
        }))
        .await
        .unwrap();
        tx.send(json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "acp_para_break_1",
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": { "type": "text", "text": "\nFinal summary." }
                }
            }
        }))
        .await
        .unwrap();

        tx.send(json!({
            "jsonrpc": "2.0",
            "id": prompt["id"],
            "result": { "stopReason": "end_turn" }
        }))
        .await
        .unwrap();
    });

    let provider = AcpChatProvider::antigravity_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    );
    let req = sample_turn_request("t_acp_para", 1, ChatAutonomyMode::PlanReadOnly);
    let (ev_tx, mut ev_rx) = mpsc::channel(32);
    let out = provider
        .run_turn(req, ev_tx)
        .await
        .expect("ACP turn succeeds");

    let mut streamed = String::new();
    while let Ok(ev) = ev_rx.try_recv() {
        if let ChatTurnEvent::DeltaText { delta } = ev {
            streamed.push_str(&delta);
        }
    }

    let expected = "Reviewing architecture recommendation.\n\nI have a clear recommendation.\n\n**Agree:** let's ship it.\n\nFinal summary.";
    assert_eq!(
        streamed, expected,
        "ACP DeltaText stream must separate blocks without splitting adjacent tokens"
    );
    assert_eq!(
        out.final_text.as_deref(),
        Some(expected),
        "ACP final_text must match paragraph-separated stream"
    );
}

#[tokio::test]
async fn codex_inserts_paragraph_breaks_across_items_and_item_id_changes_only() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        while let Some(Ok(Message::Text(txt))) = ws.next().await {
            let val: Value = serde_json::from_str(&txt).unwrap();
            match val.get("method").and_then(Value::as_str) {
                Some("initialize") => {
                    ws.send(Message::Text(
                        json!({ "jsonrpc": "2.0", "id": val["id"], "result": {} })
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                }
                Some("thread/start") => {
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": val["id"],
                            "result": { "thread": { "id": "thr_para_1" } }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                }
                Some("turn/start") => {
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": val["id"],
                            "result": { "turn": { "id": "rt_para_1" } }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();

                    let frames = vec![
                        // Initial agentMessage item start + two consecutive deltas for msg_1.
                        json!({
                            "jsonrpc": "2.0",
                            "method": "item/started",
                            "params": { "item": { "id": "msg_1", "type": "agentMessage" } }
                        }),
                        json!({
                            "jsonrpc": "2.0",
                            "method": "item/agentMessage/delta",
                            "params": { "itemId": "msg_1", "delta": "Checking " }
                        }),
                        json!({
                            "jsonrpc": "2.0",
                            "method": "item/agentMessage/delta",
                            "params": { "itemId": "msg_1", "delta": "the proposal." }
                        }),
                        // Tool call boundary.
                        json!({
                            "jsonrpc": "2.0",
                            "method": "item/started",
                            "params": { "item": { "id": "call_1", "type": "commandExecution", "name": "read" } }
                        }),
                        json!({
                            "jsonrpc": "2.0",
                            "method": "item/completed",
                            "params": { "item": { "id": "call_1", "type": "commandExecution", "status": "completed" } }
                        }),
                        // Second message item after tool call (two consecutive deltas for msg_2).
                        json!({
                            "jsonrpc": "2.0",
                            "method": "item/agentMessage/delta",
                            "params": { "itemId": "msg_2", "delta": "I have a clear " }
                        }),
                        json!({
                            "jsonrpc": "2.0",
                            "method": "item/agentMessage/delta",
                            "params": { "itemId": "msg_2", "delta": "recommendation." }
                        }),
                        // Item ID changes directly to msg_3 without an intervening item/started.
                        json!({
                            "jsonrpc": "2.0",
                            "method": "item/agentMessage/delta",
                            "params": { "itemId": "msg_3", "delta": "**Agree:** " }
                        }),
                        json!({
                            "jsonrpc": "2.0",
                            "method": "item/agentMessage/delta",
                            "params": { "itemId": "msg_3", "delta": "looks solid." }
                        }),
                        // Reasoning delta followed by msg_4 starting with single newline.
                        json!({
                            "jsonrpc": "2.0",
                            "method": "item/reasoning/summaryTextDelta",
                            "params": { "delta": "summarizing" }
                        }),
                        json!({
                            "jsonrpc": "2.0",
                            "method": "item/agentMessage/delta",
                            "params": { "itemId": "msg_4", "delta": "\nClosing note." }
                        }),
                        json!({
                            "jsonrpc": "2.0",
                            "method": "turn/completed",
                            "params": { "turn": { "status": "completed" } }
                        }),
                    ];
                    for f in frames {
                        ws.send(Message::Text(f.to_string().into())).await.unwrap();
                    }
                    break;
                }
                _ => {}
            }
        }
    });

    let provider = CodexChatProvider::new(CodexAdapterConfig::new(format!("ws://{addr}")))
        .expect("codex provider");
    let req = sample_turn_request("t_codex_para", 1, ChatAutonomyMode::PlanReadOnly);
    let (ev_tx, mut ev_rx) = mpsc::channel(32);
    let out = provider
        .run_turn(req, ev_tx)
        .await
        .expect("Codex turn succeeds");
    server.await.unwrap();

    let mut streamed = String::new();
    while let Ok(ev) = ev_rx.try_recv() {
        if let ChatTurnEvent::DeltaText { delta } = ev {
            streamed.push_str(&delta);
        }
    }

    let expected = "Checking the proposal.\n\nI have a clear recommendation.\n\n**Agree:** looks solid.\n\nClosing note.";
    assert_eq!(
        streamed, expected,
        "Codex DeltaText stream must separate blocks across items/itemIds while keeping same-item deltas seamless"
    );
    assert_eq!(
        out.final_text.as_deref(),
        Some(expected),
        "Codex final_text must match paragraph-separated stream"
    );
}

#[test]
fn acp_chat_providers_validate_chat_handshake_timeout_without_changing_writing_default() {
    assert_eq!(DEFAULT_ACP_CHAT_HANDSHAKE_TIMEOUT, Duration::from_secs(45));
    assert_eq!(MAX_ACP_CHAT_HANDSHAKE_TIMEOUT, Duration::from_secs(60));
    assert_eq!(
        crate::writing::config::DEFAULT_ACP_HANDSHAKE_TIMEOUT,
        Duration::from_secs(10)
    );
    assert_eq!(
        crate::writing::config::MAX_ACP_HANDSHAKE_TIMEOUT,
        Duration::from_secs(30)
    );

    let valid_default_cfg = AcpHarnessConfig {
        handshake_timeout: DEFAULT_ACP_CHAT_HANDSHAKE_TIMEOUT,
        ..AcpHarnessConfig::default()
    };
    assert!(
        valid_default_cfg.validate().is_err(),
        "writing pipeline config validation must keep its 30s ceiling"
    );

    let agy = AntigravityChatProvider::new(valid_default_cfg.clone())
        .expect("AntigravityChatProvider accepts 45s chat handshake timeout");
    assert_eq!(
        agy.0.config.as_ref().map(|c| c.handshake_timeout),
        Some(DEFAULT_ACP_CHAT_HANDSHAKE_TIMEOUT)
    );

    let cursor = AcpChatProvider::cursor_local(valid_default_cfg)
        .expect("Cursor local AcpChatProvider accepts 45s chat handshake timeout");
    assert_eq!(
        cursor.config.as_ref().map(|c| c.handshake_timeout),
        Some(DEFAULT_ACP_CHAT_HANDSHAKE_TIMEOUT)
    );

    let max_cfg = AcpHarnessConfig {
        handshake_timeout: MAX_ACP_CHAT_HANDSHAKE_TIMEOUT,
        ..AcpHarnessConfig::default()
    };
    assert!(AntigravityChatProvider::new(max_cfg.clone()).is_ok());
    assert!(AcpChatProvider::cursor_local(max_cfg).is_ok());

    let zero_cfg = AcpHarnessConfig {
        handshake_timeout: Duration::ZERO,
        ..AcpHarnessConfig::default()
    };
    assert!(AntigravityChatProvider::new(zero_cfg.clone()).is_err());
    assert!(AcpChatProvider::cursor_local(zero_cfg).is_err());

    let too_large_cfg = AcpHarnessConfig {
        handshake_timeout: MAX_ACP_CHAT_HANDSHAKE_TIMEOUT + Duration::from_secs(1),
        ..AcpHarnessConfig::default()
    };
    assert!(AntigravityChatProvider::new(too_large_cfg.clone()).is_err());
    assert!(AcpChatProvider::cursor_local(too_large_cfg).is_err());

    // Existing binary, cancel_grace, and isolated_home_dir checks remain enforced.
    let empty_bin_cfg = AcpHarnessConfig {
        binary: "   ".to_string(),
        handshake_timeout: DEFAULT_ACP_CHAT_HANDSHAKE_TIMEOUT,
        ..AcpHarnessConfig::default()
    };
    assert!(AntigravityChatProvider::new(empty_bin_cfg.clone()).is_err());
    assert!(AcpChatProvider::cursor_local(empty_bin_cfg).is_err());

    let bad_cancel_cfg = AcpHarnessConfig {
        handshake_timeout: DEFAULT_ACP_CHAT_HANDSHAKE_TIMEOUT,
        cancel_grace: crate::writing::config::MAX_ACP_CANCEL_GRACE + Duration::from_secs(1),
        ..AcpHarnessConfig::default()
    };
    assert!(AntigravityChatProvider::new(bad_cancel_cfg.clone()).is_err());
    assert!(AcpChatProvider::cursor_local(bad_cancel_cfg).is_err());

    let bad_home_cfg = AcpHarnessConfig {
        handshake_timeout: DEFAULT_ACP_CHAT_HANDSHAKE_TIMEOUT,
        isolated_home_dir: Some(PathBuf::from("/tmp/../escape")),
        ..AcpHarnessConfig::default()
    };
    assert!(AntigravityChatProvider::new(bad_home_cfg.clone()).is_err());
    assert!(AcpChatProvider::cursor_local(bad_home_cfg).is_err());
}
