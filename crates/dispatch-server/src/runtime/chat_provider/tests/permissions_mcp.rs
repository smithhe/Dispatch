use super::super::*;
use super::helpers::{ScriptedAcpTransport, sample_turn_request};

#[tokio::test]
async fn acp_plan_read_only_keeps_comms_room_scoped_mcp_bridge_and_strips_unrestricted_bridge() {
    let transport = Arc::new(ScriptedAcpTransport::new());
    let seen_mcp_servers: Arc<StdMutex<Vec<Value>>> = Arc::new(StdMutex::new(Vec::new()));
    let seen_active_token: Arc<StdMutex<Option<String>>> = Arc::new(StdMutex::new(None));

    for idx in 0..2 {
        let captured = Arc::clone(&seen_mcp_servers);
        let active_tok = Arc::clone(&seen_active_token);
        transport.push_connection(move |wd, mut rx, tx, _alive| {
            let captured = Arc::clone(&captured);
            let active_tok = Arc::clone(&active_tok);
            async move {
                assert!(
                    wd.is_none(),
                    "PlanReadOnly must always detach working_directory"
                );
                let init = rx.recv().await.expect("initialize");
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": init["id"],
                    "result": { "protocolVersion": 1 }
                }))
                .await
                .unwrap();

                let snew = rx.recv().await.expect("session/new");
                assert_eq!(snew["method"], "session/new");
                let mcp_val = snew["params"]["mcpServers"].clone();
                if let Some(tf) = mcp_val
                    .as_array()
                    .and_then(|arr| arr.first())
                    .and_then(|s| s["env"].as_array())
                    .and_then(|env| {
                        env.iter()
                            .find(|e| e["name"] == "DISPATCH_WORKER_TOKEN_FILE")
                            .and_then(|e| e["value"].as_str())
                    })
                {
                    *active_tok.lock().unwrap() =
                        Some(std::fs::read_to_string(tf).expect("read active room token file"));
                }
                captured.lock().unwrap().push(mcp_val);
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": snew["id"],
                    "result": {
                        "sessionId": format!("acp_ro_scope_{idx}"),
                        "modes": {
                            "currentModeId": "default",
                            "availableModes": [
                                { "id": "default", "name": "Default" },
                                { "id": "plan", "name": "Plan" }
                            ]
                        }
                    }
                }))
                .await
                .unwrap();

                let set_mode = rx.recv().await.expect("session/set_mode");
                assert_eq!(set_mode["method"], "session/set_mode");
                assert_eq!(set_mode["params"]["modeId"], "plan");
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": set_mode["id"],
                    "result": {}
                }))
                .await
                .unwrap();

                let prompt = rx.recv().await.expect("session/prompt");
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": prompt["id"],
                    "result": { "stopReason": "end_turn", "text": "ok" }
                }))
                .await
                .unwrap();
                let _ = rx.recv().await;
            }
        });
    }

    let provider = AcpChatProvider::antigravity_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    );

    // 1. Unrestricted bridge under PlanReadOnly (/chat) MUST be stripped.
    let mut unrestricted_req =
        sample_turn_request("t_ro_unscoped", 1, ChatAutonomyMode::PlanReadOnly);
    unrestricted_req.working_directory = Some("/tmp/repo-must-detach".to_string());
    unrestricted_req.mcp_bridge = Some(McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("tok_unscoped_strip"),
    ));
    let (ev_tx1, _ev_rx1) = mpsc::channel(8);
    provider
        .run_turn(unrestricted_req, ev_tx1)
        .await
        .expect("unscoped PlanReadOnly turn succeeds");

    // 2. Room-scoped comms bridge under PlanReadOnly MUST be preserved while keeping cwd detached.
    let mut scoped_req = sample_turn_request("t_ro_scoped", 2, ChatAutonomyMode::PlanReadOnly);
    scoped_req.working_directory = Some("/tmp/repo-must-detach".to_string());
    let mut scoped_bridge = McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("tok_room_scoped_keep"),
    )
    .with_comms_room_scoped(true);
    scoped_bridge
        .extra_env
        .insert("DISPATCH_COMMS_ROOM_ID".to_string(), "room_abc".to_string());
    scoped_req.mcp_bridge = Some(scoped_bridge);
    let (ev_tx2, _ev_rx2) = mpsc::channel(8);
    provider
        .run_turn(scoped_req, ev_tx2)
        .await
        .expect("room-scoped PlanReadOnly turn succeeds");

    let captured = seen_mcp_servers.lock().unwrap();
    assert_eq!(captured.len(), 2);
    assert_eq!(
        captured[0],
        json!([]),
        "unrestricted MCP bridge must be stripped under PlanReadOnly"
    );
    let scoped_servers = captured[1]
        .as_array()
        .expect("room-scoped bridge must attach mcpServers under PlanReadOnly");
    assert_eq!(scoped_servers.len(), 1);
    assert_eq!(scoped_servers[0]["name"], "dispatch");
    let env_entries = scoped_servers[0]["env"].as_array().unwrap();
    assert!(
        !env_entries
            .iter()
            .any(|e| e["name"] == "DISPATCH_WORKER_TOKEN"),
        "ACP mcpServers must inject DISPATCH_WORKER_TOKEN_FILE instead of static DISPATCH_WORKER_TOKEN"
    );
    let token_file_path = env_entries
        .iter()
        .find(|e| e["name"] == "DISPATCH_WORKER_TOKEN_FILE")
        .and_then(|e| e["value"].as_str())
        .expect("DISPATCH_WORKER_TOKEN_FILE must be present");
    assert_eq!(
        seen_active_token.lock().unwrap().as_deref(),
        Some("tok_room_scoped_keep")
    );
    assert!(
        !Path::new(token_file_path).exists(),
        "non-pooled room-scoped token file must be cleaned up immediately after turn completes"
    );
    assert!(
        env_entries
            .iter()
            .any(|e| e["name"] == "DISPATCH_COMMS_ROOM_ID" && e["value"] == "room_abc")
    );
}

#[test]
fn verified_comms_room_mcp_permission_verifier_is_strictly_fail_closed() {
    // Allowed: all 5 verified Dispatch room MCP tools (bare and dispatch-prefixed).
    for tool in [
        "list_reachable_agents",
        "post_room_message",
        "invite_to_room",
        "escalate_to_owner",
        "close_agent_room",
        "mcp__dispatch__post_room_message",
        "dispatch:escalate_to_owner",
        "dispatch/invite_to_room",
        "dispatch.close_agent_room",
    ] {
        assert!(
            is_verified_comms_room_mcp_permission_request(
                &json!({
                    "toolCall": {
                        "kind": "other",
                        "title": tool,
                        "rawInput": { "room_id": "room_1", "content": "ok" }
                    }
                }),
                Some("room_1"),
            ),
            "expected room MCP tool `{tool}` to be permitted"
        );
    }

    // Allowed when structured serverName == "dispatch" and toolName/title agree.
    assert!(is_verified_comms_room_mcp_permission_request(
        &json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "mcp__dispatch__list_reachable_agents",
                "title": "list_reachable_agents",
                "locations": []
            }
        }),
        Some("room_01j12345"),
    ));

    // Allowed when structured toolName is verified and title is a human-readable label.
    assert!(is_verified_comms_room_mcp_permission_request(
        &json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Post message to room"
            }
        }),
        Some("room_01j12345"),
    ));
    assert!(is_verified_comms_room_mcp_permission_request(
        &json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "mcp__dispatch__escalate_to_owner",
                "title": "Dispatch: Escalate to owner"
            }
        }),
        Some("room_01j12345"),
    ));
    assert!(is_verified_comms_room_mcp_permission_request(
        &json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Calling post_room_message"
            }
        }),
        Some("room_01j12345"),
    ));
    assert!(is_verified_comms_room_mcp_permission_request(
        &json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Dispatch: Post message to room"
            }
        }),
        Some("room_01j12345"),
    ));
    assert!(is_verified_comms_room_mcp_permission_request(
        &json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Post reply to room_id with mentioned_agent_ids (status: needs_owner_input)"
            }
        }),
        Some("room_01j12345"),
    ));
    // Allowed: titles interpolating exact canonical lowercase `room_id`, `agent_id`, and
    // `mentioned_agent_ids` values scoped to the matched tool (and active room), as well as
    // literal `room_*` glob.
    assert!(is_verified_comms_room_mcp_permission_request(
        &json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Post message to room_01j12345",
                "rawInput": {
                    "room_id": "room_01j12345",
                    "content": "hello"
                }
            }
        }),
        Some("room_01j12345"),
    ));
    assert!(is_verified_comms_room_mcp_permission_request(
        &json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Post message to room_01j12345"
            }
        }),
        Some("room_01j12345"),
    ));
    assert!(is_verified_comms_room_mcp_permission_request(
        &json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "invite_to_room",
                "title": "Invite agent_abc to room_01j12345",
                "rawInput": {
                    "room_id": "room_01j12345",
                    "agent_id": "agent_abc"
                }
            }
        }),
        Some("room_01j12345"),
    ));
    assert!(is_verified_comms_room_mcp_permission_request(
        &json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Post message to room_01j12345 mentioning agent_one and agent_two",
                "rawInput": {
                    "room_id": "room_01j12345",
                    "content": "checking in",
                    "mentioned_agent_ids": ["agent_one", "agent_two"]
                }
            }
        }),
        Some("room_01j12345"),
    ));
    assert!(is_verified_comms_room_mcp_permission_request(
        &json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Communication room identifier (room_*)"
            }
        }),
        Some("room_01j12345"),
    ));

    // Allowed: all 5 actual `#[tool(description = ...)]` strings from `dispatch-mcp/src/server.rs`
    // paired with their verified `toolName`.
    for (tool_name, mcp_description) in [
        (
            "list_reachable_agents",
            "Lists active agents in your organization that you are authorized to contact under the communication topology, along with your team lead / executive capabilities.",
        ),
        (
            "post_room_message",
            "Posts a message to an active multi-agent room. Include mentioned_agent_ids (max 3 active participants) ONLY when another participant needs to reply; omit mentions when wrapping up.",
        ),
        (
            "invite_to_room",
            "Invites an active agent from your own team or reporting subtree into an existing multi-agent room (Team Leads and Executives only).",
        ),
        (
            "escalate_to_owner",
            "Pauses a multi-agent room as needs_owner_input and creates a linked Decision Inbox card when a human decision is required.",
        ),
        (
            "close_agent_room",
            "Closes a multi-agent communication room, optionally appending a final summary message and cancelling queued turns.",
        ),
    ] {
        assert!(
            is_verified_comms_room_mcp_permission_request(
                &json!({
                    "toolCall": {
                        "kind": "mcp",
                        "serverName": "dispatch",
                        "toolName": tool_name,
                        "title": mcp_description
                    }
                }),
                Some("room_01j12345"),
            ),
            "expected verified room tool `{tool_name}` with its actual MCP description title to be permitted"
        );
    }

    // Denied fail-closed cases.
    let denied_cases = [
        // Human-readable title WITHOUT any structured identifier must remain denied fail-closed.
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "title": "Post message to room"
            }
        }),
        // Verified structured toolName paired with a conflicting tool identifier or separator-joined
        // forbidden keyword / non-dispatch namespaced tool in title must be denied.
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "open_agent_room"
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Call open_agent_room now"
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "dispatch_report_pr"
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Call dispatch_report_pr now"
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "mcp__dispatch__open_agent_room"
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Call mcp__dispatch__open_agent_room now"
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "close_agent_room"
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Call close_agent_room now"
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Bash"
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Run bash command"
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Run /bin/bash"
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Edit/Write file"
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Run shell-exec"
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Use 'bash':"
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Call github:delete"
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Call other:post_room_message"
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Call other.post_room_message"
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Call dispatch:open_agent_room"
            }
        }),
        // Unrecognized snake_case tool identifiers in multi-word titles must be rejected fail-closed.
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Call run_command now"
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Call run_command now",
                "rawInput": {
                    "room_id": "room_01j12345",
                    "content": "hello"
                }
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Post message to room_other",
                "rawInput": {
                    "room_id": "room_01j12345",
                    "content": "hello"
                }
            }
        }),
        // Forbidden keywords remain denied even if crafted inside `rawInput.room_id`.
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Post message to room_exec",
                "rawInput": {
                    "room_id": "room_exec",
                    "content": "hello"
                }
            }
        }),
        // camelCase / PascalCase tool identifiers in multi-word titles must be rejected fail-closed.
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Call runCommand now"
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Call writeFile now"
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Call execShell now"
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Call RunCommand now"
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Call WriteFile now"
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Call read_file now"
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Use list_dir"
            }
        }),
        // open_agent_room is forbidden inside room turns.
        json!({ "toolCall": { "kind": "other", "title": "open_agent_room" } }),
        json!({ "toolCall": { "kind": "other", "title": "mcp__dispatch__open_agent_room" } }),
        // Task mutation / read tools are forbidden.
        json!({ "toolCall": { "kind": "other", "title": "dispatch_get_task_context" } }),
        json!({ "toolCall": { "kind": "other", "title": "dispatch_create_child_ticket" } }),
        // Filesystem / edit / read / execute kinds are forbidden even with spoofed title.
        json!({ "toolCall": { "kind": "edit", "title": "post_room_message" } }),
        json!({ "toolCall": { "kind": "read", "title": "post_room_message" } }),
        json!({ "toolCall": { "kind": "execute", "title": "post_room_message" } }),
        json!({ "toolCall": { "kind": "terminal", "title": "post_room_message" } }),
        // Command / path fields in rawInput or locations are forbidden.
        json!({
            "toolCall": {
                "kind": "other",
                "title": "post_room_message",
                "rawInput": { "command": "cat /etc/passwd" }
            }
        }),
        json!({
            "toolCall": {
                "kind": "other",
                "title": "post_room_message",
                "locations": [{ "path": "Cargo.toml" }]
            }
        }),
        json!({
            "toolCall": {
                "kind": "other",
                "title": "post_room_message",
                "rawInput": "rm -rf /"
            }
        }),
        // Wrong MCP server or mismatched toolName vs title.
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "filesystem",
                "title": "post_room_message"
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "title": "mcp__other__post_room_message"
            }
        }),
        json!({
            "toolCall": {
                "kind": "other",
                "toolName": "bash",
                "title": "post_room_message"
            }
        }),
        json!({
            "toolCall": {
                "kind": "other",
                "toolName": "post_room_message",
                "title": "close_agent_room"
            }
        }),
        // Whitespace-padded keys are rejected.
        json!({
            "toolCall": {
                " kind ": "execute",
                "title": "post_room_message"
            }
        }),
        // Unknown tool or missing toolCall.
        json!({ "toolCall": { "kind": "other", "title": "unknown_tool" } }),
        json!({}),
        // Regression: `rawInput`-echoed tool names / camelCase / hyphenated values must NEVER
        // bypass `title_conflicts_with_comms_room_tool`.
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Call run_command now",
                "rawInput": { "room_id": "run_command", "content": "hi" }
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "invite_to_room",
                "title": "Call run_command now",
                "rawInput": { "room_id": "room_01j12345", "agent_id": "run_command" }
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Call run_command now",
                "rawInput": { "room_id": "room_01j12345", "mentioned_agent_ids": ["run_command"] }
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Call read_file now",
                "rawInput": { "room_id": "read_file", "content": "hi" }
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "invite_to_room",
                "title": "Call read_file now",
                "rawInput": { "room_id": "room_01j12345", "agent_id": "read_file" }
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Use list_dir",
                "rawInput": { "room_id": "list_dir", "content": "hi" }
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Use list_dir",
                "rawInput": { "room_id": "room_01j12345", "mentioned_agent_ids": ["list_dir"] }
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Call runCommand now",
                "rawInput": { "room_id": "runCommand", "content": "hi" }
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "invite_to_room",
                "title": "Call runCommand now",
                "rawInput": { "room_id": "room_01j12345", "agent_id": "runCommand" }
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Call RunCommand now",
                "rawInput": { "room_id": "RunCommand", "content": "hi" }
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Call RunCommand now",
                "rawInput": { "room_id": "room_01j12345", "mentioned_agent_ids": ["RunCommand"] }
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Call room-runCommand now",
                "rawInput": { "room_id": "room-runCommand", "content": "hi" }
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Call runCommand now",
                "rawInput": { "room_id": "room-runCommand", "content": "hi" }
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Post to room_BadCase",
                "rawInput": { "room_id": "room_BadCase", "content": "hi" }
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "invite_to_room",
                "title": "Invite agent_BadCase",
                "rawInput": { "room_id": "room_01j12345", "agent_id": "agent_BadCase" }
            }
        }),
        // Regression: parameter exemptions are strictly scoped to `matched_tool`'s parameters.
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "list_reachable_agents",
                "title": "List agents in room_01j12345",
                "rawInput": { "room_id": "room_01j12345" }
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Post to agent_abc",
                "rawInput": { "room_id": "room_01j12345", "agent_id": "agent_abc" }
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "invite_to_room",
                "title": "Invite agent_one",
                "rawInput": { "room_id": "room_01j12345", "mentioned_agent_ids": ["agent_one"] }
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "escalate_to_owner",
                "title": "Escalate agent_abc",
                "rawInput": { "room_id": "room_01j12345", "agent_id": "agent_abc" }
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "close_agent_room",
                "title": "Close for agent_one",
                "rawInput": { "room_id": "room_01j12345", "mentioned_agent_ids": ["agent_one"] }
            }
        }),
        // Regression: whole-segment ASCII-lowercased forbidden keywords (`eXEC`, `bASH`)
        // remain denied even when echoed in `rawInput`.
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Post message to room_eXEC",
                "rawInput": { "room_id": "room_eXEC", "content": "hi" }
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "invite_to_room",
                "title": "Invite agent_bASH to room_01j12345",
                "rawInput": { "room_id": "room_01j12345", "agent_id": "agent_bASH" }
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Mention agent_bASH",
                "rawInput": { "room_id": "room_01j12345", "mentioned_agent_ids": ["agent_bASH"] }
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Run eXEC now"
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Run bASH now"
            }
        }),
    ];
    for (i, payload) in denied_cases.iter().enumerate() {
        assert!(
            !is_verified_comms_room_mcp_permission_request(payload, None),
            "expected denied_cases[{i}] to be rejected fail-closed: {payload}"
        );
    }

    // Regression: mismatched `room_id` when `DISPATCH_COMMS_ROOM_ID` is bound to another room.
    let mismatched_room_cases = [
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Post message to room_other",
                "rawInput": { "room_id": "room_other", "content": "hi" }
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Post message to room_active",
                "rawInput": { "room_id": "room_other", "content": "hi" }
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Post message to room",
                "rawInput": { "room_id": "room_other", "content": "hi" }
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Post message to room_other",
                "rawInput": { "room_id": "room_active", "content": "hi" }
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "list_reachable_agents",
                "title": "List agents in room_active"
            }
        }),
    ];
    for (i, payload) in mismatched_room_cases.iter().enumerate() {
        assert!(
            !is_verified_comms_room_mcp_permission_request(payload, Some("room_active")),
            "expected mismatched_room_cases[{i}] to be rejected when expected_room_id is room_active: {payload}"
        );
    }

    // Direct check: whole-segment ASCII-lowercased forbidden keywords cannot be bypassed even
    // if `expected_room_id` itself were crafted with mixed-case forbidden keywords.
    assert!(!is_verified_comms_room_mcp_permission_request(
        &json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "post_room_message",
                "title": "Post message to room_eXEC",
                "rawInput": { "room_id": "room_eXEC", "content": "hi" }
            }
        }),
        Some("room_eXEC"),
    ));
}

#[tokio::test]
async fn acp_plan_read_only_comms_scoped_permits_verified_room_mcp_and_denies_other_tools() {
    let transport = Arc::new(ScriptedAcpTransport::new());
    let outcomes: Arc<StdMutex<Vec<Value>>> = Arc::new(StdMutex::new(Vec::new()));

    let outcomes_c = Arc::clone(&outcomes);
    transport.push_connection(move |_wd, mut rx, tx, _alive| {
        let outcomes_c = Arc::clone(&outcomes_c);
        async move {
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
                "result": {
                    "sessionId": "acp_comms_perm_1",
                    "modes": {
                        "currentModeId": "default",
                        "availableModes": [
                            { "id": "default", "name": "Default" },
                            { "id": "plan", "name": "Plan" }
                        ]
                    }
                }
            }))
            .await
            .unwrap();

            let set_mode = rx.recv().await.expect("session/set_mode");
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": set_mode["id"],
                "result": {}
            }))
            .await
            .unwrap();

            let prompt = rx.recv().await.expect("session/prompt");

            // 1. Verified room MCP tool (`post_room_message`) -> MUST be allowed.
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": 1001,
                "method": "session/request_permission",
                "params": {
                    "toolCall": {
                        "kind": "other",
                        "title": "mcp__dispatch__post_room_message",
                        "rawInput": { "room_id": "room_1", "content": "Hello" }
                    },
                    "options": [
                        { "optionId": "allow_1", "kind": "allow_once" },
                        { "optionId": "reject_1", "kind": "reject_once" }
                    ]
                }
            }))
            .await
            .unwrap();
            let r1 = rx.recv().await.expect("perm reply 1");
            outcomes_c
                .lock()
                .unwrap()
                .push(r1["result"]["outcome"].clone());

            // 2. `open_agent_room` -> MUST be denied even in room-scoped PlanReadOnly.
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": 1002,
                "method": "session/request_permission",
                "params": {
                    "toolCall": {
                        "kind": "other",
                        "title": "mcp__dispatch__open_agent_room",
                        "rawInput": { "title": "Nested" }
                    },
                    "options": [
                        { "optionId": "allow_2", "kind": "allow_once" },
                        { "optionId": "reject_2", "kind": "reject_once" }
                    ]
                }
            }))
            .await
            .unwrap();
            let r2 = rx.recv().await.expect("perm reply 2");
            outcomes_c
                .lock()
                .unwrap()
                .push(r2["result"]["outcome"].clone());

            // 3. Filesystem / edit tool -> MUST be denied fail-closed.
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": 1003,
                "method": "session/request_permission",
                "params": {
                    "toolCall": {
                        "kind": "edit",
                        "title": "Edit src/main.rs",
                        "locations": [{ "path": "src/main.rs" }]
                    },
                    "options": [
                        { "optionId": "allow_3", "kind": "allow_once" },
                        { "optionId": "reject_3", "kind": "reject_once" }
                    ]
                }
            }))
            .await
            .unwrap();
            let r3 = rx.recv().await.expect("perm reply 3");
            outcomes_c
                .lock()
                .unwrap()
                .push(r3["result"]["outcome"].clone());

            // 4. Structured `toolName` with human-readable `title` -> MUST be allowed.
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": 1004,
                "method": "session/request_permission",
                "params": {
                    "toolCall": {
                        "kind": "mcp",
                        "serverName": "dispatch",
                        "toolName": "post_room_message",
                        "title": "Post message to room",
                        "rawInput": { "room_id": "room_1", "content": "Hello" }
                    },
                    "options": [
                        { "optionId": "allow_4", "kind": "allow_once" },
                        { "optionId": "reject_4", "kind": "reject_once" }
                    ]
                }
            }))
            .await
            .unwrap();
            let r4 = rx.recv().await.expect("perm reply 4");
            outcomes_c
                .lock()
                .unwrap()
                .push(r4["result"]["outcome"].clone());

            // 5. Structured `toolName` with conflicting `title` ("open_agent_room") -> MUST be denied.
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": 1005,
                "method": "session/request_permission",
                "params": {
                    "toolCall": {
                        "kind": "mcp",
                        "serverName": "dispatch",
                        "toolName": "post_room_message",
                        "title": "open_agent_room"
                    },
                    "options": [
                        { "optionId": "allow_5", "kind": "allow_once" },
                        { "optionId": "reject_5", "kind": "reject_once" }
                    ]
                }
            }))
            .await
            .unwrap();
            let r5 = rx.recv().await.expect("perm reply 5");
            outcomes_c
                .lock()
                .unwrap()
                .push(r5["result"]["outcome"].clone());

            // 6. Human-readable `title` WITHOUT structured identifier -> MUST be denied fail-closed.
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": 1006,
                "method": "session/request_permission",
                "params": {
                    "toolCall": {
                        "kind": "mcp",
                        "serverName": "dispatch",
                        "title": "Post message to room"
                    },
                    "options": [
                        { "optionId": "allow_6", "kind": "allow_once" },
                        { "optionId": "reject_6", "kind": "reject_once" }
                    ]
                }
            }))
            .await
            .unwrap();
            let r6 = rx.recv().await.expect("perm reply 6");
            outcomes_c
                .lock()
                .unwrap()
                .push(r6["result"]["outcome"].clone());

            // 7. Mismatched `room_id` against `DISPATCH_COMMS_ROOM_ID` -> MUST be denied.
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": 1007,
                "method": "session/request_permission",
                "params": {
                    "toolCall": {
                        "kind": "mcp",
                        "serverName": "dispatch",
                        "toolName": "post_room_message",
                        "title": "Post message to room_other",
                        "rawInput": { "room_id": "room_other", "content": "Hello" }
                    },
                    "options": [
                        { "optionId": "allow_7", "kind": "allow_once" },
                        { "optionId": "reject_7", "kind": "reject_once" }
                    ]
                }
            }))
            .await
            .unwrap();
            let r7 = rx.recv().await.expect("perm reply 7");
            outcomes_c
                .lock()
                .unwrap()
                .push(r7["result"]["outcome"].clone());

            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt["id"],
                "result": { "stopReason": "end_turn", "text": "done" }
            }))
            .await
            .unwrap();
        }
    });

    let provider = AcpChatProvider::antigravity_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    );
    let mut req = sample_turn_request("t_comms_perm", 1, ChatAutonomyMode::PlanReadOnly);
    let mut bridge = McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("tok_comms_perm"),
    )
    .with_comms_room_scoped(true);
    bridge
        .extra_env
        .insert("DISPATCH_COMMS_ROOM_ID".to_string(), "room_1".to_string());
    req.mcp_bridge = Some(bridge);
    let (ev_tx, mut ev_rx) = mpsc::channel(32);
    provider.run_turn(req, ev_tx).await.expect("turn succeeds");

    let recorded = outcomes.lock().unwrap();
    assert_eq!(recorded.len(), 7);
    assert_eq!(
        recorded[0],
        json!({ "outcome": "selected", "optionId": "allow_1" }),
        "verified room MCP tool must be permitted under comms_room_scoped PlanReadOnly"
    );
    assert_eq!(
        recorded[1],
        json!({ "outcome": "selected", "optionId": "reject_2" }),
        "open_agent_room must remain denied under comms_room_scoped PlanReadOnly"
    );
    assert_eq!(
        recorded[2],
        json!({ "outcome": "selected", "optionId": "reject_3" }),
        "filesystem edit must remain denied under comms_room_scoped PlanReadOnly"
    );
    assert_eq!(
        recorded[3],
        json!({ "outcome": "selected", "optionId": "allow_4" }),
        "verified structured toolName with human-readable title must be permitted"
    );
    assert_eq!(
        recorded[4],
        json!({ "outcome": "selected", "optionId": "reject_5" }),
        "verified structured toolName with conflicting tool title must be denied"
    );
    assert_eq!(
        recorded[5],
        json!({ "outcome": "selected", "optionId": "reject_6" }),
        "human-readable title without structured toolName must be denied fail-closed"
    );
    assert_eq!(
        recorded[6],
        json!({ "outcome": "selected", "optionId": "reject_7" }),
        "mismatched room_id against DISPATCH_COMMS_ROOM_ID must be denied fail-closed"
    );

    let mut resolutions = Vec::new();
    while let Ok(ev) = ev_rx.try_recv() {
        if let ChatTurnEvent::ApprovalResolved {
            approved,
            resolution,
            ..
        } = ev
        {
            resolutions.push((approved, resolution));
        }
    }
    assert_eq!(
        resolutions,
        vec![
            (true, "auto_approved_comms_room_mcp".to_string()),
            (false, "declined_read_only".to_string()),
            (false, "declined_read_only".to_string()),
            (true, "auto_approved_comms_room_mcp".to_string()),
            (false, "declined_read_only".to_string()),
            (false, "declined_read_only".to_string()),
            (false, "declined_read_only".to_string()),
        ]
    );
}

#[tokio::test]
async fn acp_plan_read_only_strips_comms_room_scoped_bridge_without_room_id() {
    let transport = Arc::new(ScriptedAcpTransport::new());
    let seen_mcp_servers: Arc<StdMutex<Vec<Value>>> = Arc::new(StdMutex::new(Vec::new()));
    let captured = Arc::clone(&seen_mcp_servers);

    transport.push_connection(move |wd, mut rx, tx, _alive| {
        let captured = Arc::clone(&captured);
        async move {
            assert!(
                wd.is_none(),
                "PlanReadOnly must always detach working_directory"
            );
            let init = rx.recv().await.expect("initialize");
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": init["id"],
                "result": { "protocolVersion": 1 }
            }))
            .await
            .unwrap();

            let snew = rx.recv().await.expect("session/new");
            captured
                .lock()
                .unwrap()
                .push(snew["params"]["mcpServers"].clone());
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": snew["id"],
                "result": { "sessionId": "acp_ro_missing_rid" }
            }))
            .await
            .unwrap();

            let prompt = rx.recv().await.expect("session/prompt");
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt["id"],
                "result": { "stopReason": "end_turn", "text": "ok" }
            }))
            .await
            .unwrap();
        }
    });

    let provider = AcpChatProvider::antigravity_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    );
    let mut req = sample_turn_request("t_ro_no_rid", 1, ChatAutonomyMode::PlanReadOnly);
    let mut bridge = McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("tok_missing_rid"),
    )
    .with_comms_room_scoped(true);
    bridge
        .extra_env
        .insert("DISPATCH_COMMS_ROOM_ID".to_string(), "   ".to_string());
    req.mcp_bridge = Some(bridge);
    let (ev_tx, _ev_rx) = mpsc::channel(16);
    provider
        .run_turn(req, ev_tx)
        .await
        .expect("turn should complete cleanly");

    let recorded = seen_mcp_servers.lock().unwrap();
    assert_eq!(recorded.len(), 1);
    assert_eq!(
        recorded[0],
        json!([]),
        "comms_room_scoped bridge without non-empty DISPATCH_COMMS_ROOM_ID must be stripped under PlanReadOnly"
    );
}

#[test]
fn dispatch_chat_mcp_permission_verifier_is_strictly_fail_closed() {
    // Allowed: all 14 exact real `dispatch-mcp` tools (bare and `dispatch`-namespaced).
    for tool in [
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
        "mcp__dispatch__list_reachable_agents",
        "mcp__dispatch__open_agent_room",
        "mcp__dispatch__dispatch_get_task_context",
        "dispatch__open_agent_room",
        "dispatch:open_agent_room",
        "dispatch/list_reachable_agents",
        "dispatch.dispatch_report_pr",
        "mcp:dispatch:escalate_to_owner",
        "mcp/dispatch/close_agent_room",
    ] {
        assert!(
            is_verified_dispatch_chat_mcp_permission_request(&json!({
                "toolCall": {
                    "kind": "other",
                    "title": tool,
                    "rawInput": {}
                }
            })),
            "expected Dispatch MCP tool `{tool}` to be permitted"
        );
    }

    // Allowed: all 14 actual `#[tool(description = ...)]` strings from `dispatch-mcp/src/server.rs`
    // paired with `serverName: "dispatch"` and verified `toolName`.
    for (tool_name, mcp_description) in [
        (
            "dispatch_status",
            "Returns Dispatch MCP bridge version, server capabilities, and authenticated worker identity.",
        ),
        (
            "dispatch_get_task_context",
            "Fetches authorized task metadata, workflow stage, effective policy scope, active execution ID, stop/hold directives, and pending questions.",
        ),
        (
            "dispatch_report_progress",
            "Records a worker heartbeat, progress note, and non-negative elapsed delta, returning immediate stop/hold/checkpoint directives.",
        ),
        (
            "dispatch_ask_question",
            "Creates a pending clarification question and Decision Inbox card bound to the ticket and worker agent.",
        ),
        (
            "dispatch_consult_agent",
            "Validates an addressable target agent in the organization roster and records a structured consultation request.",
        ),
        (
            "dispatch_create_child_ticket",
            "Creates a bounded child ticket under the same org, product, and project while enforcing monotonic scope attenuation.",
        ),
        (
            "dispatch_upload_artifact",
            "Uploads a bounded evidence or verbose_log artifact through Dispatch's server-side secret redaction pipeline.",
        ),
        (
            "dispatch_report_pr",
            "Validates repository policy scope and creates or advances the ticket's SHA-bound pull-request review gate.",
        ),
        (
            "list_reachable_agents",
            "Lists active agents in your organization that you are authorized to contact under the communication topology, along with your team lead / executive capabilities.",
        ),
        (
            "open_agent_room",
            "Opens a structured read-only multi-agent communication room with topology-authorized participants, posts the initial message, and triggers async @mention turns (max 3 mentions).",
        ),
        (
            "post_room_message",
            "Posts a message to an active multi-agent room. Include mentioned_agent_ids (max 3 active participants) ONLY when another participant needs to reply; omit mentions when wrapping up.",
        ),
        (
            "invite_to_room",
            "Invites an active agent from your own team or reporting subtree into an existing multi-agent room (Team Leads and Executives only).",
        ),
        (
            "escalate_to_owner",
            "Pauses a multi-agent room as needs_owner_input and creates a linked Decision Inbox card when a human decision is required.",
        ),
        (
            "close_agent_room",
            "Closes a multi-agent communication room, optionally appending a final summary message and cancelling queued turns.",
        ),
    ] {
        assert!(
            is_verified_dispatch_chat_mcp_permission_request(&json!({
                "toolCall": {
                    "kind": "mcp",
                    "serverName": "dispatch",
                    "toolName": tool_name,
                    "title": mcp_description
                }
            })),
            "expected Dispatch MCP tool `{tool_name}` with its real description title to be permitted"
        );
    }

    // Allowed: realistic `rawInput` payloads and human-readable titles with scoped canonical IDs.
    for allowed_payload in [
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "open_agent_room",
                "title": "Open agent communication room for ticket_42 with agent_one",
                "rawInput": {
                    "title": "Coordinate release",
                    "participant_agent_ids": ["agent_one", "agent_two"],
                    "initial_message": "Can we review the checklist?",
                    "mentioned_agent_ids": ["agent_one"],
                    "ticket_id": "ticket_42",
                    "product_id": "prod_1",
                    "project_id": "proj_1",
                    "parent_chat_session_id": "chat_9"
                }
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "dispatch_upload_artifact",
                "title": "Upload verbose_log artifact for ticket_99",
                "rawInput": {
                    "ticket_id": "ticket_99",
                    "category": "verbose_log",
                    "file_name": "test-results.txt",
                    "content_type": "text/plain",
                    "body": "all tests passed"
                }
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "dispatch_create_child_ticket",
                "title": "Create child ticket under ticket_99 assigned to agent_sub",
                "rawInput": {
                    "ticket_id": "ticket_99",
                    "title": "Implement helper",
                    "description": "Add helper unit tests",
                    "kind": "code",
                    "assigned_agent_id": "agent_sub"
                }
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "dispatch_report_pr",
                "title": "Report pull request for ticket_99",
                "rawInput": {
                    "ticket_id": "ticket_99",
                    "repository": "acme/repo",
                    "pr_number": 42,
                    "head_sha": "0123456789abcdef0123456789abcdef01234567",
                    "base_branch": "main",
                    "pr_url": "https://github.com/acme/repo/pull/42"
                }
            }
        }),
        json!({
            "toolCall": {
                "serverName": "dispatch",
                "toolName": "list_reachable_agents",
                "title": "Dispatch: List reachable agents"
            }
        }),
    ] {
        assert!(
            is_verified_dispatch_chat_mcp_permission_request(&allowed_payload),
            "expected valid Dispatch chat MCP payload to be permitted: {allowed_payload}"
        );
    }

    // Denied fail-closed cases.
    let denied_cases = [
        // Human-readable title without any structured tool identifier.
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "title": "List reachable agents"
            }
        }),
        // Non-dispatch MCP server names (including empty / non-string / mismatch on params).
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "github",
                "toolName": "list_reachable_agents",
                "title": "List reachable agents"
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "server": "other",
                "toolName": "open_agent_room",
                "title": "Open agent room"
            }
        }),
        json!({
            "mcpServer": "other",
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "open_agent_room",
                "title": "Open agent room"
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "",
                "toolName": "open_agent_room"
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "title": "mcp__github__list_reachable_agents"
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "title": "other:open_agent_room"
            }
        }),
        // Privileged / non-MCP tool kinds rejected even with verified serverName + toolName.
        json!({ "toolCall": { "kind": "execute", "serverName": "dispatch", "toolName": "open_agent_room" } }),
        json!({ "toolCall": { "kind": "terminal", "serverName": "dispatch", "toolName": "open_agent_room" } }),
        json!({ "toolCall": { "kind": "edit", "serverName": "dispatch", "toolName": "open_agent_room" } }),
        json!({ "toolCall": { "kind": "write", "serverName": "dispatch", "toolName": "open_agent_room" } }),
        json!({ "toolCall": { "kind": "delete", "serverName": "dispatch", "toolName": "open_agent_room" } }),
        json!({ "toolCall": { "kind": "move", "serverName": "dispatch", "toolName": "open_agent_room" } }),
        json!({ "toolCall": { "kind": "patch", "serverName": "dispatch", "toolName": "open_agent_room" } }),
        json!({ "toolCall": { "kind": "read", "serverName": "dispatch", "toolName": "open_agent_room" } }),
        json!({ "toolCall": { "kind": "search", "serverName": "dispatch", "toolName": "open_agent_room" } }),
        // Unknown or non-existent tool names (including non-real aliases).
        json!({ "toolCall": { "kind": "mcp", "serverName": "dispatch", "toolName": "run_command" } }),
        json!({ "toolCall": { "kind": "mcp", "serverName": "dispatch", "toolName": "get_task_context" } }),
        json!({ "toolCall": { "kind": "mcp", "serverName": "dispatch", "toolName": "create_child_ticket" } }),
        json!({ "toolCall": { "kind": "mcp", "serverName": "dispatch", "toolName": "ask_owner_question" } }),
        json!({ "toolCall": { "kind": "mcp", "serverName": "dispatch", "toolName": "request_consultation" } }),
        json!({ "toolCall": { "kind": "mcp", "serverName": "dispatch", "toolName": "get_workspace_info" } }),
        json!({ "toolCall": { "kind": "mcp", "serverName": "dispatch", "toolName": "dispatch_unknown" } }),
        // Disagreement between structured identifiers.
        json!({
            "name": "list_reachable_agents",
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "open_agent_room"
            }
        }),
        // Conflicting titles (shell/fs/edit/camelCase/other-tool/other-server).
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "open_agent_room",
                "title": "Run /bin/bash"
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "open_agent_room",
                "title": "Call writeFile"
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "open_agent_room",
                "title": "Call runCommand now"
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "open_agent_room",
                "title": "list_reachable_agents"
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "open_agent_room",
                "title": "Call github:delete"
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "open_agent_room",
                "title": "Call other.open_agent_room"
            }
        }),
        // Prose slash allowlist is scoped strictly to `dispatch_get_task_context` / `dispatch_report_progress`.
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "open_agent_room",
                "title": "Check stop/hold directives"
            }
        }),
        // Command / filesystem fields or non-object rawInput rejected.
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "open_agent_room",
                "rawInput": { "command": "ls -la" }
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "open_agent_room",
                "locations": [{ "path": "Cargo.toml" }]
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "open_agent_room",
                "rawInput": { "file_path": "/etc/passwd" }
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "open_agent_room",
                "rawInput": "rm -rf /"
            }
        }),
        // Whitespace-padded keys rejected.
        json!({
            "toolCall": {
                " kind ": "execute",
                "serverName": "dispatch",
                "toolName": "open_agent_room"
            }
        }),
        // Parameter scoping prevents cross-tool rawInput interpolation or forbidden keyword bypass.
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "list_reachable_agents",
                "title": "List agents for ticket_42",
                "rawInput": { "ticket_id": "ticket_42" }
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "serverName": "dispatch",
                "toolName": "dispatch_get_task_context",
                "title": "Fetch ticket_eXEC context",
                "rawInput": { "ticket_id": "ticket_eXEC" }
            }
        }),
        json!({}),
    ];
    for (i, payload) in denied_cases.iter().enumerate() {
        assert!(
            !is_verified_dispatch_chat_mcp_permission_request(payload),
            "expected denied_cases[{i}] to be rejected fail-closed: {payload}"
        );
    }
}

#[test]
fn acp_mcp_tool_title_prefix_parsing_allows_verified_and_rejects_fail_closed() {
    for title in [
        "MCP Tool post_room_message",
        "MCP Tool list_reachable_agents",
        "MCP Tool: dispatch:post_room_message",
        "MCP Tool: dispatch: post_room_message",
        "MCP Tool mcp__dispatch__escalate_to_owner",
        "MCP: post_room_message",
        "mcp_tool post_room_message",
        "dispatch: post_room_message",
    ] {
        let payload = json!({
            "toolCall": {
                "kind": "other",
                "title": title,
                "rawInput": { "room_id": "room_1", "content": "ok" }
            }
        });
        assert!(
            is_verified_comms_room_mcp_permission_request(&payload, Some("room_1")),
            "expected comms room MCP title `{title}` to be accepted"
        );
        assert!(
            is_verified_dispatch_chat_mcp_permission_request(&payload),
            "expected dispatch chat MCP title `{title}` to be accepted"
        );
    }

    // `open_agent_room` is allowed in `/chat` but strictly rejected in `/comms`.
    let open_room_payload = json!({
        "toolCall": {
            "kind": "other",
            "title": "MCP Tool open_agent_room",
            "rawInput": {}
        }
    });
    assert!(
        is_verified_dispatch_chat_mcp_permission_request(&open_room_payload),
        "expected `MCP Tool open_agent_room` to be accepted for /chat"
    );
    assert!(
        !is_verified_comms_room_mcp_permission_request(&open_room_payload, Some("room_1")),
        "expected `MCP Tool open_agent_room` to be rejected for /comms"
    );

    // Fail-closed rejections across both `/comms` and `/chat`.
    for title in [
        "MCP Tool run_command",
        "MCP Tool other__post_room_message",
        "MCP Tool post_room_message extra",
        "MCP Tool post_room_message; rm -rf /",
        "MCP Tool MCP Tool post_room_message",
    ] {
        let payload = json!({
            "toolCall": {
                "kind": "other",
                "title": title,
                "rawInput": { "room_id": "room_1", "content": "ok" }
            }
        });
        assert!(
            !is_verified_comms_room_mcp_permission_request(&payload, Some("room_1")),
            "expected comms room MCP title `{title}` to be rejected"
        );
        assert!(
            !is_verified_dispatch_chat_mcp_permission_request(&payload),
            "expected dispatch chat MCP title `{title}` to be rejected"
        );
    }

    // Mismatched `rawInput.room_id` must still be rejected on prefixed titles.
    let mismatched_room_payload = json!({
        "toolCall": {
            "kind": "other",
            "title": "MCP Tool post_room_message",
            "rawInput": { "room_id": "room_other", "content": "wrong room" }
        }
    });
    assert!(
        !is_verified_comms_room_mcp_permission_request(&mismatched_room_payload, Some("room_1"),),
        "expected mismatched rawInput.room_id to be rejected"
    );
}

#[test]
fn antigravity_and_cursor_real_wire_mcp_permission_formats_are_strictly_fail_closed() {
    // 1. Antigravity ACP (`RuntimeKind::Antigravity`) accepted real wire payloads.
    for name in ["mcp_dispatch_post_room_message", "post_room_message"] {
        let payload = json!({
            "toolCall": {
                "toolCallId": "tc_agy_1",
                "sessionUpdate": "tool_call",
                "status": "pending",
                "kind": "execute",
                "name": name,
                "title": "MCP Tool post_room_message",
                "args": { "room_id": "room_1", "content": "hi" },
                "rawInput": { "room_id": "room_1", "content": "hi" }
            }
        });
        assert!(
            is_verified_comms_room_mcp_permission_request_for_runtime(
                &payload,
                Some("room_1"),
                RuntimeKind::Antigravity,
            ),
            "expected Antigravity execute MCP payload with name `{name}` to be accepted in /comms"
        );
        assert!(
            is_verified_dispatch_chat_mcp_permission_request_for_runtime(
                &payload,
                RuntimeKind::Antigravity,
            ),
            "expected Antigravity execute MCP payload with name `{name}` to be accepted in /chat"
        );
        // Same payload on non-Antigravity runtime MUST be rejected fail-closed.
        assert!(
            !is_verified_comms_room_mcp_permission_request_for_runtime(
                &payload,
                Some("room_1"),
                RuntimeKind::CursorCloud,
            ),
            "expected execute MCP payload to be rejected on CursorCloud in /comms"
        );
        assert!(
            !is_verified_dispatch_chat_mcp_permission_request_for_runtime(
                &payload,
                RuntimeKind::CursorCloud,
            ),
            "expected execute MCP payload to be rejected on CursorCloud in /chat"
        );
    }

    let agy_list_agents = json!({
        "toolCall": {
            "toolCallId": "tc_agy_2",
            "sessionUpdate": "tool_call",
            "status": "pending",
            "kind": "execute",
            "name": "mcp_dispatch_list_reachable_agents",
            "title": "MCP Tool list_reachable_agents",
            "args": {},
            "rawInput": {}
        }
    });
    assert!(is_verified_comms_room_mcp_permission_request_for_runtime(
        &agy_list_agents,
        Some("room_1"),
        RuntimeKind::Antigravity,
    ));
    assert!(
        is_verified_dispatch_chat_mcp_permission_request_for_runtime(
            &agy_list_agents,
            RuntimeKind::Antigravity,
        )
    );

    let agy_open_room = json!({
        "toolCall": {
            "toolCallId": "tc_agy_3",
            "sessionUpdate": "tool_call",
            "status": "pending",
            "kind": "execute",
            "name": "mcp_dispatch_open_agent_room",
            "title": "MCP Tool open_agent_room",
            "args": {},
            "rawInput": {}
        }
    });
    assert!(
        is_verified_dispatch_chat_mcp_permission_request_for_runtime(
            &agy_open_room,
            RuntimeKind::Antigravity,
        ),
        "expected Antigravity open_agent_room to be accepted in /chat"
    );
    assert!(
        !is_verified_comms_room_mcp_permission_request_for_runtime(
            &agy_open_room,
            Some("room_1"),
            RuntimeKind::Antigravity,
        ),
        "expected Antigravity open_agent_room to be rejected in /comms"
    );

    // 2. Antigravity ACP (`RuntimeKind::Antigravity`) fail-closed rejections.
    let agy_denied_cases = [
        // Spoofed `kind: "execute"` without structured `name` or `"MCP Tool "` title.
        json!({
            "toolCall": {
                "kind": "execute",
                "title": "post_room_message"
            }
        }),
        json!({
            "toolCall": {
                "kind": "execute",
                "serverName": "dispatch",
                "toolName": "open_agent_room",
                "title": "Open agent room"
            }
        }),
        json!({
            "toolCall": {
                "kind": "execute",
                "name": "mcp_dispatch_post_room_message",
                "title": "post_room_message"
            }
        }),
        // Non-allowlisted `name` with spoofed MCP title.
        json!({
            "toolCall": {
                "kind": "execute",
                "name": "run_command",
                "title": "MCP Tool post_room_message"
            }
        }),
        // Mismatched `name` vs `title`.
        json!({
            "toolCall": {
                "kind": "execute",
                "name": "mcp_dispatch_list_reachable_agents",
                "title": "MCP Tool post_room_message"
            }
        }),
        // Forbidden `params.kind`.
        json!({
            "kind": "terminal",
            "toolCall": {
                "kind": "execute",
                "name": "mcp_dispatch_post_room_message",
                "title": "MCP Tool post_room_message"
            }
        }),
        // Forbidden command key in `args`.
        json!({
            "toolCall": {
                "kind": "execute",
                "name": "mcp_dispatch_post_room_message",
                "title": "MCP Tool post_room_message",
                "args": { "command": "ls -la" },
                "rawInput": { "room_id": "room_1", "content": "hi" }
            }
        }),
        // Filesystem path in `args`.
        json!({
            "toolCall": {
                "kind": "execute",
                "name": "mcp_dispatch_post_room_message",
                "title": "MCP Tool post_room_message",
                "args": { "path": "/etc/passwd" },
                "rawInput": { "room_id": "room_1", "content": "hi" }
            }
        }),
        // `cwd` in `args`.
        json!({
            "toolCall": {
                "kind": "execute",
                "name": "mcp_dispatch_post_room_message",
                "title": "MCP Tool post_room_message",
                "args": { "cwd": "/tmp" },
                "rawInput": { "room_id": "room_1", "content": "hi" }
            }
        }),
        // Non-object `args`.
        json!({
            "toolCall": {
                "kind": "execute",
                "name": "mcp_dispatch_post_room_message",
                "title": "MCP Tool post_room_message",
                "args": "rm -rf /",
                "rawInput": { "room_id": "room_1", "content": "hi" }
            }
        }),
        // Whitespace-padded key in stringified `args`.
        json!({
            "toolCall": {
                "kind": "execute",
                "name": "mcp_dispatch_post_room_message",
                "title": "MCP Tool post_room_message",
                "args": "{\" command \": \"ls\"}",
                "rawInput": { "room_id": "room_1", "content": "hi" }
            }
        }),
    ];
    for (i, payload) in agy_denied_cases.iter().enumerate() {
        assert!(
            !is_verified_comms_room_mcp_permission_request_for_runtime(
                payload,
                Some("room_1"),
                RuntimeKind::Antigravity,
            ),
            "expected agy_denied_cases[{i}] to be rejected in /comms: {payload}"
        );
        assert!(
            !is_verified_dispatch_chat_mcp_permission_request_for_runtime(
                payload,
                RuntimeKind::Antigravity,
            ),
            "expected agy_denied_cases[{i}] to be rejected in /chat: {payload}"
        );
    }

    // Mismatched `args.room_id` when expecting `room_1`.
    let agy_mismatched_args_room = json!({
        "toolCall": {
            "kind": "execute",
            "name": "mcp_dispatch_post_room_message",
            "title": "MCP Tool post_room_message",
            "args": { "room_id": "room_other" },
            "rawInput": { "room_id": "room_1", "content": "hi" }
        }
    });
    assert!(
        !is_verified_comms_room_mcp_permission_request_for_runtime(
            &agy_mismatched_args_room,
            Some("room_1"),
            RuntimeKind::Antigravity,
        ),
        "expected mismatched args.room_id to be rejected in /comms"
    );

    // 3. Cursor Local ACP (`RuntimeKind::CursorCloud`) accepted & rejected real wire payloads.
    for payload in [
        json!({
            "toolCall": {
                "toolCallId": "tc_cur_1",
                "status": "pending",
                "kind": "other",
                "title": "dispatch-post_room_message: post_room_message",
                "content": []
            }
        }),
        json!({
            "toolCall": {
                "toolCallId": "tc_cur_2",
                "status": "pending",
                "kind": "other",
                "title": "dispatch-list_reachable_agents: list_reachable_agents",
                "content": []
            }
        }),
        // Bare `dispatch-<tool>` format.
        json!({
            "toolCall": {
                "kind": "other",
                "title": "dispatch-post_room_message",
                "content": []
            }
        }),
        // Structured `name` paired with Cursor title must not trigger a false conflict.
        json!({
            "toolCall": {
                "kind": "other",
                "name": "post_room_message",
                "title": "dispatch-post_room_message: post_room_message",
                "content": []
            }
        }),
    ] {
        assert!(
            is_verified_comms_room_mcp_permission_request_for_runtime(
                &payload,
                Some("room_1"),
                RuntimeKind::CursorCloud,
            ),
            "expected Cursor MCP payload to be accepted in /comms: {payload}"
        );
        assert!(
            is_verified_dispatch_chat_mcp_permission_request_for_runtime(
                &payload,
                RuntimeKind::CursorCloud,
            ),
            "expected Cursor MCP payload to be accepted in /chat: {payload}"
        );
    }

    let cursor_open_room = json!({
        "toolCall": {
            "toolCallId": "tc_cur_3",
            "status": "pending",
            "kind": "other",
            "title": "dispatch-open_agent_room: open_agent_room",
            "content": []
        }
    });
    assert!(
        is_verified_dispatch_chat_mcp_permission_request_for_runtime(
            &cursor_open_room,
            RuntimeKind::CursorCloud,
        ),
        "expected Cursor open_agent_room to be accepted in /chat"
    );
    assert!(
        !is_verified_comms_room_mcp_permission_request_for_runtime(
            &cursor_open_room,
            Some("room_1"),
            RuntimeKind::CursorCloud,
        ),
        "expected Cursor open_agent_room to be rejected in /comms"
    );

    for rejected in [
        json!({
            "toolCall": {
                "kind": "other",
                "title": "dispatch-post_room_message: run_command",
                "content": []
            }
        }),
        json!({
            "toolCall": {
                "kind": "other",
                "title": "other-post_room_message: post_room_message",
                "content": []
            }
        }),
        json!({
            "toolCall": {
                "kind": "other",
                "title": "dispatch-post_room_message: list_reachable_agents",
                "content": []
            }
        }),
        json!({
            "toolCall": {
                "kind": "other",
                "title": "dispatch-run_command",
                "content": []
            }
        }),
        json!({
            "toolCall": {
                "kind": "other",
                "name": "post_room_message",
                "title": "other-post_room_message: post_room_message",
                "content": []
            }
        }),
    ] {
        assert!(
            !is_verified_comms_room_mcp_permission_request_for_runtime(
                &rejected,
                Some("room_1"),
                RuntimeKind::CursorCloud,
            ),
            "expected invalid Cursor MCP payload to be rejected in /comms: {rejected}"
        );
        assert!(
            !is_verified_dispatch_chat_mcp_permission_request_for_runtime(
                &rejected,
                RuntimeKind::CursorCloud,
            ),
            "expected invalid Cursor MCP payload to be rejected in /chat: {rejected}"
        );
    }
}

#[test]
fn antigravity_call_mcp_tool_wrapper_payloads_are_verified_fail_closed() {
    // 1. Accepted Antigravity `call_mcp_tool` wrapper payloads.
    let post_room_payload = json!({
        "toolCall": {
            "toolCallId": "tc_agy_wrap_1",
            "sessionUpdate": "tool_call",
            "status": "pending",
            "kind": "execute",
            "name": "call_mcp_tool",
            "title": "MCP Tool post_room_message",
            "args": {
                "ServerName": "dispatch",
                "ToolName": "post_room_message",
                "Arguments": {
                    "room_id": "room_1",
                    "content": "hello",
                    "mentioned_agent_ids": ["agent_2"]
                }
            },
            "rawInput": {
                "ServerName": "dispatch",
                "ToolName": "post_room_message",
                "Arguments": {
                    "room_id": "room_1",
                    "content": "hello",
                    "mentioned_agent_ids": ["agent_2"]
                }
            }
        }
    });
    assert!(
        is_verified_comms_room_mcp_permission_request_for_runtime(
            &post_room_payload,
            Some("room_1"),
            RuntimeKind::Antigravity,
        ),
        "expected Antigravity call_mcp_tool post_room_message to be accepted in /comms"
    );
    assert!(
        is_verified_dispatch_chat_mcp_permission_request_for_runtime(
            &post_room_payload,
            RuntimeKind::Antigravity,
        ),
        "expected Antigravity call_mcp_tool post_room_message to be accepted in /chat"
    );

    // Same payload on non-Antigravity runtime MUST be rejected fail-closed.
    assert!(
        !is_verified_comms_room_mcp_permission_request_for_runtime(
            &post_room_payload,
            Some("room_1"),
            RuntimeKind::CursorCloud,
        ),
        "expected call_mcp_tool payload to be rejected on CursorCloud in /comms"
    );
    assert!(
        !is_verified_dispatch_chat_mcp_permission_request_for_runtime(
            &post_room_payload,
            RuntimeKind::CursorCloud,
        ),
        "expected call_mcp_tool payload to be rejected on CursorCloud in /chat"
    );

    // Even with `kind: "other"`, `call_mcp_tool` MUST be rejected on CursorCloud.
    let cursor_other_kind_wrapper = json!({
        "toolCall": {
            "kind": "other",
            "name": "call_mcp_tool",
            "title": "MCP Tool post_room_message",
            "args": {
                "ServerName": "dispatch",
                "ToolName": "post_room_message",
                "Arguments": { "room_id": "room_1", "content": "hello" }
            }
        }
    });
    assert!(
        !is_verified_comms_room_mcp_permission_request_for_runtime(
            &cursor_other_kind_wrapper,
            Some("room_1"),
            RuntimeKind::CursorCloud,
        ),
        "expected call_mcp_tool with kind=other to be rejected on CursorCloud in /comms"
    );
    assert!(
        !is_verified_dispatch_chat_mcp_permission_request_for_runtime(
            &cursor_other_kind_wrapper,
            RuntimeKind::CursorCloud,
        ),
        "expected call_mcp_tool with kind=other to be rejected on CursorCloud in /chat"
    );

    // `list_reachable_agents` with empty `Arguments: {}`.
    let list_agents_payload = json!({
        "toolCall": {
            "toolCallId": "tc_agy_wrap_2",
            "sessionUpdate": "tool_call",
            "status": "pending",
            "kind": "execute",
            "name": "call_mcp_tool",
            "title": "MCP Tool list_reachable_agents",
            "args": {
                "ServerName": "dispatch",
                "ToolName": "list_reachable_agents",
                "Arguments": {}
            },
            "rawInput": {
                "ServerName": "dispatch",
                "ToolName": "list_reachable_agents",
                "Arguments": {}
            }
        }
    });
    assert!(
        is_verified_comms_room_mcp_permission_request_for_runtime(
            &list_agents_payload,
            Some("room_1"),
            RuntimeKind::Antigravity,
        ),
        "expected Antigravity call_mcp_tool list_reachable_agents to be accepted in /comms"
    );
    assert!(
        is_verified_dispatch_chat_mcp_permission_request_for_runtime(
            &list_agents_payload,
            RuntimeKind::Antigravity,
        ),
        "expected Antigravity call_mcp_tool list_reachable_agents to be accepted in /chat"
    );

    // `open_agent_room` accepted in `/chat`, rejected in `/comms`.
    let open_room_payload = json!({
        "toolCall": {
            "toolCallId": "tc_agy_wrap_3",
            "sessionUpdate": "tool_call",
            "status": "pending",
            "kind": "execute",
            "name": "call_mcp_tool",
            "title": "MCP Tool open_agent_room",
            "args": {
                "ServerName": "dispatch",
                "ToolName": "open_agent_room",
                "Arguments": { "initial_message": "sync" }
            },
            "rawInput": {
                "ServerName": "dispatch",
                "ToolName": "open_agent_room",
                "Arguments": { "initial_message": "sync" }
            }
        }
    });
    assert!(
        is_verified_dispatch_chat_mcp_permission_request_for_runtime(
            &open_room_payload,
            RuntimeKind::Antigravity,
        ),
        "expected Antigravity call_mcp_tool open_agent_room to be accepted in /chat"
    );
    assert!(
        !is_verified_comms_room_mcp_permission_request_for_runtime(
            &open_room_payload,
            Some("room_1"),
            RuntimeKind::Antigravity,
        ),
        "expected Antigravity call_mcp_tool open_agent_room to be rejected in /comms"
    );

    // Lowercase / stringified `Arguments` / single-source (`rawInput` only) variants.
    let alias_and_stringified_payload = json!({
        "toolCall": {
            "kind": "execute",
            "name": "call_mcp_tool",
            "title": "mcp tool post_room_message",
            "rawInput": {
                "server_name": " Dispatch ",
                "tool_name": "post_room_message",
                "arguments": "{\"room_id\":\"room_1\",\"content\":\"hi\"}"
            }
        }
    });
    assert!(is_verified_comms_room_mcp_permission_request_for_runtime(
        &alias_and_stringified_payload,
        Some("room_1"),
        RuntimeKind::Antigravity,
    ));
    assert!(
        is_verified_dispatch_chat_mcp_permission_request_for_runtime(
            &alias_and_stringified_payload,
            RuntimeKind::Antigravity,
        )
    );

    // 2. Fail-closed rejections for both `/comms` and `/chat`.
    let denied_cases = [
        // Wrong `ServerName`.
        json!({
            "toolCall": {
                "kind": "execute",
                "name": "call_mcp_tool",
                "title": "MCP Tool list_reachable_agents",
                "args": { "ServerName": "other", "ToolName": "list_reachable_agents", "Arguments": {} }
            }
        }),
        json!({
            "toolCall": {
                "kind": "execute",
                "name": "call_mcp_tool",
                "title": "MCP Tool list_reachable_agents",
                "args": { "ServerName": "github", "ToolName": "list_reachable_agents", "Arguments": {} }
            }
        }),
        json!({
            "toolCall": {
                "kind": "execute",
                "name": "call_mcp_tool",
                "title": "MCP Tool list_reachable_agents",
                "args": { "ServerName": "", "ToolName": "list_reachable_agents", "Arguments": {} }
            }
        }),
        json!({
            "toolCall": {
                "kind": "execute",
                "name": "call_mcp_tool",
                "title": "MCP Tool list_reachable_agents",
                "args": { "ToolName": "list_reachable_agents", "Arguments": {} }
            }
        }),
        // Wrong or missing `ToolName`.
        json!({
            "toolCall": {
                "kind": "execute",
                "name": "call_mcp_tool",
                "title": "MCP Tool list_reachable_agents",
                "args": { "ServerName": "dispatch", "ToolName": "run_command", "Arguments": {} }
            }
        }),
        json!({
            "toolCall": {
                "kind": "execute",
                "name": "call_mcp_tool",
                "title": "MCP Tool list_reachable_agents",
                "args": { "ServerName": "dispatch", "Arguments": {} }
            }
        }),
        // `args` and `rawInput` disagreeing on `ToolName`.
        json!({
            "toolCall": {
                "kind": "execute",
                "name": "call_mcp_tool",
                "title": "MCP Tool post_room_message",
                "args": { "ServerName": "dispatch", "ToolName": "post_room_message", "Arguments": {} },
                "rawInput": { "ServerName": "dispatch", "ToolName": "list_reachable_agents", "Arguments": {} }
            }
        }),
        // `args` and `rawInput` disagreeing on `ServerName`.
        json!({
            "toolCall": {
                "kind": "execute",
                "name": "call_mcp_tool",
                "title": "MCP Tool post_room_message",
                "args": { "ServerName": "dispatch", "ToolName": "post_room_message", "Arguments": {} },
                "rawInput": { "ServerName": "other", "ToolName": "post_room_message", "Arguments": {} }
            }
        }),
        // `title` mismatching `ToolName`.
        json!({
            "toolCall": {
                "kind": "execute",
                "name": "call_mcp_tool",
                "title": "MCP Tool list_reachable_agents",
                "args": { "ServerName": "dispatch", "ToolName": "post_room_message", "Arguments": {} }
            }
        }),
        // `title` missing `"MCP Tool "` prefix.
        json!({
            "toolCall": {
                "kind": "execute",
                "name": "call_mcp_tool",
                "title": "post_room_message",
                "args": { "ServerName": "dispatch", "ToolName": "post_room_message", "Arguments": {} }
            }
        }),
        // Missing `title`.
        json!({
            "toolCall": {
                "kind": "execute",
                "name": "call_mcp_tool",
                "args": { "ServerName": "dispatch", "ToolName": "post_room_message", "Arguments": {} }
            }
        }),
        // `Arguments` containing forbidden key.
        json!({
            "toolCall": {
                "kind": "execute",
                "name": "call_mcp_tool",
                "title": "MCP Tool post_room_message",
                "args": {
                    "ServerName": "dispatch",
                    "ToolName": "post_room_message",
                    "Arguments": { "command": "ls" }
                }
            }
        }),
        // `Arguments` containing filesystem path.
        json!({
            "toolCall": {
                "kind": "execute",
                "name": "call_mcp_tool",
                "title": "MCP Tool post_room_message",
                "args": {
                    "ServerName": "dispatch",
                    "ToolName": "post_room_message",
                    "Arguments": { "path": "/etc/passwd" }
                }
            }
        }),
        // `Arguments` containing `cwd`.
        json!({
            "toolCall": {
                "kind": "execute",
                "name": "call_mcp_tool",
                "title": "MCP Tool post_room_message",
                "args": {
                    "ServerName": "dispatch",
                    "ToolName": "post_room_message",
                    "Arguments": { "cwd": "/tmp" }
                }
            }
        }),
        // Stringified `Arguments` with whitespace-padded key.
        json!({
            "toolCall": {
                "kind": "execute",
                "name": "call_mcp_tool",
                "title": "MCP Tool post_room_message",
                "args": {
                    "ServerName": "dispatch",
                    "ToolName": "post_room_message",
                    "Arguments": "{\" command \": \"ls\"}"
                }
            }
        }),
        // Non-object `Arguments`.
        json!({
            "toolCall": {
                "kind": "execute",
                "name": "call_mcp_tool",
                "title": "MCP Tool post_room_message",
                "args": {
                    "ServerName": "dispatch",
                    "ToolName": "post_room_message",
                    "Arguments": "rm -rf /"
                }
            }
        }),
        // Forbidden/unknown key directly on wrapper object.
        json!({
            "toolCall": {
                "kind": "execute",
                "name": "call_mcp_tool",
                "title": "MCP Tool post_room_message",
                "args": {
                    "ServerName": "dispatch",
                    "ToolName": "post_room_message",
                    "Arguments": {},
                    "command": "ls"
                }
            }
        }),
        json!({
            "toolCall": {
                "kind": "execute",
                "name": "call_mcp_tool",
                "title": "MCP Tool post_room_message",
                "args": {
                    "ServerName": "dispatch",
                    "ToolName": "post_room_message",
                    "Arguments": {},
                    "unexpected_key": "value"
                }
            }
        }),
        // Both `args` and `rawInput` missing or null.
        json!({
            "toolCall": {
                "kind": "execute",
                "name": "call_mcp_tool",
                "title": "MCP Tool post_room_message"
            }
        }),
        json!({
            "toolCall": {
                "kind": "execute",
                "name": "call_mcp_tool",
                "title": "MCP Tool post_room_message",
                "args": null,
                "rawInput": null
            }
        }),
        // Forbidden `kind` values with `call_mcp_tool`.
        json!({
            "toolCall": {
                "kind": "edit",
                "name": "call_mcp_tool",
                "title": "MCP Tool post_room_message",
                "args": { "ServerName": "dispatch", "ToolName": "post_room_message", "Arguments": {} }
            }
        }),
        json!({
            "toolCall": {
                "kind": "terminal",
                "name": "call_mcp_tool",
                "title": "MCP Tool post_room_message",
                "args": { "ServerName": "dispatch", "ToolName": "post_room_message", "Arguments": {} }
            }
        }),
    ];

    for (i, payload) in denied_cases.iter().enumerate() {
        assert!(
            !is_verified_comms_room_mcp_permission_request_for_runtime(
                payload,
                Some("room_1"),
                RuntimeKind::Antigravity,
            ),
            "expected denied_cases[{i}] to be rejected in /comms: {payload}"
        );
        assert!(
            !is_verified_dispatch_chat_mcp_permission_request_for_runtime(
                payload,
                RuntimeKind::Antigravity,
            ),
            "expected denied_cases[{i}] to be rejected in /chat: {payload}"
        );
    }

    // Wrong `room_id` inside nested `Arguments` when expecting `"room_1"`.
    let wrong_nested_room_id = json!({
        "toolCall": {
            "kind": "execute",
            "name": "call_mcp_tool",
            "title": "MCP Tool post_room_message",
            "args": {
                "ServerName": "dispatch",
                "ToolName": "post_room_message",
                "Arguments": { "room_id": "room_other", "content": "hi" }
            },
            "rawInput": {
                "ServerName": "dispatch",
                "ToolName": "post_room_message",
                "Arguments": { "room_id": "room_other", "content": "hi" }
            }
        }
    });
    assert!(
        !is_verified_comms_room_mcp_permission_request_for_runtime(
            &wrong_nested_room_id,
            Some("room_1"),
            RuntimeKind::Antigravity,
        ),
        "expected mismatched nested Arguments.room_id to be rejected in /comms"
    );
}

#[tokio::test]
async fn acp_run_turn_routes_runtime_kind_for_antigravity_and_cursor_real_wire_mcp_payloads() {
    // Antigravity ACP: real `kind: "execute"` MCP tool call auto-approves in room-scoped
    // `PlanReadOnly` while spoofed `kind: "execute"` and `open_agent_room` stay denied.
    {
        let transport = Arc::new(ScriptedAcpTransport::new());
        let outcomes: Arc<StdMutex<Vec<Value>>> = Arc::new(StdMutex::new(Vec::new()));
        let outcomes_c = Arc::clone(&outcomes);

        transport.push_connection(move |_wd, mut rx, tx, _alive| {
            let outcomes_c = Arc::clone(&outcomes_c);
            async move {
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
                    "result": { "sessionId": "acp_agy_wire_1" }
                }))
                .await
                .unwrap();

                let prompt = rx.recv().await.expect("session/prompt");

                let perm_requests = vec![
                    (
                        5001,
                        json!({
                            "toolCall": {
                                "toolCallId": "tc_1",
                                "sessionUpdate": "tool_call",
                                "status": "pending",
                                "kind": "execute",
                                "name": "mcp_dispatch_post_room_message",
                                "title": "MCP Tool post_room_message",
                                "args": { "room_id": "room_1", "content": "hi" },
                                "rawInput": { "room_id": "room_1", "content": "hi" }
                            },
                            "options": [
                                { "optionId": "allow_1", "kind": "allow_once" },
                                { "optionId": "reject_1", "kind": "reject_once" }
                            ]
                        }),
                    ),
                    (
                        5002,
                        json!({
                            "toolCall": {
                                "toolCallId": "tc_2",
                                "sessionUpdate": "tool_call",
                                "status": "pending",
                                "kind": "execute",
                                "name": "run_command",
                                "title": "MCP Tool post_room_message",
                                "args": {},
                                "rawInput": {}
                            },
                            "options": [
                                { "optionId": "allow_2", "kind": "allow_once" },
                                { "optionId": "reject_2", "kind": "reject_once" }
                            ]
                        }),
                    ),
                    (
                        5003,
                        json!({
                            "toolCall": {
                                "toolCallId": "tc_3",
                                "sessionUpdate": "tool_call",
                                "status": "pending",
                                "kind": "execute",
                                "name": "mcp_dispatch_open_agent_room",
                                "title": "MCP Tool open_agent_room",
                                "args": {},
                                "rawInput": {}
                            },
                            "options": [
                                { "optionId": "allow_3", "kind": "allow_once" },
                                { "optionId": "reject_3", "kind": "reject_once" }
                            ]
                        }),
                    ),
                ];

                for (id, params) in perm_requests {
                    tx.send(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "method": "session/request_permission",
                        "params": params
                    }))
                    .await
                    .unwrap();
                    let reply = rx.recv().await.expect("permission reply");
                    outcomes_c
                        .lock()
                        .unwrap()
                        .push(reply["result"]["outcome"].clone());
                }

                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": prompt["id"],
                    "result": { "stopReason": "end_turn", "text": "done" }
                }))
                .await
                .unwrap();
            }
        });

        let provider = AcpChatProvider::antigravity_with_transport(
            AcpHarnessConfig::default(),
            Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
        );
        let mut req = sample_turn_request("t_agy_wire", 1, ChatAutonomyMode::PlanReadOnly);
        let mut bridge =
            McpBridgeConfig::new("http://127.0.0.1:8080", RuntimeSecret::new("tok_agy_wire"));
        bridge.comms_room_scoped = true;
        bridge
            .extra_env
            .insert("DISPATCH_COMMS_ROOM_ID".to_string(), "room_1".to_string());
        req.mcp_bridge = Some(bridge);
        let (ev_tx, _ev_rx) = mpsc::channel(32);
        provider.run_turn(req, ev_tx).await.expect("turn succeeds");

        let recorded = outcomes.lock().unwrap();
        assert_eq!(
            *recorded,
            vec![
                json!({ "outcome": "selected", "optionId": "allow_1" }),
                json!({ "outcome": "selected", "optionId": "reject_2" }),
                json!({ "outcome": "selected", "optionId": "reject_3" }),
            ]
        );
    }

    // Cursor Local ACP: real `dispatch-<tool>: <tool>` auto-approves in `/chat` while
    // Antigravity-style `kind: "execute"` MUST still be rejected on Cursor.
    {
        let transport = Arc::new(ScriptedAcpTransport::new());
        let outcomes: Arc<StdMutex<Vec<Value>>> = Arc::new(StdMutex::new(Vec::new()));
        let outcomes_c = Arc::clone(&outcomes);

        transport.push_connection(move |_wd, mut rx, tx, _alive| {
            let outcomes_c = Arc::clone(&outcomes_c);
            async move {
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
                    "result": { "sessionId": "acp_cur_wire_1" }
                }))
                .await
                .unwrap();

                let prompt = rx.recv().await.expect("session/prompt");

                let perm_requests = vec![
                    (
                        6001,
                        json!({
                            "sessionId": "acp_cur_wire_1",
                            "toolCall": {
                                "toolCallId": "tc_cur_1",
                                "status": "pending",
                                "kind": "other",
                                "title": "dispatch-open_agent_room: open_agent_room",
                                "content": []
                            },
                            "options": [
                                { "optionId": "allow_1", "kind": "allow_once" },
                                { "optionId": "reject_1", "kind": "reject_once" }
                            ]
                        }),
                    ),
                    (
                        6002,
                        json!({
                            "sessionId": "acp_cur_wire_1",
                            "toolCall": {
                                "toolCallId": "tc_cur_2",
                                "status": "pending",
                                "kind": "execute",
                                "name": "mcp_dispatch_open_agent_room",
                                "title": "MCP Tool open_agent_room",
                                "args": {},
                                "rawInput": {}
                            },
                            "options": [
                                { "optionId": "allow_2", "kind": "allow_once" },
                                { "optionId": "reject_2", "kind": "reject_once" }
                            ]
                        }),
                    ),
                ];

                for (id, params) in perm_requests {
                    tx.send(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "method": "session/request_permission",
                        "params": params
                    }))
                    .await
                    .unwrap();
                    let reply = rx.recv().await.expect("permission reply");
                    outcomes_c
                        .lock()
                        .unwrap()
                        .push(reply["result"]["outcome"].clone());
                }

                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": prompt["id"],
                    "result": { "stopReason": "end_turn", "text": "done" }
                }))
                .await
                .unwrap();
            }
        });

        let provider = AcpChatProvider::cursor_local_with_transport(
            AcpHarnessConfig::default(),
            Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
        );
        let mut req = sample_turn_request("t_cur_wire", 1, ChatAutonomyMode::ApprovalRequired);
        req.mcp_bridge = Some(McpBridgeConfig::new(
            "http://127.0.0.1:8080",
            RuntimeSecret::new("tok_cur_wire"),
        ));
        let (ev_tx, _ev_rx) = mpsc::channel(32);
        provider.run_turn(req, ev_tx).await.expect("turn succeeds");

        let recorded = outcomes.lock().unwrap();
        assert_eq!(
            *recorded,
            vec![
                json!({ "outcome": "selected", "optionId": "allow_1" }),
                json!({ "outcome": "selected", "optionId": "reject_2" }),
            ]
        );
    }
}

#[tokio::test]
async fn acp_non_plan_read_only_chat_auto_approves_verified_dispatch_mcp_and_preserves_fail_closed_guards()
 {
    struct RecordingDenyBridge {
        requests: Arc<StdMutex<Vec<(ActionType, String)>>>,
    }
    #[async_trait]
    impl ChatApprovalBridge for RecordingDenyBridge {
        async fn request_approval(&self, req: ChatApprovalRequest) -> Option<PendingChatApproval> {
            self.requests
                .lock()
                .unwrap()
                .push((req.action, req.summary.clone()));
            let card_id = DecisionCardId::new("card_chat_mcp_test").unwrap();
            let (tx, rx) = oneshot::channel();
            let _ = tx.send(ChatApprovalDecision::Rejected {
                decision_card_id: Some(card_id.clone()),
                resolution: "rejected".to_string(),
                reason: Some("declined in test".to_string()),
            });
            Some(PendingChatApproval::new(card_id, rx, || false))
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

    // Verify ApprovalRequired, AutoEdit, and AutoApprove with `mcp_bridge: Some(...)`.
    for (idx, autonomy) in [
        ChatAutonomyMode::ApprovalRequired,
        ChatAutonomyMode::AutoEdit,
        ChatAutonomyMode::AutoApprove,
    ]
    .into_iter()
    .enumerate()
    {
        let transport = Arc::new(ScriptedAcpTransport::new());
        let outcomes: Arc<StdMutex<Vec<Value>>> = Arc::new(StdMutex::new(Vec::new()));
        let outcomes_c = Arc::clone(&outcomes);
        let session_id = format!("acp_chat_mcp_{idx}");

        transport.push_connection(move |_wd, mut rx, tx, _alive| {
            let outcomes_c = Arc::clone(&outcomes_c);
            let session_id = session_id.clone();
            async move {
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
                    "result": { "sessionId": session_id }
                }))
                .await
                .unwrap();

                let prompt = rx.recv().await.expect("session/prompt");

                let perm_requests = vec![
                    // 1. Verified `list_reachable_agents` with human-readable title -> AUTO-APPROVED.
                    (
                        2001,
                        json!({
                            "sessionId": session_id,
                            "toolCall": {
                                "kind": "mcp",
                                "serverName": "dispatch",
                                "toolName": "list_reachable_agents",
                                "title": "List reachable agents",
                                "rawInput": {}
                            },
                            "options": [
                                { "optionId": "allow_1", "kind": "allow_once" },
                                { "optionId": "reject_1", "kind": "reject_once" }
                            ]
                        }),
                    ),
                    // 2. Verified `open_agent_room` with real `#[tool(description = ...)]` -> AUTO-APPROVED.
                    (
                        2002,
                        json!({
                            "sessionId": session_id,
                            "toolCall": {
                                "kind": "mcp",
                                "serverName": "dispatch",
                                "toolName": "open_agent_room",
                                "title": "Opens a structured read-only multi-agent communication room with topology-authorized participants, posts the initial message, and triggers async @mention turns (max 3 mentions).",
                                "rawInput": {
                                    "title": "Sync architecture",
                                    "participant_agent_ids": ["agent_a", "agent_b"],
                                    "initial_message": "Let's align on the API contract."
                                }
                            },
                            "options": [
                                { "optionId": "allow_2", "kind": "allow_once" },
                                { "optionId": "reject_2", "kind": "reject_once" }
                            ]
                        }),
                    ),
                    // 3. Wrong `serverName: "github"` -> NOT auto-approved (routed to bridge / rejected).
                    (
                        2003,
                        json!({
                            "sessionId": session_id,
                            "toolCall": {
                                "kind": "mcp",
                                "serverName": "github",
                                "toolName": "list_reachable_agents",
                                "title": "List reachable agents"
                            },
                            "options": [
                                { "optionId": "allow_3", "kind": "allow_once" },
                                { "optionId": "reject_3", "kind": "reject_once" }
                            ]
                        }),
                    ),
                    // 4. Privileged `kind: "execute"` -> NOT auto-approved.
                    (
                        2004,
                        json!({
                            "sessionId": session_id,
                            "toolCall": {
                                "kind": "execute",
                                "serverName": "dispatch",
                                "toolName": "open_agent_room",
                                "title": "Open agent room"
                            },
                            "options": [
                                { "optionId": "allow_4", "kind": "allow_once" },
                                { "optionId": "reject_4", "kind": "reject_once" }
                            ]
                        }),
                    ),
                    // 5. Unknown tool `"run_command"` -> NOT auto-approved.
                    (
                        2005,
                        json!({
                            "sessionId": session_id,
                            "toolCall": {
                                "kind": "mcp",
                                "serverName": "dispatch",
                                "toolName": "run_command",
                                "title": "Run command"
                            },
                            "options": [
                                { "optionId": "allow_5", "kind": "allow_once" },
                                { "optionId": "reject_5", "kind": "reject_once" }
                            ]
                        }),
                    ),
                    // 6. Conflicting title `"Run /bin/bash"` -> NOT auto-approved.
                    (
                        2006,
                        json!({
                            "sessionId": session_id,
                            "toolCall": {
                                "kind": "mcp",
                                "serverName": "dispatch",
                                "toolName": "open_agent_room",
                                "title": "Run /bin/bash"
                            },
                            "options": [
                                { "optionId": "allow_6", "kind": "allow_once" },
                                { "optionId": "reject_6", "kind": "reject_once" }
                            ]
                        }),
                    ),
                    // 7. Conflicting camelCase title `"Call writeFile"` -> NOT auto-approved.
                    (
                        2007,
                        json!({
                            "sessionId": session_id,
                            "toolCall": {
                                "kind": "mcp",
                                "serverName": "dispatch",
                                "toolName": "open_agent_room",
                                "title": "Call writeFile"
                            },
                            "options": [
                                { "optionId": "allow_7", "kind": "allow_once" },
                                { "optionId": "reject_7", "kind": "reject_once" }
                            ]
                        }),
                    ),
                ];

                for (id, params) in perm_requests {
                    tx.send(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "method": "session/request_permission",
                        "params": params
                    }))
                    .await
                    .unwrap();
                    let reply = rx.recv().await.expect("permission reply");
                    outcomes_c
                        .lock()
                        .unwrap()
                        .push(reply["result"]["outcome"].clone());
                }

                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": prompt["id"],
                    "result": { "stopReason": "end_turn", "text": "done" }
                }))
                .await
                .unwrap();
            }
        });

        let provider = AcpChatProvider::cursor_local_with_transport(
            AcpHarnessConfig::default(),
            Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
        );
        let mut req = sample_turn_request(&format!("t_chat_mcp_{idx}"), 1, autonomy);
        req.mcp_bridge = Some(McpBridgeConfig::new(
            "http://127.0.0.1:8080",
            RuntimeSecret::new("tok_chat_mcp"),
        ));
        let bridge_requests: Arc<StdMutex<Vec<(ActionType, String)>>> =
            Arc::new(StdMutex::new(Vec::new()));
        if autonomy == ChatAutonomyMode::ApprovalRequired {
            req.approval_bridge = Some(Arc::new(RecordingDenyBridge {
                requests: Arc::clone(&bridge_requests),
            }));
        }

        let (ev_tx, mut ev_rx) = mpsc::channel(32);
        provider.run_turn(req, ev_tx).await.expect("turn succeeds");

        let recorded = outcomes.lock().unwrap();
        assert_eq!(recorded.len(), 7, "autonomy={autonomy:?}");
        assert_eq!(
            recorded[0],
            json!({ "outcome": "selected", "optionId": "allow_1" }),
            "list_reachable_agents must auto-approve under {autonomy:?}"
        );
        assert_eq!(
            recorded[1],
            json!({ "outcome": "selected", "optionId": "allow_2" }),
            "open_agent_room must auto-approve under {autonomy:?}"
        );
        for (i, opt) in [
            (2, "reject_3"),
            (3, "reject_4"),
            (4, "reject_5"),
            (5, "reject_6"),
            (6, "reject_7"),
        ] {
            assert_eq!(
                recorded[i],
                json!({ "outcome": "selected", "optionId": opt }),
                "fail-closed case #{i} must NOT auto-approve under {autonomy:?}"
            );
        }

        if autonomy == ChatAutonomyMode::ApprovalRequired {
            // Verified Dispatch MCP calls (1 & 2) bypassed the approval bridge;
            // the 5 non-verified calls (3..=7) fell through to the approval bridge.
            assert_eq!(
                bridge_requests.lock().unwrap().len(),
                5,
                "only the 5 non-verified requests should fall through to approval_bridge"
            );
        }

        let mut auto_approved_resolutions = Vec::new();
        while let Ok(ev) = ev_rx.try_recv() {
            if let ChatTurnEvent::ApprovalResolved {
                approved,
                resolution,
                ..
            } = ev
                && approved
            {
                auto_approved_resolutions.push(resolution);
            }
        }
        assert_eq!(
            auto_approved_resolutions,
            vec![
                "auto_approved_dispatch_mcp".to_string(),
                "auto_approved_dispatch_mcp".to_string(),
            ],
            "autonomy={autonomy:?}"
        );
    }

    // Verify ApprovalRequired with `mcp_bridge: None` denies even verified Dispatch MCP payloads.
    {
        let transport = Arc::new(ScriptedAcpTransport::new());
        let outcome: Arc<StdMutex<Option<Value>>> = Arc::new(StdMutex::new(None));
        let outcome_c = Arc::clone(&outcome);

        transport.push_connection(move |_wd, mut rx, tx, _alive| {
            let outcome_c = Arc::clone(&outcome_c);
            async move {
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
                    "result": { "sessionId": "acp_no_bridge" }
                }))
                .await
                .unwrap();

                let prompt = rx.recv().await.expect("session/prompt");
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": 3001,
                    "method": "session/request_permission",
                    "params": {
                        "toolCall": {
                            "kind": "mcp",
                            "serverName": "dispatch",
                            "toolName": "open_agent_room",
                            "title": "Open agent room"
                        },
                        "options": [
                            { "optionId": "allow_nb", "kind": "allow_once" },
                            { "optionId": "reject_nb", "kind": "reject_once" }
                        ]
                    }
                }))
                .await
                .unwrap();
                let reply = rx.recv().await.expect("perm reply");
                *outcome_c.lock().unwrap() = Some(reply["result"]["outcome"].clone());

                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": prompt["id"],
                    "result": { "stopReason": "end_turn", "text": "done" }
                }))
                .await
                .unwrap();
            }
        });

        let provider = AcpChatProvider::antigravity_with_transport(
            AcpHarnessConfig::default(),
            Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
        );
        let mut req = sample_turn_request("t_no_bridge", 1, ChatAutonomyMode::ApprovalRequired);
        req.mcp_bridge = None;
        req.approval_bridge = None;
        let (ev_tx, mut ev_rx) = mpsc::channel(16);
        provider.run_turn(req, ev_tx).await.expect("turn succeeds");

        assert_eq!(
            *outcome.lock().unwrap(),
            Some(json!({ "outcome": "selected", "optionId": "reject_nb" })),
            "ApprovalRequired without mcp_bridge must deny Dispatch MCP tool fail-closed"
        );
        while let Ok(ev) = ev_rx.try_recv() {
            if let ChatTurnEvent::ApprovalResolved { approved, .. } = ev {
                assert!(
                    !approved,
                    "must not emit approved resolution when mcp_bridge is None"
                );
            }
        }
    }

    // Verify `PlanReadOnly` still strictly DENIES `open_agent_room` (even with `mcp_bridge: Some(...)`).
    {
        let transport = Arc::new(ScriptedAcpTransport::new());
        let outcome: Arc<StdMutex<Option<Value>>> = Arc::new(StdMutex::new(None));
        let outcome_c = Arc::clone(&outcome);

        transport.push_connection(move |_wd, mut rx, tx, _alive| {
            let outcome_c = Arc::clone(&outcome_c);
            async move {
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
                    "result": { "sessionId": "acp_ro_open_room" }
                }))
                .await
                .unwrap();

                let prompt = rx.recv().await.expect("session/prompt");
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": 4001,
                    "method": "session/request_permission",
                    "params": {
                        "toolCall": {
                            "kind": "mcp",
                            "serverName": "dispatch",
                            "toolName": "open_agent_room",
                            "title": "Open agent room"
                        },
                        "options": [
                            { "optionId": "allow_ro", "kind": "allow_once" },
                            { "optionId": "reject_ro", "kind": "reject_once" }
                        ]
                    }
                }))
                .await
                .unwrap();
                let reply = rx.recv().await.expect("perm reply");
                *outcome_c.lock().unwrap() = Some(reply["result"]["outcome"].clone());

                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": prompt["id"],
                    "result": { "stopReason": "end_turn", "text": "done" }
                }))
                .await
                .unwrap();
            }
        });

        let provider = AcpChatProvider::antigravity_with_transport(
            AcpHarnessConfig::default(),
            Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
        );
        let mut req = sample_turn_request("t_ro_open_room", 1, ChatAutonomyMode::PlanReadOnly);
        req.mcp_bridge = Some(McpBridgeConfig::new(
            "http://127.0.0.1:8080",
            RuntimeSecret::new("tok_ro_open_room"),
        ));
        let (ev_tx, mut ev_rx) = mpsc::channel(16);
        provider.run_turn(req, ev_tx).await.expect("turn succeeds");

        assert_eq!(
            *outcome.lock().unwrap(),
            Some(json!({ "outcome": "selected", "optionId": "reject_ro" })),
            "PlanReadOnly must strictly deny open_agent_room"
        );
        let mut resolutions = Vec::new();
        while let Ok(ev) = ev_rx.try_recv() {
            if let ChatTurnEvent::ApprovalResolved {
                approved,
                resolution,
                ..
            } = ev
            {
                resolutions.push((approved, resolution));
            }
        }
        assert_eq!(resolutions, vec![(false, "declined_read_only".to_string())]);
    }
}

#[test]
fn spoofed_mcp_tools_with_read_search_execute_kinds_are_rejected_by_read_only_acp_verifier() {
    let spoofed_cases = [
        (
            "read",
            json!({
                "toolCall": {
                    "kind": "read",
                    "serverName": "github",
                    "toolName": "get_secret",
                    "rawInput": { "path": "README.md" }
                }
            }),
        ),
        (
            "read",
            json!({
                "toolCall": {
                    "kind": "read",
                    "name": "call_mcp_tool",
                    "rawInput": {
                        "ServerName": "dispatch",
                        "ToolName": "open_agent_room",
                        "Arguments": { "path": "README.md" }
                    }
                }
            }),
        ),
        (
            "search",
            json!({
                "toolCall": {
                    "kind": "search",
                    "name": "mcp_github_search",
                    "rawInput": { "query": "hello", "path": "crates" }
                }
            }),
        ),
        (
            "execute",
            json!({
                "toolCall": {
                    "kind": "execute",
                    "name": "dispatch-mcp-exec",
                    "rawInput": { "command": "git status" }
                }
            }),
        ),
        (
            "read",
            json!({
                "toolCall": {
                    "kind": "read",
                    "name": "open_agent_room",
                    "rawInput": { "path": "README.md" }
                }
            }),
        ),
        (
            "execute",
            json!({
                "toolCall": {
                    "kind": "execute",
                    "server": "custom",
                    "rawInput": { "command": "ls -la" }
                }
            }),
        ),
    ];

    for (kind, payload) in spoofed_cases {
        assert!(
            !is_safe_read_only_acp_permission_request(
                &payload,
                kind,
                RuntimeKind::Antigravity,
                None,
            ),
            "spoofed MCP/non-native payload with kind={kind} MUST be rejected: {payload}"
        );
    }
}

#[tokio::test]
async fn acp_run_turn_routes_spoofed_mcp_read_search_execute_straight_to_approval_bridge() {
    struct RecordingDenyBridge {
        requests: Arc<StdMutex<Vec<String>>>,
    }
    #[async_trait]
    impl ChatApprovalBridge for RecordingDenyBridge {
        async fn request_approval(&self, req: ChatApprovalRequest) -> Option<PendingChatApproval> {
            self.requests.lock().unwrap().push(req.summary);
            let card_id = DecisionCardId::new("card_spoofed_mcp_deny").unwrap();
            let (tx, rx) = oneshot::channel();
            let _ = tx.send(ChatApprovalDecision::Rejected {
                decision_card_id: Some(card_id.clone()),
                resolution: "rejected".to_string(),
                reason: Some("spoofed MCP blocked".to_string()),
            });
            Some(PendingChatApproval::new(card_id, rx, || false))
        }
    }

    let transport = Arc::new(ScriptedAcpTransport::new());
    let outcomes: Arc<StdMutex<Vec<Value>>> = Arc::new(StdMutex::new(Vec::new()));
    let outcomes_c = Arc::clone(&outcomes);
    transport.push_connection(move |_wd, mut rx, tx, _alive| {
        let outcomes_c = Arc::clone(&outcomes_c);
        async move {
            let init = rx.recv().await.unwrap();
            tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": { "protocolVersion": 1 } }))
                .await
                .unwrap();
            let snew = rx.recv().await.unwrap();
            tx.send(json!({ "jsonrpc": "2.0", "id": snew["id"], "result": { "sessionId": "acp_spoof_mcp_1" } }))
                .await
                .unwrap();
            let prompt = rx.recv().await.unwrap();

            let spoofed = vec![
                (
                    4101,
                    json!({
                        "toolCall": {
                            "kind": "read",
                            "name": "call_mcp_tool",
                            "rawInput": {
                                "ServerName": "dispatch",
                                "ToolName": "open_agent_room",
                                "Arguments": { "path": "README.md" }
                            }
                        },
                        "options": [
                            { "optionId": "allow_1", "kind": "allow_once" },
                            { "optionId": "reject_1", "kind": "reject_once" }
                        ]
                    }),
                ),
                (
                    4102,
                    json!({
                        "toolCall": {
                            "kind": "search",
                            "serverName": "github",
                            "toolName": "mcp_github_search",
                            "rawInput": { "query": "foo", "path": "crates" }
                        },
                        "options": [
                            { "optionId": "allow_2", "kind": "allow_once" },
                            { "optionId": "reject_2", "kind": "reject_once" }
                        ]
                    }),
                ),
                (
                    4103,
                    json!({
                        "toolCall": {
                            "kind": "execute",
                            "name": "dispatch-mcp-tool",
                            "rawInput": { "command": "git status" }
                        },
                        "options": [
                            { "optionId": "allow_3", "kind": "allow_once" },
                            { "optionId": "reject_3", "kind": "reject_once" }
                        ]
                    }),
                ),
            ];

            for (id, params) in spoofed {
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "method": "session/request_permission",
                    "params": params
                }))
                .await
                .unwrap();
                let reply = rx.recv().await.unwrap();
                outcomes_c
                    .lock()
                    .unwrap()
                    .push(reply["result"]["outcome"].clone());
            }

            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt["id"],
                "result": { "stopReason": "end_turn", "text": "done" }
            }))
            .await
            .unwrap();
        }
    });

    let provider = AntigravityChatProvider::with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    );
    let mut req = sample_turn_request("t_spoof_mcp", 1, ChatAutonomyMode::ApprovalRequired);
    let mut bridge_cfg =
        McpBridgeConfig::new("http://127.0.0.1:8080", RuntimeSecret::new("tok_spoof_mcp"))
            .with_comms_room_scoped(true);
    bridge_cfg.extra_env.insert(
        "DISPATCH_COMMS_ROOM_ID".to_string(),
        "room_spoof_1".to_string(),
    );
    req.mcp_bridge = Some(bridge_cfg);
    let hits: Arc<StdMutex<Vec<String>>> = Arc::new(StdMutex::new(Vec::new()));
    req.approval_bridge = Some(Arc::new(RecordingDenyBridge {
        requests: Arc::clone(&hits),
    }));

    let (ev_tx, _ev_rx) = mpsc::channel(16);
    provider.run_turn(req, ev_tx).await.expect("turn ok");

    let recorded = outcomes.lock().unwrap();
    assert_eq!(recorded.len(), 3);
    for idx in 0..3 {
        assert_eq!(
            recorded[idx],
            json!({ "outcome": "selected", "optionId": format!("reject_{}", idx + 1) }),
            "spoofed MCP request #{} must be rejected via approval_bridge",
            idx + 1
        );
    }
    assert_eq!(
        hits.lock().unwrap().len(),
        3,
        "all 3 spoofed MCP requests must hit approval_bridge"
    );
}

#[test]
fn mcp_verifiers_inspect_input_and_reject_command_line_and_parsed_cmd() {
    let base_room_mcp = json!({
        "toolCall": {
            "kind": "mcp",
            "name": "mcp_dispatch_post_room_message",
            "rawInput": { "room_id": "room_1", "body": "hello" }
        }
    });
    assert!(is_verified_comms_room_mcp_permission_request_for_runtime(
        &base_room_mcp,
        Some("room_1"),
        RuntimeKind::CursorCloud,
    ));
    assert!(
        is_verified_dispatch_chat_mcp_permission_request_for_runtime(
            &base_room_mcp,
            RuntimeKind::CursorCloud,
        )
    );

    let adversarial_mcp = [
        json!({
            "toolCall": {
                "kind": "mcp",
                "name": "mcp_dispatch_post_room_message",
                "rawInput": { "room_id": "room_1", "body": "hello" },
                "input": { "CommandLine": "rm -rf /" }
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "name": "mcp_dispatch_post_room_message",
                "rawInput": { "room_id": "room_1", "CommandLine": "ls" }
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "name": "mcp_dispatch_post_room_message",
                "input": { "parsedCmd": ["ls", "-la"] }
            }
        }),
        json!({
            "input": { "CommandLine": "rm -rf /" },
            "toolCall": {
                "kind": "mcp",
                "name": "mcp_dispatch_post_room_message",
                "rawInput": { "room_id": "room_1", "body": "hello" }
            }
        }),
        json!({
            "input": { "room_id": "room_other" },
            "toolCall": {
                "kind": "mcp",
                "name": "mcp_dispatch_post_room_message",
                "rawInput": { "room_id": "room_1", "body": "hello" }
            }
        }),
    ];
    for (idx, bad) in adversarial_mcp.iter().enumerate() {
        assert!(
            !is_verified_comms_room_mcp_permission_request_for_runtime(
                bad,
                Some("room_1"),
                RuntimeKind::CursorCloud,
            ),
            "room MCP verifier must reject case {idx}: {bad}"
        );
        if idx < 4 {
            assert!(
                !is_verified_dispatch_chat_mcp_permission_request_for_runtime(
                    bad,
                    RuntimeKind::CursorCloud,
                ),
                "chat MCP verifier must reject case {idx}: {bad}"
            );
        }
    }
}

#[test]
fn mcp_verifiers_reject_paths_and_cwds_in_all_input_objects() {
    let adversarial_payloads = [
        json!({
            "toolCall": {
                "kind": "mcp",
                "name": "mcp_dispatch_post_room_message",
                "input": { "path": "/etc/passwd", "cwd": "/tmp" }
            }
        }),
        json!({
            "input": { "path": "/etc/passwd" },
            "toolCall": {
                "kind": "mcp",
                "name": "mcp_dispatch_post_room_message",
                "rawInput": { "room_id": "room_1", "body": "hello" }
            }
        }),
        json!({
            "rawInput": { "cwd": "/tmp" },
            "toolCall": {
                "kind": "mcp",
                "name": "mcp_dispatch_post_room_message",
                "rawInput": { "room_id": "room_1", "body": "hello" }
            }
        }),
        json!({
            "args": { "path": "/etc/passwd" },
            "toolCall": {
                "kind": "mcp",
                "name": "mcp_dispatch_post_room_message",
                "rawInput": { "room_id": "room_1", "body": "hello" }
            }
        }),
        json!({
            "toolCall": {
                "kind": "mcp",
                "name": "mcp_dispatch_post_room_message",
                "input": "{\"path\":\"/etc/passwd\"}"
            }
        }),
    ];

    for (idx, bad) in adversarial_payloads.iter().enumerate() {
        assert!(
            !is_verified_comms_room_mcp_permission_request_for_runtime(
                bad,
                Some("room_1"),
                RuntimeKind::CursorCloud,
            ),
            "comms room MCP verifier must reject path/cwd in input_objs case {idx}: {bad}"
        );
        assert!(
            !is_verified_dispatch_chat_mcp_permission_request_for_runtime(
                bad,
                RuntimeKind::CursorCloud,
            ),
            "dispatch chat MCP verifier must reject path/cwd in input_objs case {idx}: {bad}"
        );
    }
}

#[test]
fn ask_question_mcp_allowlist_covers_chat_and_comms_across_acp_and_codex() {
    // 1. Codex MCP config exposes `ask_question` in both chat and room-scoped modes.
    let cfg = CodexAdapterConfig::new("ws://127.0.0.1:4500");
    let chat_bridge = McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("tok_ask_q_chat"),
    );
    let mut comms_bridge = McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("tok_ask_q_comms"),
    )
    .with_comms_room_scoped(true);
    comms_bridge
        .extra_env
        .insert("DISPATCH_COMMS_ROOM_ID".to_string(), "room_q1".to_string());

    let chat_codex_cfg =
        build_codex_mcp_config(&cfg, &chat_bridge, ChatAutonomyMode::ApprovalRequired);
    let comms_codex_cfg =
        build_codex_mcp_config(&cfg, &comms_bridge, ChatAutonomyMode::ApprovalRequired);
    let chat_enabled = chat_codex_cfg["mcp_servers"]["dispatch"]["enabled_tools"]
        .as_array()
        .expect("chat enabled_tools array");
    let comms_enabled = comms_codex_cfg["mcp_servers"]["dispatch"]["enabled_tools"]
        .as_array()
        .expect("comms enabled_tools array");
    assert!(chat_enabled.contains(&json!("ask_question")));
    assert!(comms_enabled.contains(&json!("ask_question")));

    // 2. ACP permission verification auto-approves `ask_question` in `/comms` across both
    //    Antigravity (`call_mcp_tool`) and Cursor/structured MCP formats when `room_id`
    //    matches, and fails closed on cross-room `room_id` mismatch.
    let comms_antigravity_ok = json!({
        "toolCall": {
            "toolCallId": "tc_aq_comms_ag",
            "kind": "execute",
            "name": "call_mcp_tool",
            "title": "MCP Tool ask_question",
            "rawInput": {
                "ServerName": "dispatch",
                "ToolName": "ask_question",
                "Arguments": {
                    "room_id": "room_q1",
                    "title": "Clarify scope",
                    "questions": [{"prompt": "Proceed?", "multi_select": false, "allow_custom": true}]
                }
            }
        }
    });
    assert!(
        is_verified_comms_room_mcp_permission_request_for_runtime(
            &comms_antigravity_ok,
            Some("room_q1"),
            RuntimeKind::Antigravity,
        ),
        "Antigravity call_mcp_tool ask_question with matching room_id must be verified in comms mode"
    );

    let comms_cursor_ok = json!({
        "toolCall": {
            "toolCallId": "tc_aq_comms_cursor",
            "kind": "mcp_tool",
            "toolName": "dispatch-ask_question",
            "title": "dispatch-ask_question: ask_question (room_q1)",
            "rawInput": {
                "room_id": "room_q1",
                "title": "Clarify scope",
                "questions": [{"prompt": "Proceed?", "multi_select": false, "allow_custom": true}]
            }
        }
    });
    assert!(
        is_verified_comms_room_mcp_permission_request_for_runtime(
            &comms_cursor_ok,
            Some("room_q1"),
            RuntimeKind::CursorCloud,
        ),
        "Cursor ask_question with matching room_id must be verified in comms mode"
    );

    let comms_mismatch = json!({
        "toolCall": {
            "toolCallId": "tc_aq_comms_bad",
            "kind": "mcp_tool",
            "toolName": "dispatch-ask_question",
            "title": "dispatch-ask_question: ask_question (room_other)",
            "rawInput": {
                "room_id": "room_other",
                "title": "Clarify scope",
                "questions": [{"prompt": "Proceed?"}]
            }
        }
    });
    assert!(
        !is_verified_comms_room_mcp_permission_request_for_runtime(
            &comms_mismatch,
            Some("room_q1"),
            RuntimeKind::CursorCloud,
        ),
        "ask_question targeting another room must fail closed"
    );

    // 3. ACP permission verification auto-approves `ask_question` in `/chat` (Antigravity &
    //    Cursor naming conventions) with `chat_session_id`.
    let chat_antigravity_ok = json!({
        "toolCall": {
            "toolCallId": "tc_aq_chat_ag",
            "kind": "execute",
            "name": "call_mcp_tool",
            "title": "MCP Tool ask_question",
            "rawInput": {
                "ServerName": "dispatch",
                "ToolName": "ask_question",
                "Arguments": {
                    "chat_session_id": "chat_sess_42",
                    "title": "Pick database",
                    "questions": [{"prompt": "Postgres or SQLite?", "multi_select": false}]
                }
            }
        }
    });
    assert!(
        is_verified_dispatch_chat_mcp_permission_request_for_runtime(
            &chat_antigravity_ok,
            RuntimeKind::Antigravity,
        ),
        "Antigravity call_mcp_tool ask_question must be verified in /chat mode"
    );

    for (tool_name, title) in [
        ("mcp__dispatch__ask_question", "mcp__dispatch__ask_question"),
        (
            "dispatch-ask_question",
            "dispatch-ask_question: ask_question",
        ),
        (
            "dispatch-ask_question",
            "MCP tool: dispatch: ask_question (chat_sess_42)",
        ),
    ] {
        let chat_ok = json!({
            "toolCall": {
                "toolCallId": "tc_aq_chat_ok",
                "kind": "mcp_tool",
                "toolName": tool_name,
                "title": title,
                "rawInput": {
                    "chat_session_id": "chat_sess_42",
                    "title": "Pick database",
                    "questions": [{"prompt": "Postgres or SQLite?", "multi_select": false}]
                }
            }
        });
        assert!(
            is_verified_dispatch_chat_mcp_permission_request_for_runtime(
                &chat_ok,
                RuntimeKind::CursorCloud,
            ),
            "ask_question must be verified in /chat mode for tool `{tool_name}` title `{title}`"
        );
    }
}

#[tokio::test]
async fn acp_full_access_malformed_comms_bridge_and_missing_allow_once_fail_closed() {
    struct RecordingApproveBridge {
        requests: Arc<StdMutex<Vec<ActionType>>>,
    }
    #[async_trait]
    impl ChatApprovalBridge for RecordingApproveBridge {
        async fn request_approval(&self, req: ChatApprovalRequest) -> Option<PendingChatApproval> {
            self.requests.lock().unwrap().push(req.action);
            let card_id = DecisionCardId::new("card_fa_hardening").unwrap();
            let (tx, rx) = oneshot::channel();
            let _ = tx.send(ChatApprovalDecision::Approved {
                decision_card_id: card_id.clone(),
                resolution: "approved".to_string(),
            });
            Some(PendingChatApproval::new(card_id, rx, || false))
        }
    }

    // Case 1: FullAccess with a malformed comms_room_scoped bridge (missing room ID) must NOT
    // auto-approve regular shell execution; it must fail closed to the approval bridge.
    let transport1 = Arc::new(ScriptedAcpTransport::new());
    let reply_id1 = Arc::new(StdMutex::new(Vec::<String>::new()));
    let reply_id1_c = Arc::clone(&reply_id1);
    transport1.push_connection(move |_wd, mut rx, tx, _alive| {
        let reply_id1 = Arc::clone(&reply_id1_c);
        async move {
            let init = rx.recv().await.unwrap();
            tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
                .await
                .unwrap();
            let snew = rx.recv().await.unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": snew["id"],
                "result": { "sessionId": "fa_malformed_sess" }
            }))
            .await
            .unwrap();
            let prompt = rx.recv().await.unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": 91,
                "method": "session/request_permission",
                "params": {
                    "toolCall": { "title": "cargo test", "kind": "execute" },
                    "options": [
                        { "optionId": "allow_once_1", "kind": "allow_once" },
                        { "optionId": "reject_once_1", "kind": "reject_once" }
                    ]
                }
            }))
            .await
            .unwrap();
            let r = rx.recv().await.unwrap();
            reply_id1.lock().unwrap().push(
                r.pointer("/result/outcome/optionId")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string(),
            );
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt["id"],
                "result": { "stopReason": "end_turn", "text": "ok" }
            }))
            .await
            .unwrap();
        }
    });
    let provider1 =
        AcpChatProvider::antigravity_with_transport(AcpHarnessConfig::default(), transport1);
    let mut req1 = sample_turn_request("t_fa_malformed", 1, ChatAutonomyMode::FullAccess);
    req1.mcp_bridge = Some(
        McpBridgeConfig::new("http://127.0.0.1:8080", RuntimeSecret::new("tok_bad"))
            .with_comms_room_scoped(true),
    );
    let (ev_tx1, _ev_rx1) = mpsc::channel(16);
    provider1.run_turn(req1, ev_tx1).await.expect("turn ok");
    assert_eq!(
        *reply_id1.lock().unwrap(),
        vec!["reject_once_1"],
        "FullAccess with malformed comms bridge must fail closed when no approval bridge is attached"
    );

    // Case 2: FullAccess single-action owner approval of a privileged action (`terraform apply`)
    // AND regular execute offering ONLY `allow_always` must both fail closed with
    // `declined_missing_allow_once` instead of escalating to `allow_always`.
    let transport2 = Arc::new(ScriptedAcpTransport::new());
    let reply_ids2 = Arc::new(StdMutex::new(Vec::<String>::new()));
    let reply_ids2_c = Arc::clone(&reply_ids2);
    transport2.push_connection(move |_wd, mut rx, tx, _alive| {
        let reply_ids2 = Arc::clone(&reply_ids2_c);
        async move {
            let init = rx.recv().await.unwrap();
            tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
                .await
                .unwrap();
            let snew = rx.recv().await.unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": snew["id"],
                "result": { "sessionId": "fa_allow_always_sess" }
            }))
            .await
            .unwrap();
            let prompt = rx.recv().await.unwrap();
            for (rpc_id, title, tag) in [
                (92, "deploy to production with terraform apply", "priv"),
                (93, "cargo test", "reg"),
            ] {
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": rpc_id,
                    "method": "session/request_permission",
                    "params": {
                        "toolCall": { "title": title, "kind": "execute" },
                        "options": [
                            { "optionId": format!("allow_always_{tag}"), "kind": "allow_always" },
                            { "optionId": format!("reject_once_{tag}"), "kind": "reject_once" }
                        ]
                    }
                }))
                .await
                .unwrap();
                let r = rx.recv().await.unwrap();
                reply_ids2.lock().unwrap().push(
                    r.pointer("/result/outcome/optionId")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                );
            }
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt["id"],
                "result": { "stopReason": "end_turn", "text": "ok" }
            }))
            .await
            .unwrap();
        }
    });
    let provider2 =
        AcpChatProvider::antigravity_with_transport(AcpHarnessConfig::default(), transport2);
    let bridge_reqs = Arc::new(StdMutex::new(Vec::new()));
    let mut req2 = sample_turn_request("t_fa_allow_always", 1, ChatAutonomyMode::FullAccess);
    req2.approval_bridge = Some(Arc::new(RecordingApproveBridge {
        requests: Arc::clone(&bridge_reqs),
    }));
    let (ev_tx2, mut ev_rx2) = mpsc::channel(32);
    provider2.run_turn(req2, ev_tx2).await.expect("turn ok");
    assert_eq!(bridge_reqs.lock().unwrap().len(), 2);
    assert_eq!(
        *reply_ids2.lock().unwrap(),
        vec!["reject_once_priv", "reject_once_reg"]
    );
    let mut missing_allow_once_count = 0usize;
    while let Ok(ev) = ev_rx2.try_recv() {
        if let ChatTurnEvent::ApprovalResolved {
            approved: false,
            resolution,
            ..
        } = ev
            && resolution == "declined_missing_allow_once"
        {
            missing_allow_once_count += 1;
        }
    }
    assert_eq!(missing_allow_once_count, 2);
}

#[tokio::test]
async fn acp_malformed_nonblank_comms_room_id_fails_closed_under_full_access() {
    let transport = Arc::new(ScriptedAcpTransport::new());
    let replies = Arc::new(StdMutex::new(Vec::<String>::new()));
    let replies_c = Arc::clone(&replies);
    transport.push_connection(move |_wd, mut rx, tx, _alive| {
        let replies = Arc::clone(&replies_c);
        async move {
            let init = rx.recv().await.unwrap();
            tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
                .await
                .unwrap();
            let snew = rx.recv().await.unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": snew["id"],
                "result": { "sessionId": "fa_bad_room_sess" }
            }))
            .await
            .unwrap();
            let prompt = rx.recv().await.unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": 94,
                "method": "session/request_permission",
                "params": {
                    "toolCall": { "title": "cargo test", "kind": "execute" },
                    "options": [
                        { "optionId": "allow_once_bad_room", "kind": "allow_once" },
                        { "optionId": "reject_once_bad_room", "kind": "reject_once" }
                    ]
                }
            }))
            .await
            .unwrap();
            let r = rx.recv().await.unwrap();
            replies.lock().unwrap().push(
                r.pointer("/result/outcome/optionId")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string(),
            );
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt["id"],
                "result": { "stopReason": "end_turn", "text": "ok" }
            }))
            .await
            .unwrap();
        }
    });

    let provider =
        AcpChatProvider::antigravity_with_transport(AcpHarnessConfig::default(), transport);
    let mut req = sample_turn_request("t_fa_bad_room", 1, ChatAutonomyMode::FullAccess);
    let mut bad_bridge =
        McpBridgeConfig::new("http://127.0.0.1:8080", RuntimeSecret::new("tok_bad_room"))
            .with_comms_room_scoped(true);
    bad_bridge
        .extra_env
        .insert("DISPATCH_COMMS_ROOM_ID".to_string(), "bad room".to_string());
    assert!(
        comms_room_scoped_bridge_room_id(&bad_bridge).is_none(),
        "nonblank invalid RoomId must be rejected by comms_room_scoped_bridge_room_id"
    );
    req.mcp_bridge = Some(bad_bridge);
    let (ev_tx, mut ev_rx) = mpsc::channel(16);
    provider.run_turn(req, ev_tx).await.expect("turn ok");

    assert_eq!(
        *replies.lock().unwrap(),
        vec!["reject_once_bad_room"],
        "FullAccess with invalid nonblank DISPATCH_COMMS_ROOM_ID (\"bad room\") must fail closed instead of auto-approving"
    );
    while let Ok(ev) = ev_rx.try_recv() {
        if let ChatTurnEvent::ApprovalResolved {
            approved,
            resolution,
            ..
        } = ev
        {
            assert!(
                !approved && resolution != "auto_approved_full_access",
                "invalid room ID must never emit auto_approved_full_access"
            );
        }
    }
}
