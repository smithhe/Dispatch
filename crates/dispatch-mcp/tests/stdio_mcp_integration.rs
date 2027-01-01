//! End-to-end stdio MCP integration tests driving the official `rmcp` `DispatchMcpServer`
//! over bidirectional async pipes against a live loopback `dispatch-server` instance.

use std::collections::HashMap;
use std::sync::Arc;

use chrono::Utc;
use dispatch_core::{
    ActionType, Agent, AgentId, ExecutionId, ExecutionOutcome, ExecutionRecord, GitCommitSha,
    OrgId, Organization, PolicyScope, ProductId, ProductPolicy, ProjectId, ProjectScope,
    ProjectUsage, RepoIdentifier, RuntimeKind, ServerConfig, StopControl, StopScope, SubtaskScope,
    TargetEnvironment, Team, TeamId, TicketId, TicketKind, TicketStage, TicketWorkflow,
};
use dispatch_mcp::{DispatchMcpServer, McpConfig, serve_async_rw};
use dispatch_server::db::{ProjectRecord, ProjectStatus, TicketRecord};
use dispatch_server::storage::ArtifactStore;
use dispatch_server::worker::InMemoryWorkerBackend;
use dispatch_server::{AppState, build_router};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

struct LoopbackServer {
    base_url: String,
    backend: Arc<InMemoryWorkerBackend>,
    artifacts: Arc<ArtifactStore>,
    org_id: OrgId,
    ticket_id: TicketId,
    peer_id: AgentId,
    worker_token: String,
    _task: tokio::task::JoinHandle<()>,
}

async fn start_loopback_dispatch_server() -> LoopbackServer {
    let mut env = HashMap::new();
    env.insert("OBJECT_STORE_BACKEND".into(), "memory".into());
    env.insert("OBJECT_STORE_PREFIX".into(), "mcp-test".into());
    let config = ServerConfig::from_map(&env).expect("valid config");
    let artifacts = Arc::new(ArtifactStore::from_config(&config.object_store).unwrap());
    let backend = Arc::new(InMemoryWorkerBackend::new());

    let org_id = OrgId::new("org_demo").unwrap();
    let team_id = TeamId::new("team_eng").unwrap();
    let product_id = ProductId::new("prod_core").unwrap();
    let project_id = ProjectId::new("project_mcp").unwrap();
    let ticket_id = TicketId::new("ticket_mcp").unwrap();
    let lead_id = AgentId::new("agent_lead").unwrap();
    let worker_id = AgentId::new("agent_worker").unwrap();
    let peer_id = AgentId::new("agent_peer").unwrap();
    let execution_id = ExecutionId::new("exec_mcp").unwrap();

    backend
        .seed_organization(Organization::new(org_id.clone(), "Demo Org", "demo-org").unwrap())
        .await
        .unwrap();
    backend
        .seed_team(Team::new(team_id.clone(), org_id.clone(), "Engineering", "ENG").unwrap())
        .await
        .unwrap();

    let lead = Agent::new(
        lead_id.clone(),
        org_id.clone(),
        team_id.clone(),
        "Lead",
        "coordinator",
        RuntimeKind::Codex,
    )
    .unwrap()
    .with_permissions([ActionType::ManageTickets, ActionType::ReadRepo]);

    let worker = Agent::new(
        worker_id.clone(),
        org_id.clone(),
        team_id.clone(),
        "Builder",
        "engineer",
        RuntimeKind::Codex,
    )
    .unwrap()
    .with_manager(lead_id.clone())
    .unwrap()
    .with_permissions([
        ActionType::ReadRepo,
        ActionType::PushCode,
        ActionType::OpenPullRequest,
        ActionType::RunTests,
    ]);

    let peer = Agent::new(
        peer_id.clone(),
        org_id.clone(),
        team_id.clone(),
        "Reviewer",
        "reviewer",
        RuntimeKind::Codex,
    )
    .unwrap()
    .with_manager(lead_id.clone())
    .unwrap()
    .with_permissions([ActionType::ReadRepo, ActionType::RunTests]);

    backend.seed_agent(lead).await.unwrap();
    backend.seed_agent(worker.clone()).await.unwrap();
    backend.seed_agent(peer).await.unwrap();

    let repo = RepoIdentifier::parse("example-org/sample-repo").unwrap();
    let scope = PolicyScope::new(
        [repo],
        [TargetEnvironment::development()],
        [
            ActionType::ReadRepo,
            ActionType::PushCode,
            ActionType::OpenPullRequest,
            ActionType::RunTests,
        ],
    )
    .unwrap();
    let policy = ProductPolicy::new(org_id.clone(), product_id.clone(), scope.clone());
    backend.seed_product_policy(policy.clone()).await;

    let now = Utc::now();
    backend
        .seed_project(ProjectRecord {
            id: project_id.clone(),
            org_id: org_id.clone(),
            product_id: product_id.clone(),
            title: "MCP Bridge E2E".to_string(),
            description: "Verify stdio MCP tools".to_string(),
            status: ProjectStatus::Active,
            usage: ProjectUsage::default(),
            created_at: now,
            updated_at: now,
        })
        .await;

    let project_scope = ProjectScope::derive(project_id.clone(), &policy, scope.clone()).unwrap();
    backend.seed_project_scope(project_scope.clone()).await;

    let subtask_scope = SubtaskScope::derive(ticket_id.clone(), &project_scope, scope).unwrap();
    backend.seed_subtask_scope(subtask_scope.clone()).await;

    backend
        .seed_ticket(TicketRecord {
            id: ticket_id.clone(),
            org_id: org_id.clone(),
            product_id: product_id.clone(),
            project_id: project_id.clone(),
            parent_ticket_id: None,
            assigned_agent_id: Some(worker_id.clone()),
            linear_issue_id: None,
            title: "Wire MCP tools".to_string(),
            description: "End-to-end stdio integration".to_string(),
            workflow: TicketWorkflow::new_with_kind(TicketStage::InProgress, TicketKind::Code)
                .unwrap(),
            created_at: now,
            updated_at: now,
        })
        .await;

    let exec_record = ExecutionRecord::from_persisted(
        execution_id,
        org_id.clone(),
        project_id.clone(),
        ticket_id.clone(),
        Vec::new(),
        worker_id.clone(),
        None,
        ExecutionOutcome::Running,
        None,
        None,
        None,
    )
    .unwrap();
    backend.seed_execution(exec_record, now).await;

    let state = AppState::new(config)
        .with_worker_backend(backend.clone())
        .with_artifact_store(artifacts.clone());
    let worker_token = state
        .auth
        .issue_worker_token(org_id.clone(), worker_id, Some("mcp-e2e".into()), None)
        .await
        .unwrap()
        .bearer_token
        .expose()
        .to_string();

    let router = build_router(state).expect("router");
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    LoopbackServer {
        base_url: format!("http://{addr}"),
        backend,
        artifacts,
        org_id,
        ticket_id,
        peer_id,
        worker_token,
        _task: task,
    }
}

async fn write_frame<W: AsyncWriteExt + Unpin>(writer: &mut W, payload: &Value) {
    let encoded = serde_json::to_string(payload).unwrap();
    writer.write_all(encoded.as_bytes()).await.unwrap();
    writer.write_all(b"\n").await.unwrap();
    writer.flush().await.unwrap();
}

async fn read_frame<R: AsyncBufReadExt + Unpin>(reader: &mut R) -> Value {
    let mut line = String::new();
    let n = reader.read_line(&mut line).await.unwrap();
    assert!(n > 0, "unexpected EOF while reading MCP response");
    serde_json::from_str(&line).expect("valid JSON-RPC frame")
}

async fn initialize_session<W: AsyncWriteExt + Unpin, R: AsyncBufReadExt + Unpin>(
    writer: &mut W,
    reader: &mut R,
) -> Value {
    write_frame(
        writer,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": {
                    "name": "integration-test",
                    "version": "0.1.0"
                }
            }
        }),
    )
    .await;
    let init_resp = read_frame(reader).await;
    assert!(
        init_resp.get("error").is_none(),
        "initialize failed: {init_resp}"
    );
    write_frame(
        writer,
        &json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized"
        }),
    )
    .await;
    init_resp
}

fn parse_tool_text_json(resp: &Value) -> Value {
    assert!(
        resp.get("error").is_none(),
        "expected success JSON-RPC response, got: {resp}"
    );
    let result = &resp["result"];
    assert_ne!(
        result.get("isError").and_then(Value::as_bool),
        Some(true),
        "tool returned isError=true: {resp}"
    );
    let text = result["content"][0]["text"]
        .as_str()
        .expect("tool text content");
    serde_json::from_str(text).expect("valid JSON inside tool text content")
}

#[tokio::test]
async fn stdio_mcp_end_to_end_exercises_all_eight_tools_and_schema_rejection() {
    let srv = start_loopback_dispatch_server().await;
    let cfg = McpConfig::new(&srv.base_url, &srv.worker_token).unwrap();
    let mcp = DispatchMcpServer::from_config(&cfg).unwrap();

    let (mut client_to_srv, srv_read) = tokio::io::duplex(256 * 1024);
    let (srv_write, client_from_srv) = tokio::io::duplex(256 * 1024);
    let mut reader = BufReader::new(client_from_srv);

    let server_task = tokio::spawn(serve_async_rw(
        mcp,
        srv_read,
        srv_write,
        cfg.max_frame_bytes(),
    ));

    // 1. MCP initialize handshake.
    let init = initialize_session(&mut client_to_srv, &mut reader).await;
    assert_eq!(init["result"]["serverInfo"]["name"], "dispatch-mcp");
    assert!(init["result"]["capabilities"]["tools"].is_object());

    // 2. tools/list verifies all 15 tools with strict additionalProperties: false.
    write_frame(
        &mut client_to_srv,
        &json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}),
    )
    .await;
    let list_resp = read_frame(&mut reader).await;
    let tools = list_resp["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 15);
    for tool in tools {
        assert_eq!(
            tool["inputSchema"]["additionalProperties"],
            Value::Bool(false),
            "tool must enforce additionalProperties: false: {tool}"
        );
    }

    // 3. Tool 1: dispatch_status
    write_frame(
        &mut client_to_srv,
        &json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "dispatch_status", "arguments": {} }
        }),
    )
    .await;
    let status_payload = parse_tool_text_json(&read_frame(&mut reader).await);
    assert_eq!(status_payload["bridge"]["service"], "dispatch-mcp");
    assert_eq!(status_payload["worker"]["org_id"], srv.org_id.as_str());
    assert_eq!(status_payload["server"]["service"], "dispatch-server");

    // 4. Tool 2: dispatch_get_task_context
    write_frame(
        &mut client_to_srv,
        &json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                "name": "dispatch_get_task_context",
                "arguments": { "ticket_id": srv.ticket_id.as_str() }
            }
        }),
    )
    .await;
    let ctx_payload = parse_tool_text_json(&read_frame(&mut reader).await);
    assert_eq!(ctx_payload["ticket"]["id"], srv.ticket_id.as_str());
    assert_eq!(ctx_payload["directives"]["should_stop"], false);

    // 5. Tool 3: dispatch_report_progress (including observing a Stop Ticket directive)
    write_frame(
        &mut client_to_srv,
        &json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": {
                "name": "dispatch_report_progress",
                "arguments": {
                    "ticket_id": srv.ticket_id.as_str(),
                    "note": "Completed initial implementation",
                    "elapsed_secs_delta": 60,
                    "percent_complete": 50
                }
            }
        }),
    )
    .await;
    let prog_payload = parse_tool_text_json(&read_frame(&mut reader).await);
    assert_eq!(prog_payload["project_usage"]["active_secs"], 60);
    assert_eq!(prog_payload["directives"]["should_stop"], false);

    // 6. Tool 4: dispatch_ask_question
    write_frame(
        &mut client_to_srv,
        &json!({
            "jsonrpc": "2.0",
            "id": 6,
            "method": "tools/call",
            "params": {
                "name": "dispatch_ask_question",
                "arguments": {
                    "ticket_id": srv.ticket_id.as_str(),
                    "question": "Confirm retry backoff ceiling?",
                    "options": ["30s", "60s"]
                }
            }
        }),
    )
    .await;
    let q_payload = parse_tool_text_json(&read_frame(&mut reader).await);
    assert_eq!(q_payload["status"], "pending");

    // 7. Tool 5: dispatch_consult_agent
    write_frame(
        &mut client_to_srv,
        &json!({
            "jsonrpc": "2.0",
            "id": 7,
            "method": "tools/call",
            "params": {
                "name": "dispatch_consult_agent",
                "arguments": {
                    "ticket_id": srv.ticket_id.as_str(),
                    "target_agent_id": srv.peer_id.as_str(),
                    "topic": "Schema check",
                    "prompt": "Verify additionalProperties is strict.",
                    "required_actions": ["read_repo"]
                }
            }
        }),
    )
    .await;
    let consult_payload = parse_tool_text_json(&read_frame(&mut reader).await);
    assert_eq!(consult_payload["target_agent_id"], srv.peer_id.as_str());

    // 8. Tool 6: dispatch_create_child_ticket
    write_frame(
        &mut client_to_srv,
        &json!({
            "jsonrpc": "2.0",
            "id": 8,
            "method": "tools/call",
            "params": {
                "name": "dispatch_create_child_ticket",
                "arguments": {
                    "ticket_id": srv.ticket_id.as_str(),
                    "title": "Add stdio EOF tests",
                    "description": "Verify clean shutdown on EOF and BrokenPipe",
                    "scope": {
                        "repositories": ["example-org/sample-repo"],
                        "environments": [{"name": "development", "tier": "development"}],
                        "actions": ["read_repo", "run_tests"]
                    }
                }
            }
        }),
    )
    .await;
    let child_payload = parse_tool_text_json(&read_frame(&mut reader).await);
    assert_eq!(
        child_payload["ticket"]["parent_ticket_id"],
        srv.ticket_id.as_str()
    );

    // 9. Tool 7: dispatch_upload_artifact (verifies server-side redaction!)
    write_frame(
        &mut client_to_srv,
        &json!({
            "jsonrpc": "2.0",
            "id": 9,
            "method": "tools/call",
            "params": {
                "name": "dispatch_upload_artifact",
                "arguments": {
                    "ticket_id": srv.ticket_id.as_str(),
                    "category": "evidence",
                    "file_name": "proof.txt",
                    "content_type": "text/plain",
                    "body": "Authorization: Bearer leak_me_never_1234567890\nresult=pass\n",
                    "label": "Test evidence"
                }
            }
        }),
    )
    .await;
    let art_payload = parse_tool_text_json(&read_frame(&mut reader).await);
    assert!(art_payload["redaction_count"].as_u64().unwrap() >= 1);
    let stored = srv
        .artifacts
        .get_artifact(art_payload["object_key"].as_str().unwrap(), None)
        .await
        .unwrap();
    assert!(
        !stored
            .as_utf8()
            .unwrap()
            .contains("leak_me_never_1234567890")
    );

    // 10. Tool 8: dispatch_report_pr (create + advance head generation)
    let sha1 = GitCommitSha::parse("1".repeat(40)).unwrap();
    let sha2 = GitCommitSha::parse("2".repeat(40)).unwrap();
    write_frame(
        &mut client_to_srv,
        &json!({
            "jsonrpc": "2.0",
            "id": 10,
            "method": "tools/call",
            "params": {
                "name": "dispatch_report_pr",
                "arguments": {
                    "ticket_id": srv.ticket_id.as_str(),
                    "repository": "example-org/sample-repo",
                    "pr_number": 99,
                    "head_sha": sha1.as_str(),
                    "base_branch": "main",
                    "pr_url": "https://github.com/example-org/sample-repo/pull/99"
                }
            }
        }),
    )
    .await;
    let pr1 = parse_tool_text_json(&read_frame(&mut reader).await);
    assert_eq!(pr1["created"], true);
    assert_eq!(pr1["head_generation"], 0);

    write_frame(
        &mut client_to_srv,
        &json!({
            "jsonrpc": "2.0",
            "id": 11,
            "method": "tools/call",
            "params": {
                "name": "dispatch_report_pr",
                "arguments": {
                    "ticket_id": srv.ticket_id.as_str(),
                    "repository": "example-org/sample-repo",
                    "pr_number": 99,
                    "head_sha": sha2.as_str(),
                    "base_branch": "main",
                    "pr_url": "https://github.com/example-org/sample-repo/pull/99"
                }
            }
        }),
    )
    .await;
    let pr2 = parse_tool_text_json(&read_frame(&mut reader).await);
    assert_eq!(pr2["created"], false);
    assert_eq!(pr2["head_advanced"], true);
    assert_eq!(pr2["head_generation"], 1);

    // 11. Stop Ticket directive surfaces immediately via dispatch_report_progress.
    srv.backend
        .set_ticket_stop(
            srv.org_id.clone(),
            srv.ticket_id.clone(),
            StopControl::new(StopScope::Ticket, "Operator stop").unwrap(),
        )
        .await
        .unwrap();
    write_frame(
        &mut client_to_srv,
        &json!({
            "jsonrpc": "2.0",
            "id": 12,
            "method": "tools/call",
            "params": {
                "name": "dispatch_report_progress",
                "arguments": {
                    "ticket_id": srv.ticket_id.as_str(),
                    "note": "Checking directives",
                    "elapsed_secs_delta": 5
                }
            }
        }),
    )
    .await;
    let stopped_payload = parse_tool_text_json(&read_frame(&mut reader).await);
    assert_eq!(stopped_payload["directives"]["should_stop"], true);
    assert_eq!(stopped_payload["directives"]["stop_scope"], "ticket");

    // 12. Strict unknown-field rejection on tool arguments (rmcp returns CallToolResult isError=true).
    write_frame(
        &mut client_to_srv,
        &json!({
            "jsonrpc": "2.0",
            "id": 13,
            "method": "tools/call",
            "params": {
                "name": "dispatch_get_task_context",
                "arguments": {
                    "ticket_id": srv.ticket_id.as_str(),
                    "unknown_extra_field": "rejected"
                }
            }
        }),
    )
    .await;
    let invalid_resp = read_frame(&mut reader).await;
    assert_eq!(invalid_resp["result"]["isError"], Value::Bool(true));
    let invalid_msg = invalid_resp["result"]["content"][0]["text"]
        .as_str()
        .expect("error content text");
    assert!(
        invalid_msg.contains("unknown field"),
        "expected unknown field rejection message, got: {invalid_msg}"
    );

    // 13. Malformed JSON frame does not crash the stdio loop; subsequent valid request still works.
    client_to_srv.write_all(b"{not-valid-json\n").await.unwrap();
    client_to_srv.flush().await.unwrap();
    write_frame(
        &mut client_to_srv,
        &json!({"jsonrpc": "2.0", "id": 14, "method": "tools/list", "params": {}}),
    )
    .await;
    let mut saw_id_14 = false;
    for _ in 0..2 {
        let frame = read_frame(&mut reader).await;
        if frame.get("id") == Some(&json!(14)) {
            assert_eq!(frame["result"]["tools"].as_array().unwrap().len(), 15);
            saw_id_14 = true;
            break;
        }
    }
    assert!(
        saw_id_14,
        "server must continue serving after malformed frame"
    );

    // 14. Clean EOF shutdown returns Ok(()).
    drop(client_to_srv);
    server_task
        .await
        .expect("server task should not panic")
        .expect("EOF must return Ok(())");
}

#[tokio::test]
async fn redacted_error_handling_on_401_and_500_never_leaks_token_or_internal_body() {
    // Part A: 401 against real dispatch-server with a bad worker token.
    let srv = start_loopback_dispatch_server().await;
    let bad_token = "dsp_wrk_invalid_secret_never_leak_xyz";
    let cfg = McpConfig::new(&srv.base_url, bad_token).unwrap();
    let mcp = DispatchMcpServer::from_config(&cfg).unwrap();

    let (mut client_to_srv, srv_read) = tokio::io::duplex(64 * 1024);
    let (srv_write, client_from_srv) = tokio::io::duplex(64 * 1024);
    let mut reader = BufReader::new(client_from_srv);
    let server_task = tokio::spawn(serve_async_rw(
        mcp,
        srv_read,
        srv_write,
        cfg.max_frame_bytes(),
    ));

    initialize_session(&mut client_to_srv, &mut reader).await;
    write_frame(
        &mut client_to_srv,
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": "dispatch_status", "arguments": {} }
        }),
    )
    .await;
    let err_401 = read_frame(&mut reader).await;
    let err_401_str = err_401.to_string();
    assert!(err_401.get("error").is_some(), "expected JSON-RPC error");
    assert_eq!(err_401["error"]["code"], -32600);
    assert_eq!(err_401["error"]["data"]["retryable"], Value::Bool(false));
    assert!(err_401_str.contains("401"));
    assert!(!err_401_str.contains(bad_token));

    drop(client_to_srv);
    server_task.await.unwrap().unwrap();

    // Part B: 500 server fault with sensitive body is strictly scrubbed.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let fault_addr = listener.local_addr().unwrap();
    let _fault_task = tokio::spawn(async move {
        if let Ok((mut sock, _)) = listener.accept().await {
            let mut req_buf = [0u8; 4096];
            let _ = sock.read(&mut req_buf).await;
            let body = "INTERNAL_DB_PASSWORD=top_secret_500_leak";
            let resp = format!(
                "HTTP/1.1 500 Internal Server Error\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        }
    });

    let token_500 = "dsp_wrk_secret_500_token_never_leak";
    let fault_cfg = McpConfig::new(format!("http://{fault_addr}"), token_500).unwrap();
    let fault_mcp = DispatchMcpServer::from_config(&fault_cfg).unwrap();

    let (mut client_to_srv, srv_read) = tokio::io::duplex(64 * 1024);
    let (srv_write, client_from_srv) = tokio::io::duplex(64 * 1024);
    let mut reader = BufReader::new(client_from_srv);
    let server_task = tokio::spawn(serve_async_rw(
        fault_mcp,
        srv_read,
        srv_write,
        fault_cfg.max_frame_bytes(),
    ));

    initialize_session(&mut client_to_srv, &mut reader).await;
    write_frame(
        &mut client_to_srv,
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "dispatch_get_task_context",
                "arguments": { "ticket_id": "ticket_1" }
            }
        }),
    )
    .await;
    let err_500 = read_frame(&mut reader).await;
    let err_500_str = err_500.to_string();
    assert!(err_500.get("error").is_some(), "expected JSON-RPC error");
    assert_eq!(err_500["error"]["code"], -32603);
    assert_eq!(err_500["error"]["data"]["retryable"], Value::Bool(true));
    assert!(err_500_str.contains("500"));
    assert!(!err_500_str.contains("top_secret_500_leak"));
    assert!(!err_500_str.contains(token_500));

    drop(client_to_srv);
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn broken_pipe_and_immediate_eof_exit_cleanly_without_panicking() {
    let cfg = McpConfig::new("http://127.0.0.1:8080", "dsp_wrk_shutdown_test").unwrap();

    // Case 1: Immediate EOF before initialize.
    let mcp1 = DispatchMcpServer::from_config(&cfg).unwrap();
    let (client_to_srv, srv_read) = tokio::io::duplex(1024);
    let (srv_write, _client_from_srv) = tokio::io::duplex(1024);
    drop(client_to_srv);
    serve_async_rw(mcp1, srv_read, srv_write, cfg.max_frame_bytes())
        .await
        .expect("immediate EOF must return Ok(())");

    // Case 2: BrokenPipe when stdout reader is closed before server writes initialize response.
    let mcp2 = DispatchMcpServer::from_config(&cfg).unwrap();
    let (mut client_to_srv, srv_read) = tokio::io::duplex(1024);
    let (srv_write, client_from_srv) = tokio::io::duplex(1024);
    drop(client_from_srv);
    let server_task = tokio::spawn(serve_async_rw(
        mcp2,
        srv_read,
        srv_write,
        cfg.max_frame_bytes(),
    ));
    let _ = client_to_srv
        .write_all(
            br#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"t","version":"1"}}}"#,
        )
        .await;
    let _ = client_to_srv.write_all(b"\n").await;
    drop(client_to_srv);

    server_task
        .await
        .expect("server must not panic on BrokenPipe")
        .expect("BrokenPipe must exit cleanly with Ok(())");
}

#[tokio::test]
async fn stdio_mcp_end_to_end_exercises_all_six_comms_room_tools() {
    let mut env = HashMap::new();
    env.insert("OBJECT_STORE_BACKEND".into(), "memory".into());
    let config = ServerConfig::from_map(&env).expect("valid config");
    let owner_backend = Arc::new(dispatch_server::owner::InMemoryOwnerBackend::new());

    let org_id = OrgId::new("org_mcp_comms").unwrap();
    let team_a = TeamId::new("team_alpha").unwrap();
    let team_b = TeamId::new("team_beta").unwrap();
    let product_id = ProductId::new("prod_comms").unwrap();
    let lead_a = AgentId::new("agent_lead_a").unwrap();
    let ic_a = AgentId::new("agent_ic_a").unwrap();
    let lead_b = AgentId::new("agent_lead_b").unwrap();

    owner_backend
        .seed_organization(Organization::new(org_id.clone(), "Comms MCP Org", "comms-mcp").unwrap())
        .await
        .unwrap();
    owner_backend
        .seed_team(Team::new(team_a.clone(), org_id.clone(), "Alpha", "ALP").unwrap())
        .await
        .unwrap();
    owner_backend
        .seed_team(Team::new(team_b.clone(), org_id.clone(), "Beta", "BET").unwrap())
        .await
        .unwrap();

    let scope = PolicyScope::new(
        [RepoIdentifier::parse("example-org/comms").unwrap()],
        [TargetEnvironment::development()],
        [ActionType::ReadRepo],
    )
    .unwrap();
    owner_backend
        .seed_product_policy(ProductPolicy::new(org_id.clone(), product_id, scope))
        .await;

    owner_backend
        .seed_agent(
            Agent::new(
                lead_a.clone(),
                org_id.clone(),
                team_a.clone(),
                "Lead Alpha",
                "lead",
                RuntimeKind::Codex,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    owner_backend
        .seed_agent(
            Agent::new(
                ic_a.clone(),
                org_id.clone(),
                team_a.clone(),
                "IC Alpha",
                "engineer",
                RuntimeKind::Codex,
            )
            .unwrap()
            .with_manager(lead_a.clone())
            .unwrap(),
        )
        .await
        .unwrap();
    owner_backend
        .seed_agent(
            Agent::new(
                lead_b.clone(),
                org_id.clone(),
                team_b.clone(),
                "Lead Beta",
                "lead",
                RuntimeKind::Codex,
            )
            .unwrap(),
        )
        .await
        .unwrap();

    // Assign leads via OwnerBackend::mutate_team.
    use dispatch_server::owner::OwnerBackend as _;
    owner_backend
        .mutate_team(
            &org_id,
            &team_a,
            &dispatch_server::owner::backend::TeamMutation {
                name: None,
                lead_agent_id: Some(Some(lead_a.clone())),
            },
        )
        .await
        .unwrap();
    owner_backend
        .mutate_team(
            &org_id,
            &team_b,
            &dispatch_server::owner::backend::TeamMutation {
                name: None,
                lead_agent_id: Some(Some(lead_b.clone())),
            },
        )
        .await
        .unwrap();

    let state = AppState::new(config).with_owner_backend(owner_backend);
    let lead_a_token = state
        .auth
        .issue_worker_token(
            org_id.clone(),
            lead_a.clone(),
            Some("mcp-comms".into()),
            None,
        )
        .await
        .unwrap()
        .bearer_token
        .expose()
        .to_string();

    let router = build_router(state).expect("router");
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let _http_task = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let cfg = McpConfig::new(format!("http://{addr}"), lead_a_token).unwrap();
    let mcp = DispatchMcpServer::from_config(&cfg).unwrap();

    let (mut client_to_srv, srv_read) = tokio::io::duplex(256 * 1024);
    let (srv_write, client_from_srv) = tokio::io::duplex(256 * 1024);
    let mut reader = BufReader::new(client_from_srv);
    let server_task = tokio::spawn(serve_async_rw(
        mcp,
        srv_read,
        srv_write,
        cfg.max_frame_bytes(),
    ));

    initialize_session(&mut client_to_srv, &mut reader).await;

    // 1. list_reachable_agents
    write_frame(
        &mut client_to_srv,
        &json!({
            "jsonrpc": "2.0",
            "id": 10,
            "method": "tools/call",
            "params": { "name": "list_reachable_agents", "arguments": {} }
        }),
    )
    .await;
    let reachable = parse_tool_text_json(&read_frame(&mut reader).await);
    assert_eq!(reachable["is_team_lead"], true);
    assert_eq!(reachable["can_open_cross_team_room"], true);
    let contact_ids: Vec<&str> = reachable["contacts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["agent_id"].as_str().unwrap())
        .collect();
    assert!(contact_ids.contains(&ic_a.as_str()));
    assert!(contact_ids.contains(&lead_b.as_str()));

    // 2. open_agent_room (cross-team Lead A + Lead B)
    write_frame(
        &mut client_to_srv,
        &json!({
            "jsonrpc": "2.0",
            "id": 11,
            "method": "tools/call",
            "params": {
                "name": "open_agent_room",
                "arguments": {
                    "title": "MCP Cross-Team Sync",
                    "topic": "Coordinate release milestones",
                    "participant_agent_ids": [lead_b],
                    "initial_message": "Opening sync room."
                }
            }
        }),
    )
    .await;
    let opened = parse_tool_text_json(&read_frame(&mut reader).await);
    let room_id = opened["room"]["id"].as_str().unwrap().to_string();
    assert_eq!(opened["room"]["kind"], "cross_team");

    // 3. invite_to_room (Lead A invites own team IC A)
    write_frame(
        &mut client_to_srv,
        &json!({
            "jsonrpc": "2.0",
            "id": 12,
            "method": "tools/call",
            "params": {
                "name": "invite_to_room",
                "arguments": {
                    "room_id": room_id,
                    "agent_id": ic_a
                }
            }
        }),
    )
    .await;
    let invited = parse_tool_text_json(&read_frame(&mut reader).await);
    assert_eq!(invited["agent_id"], ic_a.as_str());

    // 4. post_room_message
    write_frame(
        &mut client_to_srv,
        &json!({
            "jsonrpc": "2.0",
            "id": 13,
            "method": "tools/call",
            "params": {
                "name": "post_room_message",
                "arguments": {
                    "room_id": room_id,
                    "content": "Sharing read-only notes with the group."
                }
            }
        }),
    )
    .await;
    let posted = parse_tool_text_json(&read_frame(&mut reader).await);
    assert_eq!(posted["message"]["seq"], 2);

    // 5. escalate_to_owner
    write_frame(
        &mut client_to_srv,
        &json!({
            "jsonrpc": "2.0",
            "id": 14,
            "method": "tools/call",
            "params": {
                "name": "escalate_to_owner",
                "arguments": {
                    "room_id": room_id,
                    "reason": "Need release date sign-off",
                    "question": "Approve Friday cutover?",
                    "options": ["Approve", "Defer"]
                }
            }
        }),
    )
    .await;
    let escalated = parse_tool_text_json(&read_frame(&mut reader).await);
    assert_eq!(escalated["room"]["status"], "needs_owner_input");
    assert!(escalated["escalation_card_id"].as_str().is_some());

    // 6. close_agent_room
    write_frame(
        &mut client_to_srv,
        &json!({
            "jsonrpc": "2.0",
            "id": 15,
            "method": "tools/call",
            "params": {
                "name": "close_agent_room",
                "arguments": {
                    "room_id": room_id
                }
            }
        }),
    )
    .await;
    let closed = parse_tool_text_json(&read_frame(&mut reader).await);
    assert_eq!(closed["room"]["status"], "closed");

    drop(client_to_srv);
    server_task.await.unwrap().unwrap();
}

#[test]
fn dispatch_mcp_binary_print_capabilities_succeeds_without_worker_token() {
    let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_dispatch-mcp"));
    cmd.arg("--print-capabilities").env_clear();
    if let Some(path_env) = std::env::var_os("PATH") {
        cmd.env("PATH", path_env);
    }
    let output = cmd
        .output()
        .expect("spawn dispatch-mcp --print-capabilities");
    assert!(
        output.status.success(),
        "expected exit 0 from --print-capabilities, got status {:?}, stderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let parsed: Value = serde_json::from_slice(&output.stdout)
        .expect("--print-capabilities stdout must be valid JSON");
    assert_eq!(parsed["dynamic_token_file"], json!(true));
}
