use super::super::*;
use super::helpers::sample_turn_request;

#[tokio::test]
async fn codex_chat_provider_enforces_autonomy_mcp_env_approval_decline_and_ws_eof() {
    // Bind a mock Codex app-server WebSocket on loopback.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().unwrap();

    let server_task = tokio::spawn(async move {
        // Connection 1: thread/start with PlanReadOnly + approval request -> decline -> completed.
        let (stream1, _) = listener.accept().await.unwrap();
        let mut ws1 = tokio_tungstenite::accept_async(stream1).await.unwrap();
        let mut saw_sandbox_ro = false;
        let mut saw_server_url_env = false;
        let mut saw_approval_declined = false;

        while let Some(Ok(Message::Text(txt))) = ws1.next().await {
            let val: Value = serde_json::from_str(&txt).unwrap();
            match val.get("method").and_then(Value::as_str) {
                Some("initialize") => {
                    ws1.send(Message::Text(
                        json!({ "jsonrpc": "2.0", "id": val["id"], "result": {} })
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                }
                Some("thread/start") => {
                    let params = &val["params"];
                    saw_sandbox_ro =
                        params["sandbox"] == "read-only" && params["approvalPolicy"] == "untrusted";
                    let env_obj = &params["config"]["mcp_servers"]["dispatch"]["env"];
                    saw_server_url_env = env_obj["DISPATCH_SERVER_URL"]
                        == "https://dispatch.example.test"
                        && env_obj.get("DISPATCH_MCP_URL").is_none();
                    ws1.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": val["id"],
                            "result": { "thread": { "id": "thr_codex_1" } }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                }
                Some("turn/start") => {
                    ws1.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": val["id"],
                            "result": { "turn": { "id": "rt_1" } }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                    // Send a server-to-client approval request; provider must decline fail-closed.
                    ws1.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": 900,
                            "method": "item/commandExecution/requestApproval",
                            "params": { "command": "rm -rf /tmp/x" }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                }
                None if val.get("id").and_then(Value::as_u64) == Some(900) => {
                    saw_approval_declined = val["result"]["decision"] == "decline";
                    ws1.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "method": "turn/completed",
                            "params": { "status": "completed", "finalText": "Done safely" }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                    break;
                }
                _ => {}
            }
        }
        assert!(
            saw_sandbox_ro,
            "Codex thread/start must enforce PlanReadOnly sandbox"
        );
        assert!(
            saw_server_url_env,
            "Codex MCP env must set DISPATCH_SERVER_URL"
        );
        assert!(
            saw_approval_declined,
            "Codex must fail-closed decline approval RPC"
        );

        // Connection 2: unexpected WS close before turn/completed must fail with Unavailable.
        let (stream2, _) = listener.accept().await.unwrap();
        let mut ws2 = tokio_tungstenite::accept_async(stream2).await.unwrap();
        while let Some(Ok(Message::Text(txt))) = ws2.next().await {
            let val: Value = serde_json::from_str(&txt).unwrap();
            match val.get("method").and_then(Value::as_str) {
                Some("initialize") => {
                    ws2.send(Message::Text(
                        json!({ "jsonrpc": "2.0", "id": val["id"], "result": {} })
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                }
                Some("thread/resume") => {
                    assert!(
                        val["params"]["config"]["mcp_servers"]["dispatch"]["env"]["DISPATCH_WORKER_TOKEN"]
                            == "dsp_wrk_fresh_2",
                        "thread/resume must refresh ephemeral MCP credentials"
                    );
                    ws2.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": val["id"],
                            "result": { "thread": { "id": "thr_codex_1" } }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                }
                Some("turn/start") => {
                    let _ = ws2.close(None).await;
                    break;
                }
                _ => {}
            }
        }
    });

    let provider = CodexChatProvider::new(CodexAdapterConfig::new(format!("ws://{addr}")))
        .expect("valid loopback codex config");

    let mut bridge1 = McpBridgeConfig::new(
        "https://dispatch.example.test",
        RuntimeSecret::new("dsp_wrk_fresh_1"),
    )
    .with_comms_room_scoped(true);
    bridge1.extra_env.insert(
        "DISPATCH_COMMS_ROOM_ID".to_string(),
        "room_codex_1".to_string(),
    );
    bridge1.extra_env.insert(
        "DISPATCH_MCP_URL".to_string(),
        "https://should-be-stripped".to_string(),
    );

    let base_req = ChatProviderTurnRequest {
        org_id: OrgId::new("org_1").unwrap(),
        session_id: ChatSessionId::new("chat_1").unwrap(),
        turn_id: ChatTurnId::new("turn_1").unwrap(),
        turn_seq: 1,
        agent_id: AgentId::new("agent_1").unwrap(),
        agent_name: "Codex".into(),
        agent_role: "Engineer".into(),
        model: None,
        profile: None,
        prompt: "Plan".into(),
        workspace_context: String::new(),
        history: Vec::new(),
        effective_autonomy: ChatAutonomyMode::PlanReadOnly,
        working_directory: None,
        repository: Some("acme/core".into()),
        base_ref: None,
        existing_handle: None,
        mcp_bridge: Some(bridge1),
        timeout: Duration::from_secs(5),
        approval_bridge: None,
        approval_timeout: None,
    };

    let (tx1, mut rx1) = mpsc::channel(16);
    let out1 = provider
        .run_turn(base_req.clone(), tx1)
        .await
        .expect("turn 1 should complete");
    assert_eq!(out1.final_text.as_deref(), Some("Done safely"));
    let mut saw_declined_ro = false;
    let mut saw_approval_requested = false;
    while let Ok(ev) = rx1.try_recv() {
        match ev {
            ChatTurnEvent::ApprovalResolved {
                approved: false,
                resolution,
                ..
            } if resolution == "declined_read_only" => {
                saw_declined_ro = true;
            }
            ChatTurnEvent::ApprovalRequested { .. } => {
                saw_approval_requested = true;
            }
            _ => {}
        }
    }
    assert!(
        saw_declined_ro && !saw_approval_requested,
        "PlanReadOnly must fail-closed deny without prompting"
    );

    let mut req2 = base_req;
    req2.turn_id = ChatTurnId::new("turn_2").unwrap();
    req2.turn_seq = 2;
    req2.existing_handle = out1.new_handle;
    let mut bridge2 = McpBridgeConfig::new(
        "https://dispatch.example.test",
        RuntimeSecret::new("dsp_wrk_fresh_2"),
    )
    .with_comms_room_scoped(true);
    bridge2.extra_env.insert(
        "DISPATCH_COMMS_ROOM_ID".to_string(),
        "room_codex_1".to_string(),
    );
    req2.mcp_bridge = Some(bridge2);
    let (tx2, _rx2) = mpsc::channel(16);
    let err2 = provider
        .run_turn(req2, tx2)
        .await
        .expect_err("unexpected WS close before turn/completed must fail");
    assert!(
        matches!(
            err2,
            ChatProviderError::Unavailable {
                retryable: true,
                ..
            }
        ),
        "expected Unavailable(retryable=true), got: {err2:?}"
    );

    server_task.await.unwrap();
}

#[tokio::test]
async fn codex_provider_handles_colliding_approval_id_3_and_restarts_on_cwd_or_mcp_mismatch() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().unwrap();

    let server_task = tokio::spawn(async move {
        // Connection 1: server-to-client approval RPC reuses id=3 (same id as client turn/start).
        // Also verify turn/start does NOT send redundant `sandbox`.
        let (stream1, _) = listener.accept().await.unwrap();
        let mut ws1 = tokio_tungstenite::accept_async(stream1).await.unwrap();
        let mut saw_declined_id_3 = false;
        let mut saw_no_sandbox_on_turn_start = false;
        while let Some(Ok(Message::Text(txt))) = ws1.next().await {
            let val: Value = serde_json::from_str(&txt).unwrap();
            match val.get("method").and_then(Value::as_str) {
                Some("initialize") => {
                    ws1.send(Message::Text(
                        json!({ "jsonrpc": "2.0", "id": val["id"], "result": {} })
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                }
                Some("thread/start") => {
                    ws1.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": val["id"],
                            "result": { "thread": { "id": "thr_collide_1" } }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                }
                Some("turn/start") => {
                    saw_no_sandbox_on_turn_start = val["params"].get("sandbox").is_none();
                    ws1.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": val["id"],
                            "result": { "turn": { "id": "rt_collide_1" } }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                    // Send server-to-client approval request with colliding id=3!
                    ws1.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": 3,
                            "method": "item/commandExecution/requestApproval",
                            "params": { "command": "git push --force" }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                }
                None if val.get("id").and_then(Value::as_u64) == Some(3) => {
                    saw_declined_id_3 = val["result"]["decision"] == "decline";
                    ws1.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "method": "turn/completed",
                            "params": { "status": "completed", "finalText": "Collision handled" }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                    break;
                }
                _ => {}
            }
        }
        assert!(
            saw_no_sandbox_on_turn_start,
            "turn/start should not send redundant sandbox parameter"
        );
        assert!(
            saw_declined_id_3,
            "server-to-client approval RPC with colliding id=3 must receive decline response"
        );

        // Connection 2: MCP removed (has_mcp true -> false) -> MUST call thread/start, NOT thread/resume.
        let (stream2, _) = listener.accept().await.unwrap();
        let mut ws2 = tokio_tungstenite::accept_async(stream2).await.unwrap();
        let mut saw_thread_start_2 = false;
        while let Some(Ok(Message::Text(txt))) = ws2.next().await {
            let val: Value = serde_json::from_str(&txt).unwrap();
            match val.get("method").and_then(Value::as_str) {
                Some("initialize") => {
                    ws2.send(Message::Text(
                        json!({ "jsonrpc": "2.0", "id": val["id"], "result": {} })
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                }
                Some("thread/resume") => {
                    panic!("must not call thread/resume when MCP attachment changed");
                }
                Some("thread/start") => {
                    saw_thread_start_2 = true;
                    assert!(val["params"].get("config").is_none());
                    ws2.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": val["id"],
                            "result": { "thread": { "id": "thr_fresh_nomcp" } }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                }
                Some("turn/start") => {
                    ws2.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": val["id"],
                            "result": { "turn": { "id": "rt_2" } }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                    ws2.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "method": "turn/completed",
                            "params": { "status": "completed", "finalText": "Fresh thread ok" }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                    break;
                }
                _ => {}
            }
        }
        assert!(
            saw_thread_start_2,
            "expected fresh thread/start after MCP removal"
        );

        // Connection 3: working_directory changed -> MUST call thread/start, NOT thread/resume.
        let (stream3, _) = listener.accept().await.unwrap();
        let mut ws3 = tokio_tungstenite::accept_async(stream3).await.unwrap();
        let mut saw_thread_start_3 = false;
        while let Some(Ok(Message::Text(txt))) = ws3.next().await {
            let val: Value = serde_json::from_str(&txt).unwrap();
            match val.get("method").and_then(Value::as_str) {
                Some("initialize") => {
                    ws3.send(Message::Text(
                        json!({ "jsonrpc": "2.0", "id": val["id"], "result": {} })
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                }
                Some("thread/resume") => {
                    panic!("must not call thread/resume when working_directory changed");
                }
                Some("thread/start") => {
                    saw_thread_start_3 = true;
                    assert_eq!(val["params"]["cwd"], "/tmp/wt-b");
                    ws3.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": val["id"],
                            "result": { "thread": { "id": "thr_fresh_cwd" } }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                }
                Some("turn/start") => {
                    ws3.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": val["id"],
                            "result": { "turn": { "id": "rt_3" } }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                    ws3.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "method": "turn/completed",
                            "params": { "status": "completed", "finalText": "New cwd ok" }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                    break;
                }
                _ => {}
            }
        }
        assert!(
            saw_thread_start_3,
            "expected fresh thread/start after working_directory change"
        );
    });

    let provider = CodexChatProvider::new(CodexAdapterConfig::new(format!("ws://{addr}")))
        .expect("valid loopback codex config");

    let req1 = ChatProviderTurnRequest {
        org_id: OrgId::new("org_1").unwrap(),
        session_id: ChatSessionId::new("chat_1").unwrap(),
        turn_id: ChatTurnId::new("turn_1").unwrap(),
        turn_seq: 1,
        agent_id: AgentId::new("agent_1").unwrap(),
        agent_name: "Codex".into(),
        agent_role: "Engineer".into(),
        model: None,
        profile: None,
        prompt: "Run".into(),
        workspace_context: String::new(),
        history: Vec::new(),
        effective_autonomy: ChatAutonomyMode::ApprovalRequired,
        working_directory: Some("/tmp/wt-a".into()),
        repository: Some("acme/core".into()),
        base_ref: None,
        existing_handle: None,
        mcp_bridge: Some(McpBridgeConfig::new(
            "https://dispatch.example.test",
            RuntimeSecret::new("dsp_wrk_tok_1"),
        )),
        timeout: Duration::from_secs(5),
        approval_bridge: None,
        approval_timeout: None,
    };

    let (tx1, mut rx1) = mpsc::channel(16);
    let out1 = provider
        .run_turn(req1.clone(), tx1)
        .await
        .expect("turn 1 should succeed");
    assert_eq!(out1.final_text.as_deref(), Some("Collision handled"));
    let mut saw_approval = false;
    while let Ok(ev) = rx1.try_recv() {
        if matches!(ev, ChatTurnEvent::ApprovalRequested { .. }) {
            saw_approval = true;
        }
    }
    assert!(
        saw_approval,
        "ApprovalRequested must be emitted for colliding id=3"
    );
    let handle1 = out1.new_handle.expect("handle1");
    assert_eq!(handle1["cwd"], "/tmp/wt-a");
    assert_eq!(handle1["has_mcp"], true);

    // Turn 2: drop MCP bridge -> must trigger fresh thread/start.
    let mut req2 = req1.clone();
    req2.turn_id = ChatTurnId::new("turn_2").unwrap();
    req2.turn_seq = 2;
    req2.existing_handle = Some(handle1);
    req2.mcp_bridge = None;
    let (tx2, _rx2) = mpsc::channel(16);
    let out2 = provider
        .run_turn(req2, tx2)
        .await
        .expect("turn 2 should succeed");
    let handle2 = out2.new_handle.expect("handle2");
    assert_eq!(handle2["thread_id"], "thr_fresh_nomcp");
    assert_eq!(handle2["has_mcp"], false);

    // Turn 3: change working_directory -> must trigger fresh thread/start.
    let mut req3 = req1;
    req3.turn_id = ChatTurnId::new("turn_3").unwrap();
    req3.turn_seq = 3;
    req3.existing_handle = Some(handle2);
    req3.mcp_bridge = None;
    req3.working_directory = Some("/tmp/wt-b".into());
    let (tx3, _rx3) = mpsc::channel(16);
    let out3 = provider
        .run_turn(req3, tx3)
        .await
        .expect("turn 3 should succeed");
    let handle3 = out3.new_handle.expect("handle3");
    assert_eq!(handle3["thread_id"], "thr_fresh_cwd");
    assert_eq!(handle3["cwd"], "/tmp/wt-b");

    server_task.await.unwrap();
}

#[test]
fn codex_approval_classifier_combines_reason_commands_changes_and_word_boundaries() {
    // String command not shadowed by benign `reason`.
    let (a1, s1) = classify_codex_approval_request(
        "item/commandExecution/requestApproval",
        &json!({ "reason": "Apply config", "command": "terraform apply -auto-approve" }),
        &[],
    );
    assert_eq!(a1, ActionType::ModifyInfrastructure);
    assert!(s1.contains("terraform apply -auto-approve"));

    // Array-typed command (`tofu apply`).
    let (a2, s2) = classify_codex_approval_request(
        "item/commandExecution/requestApproval",
        &json!({ "reason": "Run tool", "command": ["tofu", "apply"] }),
        &[],
    );
    assert_eq!(a2, ActionType::ModifyInfrastructure);
    assert!(s2.contains("tofu apply"));

    // Tab-delimited / bare `helm` word boundary check, plus non-matching `overwhelmed`.
    let (a3, _) = classify_codex_approval_request(
        "item/commandExecution/requestApproval",
        &json!({ "command": "helm\tupgrade\tapi" }),
        &[],
    );
    assert_eq!(a3, ActionType::ModifyInfrastructure);
    let (a4, _) = classify_codex_approval_request(
        "item/commandExecution/requestApproval",
        &json!({ "command": "echo overwhelmed" }),
        &[],
    );
    assert_eq!(a4, ActionType::RunTests);

    // File `changes` path referencing terraform/infrastructure still triggers ModifyInfrastructure.
    let (a5, s5) = classify_codex_approval_request(
        "item/fileChange/requestApproval",
        &json!({
            "reason": "Edit files",
            "changes": [{ "path": "infra/terraform/main.tf" }]
        }),
        &[],
    );
    assert_eq!(a5, ActionType::ModifyInfrastructure);
    assert!(s5.contains("infra/terraform/main.tf"));

    // Single-change object `{ "path": "...", "diff": "..." }` and path-keyed map.
    let (a6, s6) = classify_codex_approval_request(
        "item/fileChange/requestApproval",
        &json!({
            "reason": "Edit file",
            "changes": { "path": "infra/terraform/main.tf", "diff": "+resource" }
        }),
        &[],
    );
    assert_eq!(a6, ActionType::ModifyInfrastructure);
    assert!(s6.contains("infra/terraform/main.tf"));

    let (a7, s7) = classify_codex_approval_request(
        "item/fileChange/requestApproval",
        &json!({
            "changes": { "infra/terraform/main.tf": { "kind": "update" } }
        }),
        &[],
    );
    assert_eq!(a7, ActionType::ModifyInfrastructure);
    assert!(s7.contains("infra/terraform/main.tf"));
}

#[tokio::test]
async fn codex_steer_during_approval_pause_fails_immediately_without_ghost_dispatch() {
    struct ManualBridge {
        notify_paused: Arc<tokio::sync::Notify>,
        gate_rx: StdMutex<Option<oneshot::Receiver<ChatApprovalDecision>>>,
    }
    #[async_trait]
    impl ChatApprovalBridge for ManualBridge {
        async fn request_approval(&self, _req: ChatApprovalRequest) -> Option<PendingChatApproval> {
            let rx = self.gate_rx.lock().unwrap().take()?;
            self.notify_paused.notify_one();
            Some(PendingChatApproval::new(
                DecisionCardId::new("card_steer_pause").unwrap(),
                rx,
                || true,
            ))
        }
    }

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let saw_ghost_steer = Arc::new(AtomicBool::new(false));
    let ghost_clone = Arc::clone(&saw_ghost_steer);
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
                        json!({ "jsonrpc": "2.0", "id": val["id"], "result": { "thread": { "id": "thr_st" } } })
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                }
                Some("turn/start") => {
                    ws.send(Message::Text(
                        json!({ "jsonrpc": "2.0", "id": val["id"], "result": { "turn": { "id": "rt_st" } } })
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": 601,
                            "method": "item/commandExecution/requestApproval",
                            "params": { "command": "cargo test" }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                    while let Some(Ok(Message::Text(msg))) = ws.next().await {
                        let mv: Value = serde_json::from_str(&msg).unwrap();
                        if mv.get("method").and_then(Value::as_str) == Some("turn/steer") {
                            ghost_clone.store(true, Ordering::SeqCst);
                        }
                        if mv.get("id").and_then(Value::as_u64) == Some(601) {
                            ws.send(Message::Text(
                                json!({
                                    "jsonrpc": "2.0",
                                    "method": "turn/completed",
                                    "params": { "status": "completed", "finalText": "Clean after pause" }
                                })
                                .to_string()
                                .into(),
                            ))
                            .await
                            .unwrap();
                            break;
                        }
                    }
                    break;
                }
                Some("turn/steer") => {
                    ghost_clone.store(true, Ordering::SeqCst);
                }
                _ => {}
            }
        }
    });

    let provider = Arc::new(
        CodexChatProvider::new(CodexAdapterConfig::new(format!("ws://{addr}")))
            .expect("valid codex"),
    );
    let notify_paused = Arc::new(tokio::sync::Notify::new());
    let (gate_tx, gate_rx) = oneshot::channel();
    let bridge = Arc::new(ManualBridge {
        notify_paused: Arc::clone(&notify_paused),
        gate_rx: StdMutex::new(Some(gate_rx)),
    });

    let mut req = sample_turn_request("turn_steer_pause", 1, ChatAutonomyMode::ApprovalRequired);
    req.approval_bridge = Some(bridge);
    let sid = req.session_id.clone();
    let tid = req.turn_id.clone();
    let (tx, _rx) = mpsc::channel(16);
    let p_run = Arc::clone(&provider);
    let run_task = tokio::spawn(async move { p_run.run_turn(req, tx).await });

    notify_paused.notified().await;
    let steer_err = provider
        .steer_turn(&sid, &tid, "Focus on auth")
        .await
        .expect_err("steer during approval pause must fail immediately");
    assert!(matches!(
        steer_err,
        ChatProviderError::Unavailable {
            retryable: true,
            ..
        }
    ));

    gate_tx
        .send(ChatApprovalDecision::Approved {
            decision_card_id: DecisionCardId::new("card_steer_pause").unwrap(),
            resolution: "approved".to_string(),
        })
        .unwrap();
    let out = run_task.await.unwrap().expect("turn must complete");
    assert_eq!(out.final_text.as_deref(), Some("Clean after pause"));
    server.await.unwrap();
    assert!(
        !saw_ghost_steer.load(Ordering::SeqCst),
        "rejected steer must never ghost-dispatch after approval resolves"
    );
}

#[tokio::test]
async fn codex_steer_turn_sends_expected_turn_id_param() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let turn_started = Arc::new(tokio::sync::Notify::new());
    let turn_started_srv = Arc::clone(&turn_started);
    let captured_steer = Arc::new(StdMutex::new(None::<Value>));
    let captured_steer_srv = Arc::clone(&captured_steer);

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
                            "result": { "thread": { "id": "thr_steer_ok" } }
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
                            "result": { "turn": { "id": "rt_steer_target" } }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                    turn_started_srv.notify_one();
                }
                Some("turn/steer") => {
                    *captured_steer_srv.lock().unwrap() = Some(val.clone());
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": val["id"],
                            "result": { "turnId": "rt_steer_target" }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "method": "turn/completed",
                            "params": {
                                "status": "completed",
                                "finalText": "Steered cleanly"
                            }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                    break;
                }
                _ => {}
            }
        }
    });

    let provider = Arc::new(
        CodexChatProvider::new(CodexAdapterConfig::new(format!("ws://{addr}")))
            .expect("valid codex"),
    );
    let req = sample_turn_request("turn_steer_ok", 1, ChatAutonomyMode::ApprovalRequired);
    let sid = req.session_id.clone();
    let tid = req.turn_id.clone();
    let (tx, _rx) = mpsc::channel(16);
    let p_run = Arc::clone(&provider);
    let run_task = tokio::spawn(async move { p_run.run_turn(req, tx).await });

    turn_started.notified().await;
    tokio::time::sleep(Duration::from_millis(20)).await;

    provider
        .steer_turn(&sid, &tid, "Prioritize regression tests")
        .await
        .expect("codex turn/steer must succeed");

    let out = run_task
        .await
        .unwrap()
        .expect("steered codex turn must complete");
    assert_eq!(out.final_text.as_deref(), Some("Steered cleanly"));
    server.await.unwrap();

    let steer_frame = captured_steer
        .lock()
        .unwrap()
        .clone()
        .expect("turn/steer frame must be captured");
    assert_eq!(steer_frame["method"], "turn/steer");
    assert_eq!(steer_frame["params"]["threadId"], "thr_steer_ok");
    assert_eq!(steer_frame["params"]["expectedTurnId"], "rt_steer_target");
    assert!(
        steer_frame["params"].get("turnId").is_none(),
        "turn/steer must send expectedTurnId and must not send legacy turnId"
    );
    assert_eq!(steer_frame["params"]["input"][0]["type"], "text");
    assert_eq!(
        steer_frame["params"]["input"][0]["text"],
        "Prioritize regression tests"
    );
}

#[tokio::test]
async fn codex_closed_ack_interrupt_still_dispatches_turn_interrupt() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let turn_started = Arc::new(tokio::sync::Notify::new());
    let ts_c = Arc::clone(&turn_started);
    let saw_interrupt = Arc::new(AtomicBool::new(false));
    let si_c = Arc::clone(&saw_interrupt);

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
                            "result": { "thread": { "id": "thr_closed_int" } }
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
                            "result": { "turn": { "id": "rt_closed_int" } }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                    ts_c.notify_one();
                }
                Some("turn/interrupt") => {
                    si_c.store(true, Ordering::SeqCst);
                    ws.send(Message::Text(
                        json!({ "jsonrpc": "2.0", "id": val["id"], "result": {} })
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "method": "turn/interrupted",
                            "params": { "reason": "caller disconnected" }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                    break;
                }
                _ => {}
            }
        }
    });

    let provider = Arc::new(
        CodexChatProvider::new(CodexAdapterConfig::new(format!("ws://{addr}")))
            .expect("valid codex"),
    );
    let req = sample_turn_request("turn_closed_int", 1, ChatAutonomyMode::ApprovalRequired);
    let key = (req.session_id.clone(), req.turn_id.clone());
    let (tx, _rx) = mpsc::channel(16);
    let p_run = Arc::clone(&provider);
    let run_task = tokio::spawn(async move { p_run.run_turn(req, tx).await });

    turn_started.notified().await;
    // Simulate an HTTP caller whose ack receiver has already been dropped BEFORE the turn loop
    // pops the control command: the Interrupt MUST still be dispatched!
    let ctrl_tx = {
        let map = provider.active_turns.lock().unwrap();
        map.get(&key).cloned().expect("active turn registered")
    };
    let (ack_tx, ack_rx) = oneshot::channel();
    drop(ack_rx);
    ctrl_tx
        .send(CodexControlCmd::Interrupt {
            reason: "caller disconnected".to_string(),
            ack: ack_tx,
        })
        .unwrap();

    let err = run_task.await.unwrap().expect_err("must be interrupted");
    assert!(matches!(err, ChatProviderError::Interrupted { .. }));
    server.await.unwrap();
    assert!(
        saw_interrupt.load(Ordering::SeqCst),
        "Interrupt with closed ack receiver must still dispatch turn/interrupt"
    );
}

#[tokio::test]
async fn codex_plan_read_only_enforces_read_only_sandbox_and_declines_callbacks() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let decisions = Arc::new(StdMutex::new(Vec::<String>::new()));
    let dec_c = Arc::clone(&decisions);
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
                    assert_eq!(val["params"]["sandbox"], "read-only");
                    assert_eq!(val["params"]["approvalPolicy"], "untrusted");
                    ws.send(Message::Text(
                        json!({ "jsonrpc": "2.0", "id": val["id"], "result": { "thread": { "id": "thr_ro" } } })
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                }
                Some("turn/start") => {
                    ws.send(Message::Text(
                        json!({ "jsonrpc": "2.0", "id": val["id"], "result": { "turn": { "id": "rt_ro" } } })
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                    for (id, method, params) in [
                        (
                            801,
                            "item/fileChange/requestApproval",
                            json!({ "changes": [{ "path": "src/main.rs" }] }),
                        ),
                        (
                            802,
                            "item/commandExecution/requestApproval",
                            json!({ "command": "touch forbidden.txt" }),
                        ),
                    ] {
                        ws.send(Message::Text(
                            json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params })
                                .to_string()
                                .into(),
                        ))
                        .await
                        .unwrap();
                        if let Some(Ok(Message::Text(reply_txt))) = ws.next().await {
                            let reply: Value = serde_json::from_str(&reply_txt).unwrap();
                            dec_c.lock().unwrap().push(
                                reply["result"]["decision"]
                                    .as_str()
                                    .unwrap_or("none")
                                    .to_string(),
                            );
                        }
                    }
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "method": "turn/completed",
                            "params": { "turn": { "id": "rt_ro", "status": "completed" } }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                    break;
                }
                _ => {}
            }
        }
    });
    let codex = CodexChatProvider::new(
        CodexAdapterConfig::new(format!("ws://127.0.0.1:{}", addr.port()))
            .with_enforce_public_ws_ip(false),
    )
    .unwrap();
    let req = sample_turn_request("t_codex_ro", 1, ChatAutonomyMode::PlanReadOnly);
    let (ev_tx, mut ev_rx) = mpsc::channel(32);
    codex
        .run_turn(req, ev_tx)
        .await
        .expect("codex PlanReadOnly turn succeeds");
    server.await.unwrap();

    assert_eq!(*decisions.lock().unwrap(), vec!["decline", "decline"]);
    let mut declined_ro_count = 0usize;
    while let Ok(ev) = ev_rx.try_recv() {
        if let ChatTurnEvent::ApprovalResolved {
            approved: false,
            resolution,
            ..
        } = ev
            && resolution == "declined_read_only"
        {
            declined_ro_count += 1;
        }
    }
    assert_eq!(declined_ro_count, 2);
}

#[tokio::test]
async fn codex_chat_provider_passes_base_model_effort_service_tier_and_context_window() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let captured_thread_start = Arc::new(StdMutex::new(Option::<Value>::None));
    let captured_turn_start = Arc::new(StdMutex::new(Option::<Value>::None));
    let ts_c = Arc::clone(&captured_thread_start);
    let tu_c = Arc::clone(&captured_turn_start);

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
                    *ts_c.lock().unwrap() = Some(val["params"].clone());
                    ws.send(Message::Text(
                        json!({ "jsonrpc": "2.0", "id": val["id"], "result": { "thread": { "id": "thr_param" } } })
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                }
                Some("turn/start") => {
                    *tu_c.lock().unwrap() = Some(val["params"].clone());
                    ws.send(Message::Text(
                        json!({ "jsonrpc": "2.0", "id": val["id"], "result": { "turn": { "id": "rt_param" } } })
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "method": "turn/completed",
                            "params": {
                                "turn": { "id": "rt_param", "status": "completed" },
                                "text": "Codex parameterized ok"
                            }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                    break;
                }
                _ => {}
            }
        }
    });

    let codex = CodexChatProvider::new(
        CodexAdapterConfig::new(format!("ws://127.0.0.1:{}", addr.port()))
            .with_enforce_public_ws_ip(false),
    )
    .unwrap();
    let mut req = sample_turn_request("t_codex_param", 1, ChatAutonomyMode::ApprovalRequired);
    req.model = Some("gpt-6.3-astra[effort=xhigh,fast=true,context=256k]".to_string());
    let (ev_tx, _ev_rx) = mpsc::channel(16);
    let out = codex
        .run_turn(req, ev_tx)
        .await
        .expect("codex parameterized turn succeeds");
    server.await.unwrap();

    let thread_params = captured_thread_start.lock().unwrap().clone().unwrap();
    assert_eq!(thread_params["model"], "gpt-6.3-astra");
    assert_eq!(thread_params["serviceTier"], "priority");
    assert_eq!(thread_params["config"]["model_context_window"], 256_000);

    let turn_params = captured_turn_start.lock().unwrap().clone().unwrap();
    assert_eq!(turn_params["model"], "gpt-6.3-astra");
    assert_eq!(turn_params["effort"], "xhigh");
    assert_eq!(turn_params["serviceTier"], "priority");

    assert_eq!(
        out.model.as_deref(),
        Some("gpt-6.3-astra[effort=xhigh,fast=true,context=256k]")
    );
}

#[tokio::test]
async fn codex_service_tier_omits_on_new_standard_thread_and_resets_on_resume() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let captured = Arc::new(StdMutex::new(Vec::<(String, Value)>::new()));
    let cap_c = Arc::clone(&captured);

    let server = tokio::spawn(async move {
        for _ in 0..4 {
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
                        cap_c
                            .lock()
                            .unwrap()
                            .push(("thread/start".to_string(), val["params"].clone()));
                        ws.send(Message::Text(
                            json!({ "jsonrpc": "2.0", "id": val["id"], "result": { "thread": { "id": "thr_tier" } } })
                                .to_string()
                                .into(),
                        ))
                        .await
                        .unwrap();
                    }
                    Some("thread/resume") => {
                        cap_c
                            .lock()
                            .unwrap()
                            .push(("thread/resume".to_string(), val["params"].clone()));
                        ws.send(Message::Text(
                            json!({ "jsonrpc": "2.0", "id": val["id"], "result": { "thread": { "id": "thr_tier" } } })
                                .to_string()
                                .into(),
                        ))
                        .await
                        .unwrap();
                    }
                    Some("turn/start") => {
                        cap_c
                            .lock()
                            .unwrap()
                            .push(("turn/start".to_string(), val["params"].clone()));
                        ws.send(Message::Text(
                            json!({ "jsonrpc": "2.0", "id": val["id"], "result": { "turn": { "id": "rt_tier" } } })
                                .to_string()
                                .into(),
                        ))
                        .await
                        .unwrap();
                        ws.send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "method": "turn/completed",
                                "params": { "turn": { "id": "rt_tier", "status": "completed" }, "text": "ok" }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                        break;
                    }
                    _ => {}
                }
            }
        }
    });

    let codex = CodexChatProvider::new(
        CodexAdapterConfig::new(format!("ws://127.0.0.1:{}", addr.port()))
            .with_enforce_public_ws_ip(false),
    )
    .unwrap();

    // Turn 1: fresh thread with fast=false omits `serviceTier` on both `thread/start` and `turn/start`.
    let mut req1 = sample_turn_request("t_codex_std", 1, ChatAutonomyMode::ApprovalRequired);
    req1.model = Some("gpt-6.3-astra[effort=medium,fast=false]".to_string());
    let (ev_tx1, _ev_rx1) = mpsc::channel(16);
    let out1 = codex.run_turn(req1, ev_tx1).await.expect("turn 1 ok");

    // Turn 2: resumed thread elevates to priority (`fast=true`), then fails/interrupts before
    // persisting `new_handle` — so Turn 3 still receives Turn 1's standard handle.
    let mut req2 = sample_turn_request("t_codex_std", 2, ChatAutonomyMode::ApprovalRequired);
    req2.model = Some("gpt-6.3-astra[effort=high,fast=true]".to_string());
    req2.existing_handle = out1.new_handle.clone();
    let (ev_tx2, _ev_rx2) = mpsc::channel(16);
    let out2 = codex.run_turn(req2, ev_tx2).await.expect("turn 2 ok");

    // Turn 3: resumed thread with stale standard handle (simulating Turn 2 interruption)
    // switching to `fast=false` MUST still send explicit `serviceTier: null`.
    let mut req3 = sample_turn_request("t_codex_std", 3, ChatAutonomyMode::ApprovalRequired);
    req3.model = Some("gpt-6.3-astra[effort=medium,fast=false]".to_string());
    req3.existing_handle = out1.new_handle;
    let (ev_tx3, _ev_rx3) = mpsc::channel(16);
    let _out3 = codex.run_turn(req3, ev_tx3).await.expect("turn 3 ok");

    // Turn 4: resumed thread with plain model (and priority handle) also sends explicit `serviceTier: null`.
    let mut req4 = sample_turn_request("t_codex_std", 4, ChatAutonomyMode::ApprovalRequired);
    req4.model = Some("gpt-6.3-astra".to_string());
    req4.existing_handle = out2.new_handle;
    let (ev_tx4, _ev_rx4) = mpsc::channel(16);
    codex.run_turn(req4, ev_tx4).await.expect("turn 4 ok");
    server.await.unwrap();

    let frames = captured.lock().unwrap();
    assert_eq!(frames.len(), 8);
    assert_eq!(frames[0].0, "thread/start");
    assert!(frames[0].1.get("serviceTier").is_none());
    assert_eq!(frames[1].0, "turn/start");
    assert!(frames[1].1.get("serviceTier").is_none());

    assert_eq!(frames[2].0, "thread/resume");
    assert_eq!(frames[2].1["serviceTier"], "priority");
    assert_eq!(frames[3].0, "turn/start");
    assert_eq!(frames[3].1["serviceTier"], "priority");

    assert_eq!(frames[4].0, "thread/resume");
    assert_eq!(frames[4].1.get("serviceTier"), Some(&Value::Null));
    assert_eq!(frames[5].0, "turn/start");
    assert_eq!(frames[5].1.get("serviceTier"), Some(&Value::Null));

    assert_eq!(frames[6].0, "thread/resume");
    assert_eq!(frames[6].1.get("serviceTier"), Some(&Value::Null));
    assert_eq!(frames[7].0, "turn/start");
    assert_eq!(frames[7].1.get("serviceTier"), Some(&Value::Null));
}

#[test]
fn build_codex_mcp_config_sets_enabled_tools_and_fail_closed_approval_mode() {
    let cfg = CodexAdapterConfig::new("ws://127.0.0.1:4500");
    let unrestricted = McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("tok_unrestricted"),
    );
    let mut room_scoped = McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("tok_room_scoped"),
    )
    .with_comms_room_scoped(true);
    room_scoped
        .extra_env
        .insert("DISPATCH_COMMS_ROOM_ID".to_string(), "room_42".to_string());
    let room_scoped_no_id = McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("tok_room_no_id"),
    )
    .with_comms_room_scoped(true);
    let mut room_scoped_blank_id = McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("tok_room_blank_id"),
    )
    .with_comms_room_scoped(true);
    room_scoped_blank_id
        .extra_env
        .insert("DISPATCH_COMMS_ROOM_ID".to_string(), "  \t ".to_string());

    // 1. Non-comms /chat under non-PlanReadOnly modes sets default_tools_approval_mode = "approve"
    //    and enabled_tools = ALLOWED_DISPATCH_CHAT_MCP_TOOLS.
    for autonomy in [
        ChatAutonomyMode::ApprovalRequired,
        ChatAutonomyMode::AutoEdit,
        ChatAutonomyMode::AutoApprove,
        ChatAutonomyMode::FullAccess,
    ] {
        let built = build_codex_mcp_config(&cfg, &unrestricted, autonomy);
        let dispatch = &built["mcp_servers"]["dispatch"];
        assert_eq!(
            dispatch.get("default_tools_approval_mode"),
            Some(&json!("approve")),
            "expected approve mode for non-comms /chat under {autonomy:?}"
        );
        assert_eq!(
            dispatch.get("enabled_tools"),
            Some(&json!(ALLOWED_DISPATCH_CHAT_MCP_TOOLS)),
            "expected full chat MCP allowlist under {autonomy:?}"
        );
    }

    // 2. Non-comms /chat under PlanReadOnly explicitly sets default_tools_approval_mode = "prompt"
    //    (fail-closed) while still scoping enabled_tools to ALLOWED_DISPATCH_CHAT_MCP_TOOLS.
    let plan_unrestricted =
        build_codex_mcp_config(&cfg, &unrestricted, ChatAutonomyMode::PlanReadOnly);
    let plan_dispatch = &plan_unrestricted["mcp_servers"]["dispatch"];
    assert_eq!(
        plan_dispatch.get("default_tools_approval_mode"),
        Some(&json!("prompt")),
        "non-comms PlanReadOnly must explicitly set default_tools_approval_mode = \"prompt\""
    );
    assert_eq!(
        plan_dispatch.get("enabled_tools"),
        Some(&json!(ALLOWED_DISPATCH_CHAT_MCP_TOOLS))
    );

    // 3. Room-scoped comms turn under PlanReadOnly with valid DISPATCH_COMMS_ROOM_ID sets
    //    default_tools_approval_mode = "approve" and enabled_tools = ALLOWED_COMMS_ROOM_MCP_TOOLS.
    let plan_room = build_codex_mcp_config(&cfg, &room_scoped, ChatAutonomyMode::PlanReadOnly);
    let plan_room_dispatch = &plan_room["mcp_servers"]["dispatch"];
    assert_eq!(
        plan_room_dispatch.get("default_tools_approval_mode"),
        Some(&json!("approve"))
    );
    assert_eq!(
        plan_room_dispatch.get("enabled_tools"),
        Some(&json!(ALLOWED_COMMS_ROOM_MCP_TOOLS))
    );

    // 4. Room-scoped comms turn missing or blank DISPATCH_COMMS_ROOM_ID stays fail-closed
    //    with explicit "prompt" across both PlanReadOnly and non-PlanReadOnly modes.
    for bad_bridge in [&room_scoped_no_id, &room_scoped_blank_id] {
        for autonomy in [
            ChatAutonomyMode::PlanReadOnly,
            ChatAutonomyMode::AutoApprove,
            ChatAutonomyMode::FullAccess,
        ] {
            let built = build_codex_mcp_config(&cfg, bad_bridge, autonomy);
            let dispatch = &built["mcp_servers"]["dispatch"];
            assert_eq!(
                dispatch.get("default_tools_approval_mode"),
                Some(&json!("prompt")),
                "comms_room_scoped without valid DISPATCH_COMMS_ROOM_ID must stay fail-closed with \"prompt\" under {autonomy:?}"
            );
            assert_eq!(
                dispatch.get("enabled_tools"),
                Some(&json!(ALLOWED_COMMS_ROOM_MCP_TOOLS))
            );
        }
    }
}

#[test]
fn codex_mcp_elicitation_decision_is_fail_closed() {
    let unrestricted = McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("tok_unrestricted"),
    );
    let mut room_scoped = McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("tok_room_scoped"),
    )
    .with_comms_room_scoped(true);
    room_scoped
        .extra_env
        .insert("DISPATCH_COMMS_ROOM_ID".to_string(), "room_42".to_string());
    let room_scoped_no_id = McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("tok_room_no_id"),
    )
    .with_comms_room_scoped(true);
    let mut room_scoped_blank_id = McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("tok_room_blank_id"),
    )
    .with_comms_room_scoped(true);
    room_scoped_blank_id
        .extra_env
        .insert("DISPATCH_COMMS_ROOM_ID".to_string(), "  \t ".to_string());

    let base_params = json!({
        "serverName": "dispatch",
        "threadId": "thr_1",
        "turnId": "turn_1",
        "mode": "form",
        "message": "Allow dispatch MCP server to run tool?",
        "requestedSchema": { "type": "object", "properties": {}, "required": [] },
        "_meta": { "codex_approval_kind": "mcp_tool_call" }
    });

    // 1. Valid dispatch MCP tool-call approvals accepted across non-PlanReadOnly modes and form variants.
    for autonomy in [
        ChatAutonomyMode::ApprovalRequired,
        ChatAutonomyMode::AutoEdit,
        ChatAutonomyMode::AutoApprove,
        ChatAutonomyMode::FullAccess,
    ] {
        assert!(
            should_accept_codex_mcp_elicitation(
                &base_params,
                autonomy,
                Some(&unrestricted),
                "thr_1",
                Some("turn_1"),
            ),
            "expected accept for autonomy {autonomy:?}"
        );
    }
    for mode in ["form", "openai/form", "openaiForm"] {
        let mut p = base_params.clone();
        p["mode"] = json!(mode);
        assert!(
            should_accept_codex_mcp_elicitation(
                &p,
                ChatAutonomyMode::ApprovalRequired,
                Some(&unrestricted),
                "thr_1",
                Some("turn_1"),
            ),
            "expected accept for mode {mode}"
        );
    }
    // Empty / omitted requestedSchema and omitted _meta / threadId / turnId are accepted.
    let minimal_params = json!({
        "serverName": "dispatch",
        "mode": "form",
        "message": "Allow dispatch tool?"
    });
    assert!(should_accept_codex_mcp_elicitation(
        &minimal_params,
        ChatAutonomyMode::ApprovalRequired,
        Some(&unrestricted),
        "thr_1",
        None,
    ));

    // 2. Missing MCP bridge -> declined.
    assert!(!should_accept_codex_mcp_elicitation(
        &base_params,
        ChatAutonomyMode::ApprovalRequired,
        None,
        "thr_1",
        Some("turn_1"),
    ));

    // 3. Non-dispatch serverName -> declined.
    for bad_server in ["codex_apps", "Dispatch", "github", ""] {
        let mut p = base_params.clone();
        p["serverName"] = json!(bad_server);
        assert!(
            !should_accept_codex_mcp_elicitation(
                &p,
                ChatAutonomyMode::ApprovalRequired,
                Some(&unrestricted),
                "thr_1",
                Some("turn_1"),
            ),
            "serverName {bad_server:?} must be declined"
        );
    }

    // 4. URL / unknown modes or stray `url` field -> declined.
    for bad_mode in ["url", "oauth", ""] {
        let mut p = base_params.clone();
        p["mode"] = json!(bad_mode);
        assert!(
            !should_accept_codex_mcp_elicitation(
                &p,
                ChatAutonomyMode::ApprovalRequired,
                Some(&unrestricted),
                "thr_1",
                Some("turn_1"),
            ),
            "mode {bad_mode:?} must be declined"
        );
    }
    let mut with_url = base_params.clone();
    with_url["url"] = json!("https://example.test/auth");
    assert!(!should_accept_codex_mcp_elicitation(
        &with_url,
        ChatAutonomyMode::ApprovalRequired,
        Some(&unrestricted),
        "thr_1",
        Some("turn_1"),
    ));

    // 5. Non-empty requestedSchema properties or required -> declined.
    let mut with_props = base_params.clone();
    with_props["requestedSchema"] = json!({
        "type": "object",
        "properties": { "token": { "type": "string" } }
    });
    assert!(!should_accept_codex_mcp_elicitation(
        &with_props,
        ChatAutonomyMode::ApprovalRequired,
        Some(&unrestricted),
        "thr_1",
        Some("turn_1"),
    ));
    let mut with_required = base_params.clone();
    with_required["requestedSchema"] = json!({
        "type": "object",
        "properties": {},
        "required": ["confirm"]
    });
    assert!(!should_accept_codex_mcp_elicitation(
        &with_required,
        ChatAutonomyMode::ApprovalRequired,
        Some(&unrestricted),
        "thr_1",
        Some("turn_1"),
    ));
    let mut bad_schema = base_params.clone();
    bad_schema["requestedSchema"] = json!("invalid");
    assert!(!should_accept_codex_mcp_elicitation(
        &bad_schema,
        ChatAutonomyMode::ApprovalRequired,
        Some(&unrestricted),
        "thr_1",
        Some("turn_1"),
    ));

    // 6. Wrong `_meta.codex_approval_kind` -> declined.
    let mut bad_kind = base_params.clone();
    bad_kind["_meta"]["codex_approval_kind"] = json!("exec_command");
    assert!(!should_accept_codex_mcp_elicitation(
        &bad_kind,
        ChatAutonomyMode::ApprovalRequired,
        Some(&unrestricted),
        "thr_1",
        Some("turn_1"),
    ));

    // 7. Wrong, blank, or non-string `threadId` / `turnId` -> declined.
    let mut wrong_tid = base_params.clone();
    wrong_tid["threadId"] = json!("thr_other");
    assert!(!should_accept_codex_mcp_elicitation(
        &wrong_tid,
        ChatAutonomyMode::ApprovalRequired,
        Some(&unrestricted),
        "thr_1",
        Some("turn_1"),
    ));
    let mut blank_tid = base_params.clone();
    blank_tid["threadId"] = json!("   ");
    assert!(!should_accept_codex_mcp_elicitation(
        &blank_tid,
        ChatAutonomyMode::ApprovalRequired,
        Some(&unrestricted),
        "thr_1",
        Some("turn_1"),
    ));
    let mut non_str_tid = base_params.clone();
    non_str_tid["threadId"] = json!(12345);
    assert!(!should_accept_codex_mcp_elicitation(
        &non_str_tid,
        ChatAutonomyMode::ApprovalRequired,
        Some(&unrestricted),
        "thr_1",
        Some("turn_1"),
    ));
    let mut wrong_turn = base_params.clone();
    wrong_turn["turnId"] = json!("turn_other");
    assert!(!should_accept_codex_mcp_elicitation(
        &wrong_turn,
        ChatAutonomyMode::ApprovalRequired,
        Some(&unrestricted),
        "thr_1",
        Some("turn_1"),
    ));
    let mut blank_turn = base_params.clone();
    blank_turn["turnId"] = json!("  ");
    assert!(!should_accept_codex_mcp_elicitation(
        &blank_turn,
        ChatAutonomyMode::ApprovalRequired,
        Some(&unrestricted),
        "thr_1",
        None,
    ));
    let mut non_str_turn = base_params.clone();
    non_str_turn["turnId"] = json!(99);
    assert!(!should_accept_codex_mcp_elicitation(
        &non_str_turn,
        ChatAutonomyMode::ApprovalRequired,
        Some(&unrestricted),
        "thr_1",
        Some("turn_1"),
    ));

    // 8. PlanReadOnly & `comms_room_scoped` gating:
    //    - Unrestricted bridge under PlanReadOnly -> declined.
    assert!(!should_accept_codex_mcp_elicitation(
        &base_params,
        ChatAutonomyMode::PlanReadOnly,
        Some(&unrestricted),
        "thr_1",
        Some("turn_1"),
    ));
    //    - comms_room_scoped without / with blank DISPATCH_COMMS_ROOM_ID -> declined across
    //      BOTH PlanReadOnly and non-PlanReadOnly modes.
    for autonomy in [
        ChatAutonomyMode::PlanReadOnly,
        ChatAutonomyMode::ApprovalRequired,
        ChatAutonomyMode::AutoApprove,
        ChatAutonomyMode::FullAccess,
    ] {
        assert!(
            !should_accept_codex_mcp_elicitation(
                &base_params,
                autonomy,
                Some(&room_scoped_no_id),
                "thr_1",
                Some("turn_1"),
            ),
            "malformed comms_room_scoped bridge without room_id must be declined under {autonomy:?}"
        );
        assert!(
            !should_accept_codex_mcp_elicitation(
                &base_params,
                autonomy,
                Some(&room_scoped_blank_id),
                "thr_1",
                Some("turn_1"),
            ),
            "malformed comms_room_scoped bridge with blank room_id must be declined under {autonomy:?}"
        );
    }
    //    - comms_room_scoped + DISPATCH_COMMS_ROOM_ID -> accepted without _meta tool name,
    //      and accepted for all 5 allowed room tools with matching room_id (object or JSON string).
    assert!(should_accept_codex_mcp_elicitation(
        &base_params,
        ChatAutonomyMode::PlanReadOnly,
        Some(&room_scoped),
        "thr_1",
        Some("turn_1"),
    ));
    let mut allowed_room_tool = base_params.clone();
    allowed_room_tool["_meta"]["tool_name"] = json!("post_room_message");
    allowed_room_tool["_meta"]["tool_params"] = json!({ "room_id": "room_42", "content": "hi" });
    assert!(should_accept_codex_mcp_elicitation(
        &allowed_room_tool,
        ChatAutonomyMode::PlanReadOnly,
        Some(&room_scoped),
        "thr_1",
        Some("turn_1"),
    ));
    let mut allowed_json_str_args = base_params.clone();
    allowed_json_str_args["_meta"]["tool_name"] = json!("post_room_message");
    allowed_json_str_args["_meta"]["arguments"] = json!(r#"{"room_id":"room_42","content":"hi"}"#);
    assert!(should_accept_codex_mcp_elicitation(
        &allowed_json_str_args,
        ChatAutonomyMode::PlanReadOnly,
        Some(&room_scoped),
        "thr_1",
        Some("turn_1"),
    ));
    //    - Stringified JSON args with mismatched room_id, invalid JSON, or non-object args -> declined.
    let mut wrong_room_str_args = base_params.clone();
    wrong_room_str_args["_meta"]["arguments"] = json!(r#"{"roomId":"room_other"}"#);
    assert!(!should_accept_codex_mcp_elicitation(
        &wrong_room_str_args,
        ChatAutonomyMode::PlanReadOnly,
        Some(&room_scoped),
        "thr_1",
        Some("turn_1"),
    ));
    for bad_args in [
        json!("not-valid-json"),
        json!("[1, 2, 3]"),
        json!(42),
        json!(true),
    ] {
        let mut bad_args_params = base_params.clone();
        bad_args_params["_meta"]["tool_params"] = bad_args.clone();
        assert!(
            !should_accept_codex_mcp_elicitation(
                &bad_args_params,
                ChatAutonomyMode::PlanReadOnly,
                Some(&room_scoped),
                "thr_1",
                Some("turn_1"),
            ),
            "non-object/unparseable tool_params {bad_args} must fail closed"
        );
    }
    //    - Non-room tool in `_meta` under comms_room_scoped -> declined in BOTH PlanReadOnly
    //      and non-PlanReadOnly modes.
    for key in ["tool_name", "toolName", "name", "tool"] {
        let mut disallowed_tool = base_params.clone();
        disallowed_tool["_meta"][key] = json!("open_agent_room");
        for autonomy in [
            ChatAutonomyMode::PlanReadOnly,
            ChatAutonomyMode::AutoApprove,
        ] {
            assert!(
                !should_accept_codex_mcp_elicitation(
                    &disallowed_tool,
                    autonomy,
                    Some(&room_scoped),
                    "thr_1",
                    Some("turn_1"),
                ),
                "non-room tool in _meta.{key} must be declined under comms_room_scoped + {autonomy:?}"
            );
        }
    }
    //    - Mismatched room_id in `_meta.tool_params` under comms_room_scoped -> declined in
    //      BOTH PlanReadOnly and non-PlanReadOnly modes.
    let mut wrong_room = allowed_room_tool;
    wrong_room["_meta"]["tool_params"]["room_id"] = json!("room_other");
    for autonomy in [ChatAutonomyMode::PlanReadOnly, ChatAutonomyMode::FullAccess] {
        assert!(
            !should_accept_codex_mcp_elicitation(
                &wrong_room,
                autonomy,
                Some(&room_scoped),
                "thr_1",
                Some("turn_1"),
            ),
            "mismatched room_id must be declined under comms_room_scoped + {autonomy:?}"
        );
    }
}

#[tokio::test]
async fn codex_ws_mcp_elicitation_accepts_dispatch_and_declines_untrusted() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let captured_replies = Arc::new(StdMutex::new(Vec::<Vec<(Value, Value)>>::new()));
    let replies_c = Arc::clone(&captured_replies);

    let server = tokio::spawn(async move {
        let scripted_turns: Vec<(&str, Vec<(Value, Value)>)> = vec![
            // Turn 1: /chat ApprovalRequired with `dispatch` MCP bridge.
            (
                "thr_chat_1",
                vec![
                    (
                        json!(101),
                        json!({
                            "serverName": "dispatch",
                            "threadId": "thr_chat_1",
                            "turnId": "rt_thr_chat_1",
                            "mode": "form",
                            "message": "Allow dispatch MCP server to run open_agent_room?",
                            "requestedSchema": { "type": "object", "properties": {} },
                            "_meta": {
                                "codex_approval_kind": "mcp_tool_call",
                                "tool_name": "open_agent_room"
                            }
                        }),
                    ),
                    (
                        json!(102),
                        json!({
                            "serverName": "codex_apps",
                            "threadId": "thr_chat_1",
                            "mode": "form",
                            "message": "Allow third-party codex_apps tool?",
                            "requestedSchema": { "type": "object", "properties": {} },
                            "_meta": { "codex_approval_kind": "mcp_tool_call" }
                        }),
                    ),
                    (
                        json!(103),
                        json!({
                            "serverName": "dispatch",
                            "threadId": "thr_chat_1",
                            "mode": "url",
                            "url": "https://example.test/oauth",
                            "message": "Open browser to authenticate?"
                        }),
                    ),
                    (
                        json!(104),
                        json!({
                            "serverName": "dispatch",
                            "threadId": "thr_chat_1",
                            "mode": "form",
                            "message": "Provide secret token",
                            "requestedSchema": {
                                "type": "object",
                                "properties": { "secret": { "type": "string" } },
                                "required": ["secret"]
                            },
                            "_meta": { "codex_approval_kind": "mcp_tool_call" }
                        }),
                    ),
                    (
                        json!(105),
                        json!({
                            "serverName": "dispatch",
                            "threadId": "thr_different_thread",
                            "mode": "form",
                            "message": "Wrong thread elicitation",
                            "requestedSchema": { "type": "object", "properties": {} },
                            "_meta": { "codex_approval_kind": "mcp_tool_call" }
                        }),
                    ),
                ],
            ),
            // Turn 2: /comms PlanReadOnly with comms_room_scoped + DISPATCH_COMMS_ROOM_ID.
            (
                "thr_comms_2",
                vec![
                    (
                        json!(201),
                        json!({
                            "serverName": "dispatch",
                            "threadId": "thr_comms_2",
                            "mode": "form",
                            "message": "Allow dispatch MCP server to run post_room_message?",
                            "requestedSchema": { "type": "object", "properties": {} },
                            "_meta": {
                                "codex_approval_kind": "mcp_tool_call",
                                "tool_name": "post_room_message",
                                "tool_params": { "room_id": "room_42", "content": "hello" }
                            }
                        }),
                    ),
                    (
                        json!(202),
                        json!({
                            "serverName": "dispatch",
                            "threadId": "thr_comms_2",
                            "mode": "form",
                            "message": "Allow dispatch MCP server to run open_agent_room?",
                            "requestedSchema": { "type": "object", "properties": {} },
                            "_meta": {
                                "codex_approval_kind": "mcp_tool_call",
                                "tool_name": "open_agent_room"
                            }
                        }),
                    ),
                    (
                        json!(203),
                        json!({
                            "serverName": "dispatch",
                            "threadId": "thr_comms_2",
                            "mode": "form",
                            "message": "Cross-room attempt",
                            "requestedSchema": { "type": "object", "properties": {} },
                            "_meta": {
                                "codex_approval_kind": "mcp_tool_call",
                                "tool_name": "post_room_message",
                                "tool_params": { "room_id": "room_999" }
                            }
                        }),
                    ),
                ],
            ),
            // Turn 3: /chat PlanReadOnly without comms_room_scoped -> MUST decline.
            (
                "thr_ro_chat_3",
                vec![(
                    json!(301),
                    json!({
                        "serverName": "dispatch",
                        "threadId": "thr_ro_chat_3",
                        "mode": "form",
                        "message": "Allow dispatch MCP tool in PlanReadOnly /chat?",
                        "requestedSchema": { "type": "object", "properties": {} },
                        "_meta": { "codex_approval_kind": "mcp_tool_call" }
                    }),
                )],
            ),
            // Turn 4: PlanReadOnly with comms_room_scoped=true but missing DISPATCH_COMMS_ROOM_ID -> MUST decline.
            (
                "thr_ro_missing_rid_4",
                vec![(
                    json!(401),
                    json!({
                        "serverName": "dispatch",
                        "threadId": "thr_ro_missing_rid_4",
                        "mode": "form",
                        "message": "Allow dispatch MCP tool without DISPATCH_COMMS_ROOM_ID?",
                        "requestedSchema": { "type": "object", "properties": {} },
                        "_meta": { "codex_approval_kind": "mcp_tool_call" }
                    }),
                )],
            ),
        ];

        for (tid, elicitations) in scripted_turns {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            let mut turn_replies = Vec::new();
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
                                "result": { "thread": { "id": tid } }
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
                                "result": { "turn": { "id": format!("rt_{tid}") } }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();

                        for (req_id, params) in &elicitations {
                            ws.send(Message::Text(
                                json!({
                                    "jsonrpc": "2.0",
                                    "id": req_id,
                                    "method": "mcpServer/elicitation/request",
                                    "params": params
                                })
                                .to_string()
                                .into(),
                            ))
                            .await
                            .unwrap();

                            let reply_txt = match ws.next().await.expect("elicitation reply") {
                                Ok(Message::Text(t)) => t,
                                other => panic!("unexpected ws frame: {other:?}"),
                            };
                            let reply_val: Value = serde_json::from_str(&reply_txt).unwrap();
                            assert!(
                                reply_val.get("error").is_none(),
                                "mcpServer/elicitation/request must NOT return JSON-RPC error, got: {reply_val}"
                            );
                            turn_replies
                                .push((reply_val["id"].clone(), reply_val["result"].clone()));
                        }

                        ws.send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "method": "turn/completed",
                                "params": {
                                    "turn": { "id": format!("rt_{tid}"), "status": "completed" },
                                    "text": format!("done:{tid}")
                                }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                        break;
                    }
                    _ => {}
                }
            }
            replies_c.lock().unwrap().push(turn_replies);
        }
    });

    let codex = CodexChatProvider::new(
        CodexAdapterConfig::new(format!("ws://127.0.0.1:{}", addr.port()))
            .with_enforce_public_ws_ip(false),
    )
    .unwrap();

    let collect_resolutions = |rx: &mut mpsc::Receiver<ChatTurnEvent>| {
        let mut out = Vec::new();
        while let Ok(ev) = rx.try_recv() {
            if let ChatTurnEvent::ApprovalResolved {
                approved,
                resolution,
                ..
            } = ev
            {
                out.push((approved, resolution));
            }
        }
        out
    };

    // Turn 1: /chat ApprovalRequired with `dispatch` MCP bridge.
    let mut req1 = sample_turn_request("t_elicit_1", 1, ChatAutonomyMode::ApprovalRequired);
    req1.mcp_bridge = Some(McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("tok_chat_1"),
    ));
    let (tx1, mut rx1) = mpsc::channel(32);
    let out1 = codex.run_turn(req1, tx1).await.expect("turn 1 ok");
    assert_eq!(out1.final_text.as_deref(), Some("done:thr_chat_1"));
    assert_eq!(
        collect_resolutions(&mut rx1),
        vec![
            (true, "auto_approved_dispatch_mcp".to_string()),
            (false, "declined_mcp_elicitation".to_string()),
            (false, "declined_mcp_elicitation".to_string()),
            (false, "declined_mcp_elicitation".to_string()),
            (false, "declined_mcp_elicitation".to_string()),
        ]
    );

    // Turn 2: /comms PlanReadOnly with comms_room_scoped + DISPATCH_COMMS_ROOM_ID.
    let mut req2 = sample_turn_request("t_elicit_2", 2, ChatAutonomyMode::PlanReadOnly);
    let mut room_bridge =
        McpBridgeConfig::new("http://127.0.0.1:8080", RuntimeSecret::new("tok_comms_2"))
            .with_comms_room_scoped(true);
    room_bridge
        .extra_env
        .insert("DISPATCH_COMMS_ROOM_ID".to_string(), "room_42".to_string());
    req2.mcp_bridge = Some(room_bridge);
    let (tx2, mut rx2) = mpsc::channel(32);
    let out2 = codex.run_turn(req2, tx2).await.expect("turn 2 ok");
    assert_eq!(out2.final_text.as_deref(), Some("done:thr_comms_2"));
    assert_eq!(
        collect_resolutions(&mut rx2),
        vec![
            (true, "auto_approved_dispatch_mcp".to_string()),
            (false, "declined_mcp_elicitation".to_string()),
            (false, "declined_mcp_elicitation".to_string()),
        ]
    );

    // Turn 3: /chat PlanReadOnly without comms_room_scoped.
    let mut req3 = sample_turn_request("t_elicit_3", 3, ChatAutonomyMode::PlanReadOnly);
    req3.mcp_bridge = Some(McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("tok_ro_3"),
    ));
    let (tx3, mut rx3) = mpsc::channel(32);
    let out3 = codex.run_turn(req3, tx3).await.expect("turn 3 ok");
    assert_eq!(out3.final_text.as_deref(), Some("done:thr_ro_chat_3"));
    assert_eq!(
        collect_resolutions(&mut rx3),
        vec![(false, "declined_mcp_elicitation".to_string())]
    );

    // Turn 4: PlanReadOnly with comms_room_scoped=true but missing DISPATCH_COMMS_ROOM_ID.
    let mut req4 = sample_turn_request("t_elicit_4", 4, ChatAutonomyMode::PlanReadOnly);
    req4.mcp_bridge = Some(
        McpBridgeConfig::new("http://127.0.0.1:8080", RuntimeSecret::new("tok_ro_4"))
            .with_comms_room_scoped(true),
    );
    let (tx4, mut rx4) = mpsc::channel(32);
    let out4 = codex.run_turn(req4, tx4).await.expect("turn 4 ok");
    assert_eq!(
        out4.final_text.as_deref(),
        Some("done:thr_ro_missing_rid_4")
    );
    assert_eq!(
        collect_resolutions(&mut rx4),
        vec![(false, "declined_mcp_elicitation".to_string())]
    );

    server.await.unwrap();

    let all_replies = captured_replies.lock().unwrap();
    assert_eq!(all_replies.len(), 4);
    assert_eq!(
        all_replies[0],
        vec![
            (json!(101), json!({ "action": "accept", "content": {} })),
            (json!(102), json!({ "action": "decline" })),
            (json!(103), json!({ "action": "decline" })),
            (json!(104), json!({ "action": "decline" })),
            (json!(105), json!({ "action": "decline" })),
        ]
    );
    assert_eq!(
        all_replies[1],
        vec![
            (json!(201), json!({ "action": "accept", "content": {} })),
            (json!(202), json!({ "action": "decline" })),
            (json!(203), json!({ "action": "decline" })),
        ]
    );
    assert_eq!(
        all_replies[2],
        vec![(json!(301), json!({ "action": "decline" }))]
    );
    assert_eq!(
        all_replies[3],
        vec![(json!(401), json!({ "action": "decline" }))]
    );
}

#[tokio::test]
async fn codex_plan_read_only_strips_unrestricted_mcp_and_restarts_on_autonomy_or_scope_change() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let captured = Arc::new(StdMutex::new(Vec::<(String, Value)>::new()));
    let cap_c = Arc::clone(&captured);

    let server = tokio::spawn(async move {
        for idx in 1..=4 {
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
                    Some(m @ ("thread/start" | "thread/resume")) => {
                        cap_c
                            .lock()
                            .unwrap()
                            .push((m.to_string(), val["params"].clone()));
                        ws.send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "id": val["id"],
                                "result": { "thread": { "id": format!("thr_scope_{idx}") } }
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
                                "result": { "turn": { "id": format!("rt_scope_{idx}") } }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                        ws.send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "method": "turn/completed",
                                "params": {
                                    "turn": { "id": format!("rt_scope_{idx}"), "status": "completed" },
                                    "text": "ok"
                                }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                        break;
                    }
                    _ => {}
                }
            }
        }
    });

    let codex = CodexChatProvider::new(
        CodexAdapterConfig::new(format!("ws://127.0.0.1:{}", addr.port()))
            .with_enforce_public_ws_ip(false),
    )
    .unwrap();

    // Turn 1: PlanReadOnly with unrestricted bridge -> MCP bridge MUST be stripped.
    let mut req1 = sample_turn_request("t_scope_1", 1, ChatAutonomyMode::PlanReadOnly);
    req1.mcp_bridge = Some(McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("tok_unrestricted_ro"),
    ));
    let (tx1, _rx1) = mpsc::channel(16);
    let out1 = codex.run_turn(req1, tx1).await.expect("turn 1 ok");
    let h1 = out1.new_handle.expect("handle 1");
    assert_eq!(h1["has_mcp"], false);
    assert_eq!(h1["autonomy"], "plan_read_only");
    assert_eq!(h1["comms_room_scoped"], false);

    // Turn 2: ApprovalRequired with unrestricted bridge -> fresh thread/start with MCP attached.
    let mut req2 = sample_turn_request("t_scope_2", 2, ChatAutonomyMode::ApprovalRequired);
    req2.existing_handle = Some(h1);
    req2.mcp_bridge = Some(McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("tok_chat_ar"),
    ));
    let (tx2, _rx2) = mpsc::channel(16);
    let out2 = codex.run_turn(req2, tx2).await.expect("turn 2 ok");
    let h2 = out2.new_handle.expect("handle 2");
    assert_eq!(h2["has_mcp"], true);
    assert_eq!(h2["autonomy"], "approval_required");
    assert_eq!(h2["comms_room_scoped"], false);

    // Turn 3: AutoEdit with same unrestricted bridge (autonomy changed) -> MUST call thread/start.
    let mut req3 = sample_turn_request("t_scope_3", 3, ChatAutonomyMode::AutoEdit);
    req3.existing_handle = Some(h2.clone());
    req3.mcp_bridge = Some(McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("tok_chat_ae"),
    ));
    let (tx3, _rx3) = mpsc::channel(16);
    let out3 = codex.run_turn(req3, tx3).await.expect("turn 3 ok");
    let h3 = out3.new_handle.expect("handle 3");
    assert_eq!(h3["autonomy"], "auto_edit");

    // Turn 4: Same AutoEdit autonomy but switching to comms_room_scoped=true -> MUST call thread/start.
    let mut req4 = sample_turn_request("t_scope_4", 4, ChatAutonomyMode::AutoEdit);
    req4.existing_handle = Some(h3);
    let mut room_bridge =
        McpBridgeConfig::new("http://127.0.0.1:8080", RuntimeSecret::new("tok_room_ae"))
            .with_comms_room_scoped(true);
    room_bridge
        .extra_env
        .insert("DISPATCH_COMMS_ROOM_ID".to_string(), "room_77".to_string());
    req4.mcp_bridge = Some(room_bridge);
    let (tx4, _rx4) = mpsc::channel(16);
    let out4 = codex.run_turn(req4, tx4).await.expect("turn 4 ok");
    let h4 = out4.new_handle.expect("handle 4");
    assert_eq!(h4["comms_room_scoped"], true);

    server.await.unwrap();

    let frames = captured.lock().unwrap();
    assert_eq!(frames.len(), 4);
    assert_eq!(frames[0].0, "thread/start");
    assert!(
        frames[0].1.get("config").is_none(),
        "PlanReadOnly with unrestricted MCP bridge must omit config.mcp_servers: {:?}",
        frames[0].1
    );
    assert_eq!(frames[1].0, "thread/start");
    assert_eq!(
        frames[1].1["config"]["mcp_servers"]["dispatch"]["default_tools_approval_mode"],
        "approve"
    );
    assert_eq!(
        frames[2].0, "thread/start",
        "changing effective_autonomy must start a fresh Codex thread instead of thread/resume"
    );
    assert_eq!(
        frames[3].0, "thread/start",
        "changing comms_room_scoped must start a fresh Codex thread instead of thread/resume"
    );
}

#[tokio::test]
async fn codex_approval_required_auto_approves_safe_read_only_commands_and_routes_mutations_to_bridge()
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
            let card_id = DecisionCardId::new("card_codex_ro_test").unwrap();
            let (tx, rx) = oneshot::channel();
            let _ = tx.send(ChatApprovalDecision::Rejected {
                decision_card_id: Some(card_id.clone()),
                resolution: "rejected".to_string(),
                reason: Some("declined in test".to_string()),
            });
            Some(PendingChatApproval::new(card_id, rx, || false))
        }
    }

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let decisions = Arc::new(StdMutex::new(Vec::<String>::new()));
    let decisions_c = Arc::clone(&decisions);

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        while let Some(Ok(Message::Text(txt))) = ws.next().await {
            let v: Value = serde_json::from_str(&txt).unwrap();
            let id = v.get("id").cloned();
            let method = v.get("method").and_then(Value::as_str).unwrap_or("");
            match method {
                "initialize" => {
                    ws.send(Message::Text(
                        json!({ "jsonrpc": "2.0", "id": id, "result": { "capabilities": {} } })
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                }
                "thread/start" => {
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "thread": { "id": "thr_codex_ro_1" } }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                }
                "turn/start" => {
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "turn": { "id": "turn_codex_ro_1" } }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();

                    for (req_id, req_method, req_params) in [
                        // 1. Safe string command -> accept.
                        (
                            901,
                            "item/commandExecution/requestApproval",
                            json!({
                                "threadId": "thr_codex_ro_1",
                                "turnId": "turn_codex_ro_1",
                                "command": "git log -n 5"
                            }),
                        ),
                        // 2. Safe argv command -> accept.
                        (
                            902,
                            "item/commandExecution/requestApproval",
                            json!({
                                "threadId": "thr_codex_ro_1",
                                "turnId": "turn_codex_ro_1",
                                "command": ["rg", "CommsRuntimeEngine", "crates"]
                            }),
                        ),
                        // 3. Safe command with `grantRoot` -> bridge -> decline.
                        (
                            903,
                            "item/commandExecution/requestApproval",
                            json!({ "command": "git status", "grantRoot": "/tmp" }),
                        ),
                        // 4. Sensitive `.env` read -> bridge -> decline.
                        (
                            904,
                            "item/commandExecution/requestApproval",
                            json!({ "command": "cat .env" }),
                        ),
                        // 5. External git push -> bridge -> decline.
                        (
                            905,
                            "item/commandExecution/requestApproval",
                            json!({ "command": "git push origin main" }),
                        ),
                        // 6. File change -> bridge -> decline.
                        (
                            906,
                            "item/fileChange/requestApproval",
                            json!({ "changes": [{ "path": "src/lib.rs" }] }),
                        ),
                    ] {
                        ws.send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "id": req_id,
                                "method": req_method,
                                "params": req_params
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                        if let Some(Ok(Message::Text(reply_txt))) = ws.next().await {
                            let reply: Value = serde_json::from_str(&reply_txt).unwrap();
                            let dec = reply["result"]["decision"]
                                .as_str()
                                .unwrap_or("")
                                .to_string();
                            decisions_c.lock().unwrap().push(dec);
                        }
                    }

                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "method": "turn/completed",
                            "params": { "turn": { "id": "turn_codex_ro_1", "status": "completed" } }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                    break;
                }
                _ => {}
            }
        }
    });

    let ws_dir = tempfile::tempdir().expect("codex ws tempdir");
    std::fs::create_dir_all(ws_dir.path().join(".git")).unwrap();
    std::fs::write(
        ws_dir.path().join(".git/config"),
        "[core]\n\trepositoryformatversion = 0\n\tbare = false\n",
    )
    .unwrap();
    std::fs::create_dir_all(ws_dir.path().join("crates")).unwrap();

    let codex = CodexChatProvider::new(
        CodexAdapterConfig::new(format!("ws://{addr}")).with_isolated_home(true),
    )
    .expect("valid loopback codex config");

    let mut req = sample_turn_request("t_codex_ro", 1, ChatAutonomyMode::ApprovalRequired);
    req.working_directory = Some(ws_dir.path().to_str().unwrap().to_string());
    let mut bridge_cfg =
        McpBridgeConfig::new("http://127.0.0.1:8080", RuntimeSecret::new("tok_codex_ro"))
            .with_comms_room_scoped(true);
    bridge_cfg.extra_env.insert(
        "DISPATCH_COMMS_ROOM_ID".to_string(),
        "room_codex_ro_1".to_string(),
    );
    req.mcp_bridge = Some(bridge_cfg);
    let bridge_requests: Arc<StdMutex<Vec<(ActionType, String)>>> =
        Arc::new(StdMutex::new(Vec::new()));
    req.approval_bridge = Some(Arc::new(RecordingDenyBridge {
        requests: Arc::clone(&bridge_requests),
    }));

    let (ev_tx, mut ev_rx) = mpsc::channel(32);
    codex.run_turn(req, ev_tx).await.expect("codex turn ok");
    server.await.unwrap();

    assert_eq!(
        *decisions.lock().unwrap(),
        vec![
            "accept", "accept", "decline", "decline", "decline", "decline"
        ]
    );
    assert_eq!(
        bridge_requests.lock().unwrap().len(),
        4,
        "requests 3..=6 must fall through to approval_bridge"
    );

    let mut auto_resolutions = Vec::new();
    while let Ok(ev) = ev_rx.try_recv() {
        if let ChatTurnEvent::ApprovalResolved {
            approved: true,
            resolution,
            ..
        } = ev
        {
            auto_resolutions.push(resolution);
        }
    }
    assert_eq!(
        auto_resolutions,
        vec![
            "auto_approved_read_only_inspection".to_string(),
            "auto_approved_read_only_inspection".to_string(),
        ]
    );
}

#[tokio::test]
async fn codex_unbound_comms_room_auto_approves_real_wrapped_read_only_and_normal_chat_still_escalates()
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
            let card_id = DecisionCardId::new("card_live_codex_ro_test").unwrap();
            let (tx, rx) = oneshot::channel();
            let _ = tx.send(ChatApprovalDecision::Rejected {
                decision_card_id: Some(card_id.clone()),
                resolution: "rejected".to_string(),
                reason: Some("declined in test".to_string()),
            });
            Some(PendingChatApproval::new(card_id, rx, || false))
        }
    }

    // Part A: Unbound `/comms` room (`working_directory: None`, `comms_room_scoped: true`)
    // provisions an ephemeral 0700 sandbox cwd on `thread/start` while keeping
    // `sandbox: "read-only"` and auto-approves real Codex `/bin/bash -lc 'ls -la'`.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let start_params_seen = Arc::new(StdMutex::new(None::<Value>));
    let start_params_c = Arc::clone(&start_params_seen);
    let decisions = Arc::new(StdMutex::new(Vec::<String>::new()));
    let decisions_c = Arc::clone(&decisions);

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        let mut observed_cwd = String::new();
        while let Some(Ok(Message::Text(txt))) = ws.next().await {
            let v: Value = serde_json::from_str(&txt).unwrap();
            let id = v.get("id").cloned();
            let method = v.get("method").and_then(Value::as_str).unwrap_or("");
            match method {
                "initialize" => {
                    ws.send(Message::Text(
                        json!({ "jsonrpc": "2.0", "id": id, "result": { "capabilities": {} } })
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                }
                "thread/start" => {
                    let params = v["params"].clone();
                    observed_cwd = params
                        .get("cwd")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    *start_params_c.lock().unwrap() = Some(params);
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "thread": { "id": "thr_live_codex_unbound" } }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                }
                "turn/start" => {
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "turn": { "id": "turn_live_codex_unbound" } }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();

                    let live_params = json!({
                        "kind": "command",
                        "threadId": "thr_live_codex_unbound",
                        "turnId": "turn_live_codex_unbound",
                        "itemId": "exec-live-1",
                        "startedAtMs": 1798651630026_u64,
                        "environmentId": "local",
                        "command": "/bin/bash -lc 'ls -la'",
                        "cwd": observed_cwd,
                        "commandActions": [
                            { "type": "listFiles", "command": "ls -la", "path": null }
                        ],
                        "proposedExecpolicyAmendment": ["ls", "-la"],
                        "availableDecisions": [
                            "accept",
                            { "acceptWithExecpolicyAmendment": { "execpolicy_amendment": ["ls", "-la"] } },
                            "cancel"
                        ]
                    });
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": 9901,
                            "method": "item/commandExecution/requestApproval",
                            "params": live_params
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                    if let Some(Ok(Message::Text(reply_txt))) = ws.next().await {
                        let reply: Value = serde_json::from_str(&reply_txt).unwrap();
                        decisions_c.lock().unwrap().push(
                            reply["result"]["decision"]
                                .as_str()
                                .unwrap_or("")
                                .to_string(),
                        );
                    }
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "method": "turn/completed",
                            "params": { "turn": { "id": "turn_live_codex_unbound", "status": "completed" } }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                    break;
                }
                _ => {}
            }
        }
    });

    let codex = CodexChatProvider::new(
        CodexAdapterConfig::new(format!("ws://{addr}")).with_isolated_home(true),
    )
    .expect("valid loopback codex config");
    let mut req = sample_turn_request("t_live_codex_comms", 1, ChatAutonomyMode::ApprovalRequired);
    req.working_directory = None;
    let mut bridge_cfg = McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("tok_live_codex_comms"),
    )
    .with_comms_room_scoped(true);
    bridge_cfg.extra_env.insert(
        "DISPATCH_COMMS_ROOM_ID".to_string(),
        "room_live_codex_1".to_string(),
    );
    req.mcp_bridge = Some(bridge_cfg);
    let bridge_reqs = Arc::new(StdMutex::new(Vec::new()));
    req.approval_bridge = Some(Arc::new(RecordingDenyBridge {
        requests: Arc::clone(&bridge_reqs),
    }));

    let (ev_tx, mut ev_rx) = mpsc::channel(32);
    let output = codex
        .run_turn(req, ev_tx)
        .await
        .expect("unbound comms Codex turn succeeds");
    server.await.unwrap();

    let start_params = start_params_seen
        .lock()
        .unwrap()
        .clone()
        .expect("thread/start params captured");
    assert_eq!(start_params["ephemeral"], true);
    assert_eq!(start_params["sandbox"], "read-only");
    assert_eq!(start_params["approvalPolicy"], "on-request");
    assert!(
        start_params
            .get("cwd")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.is_empty()),
        "thread/start must receive ephemeral sandbox cwd for unbound comms ApprovalRequired turn"
    );
    assert!(
        output.new_handle.is_none(),
        "ephemeral unbound comms Codex turn must return new_handle: None"
    );
    assert_eq!(*decisions.lock().unwrap(), vec!["accept"]);
    assert_eq!(
        bridge_reqs.lock().unwrap().len(),
        0,
        "safe read-only Codex command in unbound comms room must NOT hit approval_bridge"
    );
    let mut auto_resolutions = Vec::new();
    while let Ok(ev) = ev_rx.try_recv() {
        if let ChatTurnEvent::ApprovalResolved {
            approved: true,
            resolution,
            ..
        } = ev
        {
            auto_resolutions.push(resolution);
        }
    }
    assert_eq!(
        auto_resolutions,
        vec!["auto_approved_read_only_inspection".to_string()]
    );

    // Part B: Normal `/chat` Codex session (`comms_room_scoped == false`) under
    // `ApprovalRequired` STILL escalates `/bin/bash -lc 'ls -la'` to `approval_bridge`.
    let ws_dir = tempfile::tempdir().expect("normal codex chat ws dir");
    let ws_str = ws_dir.path().to_str().unwrap().to_string();
    let ws_str_c = ws_str.clone();
    let listener2 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr2 = listener2.local_addr().unwrap();
    let chat_decisions = Arc::new(StdMutex::new(Vec::<String>::new()));
    let chat_decisions_c = Arc::clone(&chat_decisions);

    let server2 = tokio::spawn(async move {
        let (stream, _) = listener2.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        while let Some(Ok(Message::Text(txt))) = ws.next().await {
            let v: Value = serde_json::from_str(&txt).unwrap();
            let id = v.get("id").cloned();
            let method = v.get("method").and_then(Value::as_str).unwrap_or("");
            match method {
                "initialize" => {
                    ws.send(Message::Text(
                        json!({ "jsonrpc": "2.0", "id": id, "result": { "capabilities": {} } })
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                }
                "thread/start" => {
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "thread": { "id": "thr_normal_codex_chat" } }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                }
                "turn/start" => {
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "turn": { "id": "turn_normal_codex_chat" } }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();

                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": 9902,
                            "method": "item/commandExecution/requestApproval",
                            "params": {
                                "kind": "command",
                                "command": "/bin/bash -lc 'ls -la'",
                                "cwd": ws_str_c,
                                "startedAtMs": 1798651630026_u64,
                                "environmentId": "local",
                                "availableDecisions": ["accept", "cancel"]
                            }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                    if let Some(Ok(Message::Text(reply_txt))) = ws.next().await {
                        let reply: Value = serde_json::from_str(&reply_txt).unwrap();
                        chat_decisions_c.lock().unwrap().push(
                            reply["result"]["decision"]
                                .as_str()
                                .unwrap_or("")
                                .to_string(),
                        );
                    }
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "method": "turn/completed",
                            "params": { "turn": { "id": "turn_normal_codex_chat", "status": "completed" } }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                    break;
                }
                _ => {}
            }
        }
    });

    let codex2 = CodexChatProvider::new(CodexAdapterConfig::new(format!("ws://{addr2}")))
        .expect("valid loopback codex config");
    let mut chat_req =
        sample_turn_request("t_normal_codex_chat", 1, ChatAutonomyMode::ApprovalRequired);
    chat_req.working_directory = Some(ws_str);
    chat_req.mcp_bridge = None;
    let chat_bridge_reqs = Arc::new(StdMutex::new(Vec::new()));
    chat_req.approval_bridge = Some(Arc::new(RecordingDenyBridge {
        requests: Arc::clone(&chat_bridge_reqs),
    }));

    let (ev_tx2, _ev_rx2) = mpsc::channel(16);
    codex2
        .run_turn(chat_req, ev_tx2)
        .await
        .expect("normal chat Codex turn succeeds");
    server2.await.unwrap();

    assert_eq!(
        chat_bridge_reqs.lock().unwrap().len(),
        1,
        "normal /chat Codex session under ApprovalRequired must STILL escalate ls -la to approval_bridge"
    );
    assert_eq!(*chat_decisions.lock().unwrap(), vec!["decline"]);
}

#[test]
fn codex_command_approval_binds_thread_turn_environment_and_requires_accept_decision() {
    let ws_dir = tempfile::tempdir().expect("codex bind ws tempdir");
    let ws_str = ws_dir.path().to_str().unwrap();

    let valid = json!({
        "kind": "command",
        "threadId": "thr_active",
        "turnId": "turn_active",
        "environmentId": "local",
        "command": "/bin/bash -lc 'ls -la'",
        "cwd": ws_str,
        "availableDecisions": ["accept", "decline", "cancel"]
    });
    assert!(is_safe_read_only_codex_command_approval_for_turn(
        &valid,
        Some(ws_str),
        Some("thr_active"),
        Some("turn_active"),
        true,
        true,
    ));

    // Mismatched threadId fails closed.
    assert!(!is_safe_read_only_codex_command_approval_for_turn(
        &valid,
        Some(ws_str),
        Some("thr_other"),
        Some("turn_active"),
        true,
        true,
    ));

    // Mismatched turnId fails closed.
    assert!(!is_safe_read_only_codex_command_approval_for_turn(
        &valid,
        Some(ws_str),
        Some("thr_active"),
        Some("turn_other"),
        true,
        true,
    ));

    // Non-"local" environmentId fails closed.
    for bad_env in ["remote", "local-host_1", "Local", " local ", ""] {
        let bad = json!({
            "kind": "command",
            "threadId": "thr_active",
            "turnId": "turn_active",
            "environmentId": bad_env,
            "command": "/bin/bash -lc 'ls -la'",
            "cwd": ws_str,
            "availableDecisions": ["accept", "cancel"]
        });
        assert!(
            !is_safe_read_only_codex_command_approval_for_turn(
                &bad,
                Some(ws_str),
                Some("thr_active"),
                Some("turn_active"),
                true,
                true,
            ),
            "non-local environmentId `{bad_env}` must fail closed"
        );
    }

    // Empty or accept-less availableDecisions fails closed.
    for bad_decisions in [
        json!([]),
        json!(["decline", "cancel"]),
        json!(["acceptForSession", "cancel"]),
    ] {
        let bad = json!({
            "kind": "command",
            "threadId": "thr_active",
            "turnId": "turn_active",
            "environmentId": "local",
            "command": "/bin/bash -lc 'ls -la'",
            "cwd": ws_str,
            "availableDecisions": bad_decisions
        });
        assert!(
            !is_safe_read_only_codex_command_approval_for_turn(
                &bad,
                Some(ws_str),
                Some("thr_active"),
                Some("turn_active"),
                true,
                true,
            ),
            "availableDecisions without explicit accept must fail closed: {bad}"
        );
    }
}

#[tokio::test]
async fn codex_unbound_comms_ephemeral_sandbox_never_resumes_stale_handle() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let seen_methods = Arc::new(StdMutex::new(Vec::<String>::new()));
    let seen_methods_c = Arc::clone(&seen_methods);
    let start_params_seen = Arc::new(StdMutex::new(None::<Value>));
    let start_params_c = Arc::clone(&start_params_seen);
    let cwd_existed_during_turn = Arc::new(StdMutex::new(false));
    let cwd_existed_c = Arc::clone(&cwd_existed_during_turn);

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        while let Some(Ok(Message::Text(txt))) = ws.next().await {
            let v: Value = serde_json::from_str(&txt).unwrap();
            let id = v.get("id").cloned();
            let method = v.get("method").and_then(Value::as_str).unwrap_or("");
            seen_methods_c.lock().unwrap().push(method.to_string());
            match method {
                "initialize" => {
                    ws.send(Message::Text(
                        json!({ "jsonrpc": "2.0", "id": id, "result": { "capabilities": {} } })
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                }
                "thread/start" => {
                    let params = v["params"].clone();
                    if let Some(cwd) = params.get("cwd").and_then(Value::as_str) {
                        *cwd_existed_c.lock().unwrap() = Path::new(cwd).is_dir();
                    }
                    *start_params_c.lock().unwrap() = Some(params);
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "thread": { "id": "thr_ephemeral_fresh" } }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                }
                "turn/start" => {
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "turn": { "id": "turn_ephemeral_fresh" } }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "method": "turn/completed",
                            "params": { "turn": { "id": "turn_ephemeral_fresh", "status": "completed" } }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                    break;
                }
                _ => {}
            }
        }
    });

    let codex = CodexChatProvider::new(
        CodexAdapterConfig::new(format!("ws://{addr}")).with_isolated_home(true),
    )
    .expect("valid loopback codex config");
    let mut req = sample_turn_request(
        "t_ephemeral_stale_handle",
        2,
        ChatAutonomyMode::ApprovalRequired,
    );
    req.working_directory = None;
    req.existing_handle = Some(json!({
        "provider": "codex",
        "thread_id": "thr_stale_deleted_sandbox",
        "cwd": null,
        "has_mcp": true,
        "autonomy": "approval_required",
        "comms_room_scoped": true,
    }));
    let mut bridge_cfg = McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("tok_ephemeral_stale"),
    )
    .with_comms_room_scoped(true);
    bridge_cfg.extra_env.insert(
        "DISPATCH_COMMS_ROOM_ID".to_string(),
        "room_ephemeral_1".to_string(),
    );
    req.mcp_bridge = Some(bridge_cfg);

    let (ev_tx, _ev_rx) = mpsc::channel(16);
    let output = codex
        .run_turn(req, ev_tx)
        .await
        .expect("unbound comms turn with stale handle succeeds");
    server.await.unwrap();

    let methods = seen_methods.lock().unwrap().clone();
    assert!(
        !methods.iter().any(|m| m == "thread/resume"),
        "unbound ephemeral Codex turn must NEVER invoke thread/resume, saw: {methods:?}"
    );
    assert!(
        methods.iter().any(|m| m == "thread/start"),
        "unbound ephemeral Codex turn must invoke thread/start, saw: {methods:?}"
    );
    let start_params = start_params_seen
        .lock()
        .unwrap()
        .clone()
        .expect("thread/start params captured");
    assert_eq!(start_params["ephemeral"], true);
    assert!(
        start_params
            .get("cwd")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.is_empty()),
        "thread/start must receive a fresh live cwd"
    );
    assert!(
        *cwd_existed_during_turn.lock().unwrap(),
        "ephemeral sandbox cwd must exist as a live directory during the turn"
    );
    assert!(
        output.new_handle.is_none(),
        "unbound ephemeral Codex turn must return new_handle: None"
    );
}

#[test]
fn codex_command_actions_unknown_allows_only_verified_safe_command_without_path_name_query() {
    let ws_dir = tempfile::tempdir().expect("codex unknown action ws tempdir");
    std::fs::write(ws_dir.path().join("README.md"), "# readme\n").unwrap();
    let ws_str = ws_dir.path().to_str().unwrap();

    let accepted_cases = [
        json!({
            "kind": "command",
            "command": "/bin/bash -lc 'uname -s'",
            "cwd": ws_str,
            "environmentId": "local",
            "commandActions": [{ "type": "unknown", "command": "uname -s" }],
            "availableDecisions": ["accept", "cancel"]
        }),
        json!({
            "kind": "command",
            "command": "/bin/bash -lc 'pwd'",
            "cwd": ws_str,
            "environmentId": "local",
            "commandActions": [{
                "type": "unknown",
                "command": "pwd",
                "path": null,
                "name": null,
                "query": null
            }],
            "availableDecisions": ["accept", "cancel"]
        }),
    ];
    for ok in accepted_cases {
        assert!(
            is_safe_read_only_codex_command_approval_for_turn(
                &ok,
                Some(ws_str),
                None,
                None,
                true,
                true,
            ),
            "safe commandActions unknown entry must be accepted: {ok}"
        );
    }

    let rejected_cases = [
        json!({
            "kind": "command",
            "command": "/bin/bash -lc 'uname -s'",
            "cwd": ws_str,
            "environmentId": "local",
            "commandActions": [{ "type": "unknown", "command": "rm -rf /" }],
            "availableDecisions": ["accept", "cancel"]
        }),
        json!({
            "kind": "command",
            "command": "/bin/bash -lc 'pwd'",
            "cwd": ws_str,
            "environmentId": "local",
            "commandActions": [{ "type": "unknown", "command": "pwd", "path": "README.md" }],
            "availableDecisions": ["accept", "cancel"]
        }),
        json!({
            "kind": "command",
            "command": "/bin/bash -lc 'pwd'",
            "cwd": ws_str,
            "environmentId": "local",
            "commandActions": [{ "type": "unknown", "command": "pwd", "name": "README.md" }],
            "availableDecisions": ["accept", "cancel"]
        }),
        json!({
            "kind": "command",
            "command": "/bin/bash -lc 'pwd'",
            "cwd": ws_str,
            "environmentId": "local",
            "commandActions": [{ "type": "unknown", "command": "pwd", "query": "hello" }],
            "availableDecisions": ["accept", "cancel"]
        }),
        json!({
            "kind": "command",
            "command": "/bin/bash -lc 'pwd'",
            "cwd": ws_str,
            "environmentId": "local",
            "commandActions": [{ "type": "unknown" }],
            "availableDecisions": ["accept", "cancel"]
        }),
        json!({
            "kind": "command",
            "command": "/bin/bash -lc 'pwd'",
            "cwd": ws_str,
            "environmentId": "local",
            "commandActions": [{ "type": "unknown", "command": null }],
            "availableDecisions": ["accept", "cancel"]
        }),
        json!({
            "kind": "command",
            "command": "/bin/bash -lc 'ls -la'",
            "cwd": ws_str,
            "environmentId": "local",
            "commandActions": [{ "type": "write", "command": "ls -la", "path": "README.md" }],
            "availableDecisions": ["accept", "cancel"]
        }),
    ];
    for bad in rejected_cases {
        assert!(
            !is_safe_read_only_codex_command_approval_for_turn(
                &bad,
                Some(ws_str),
                None,
                None,
                true,
                true,
            ),
            "unsafe commandActions entry must be rejected fail-closed: {bad}"
        );
    }
}

#[tokio::test]
async fn codex_malformed_comms_room_bridge_without_room_id_fails_closed() {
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
            let card_id = DecisionCardId::new("card_malformed_bridge_test").unwrap();
            let (tx, rx) = oneshot::channel();
            let _ = tx.send(ChatApprovalDecision::Rejected {
                decision_card_id: Some(card_id.clone()),
                resolution: "rejected".to_string(),
                reason: Some("declined in test".to_string()),
            });
            Some(PendingChatApproval::new(card_id, rx, || false))
        }
    }

    let ws_dir = tempfile::tempdir().expect("malformed bridge ws tempdir");
    let ws_str = ws_dir.path().to_str().unwrap().to_string();

    for (case_label, room_id_env) in [("missing_room_id", None), ("empty_room_id", Some("   "))] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let ws_for_server = ws_str.clone();
        let decisions = Arc::new(StdMutex::new(Vec::<String>::new()));
        let decisions_c = Arc::clone(&decisions);

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            while let Some(Ok(Message::Text(txt))) = ws.next().await {
                let v: Value = serde_json::from_str(&txt).unwrap();
                let id = v.get("id").cloned();
                let method = v.get("method").and_then(Value::as_str).unwrap_or("");
                match method {
                    "initialize" => {
                        ws.send(Message::Text(
                            json!({ "jsonrpc": "2.0", "id": id, "result": { "capabilities": {} } })
                                .to_string()
                                .into(),
                        ))
                        .await
                        .unwrap();
                    }
                    "thread/start" => {
                        ws.send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": { "thread": { "id": "thr_malformed_bridge" } }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                    }
                    "turn/start" => {
                        ws.send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": { "turn": { "id": "turn_malformed_bridge" } }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                        ws.send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "id": 9951,
                                "method": "item/commandExecution/requestApproval",
                                "params": {
                                    "kind": "command",
                                    "threadId": "thr_malformed_bridge",
                                    "turnId": "turn_malformed_bridge",
                                    "environmentId": "local",
                                    "command": "/bin/bash -lc 'ls -la'",
                                    "cwd": ws_for_server,
                                    "availableDecisions": ["accept", "cancel"]
                                }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                        if let Some(Ok(Message::Text(reply_txt))) = ws.next().await {
                            let reply: Value = serde_json::from_str(&reply_txt).unwrap();
                            decisions_c.lock().unwrap().push(
                                reply["result"]["decision"]
                                    .as_str()
                                    .unwrap_or("")
                                    .to_string(),
                            );
                        }
                        ws.send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "method": "turn/completed",
                                "params": { "turn": { "id": "turn_malformed_bridge", "status": "completed" } }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                        break;
                    }
                    _ => {}
                }
            }
        });

        let codex = CodexChatProvider::new(
            CodexAdapterConfig::new(format!("ws://{addr}")).with_isolated_home(true),
        )
        .expect("valid loopback codex config");
        let mut req = sample_turn_request(
            &format!("t_malformed_{case_label}"),
            1,
            ChatAutonomyMode::ApprovalRequired,
        );
        req.working_directory = Some(ws_str.clone());
        let mut bridge_cfg = McpBridgeConfig::new(
            "http://127.0.0.1:8080",
            RuntimeSecret::new("tok_malformed_bridge"),
        )
        .with_comms_room_scoped(true);
        if let Some(room_id) = room_id_env {
            bridge_cfg
                .extra_env
                .insert("DISPATCH_COMMS_ROOM_ID".to_string(), room_id.to_string());
        }
        req.mcp_bridge = Some(bridge_cfg);
        let bridge_reqs = Arc::new(StdMutex::new(Vec::new()));
        req.approval_bridge = Some(Arc::new(RecordingDenyBridge {
            requests: Arc::clone(&bridge_reqs),
        }));

        let (ev_tx, _ev_rx) = mpsc::channel(16);
        codex
            .run_turn(req, ev_tx)
            .await
            .expect("turn with malformed bridge finishes");
        server.await.unwrap();

        assert_eq!(
            bridge_reqs.lock().unwrap().len(),
            1,
            "malformed bridge ({case_label}) must escalate read-only command to approval_bridge"
        );
        assert_eq!(
            *decisions.lock().unwrap(),
            vec!["decline"],
            "malformed bridge ({case_label}) must not auto-approve read-only command"
        );
    }
}

#[test]
fn codex_git_read_only_auto_approval_requires_isolated_git_config() {
    let ws_dir = tempfile::tempdir().expect("git isolation ws tempdir");
    std::fs::create_dir_all(ws_dir.path().join(".git")).unwrap();
    std::fs::write(
        ws_dir.path().join(".git/config"),
        "[core]\n\trepositoryformatversion = 0\n\tbare = false\n",
    )
    .unwrap();
    let ws_str = ws_dir.path().to_str().unwrap();

    let git_payloads = [
        json!({
            "kind": "command",
            "command": "git status",
            "cwd": ws_str,
            "environmentId": "local",
            "availableDecisions": ["accept", "cancel"]
        }),
        json!({
            "kind": "command",
            "command": "/bin/bash -c 'git status'",
            "cwd": ws_str,
            "environmentId": "local",
            "availableDecisions": ["accept", "cancel"]
        }),
        json!({
            "kind": "command",
            "command": "ls -la",
            "cwd": ws_str,
            "environmentId": "local",
            "commandActions": [{ "type": "unknown", "command": "git status" }],
            "availableDecisions": ["accept", "cancel"]
        }),
        json!({
            "kind": "command",
            "command": "ls -la",
            "cwd": ws_str,
            "environmentId": "local",
            "proposedExecpolicyAmendment": ["git", "status"],
            "availableDecisions": ["accept", "cancel"]
        }),
    ];

    for payload in git_payloads {
        assert!(
            !is_safe_read_only_codex_command_approval_for_turn(
                &payload,
                Some(ws_str),
                None,
                None,
                false,
                false,
            ),
            "git command must be rejected when allow_git_read_only == false: {payload}"
        );
        assert!(
            is_safe_read_only_codex_command_approval_for_turn(
                &payload,
                Some(ws_str),
                None,
                None,
                false,
                true,
            ),
            "git status must be accepted when allow_git_read_only == true: {payload}"
        );
    }

    // Non-git read-only commands remain permitted even when allow_git_read_only == false.
    let ls_payload = json!({
        "kind": "command",
        "command": "ls -la",
        "cwd": ws_str,
        "environmentId": "local",
        "availableDecisions": ["accept", "cancel"]
    });
    assert!(is_safe_read_only_codex_command_approval_for_turn(
        &ls_payload,
        Some(ws_str),
        None,
        None,
        false,
        false,
    ));
}

#[test]
fn codex_command_approval_requires_thread_and_turn_ids_when_expected() {
    let ws_dir = tempfile::tempdir().expect("codex id req ws tempdir");
    let ws_str = ws_dir.path().to_str().unwrap();

    // Missing or null `threadId` fails closed when `expected_thread_id` is `Some`.
    for missing_thread in [
        json!({
            "kind": "command",
            "turnId": "turn_active",
            "command": "/bin/bash -lc 'ls -la'",
            "cwd": ws_str,
            "availableDecisions": ["accept", "cancel"]
        }),
        json!({
            "kind": "command",
            "threadId": null,
            "turnId": "turn_active",
            "command": "/bin/bash -lc 'ls -la'",
            "cwd": ws_str,
            "availableDecisions": ["accept", "cancel"]
        }),
    ] {
        assert!(
            !is_safe_read_only_codex_command_approval_for_turn(
                &missing_thread,
                Some(ws_str),
                Some("thr_active"),
                Some("turn_active"),
                true,
                true,
            ),
            "omitted/null threadId must fail closed when expected_thread_id is Some: {missing_thread}"
        );
    }

    // Missing or null `turnId` fails closed when `expected_turn_id` is `Some`.
    for missing_turn in [
        json!({
            "kind": "command",
            "threadId": "thr_active",
            "command": "/bin/bash -lc 'ls -la'",
            "cwd": ws_str,
            "availableDecisions": ["accept", "cancel"]
        }),
        json!({
            "kind": "command",
            "threadId": "thr_active",
            "turnId": null,
            "command": "/bin/bash -lc 'ls -la'",
            "cwd": ws_str,
            "availableDecisions": ["accept", "cancel"]
        }),
    ] {
        assert!(
            !is_safe_read_only_codex_command_approval_for_turn(
                &missing_turn,
                Some(ws_str),
                Some("thr_active"),
                Some("turn_active"),
                true,
                true,
            ),
            "omitted/null turnId must fail closed when expected_turn_id is Some: {missing_turn}"
        );
    }

    // Omitted `environmentId` remains allowed when `threadId` and `turnId` match.
    let without_env_id = json!({
        "kind": "command",
        "threadId": "thr_active",
        "turnId": "turn_active",
        "command": "/bin/bash -lc 'ls -la'",
        "cwd": ws_str,
        "availableDecisions": ["accept", "cancel"]
    });
    assert!(
        is_safe_read_only_codex_command_approval_for_turn(
            &without_env_id,
            Some(ws_str),
            Some("thr_active"),
            Some("turn_active"),
            true,
            true,
        ),
        "omitted environmentId must remain permitted when threadId and turnId match"
    );
}

#[tokio::test]
async fn codex_pre_turn_start_approval_request_fails_closed() {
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
            let card_id = DecisionCardId::new("card_pre_turn_start_test").unwrap();
            let (tx, rx) = oneshot::channel();
            let _ = tx.send(ChatApprovalDecision::Rejected {
                decision_card_id: Some(card_id.clone()),
                resolution: "rejected".to_string(),
                reason: Some("declined in test".to_string()),
            });
            Some(PendingChatApproval::new(card_id, rx, || false))
        }
    }

    let ws_dir = tempfile::tempdir().expect("pre-turn-start ws tempdir");
    let ws_str = ws_dir.path().to_str().unwrap().to_string();
    let ws_for_server = ws_str.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let decisions = Arc::new(StdMutex::new(Vec::<String>::new()));
    let decisions_c = Arc::clone(&decisions);

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        while let Some(Ok(Message::Text(txt))) = ws.next().await {
            let v: Value = serde_json::from_str(&txt).unwrap();
            let id = v.get("id").cloned();
            let method = v.get("method").and_then(Value::as_str).unwrap_or("");
            match method {
                "initialize" => {
                    ws.send(Message::Text(
                        json!({ "jsonrpc": "2.0", "id": id, "result": { "capabilities": {} } })
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                }
                "thread/start" => {
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "thread": { "id": "thr_pre_turn" } }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                }
                "turn/start" => {
                    // Send a read-only command approval BEFORE responding to `turn/start`
                    // so `remote_turn_id` is still `None`.
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": 9961,
                            "method": "item/commandExecution/requestApproval",
                            "params": {
                                "kind": "command",
                                "threadId": "thr_pre_turn",
                                "turnId": "turn_pre_start_guess",
                                "environmentId": "local",
                                "command": "/bin/bash -lc 'ls -la'",
                                "cwd": ws_for_server,
                                "availableDecisions": ["accept", "cancel"]
                            }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                    if let Some(Ok(Message::Text(reply_txt))) = ws.next().await {
                        let reply: Value = serde_json::from_str(&reply_txt).unwrap();
                        decisions_c.lock().unwrap().push(
                            reply["result"]["decision"]
                                .as_str()
                                .unwrap_or("")
                                .to_string(),
                        );
                    }
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "turn": { "id": "turn_pre_start_actual" } }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "method": "turn/completed",
                            "params": { "turn": { "id": "turn_pre_start_actual", "status": "completed" } }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                    break;
                }
                _ => {}
            }
        }
    });

    let codex = CodexChatProvider::new(
        CodexAdapterConfig::new(format!("ws://{addr}")).with_isolated_home(true),
    )
    .expect("valid loopback codex config");
    let mut req = sample_turn_request("t_pre_turn_start", 1, ChatAutonomyMode::ApprovalRequired);
    req.working_directory = Some(ws_str);
    let mut bridge_cfg = McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("tok_pre_turn_start"),
    )
    .with_comms_room_scoped(true);
    bridge_cfg.extra_env.insert(
        "DISPATCH_COMMS_ROOM_ID".to_string(),
        "room_pre_turn_1".to_string(),
    );
    req.mcp_bridge = Some(bridge_cfg);
    let bridge_reqs = Arc::new(StdMutex::new(Vec::new()));
    req.approval_bridge = Some(Arc::new(RecordingDenyBridge {
        requests: Arc::clone(&bridge_reqs),
    }));

    let (ev_tx, _ev_rx) = mpsc::channel(16);
    codex
        .run_turn(req, ev_tx)
        .await
        .expect("turn with pre-turn-start approval finishes");
    server.await.unwrap();

    assert_eq!(
        bridge_reqs.lock().unwrap().len(),
        1,
        "pre-turn/start read-only approval must escalate to approval_bridge"
    );
    assert_eq!(
        *decisions.lock().unwrap(),
        vec!["decline"],
        "pre-turn/start read-only approval must never auto-approve before remote_turn_id exists"
    );
}
