use super::super::*;
use super::helpers::{ScriptedAcpTransport, sample_turn_request};

#[tokio::test]
async fn antigravity_acp_streams_tools_redacts_injects_mcp_handles_id_collision_and_resumes() {
    let transport = Arc::new(ScriptedAcpTransport::new());
    let leaked_ghp = "ghp_1234567890abcdef1234567890abcdef1234";
    let conn1_token_path: Arc<StdMutex<Option<PathBuf>>> = Arc::new(StdMutex::new(None));
    let conn1_observed_tokens: Arc<StdMutex<Vec<String>>> = Arc::new(StdMutex::new(Vec::new()));
    let conn1_token_path_c = Arc::clone(&conn1_token_path);
    let conn1_observed_tokens_c = Arc::clone(&conn1_observed_tokens);

    // Connection 1: initialize + session/new (with DISPATCH_WORKER_TOKEN_FILE check) +
    // Turn 1 streaming updates + colliding id=3 permission request + end_turn, then stays
    // warm in pool and handles Turn 2 directly with rotated token `dsp_wrk_tok_b`!
    transport.push_connection(move |_wd, mut rx, tx, _alive| {
        let token_path_slot = Arc::clone(&conn1_token_path_c);
        let observed_tokens = Arc::clone(&conn1_observed_tokens_c);
        async move {
            let init = rx.recv().await.expect("initialize");
            assert_eq!(init["method"], "initialize");
            assert_eq!(
                init["params"]["clientCapabilities"]["fs"]["readTextFile"],
                false
            );
            assert_eq!(
                init["params"]["clientCapabilities"]["fs"]["writeTextFile"],
                false
            );
            assert_eq!(init["params"]["clientCapabilities"]["terminal"], false);
            tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
                .await
                .unwrap();

            let snew = rx.recv().await.expect("session/new");
            assert_eq!(snew["method"], "session/new");
            assert_eq!(snew["params"]["cwd"], "/tmp/wt-alpha");
            let mcp_env = snew["params"]["mcpServers"][0]["env"]
                .as_array()
                .expect("mcp env array");
            assert!(mcp_env.iter().any(|e| {
                e["name"] == "DISPATCH_SERVER_URL"
                    && e["value"] == "https://dispatch.example.test"
            }));
            assert!(
                !mcp_env.iter().any(|e| e["name"] == "DISPATCH_WORKER_TOKEN"),
                "ACP mcpServers must use DISPATCH_WORKER_TOKEN_FILE instead of static DISPATCH_WORKER_TOKEN"
            );
            let token_file_path = mcp_env
                .iter()
                .find(|e| e["name"] == "DISPATCH_WORKER_TOKEN_FILE")
                .and_then(|e| e["value"].as_str())
                .map(PathBuf::from)
                .expect("DISPATCH_WORKER_TOKEN_FILE must be injected");
            assert_eq!(
                std::fs::read_to_string(&token_file_path).expect("read token file at session/new"),
                "dsp_wrk_tok_a"
            );
            *token_path_slot.lock().unwrap() = Some(token_file_path.clone());
            assert!(
                !mcp_env.iter().any(|e| e["name"] == "DISPATCH_MCP_URL"),
                "DISPATCH_MCP_URL must never leak into ACP mcpServers env"
            );
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": snew["id"],
                "result": { "sessionId": "acp_sess_1" }
            }))
            .await
            .unwrap();

            let prompt = rx.recv().await.expect("session/prompt");
            assert_eq!(prompt["method"], "session/prompt");
            let prompt_id = prompt["id"].as_u64().unwrap();
            assert_eq!(prompt_id, 3);
            observed_tokens
                .lock()
                .unwrap()
                .push(std::fs::read_to_string(&token_file_path).expect("read tok_a"));

            // Emit tool_call + tool_call_update + streamed agent_message_chunk containing secret & \0.
            tx.send(json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": "acp_sess_1",
                    "update": {
                        "sessionUpdate": "tool_call",
                        "toolCallId": "tc_1",
                        "title": "Read README.md",
                        "kind": "read"
                    }
                }
            }))
            .await
            .unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": "acp_sess_1",
                    "update": {
                        "sessionUpdate": "tool_call_update",
                        "toolCallId": "tc_1",
                        "title": "Read README.md",
                        "status": "completed",
                        "summary": "Read 42 lines"
                    }
                }
            }))
            .await
            .unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": "acp_sess_1",
                    "update": {
                        "sessionUpdate": "agent_message_chunk",
                        "content": { "type": "text", "text": format!("Hello\0 token=dsp_wrk_tok_a key={leaked_ghp}") }
                    }
                }
            }))
            .await
            .unwrap();

            // Send server-to-client `session/request_permission` with COLLIDING id=3!
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "session/request_permission",
                "params": {
                    "sessionId": "acp_sess_1",
                    "toolCall": { "toolCallId": "tc_2", "title": "Run tests", "kind": "execute" },
                    "options": [
                        { "optionId": "allow_1", "kind": "allow_once" },
                        { "optionId": "reject_1", "kind": "reject_once" }
                    ]
                }
            }))
            .await
            .unwrap();

            let perm_reply = rx.recv().await.expect("permission reply");
            assert_eq!(perm_reply["id"], 3);
            assert_eq!(perm_reply["result"]["outcome"]["optionId"], "reject_1");

            // Now reply to client's `session/prompt` (id=3) with end_turn.
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt_id,
                "result": { "stopReason": "end_turn" }
            }))
            .await
            .unwrap();

            // Stay alive in warm pool and handle Turn 2 directly with rotated token `dsp_wrk_tok_b`!
            let prompt2 = rx.recv().await.expect("warm prompt 2");
            assert_eq!(prompt2["method"], "session/prompt");
            observed_tokens
                .lock()
                .unwrap()
                .push(std::fs::read_to_string(&token_file_path).expect("read tok_b"));
            tx.send(json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": "acp_sess_1",
                    "update": {
                        "sessionUpdate": "agent_message_chunk",
                        "content": { "type": "text", "text": "Warm pooled reply!" }
                    }
                }
            }))
            .await
            .unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt2["id"],
                "result": { "stopReason": "end_turn" }
            }))
            .await
            .unwrap();

            // Keep connection alive until evicted.
            let _ = rx.recv().await;
        }
    });

    // Connection 2: cold respawn after eviction -> calls `session/load` with a fresh
    // `DISPATCH_WORKER_TOKEN_FILE` containing `dsp_wrk_tok_c`, ignoring replayed history frames.
    transport.push_connection(move |_wd, mut rx, tx, _alive| async move {
        let init = rx.recv().await.expect("init 2");
        tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
            .await
            .unwrap();

        let sload = rx.recv().await.expect("session/load");
        assert_eq!(sload["method"], "session/load");
        assert_eq!(sload["params"]["sessionId"], "acp_sess_1");
        let mcp_env = sload["params"]["mcpServers"][0]["env"].as_array().unwrap();
        let token_file_path = mcp_env
            .iter()
            .find(|e| e["name"] == "DISPATCH_WORKER_TOKEN_FILE")
            .and_then(|e| e["value"].as_str())
            .expect("session/load must inject DISPATCH_WORKER_TOKEN_FILE");
        assert_eq!(
            std::fs::read_to_string(token_file_path).expect("read rotated token file"),
            "dsp_wrk_tok_c",
            "session/load must populate token file with fresh ephemeral worker token"
        );
        // Replay a historical update during session/load; provider must NOT emit it as live output.
        tx.send(json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "acp_sess_1",
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": { "type": "text", "text": "STALE_REPLAY_HISTORY" }
                }
            }
        }))
        .await
        .unwrap();
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": sload["id"],
            "result": { "sessionId": "acp_sess_1" }
        }))
        .await
        .unwrap();

        let prompt = rx.recv().await.expect("prompt 3");
        tx.send(json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "acp_sess_1",
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": { "type": "text", "text": "Resumed reply!" }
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
        let _ = rx.recv().await;
    });

    // Connection 3: `session/load` returns not found -> MUST return HandleExpired.
    transport.push_connection(move |_wd, mut rx, tx, _alive| async move {
        let init = rx.recv().await.expect("init 3");
        tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
            .await
            .unwrap();
        let sload = rx.recv().await.expect("session/load 3");
        assert_eq!(sload["method"], "session/load");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": sload["id"],
            "error": { "code": -32002, "message": "Session not found" }
        }))
        .await
        .unwrap();
    });

    // Connection 4: `PlanReadOnly` transition -> MUST NOT call session/load; must use
    // ephemeral cwd (None passed to connect), read-only capabilities, and immediately deny
    // permissions without prompting!
    transport.push_connection(move |wd, mut rx, tx, _alive| async move {
        assert!(
            wd.is_none(),
            "PlanReadOnly must use ephemeral 0700 dir instead of repo worktree"
        );
        let init = rx.recv().await.expect("init 4");
        assert_eq!(
            init["params"]["clientCapabilities"]["fs"]["writeTextFile"],
            false
        );
        assert_eq!(init["params"]["clientCapabilities"]["terminal"], false);
        tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
            .await
            .unwrap();
        let snew = rx.recv().await.expect("session/new 4");
        assert_eq!(
            snew["method"], "session/new",
            "PlanReadOnly transition must start a fresh session, never reuse ApprovalRequired"
        );
        assert!(snew["params"]["mcpServers"].as_array().unwrap().is_empty());
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": snew["id"],
            "result": { "sessionId": "acp_sess_ro" }
        }))
        .await
        .unwrap();
        let prompt = rx.recv().await.expect("prompt 4");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": 99,
            "method": "session/request_permission",
            "params": {
                "toolCall": { "title": "Edit Cargo.toml", "kind": "edit" },
                "options": [{ "optionId": "rej_ro", "kind": "reject_once" }]
            }
        }))
        .await
        .unwrap();
        let perm_reply = rx.recv().await.expect("ro perm reply");
        assert_eq!(perm_reply["result"]["outcome"]["optionId"], "rej_ro");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": prompt["id"],
            "result": { "stopReason": "end_turn", "text": "Read-only plan complete" }
        }))
        .await
        .unwrap();
    });

    let provider = AntigravityChatProvider::with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    );

    let mut bridge1 = McpBridgeConfig::new(
        "https://dispatch.example.test",
        RuntimeSecret::new("dsp_wrk_tok_a"),
    );
    bridge1
        .extra_env
        .insert("DISPATCH_MCP_URL".into(), "https://strip.me".into());

    let mut req1 = sample_turn_request("turn_1", 1, ChatAutonomyMode::ApprovalRequired);
    req1.mcp_bridge = Some(bridge1);

    let (tx1, mut rx1) = mpsc::channel(32);
    let out1 = provider
        .run_turn(req1.clone(), tx1)
        .await
        .expect("turn 1 should succeed");
    let text1 = out1.final_text.as_deref().expect("final text");
    assert!(text1.contains("Hello"));
    assert!(!text1.contains('\0'), "NUL bytes must be stripped");
    assert!(
        !text1.contains("dsp_wrk_tok_a"),
        "worker token must be redacted"
    );
    assert!(
        !text1.contains(leaked_ghp),
        "heuristic secret must be redacted"
    );
    let handle1 = out1.new_handle.expect("handle1");
    assert_eq!(handle1["provider"], "antigravity");
    assert_eq!(handle1["session_id"], "acp_sess_1");
    assert_eq!(handle1["cwd"], "/tmp/wt-alpha");
    assert_eq!(handle1["has_mcp"], true);

    let mut saw_tool_start = false;
    let mut saw_tool_done = false;
    let mut saw_delta = false;
    while let Ok(ev) = rx1.try_recv() {
        match ev {
            ChatTurnEvent::ToolCallStarted { call_id, .. } if call_id == "tc_1" => {
                saw_tool_start = true;
            }
            ChatTurnEvent::ToolCallCompleted {
                call_id,
                succeeded: true,
                ..
            } if call_id == "tc_1" => {
                saw_tool_done = true;
            }
            ChatTurnEvent::DeltaText { delta } => {
                assert!(!delta.contains('\0'));
                assert!(!delta.contains(leaked_ghp));
                saw_delta = true;
            }
            _ => {}
        }
    }
    assert!(saw_tool_start && saw_tool_done && saw_delta);
    assert_eq!(
        transport.terminated_flags(),
        vec![false],
        "MCP-attached ACP turn must remain warm and pooled on clean completion"
    );
    let token_path_1 = conn1_token_path
        .lock()
        .unwrap()
        .clone()
        .expect("token file path captured");
    assert_eq!(
        std::fs::read(&token_path_1).expect("token file cleared while idle"),
        b"",
        "token file must be wiped to 0 bytes while idle in pool"
    );

    // Turn 2: rotated MCP token -> reuses warm pooled Connection 1 with rotated token file!
    let mut req2 = sample_turn_request("turn_2", 2, ChatAutonomyMode::ApprovalRequired);
    req2.existing_handle = Some(handle1.clone());
    req2.mcp_bridge = Some(McpBridgeConfig::new(
        "https://dispatch.example.test",
        RuntimeSecret::new("dsp_wrk_tok_b"),
    ));
    let (tx2, mut rx2) = mpsc::channel(32);
    let out2 = provider
        .run_turn(req2, tx2)
        .await
        .expect("turn 2 warm reuse should succeed");
    assert_eq!(out2.final_text.as_deref(), Some("Warm pooled reply!"));
    assert_eq!(
        transport.connect_cwds().len(),
        1,
        "turn 2 must reuse warm pooled ACP process without spawning a second connection"
    );
    assert_eq!(
        *conn1_observed_tokens.lock().unwrap(),
        vec!["dsp_wrk_tok_a".to_string(), "dsp_wrk_tok_b".to_string()]
    );
    assert_eq!(
        std::fs::read(&token_path_1).expect("token file cleared after turn 2"),
        b""
    );
    let mut saw_warm_resumed = false;
    while let Ok(ev) = rx2.try_recv() {
        if let ChatTurnEvent::TurnStarted {
            resumed_session, ..
        } = ev
        {
            saw_warm_resumed = resumed_session;
        }
    }
    assert!(saw_warm_resumed);

    // Evict warm pooled session -> Turn 3 cold respawns via `session/load` and suppresses replay!
    provider.evict_session(&req1.org_id, &req1.session_id).await;
    assert!(
        !token_path_1.parent().unwrap().exists(),
        "evicting session must delete its token directory"
    );

    let mut req3 = sample_turn_request("turn_3", 3, ChatAutonomyMode::ApprovalRequired);
    req3.existing_handle = Some(handle1.clone());
    req3.mcp_bridge = Some(McpBridgeConfig::new(
        "https://dispatch.example.test",
        RuntimeSecret::new("dsp_wrk_tok_c"),
    ));
    let (tx3, mut rx3) = mpsc::channel(32);
    let out3 = provider
        .run_turn(req3, tx3)
        .await
        .expect("turn 3 cold session/load resume should succeed");
    assert_eq!(out3.final_text.as_deref(), Some("Resumed reply!"));
    let mut saw_resumed = false;
    while let Ok(ev) = rx3.try_recv() {
        if let ChatTurnEvent::TurnStarted {
            resumed_session, ..
        } = ev
        {
            saw_resumed = resumed_session;
        }
        if let ChatTurnEvent::DeltaText { delta } = ev {
            assert!(!delta.contains("STALE_REPLAY_HISTORY"));
        }
    }
    assert!(saw_resumed);

    // Evict Connection 2 -> Turn 4 expired session on `session/load` -> HandleExpired.
    provider.evict_session(&req1.org_id, &req1.session_id).await;
    let mut req4_exp = sample_turn_request("turn_4_exp", 4, ChatAutonomyMode::ApprovalRequired);
    req4_exp.existing_handle = Some(handle1.clone());
    req4_exp.mcp_bridge = Some(McpBridgeConfig::new(
        "https://dispatch.example.test",
        RuntimeSecret::new("dsp_wrk_tok_d"),
    ));
    let (tx4_exp, _rx4_exp) = mpsc::channel(16);
    let err4 = provider
        .run_turn(req4_exp, tx4_exp)
        .await
        .expect_err("expired session must return HandleExpired");
    assert!(matches!(err4, ChatProviderError::HandleExpired { .. }));

    // Turn 5: transition to PlanReadOnly -> fresh session/new, no prompt, immediate decline.
    let mut req5 = sample_turn_request("turn_5", 5, ChatAutonomyMode::PlanReadOnly);
    req5.existing_handle = Some(handle1);
    req5.mcp_bridge = None;
    let (tx5, mut rx5) = mpsc::channel(16);
    let out5 = provider
        .run_turn(req5, tx5)
        .await
        .expect("turn 5 PlanReadOnly should succeed");
    assert_eq!(out5.final_text.as_deref(), Some("Read-only plan complete"));
    let mut saw_ro_decline = false;
    while let Ok(ev) = rx5.try_recv() {
        assert!(!matches!(ev, ChatTurnEvent::ApprovalRequested { .. }));
        if matches!(
            ev,
            ChatTurnEvent::ApprovalResolved {
                approved: false,
                ..
            }
        ) {
            saw_ro_decline = true;
        }
    }
    assert!(saw_ro_decline);
    assert_eq!(transport.connect_cwds().len(), 4);
}

#[tokio::test]
async fn antigravity_acp_graceful_cancel_returns_redacted_partial_and_terminates_transport() {
    let transport = Arc::new(ScriptedAcpTransport::new());
    let saw_cancel = Arc::new(AtomicBool::new(false));
    let saw_cancel_clone = Arc::clone(&saw_cancel);
    let (started_tx, started_rx) = oneshot::channel::<()>();
    let started_tx = Arc::new(StdMutex::new(Some(started_tx)));

    transport.push_connection(move |_wd, mut rx, tx, _alive| {
        let saw_cancel_inner = Arc::clone(&saw_cancel_clone);
        let started_inner = Arc::clone(&started_tx);
        async move {
            let init = rx.recv().await.unwrap();
            tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
                .await
                .unwrap();
            let snew = rx.recv().await.unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": snew["id"],
                "result": { "sessionId": "acp_cancel_1" }
            }))
            .await
            .unwrap();
            let prompt = rx.recv().await.unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": "acp_cancel_1",
                    "update": {
                        "sessionUpdate": "agent_message_chunk",
                        "content": { "type": "text", "text": "Working on\0 secret=ghp_1234567890abcdef1234567890abcdef1234" }
                    }
                }
            }))
            .await
            .unwrap();
            if let Some(stx) = started_inner.lock().unwrap().take() {
                let _ = stx.send(());
            }
            if let Some(frame) = rx.recv().await
                && frame.get("method").and_then(Value::as_str) == Some("session/cancel")
            {
                saw_cancel_inner.store(true, Ordering::SeqCst);
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": prompt["id"],
                    "result": { "stopReason": "cancelled" }
                }))
                .await
                .unwrap();
            }
        }
    });

    let provider = Arc::new(AntigravityChatProvider::with_transport(
        AcpHarnessConfig {
            cancel_grace: Duration::from_millis(300),
            ..AcpHarnessConfig::default()
        },
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    ));

    let req = sample_turn_request("turn_cancel", 1, ChatAutonomyMode::ApprovalRequired);
    let sid = req.session_id.clone();
    let tid = req.turn_id.clone();
    let (ev_tx, mut ev_rx) = mpsc::channel(16);
    let p_run = Arc::clone(&provider);
    let run_handle = tokio::spawn(async move { p_run.run_turn(req, ev_tx).await });

    started_rx.await.unwrap();
    // Deterministically wait until the provider has emitted the streamed DeltaText chunk
    // before triggering `interrupt_turn`.
    let mut saw_streamed_delta = false;
    while let Ok(Some(ev)) = timeout(Duration::from_secs(2), ev_rx.recv()).await {
        if matches!(ev, ChatTurnEvent::DeltaText { .. }) {
            saw_streamed_delta = true;
            break;
        }
    }
    assert!(
        saw_streamed_delta,
        "expected DeltaText event before interrupting turn"
    );
    provider
        .interrupt_turn(&sid, &tid, "owner stopped turn")
        .await
        .expect("interrupt must succeed");

    let err = run_handle.await.unwrap().expect_err("must be interrupted");
    match err {
        ChatProviderError::Interrupted {
            partial_text,
            reason,
        } => {
            assert_eq!(reason, "owner stopped turn");
            let text = partial_text.expect("redacted partial text must be preserved");
            assert!(text.contains("Working on"));
            assert!(!text.contains('\0'));
            assert!(!text.contains("ghp_1234567890abcdef"));
        }
        other => panic!("expected Interrupted, got {other:?}"),
    }
    assert!(
        saw_cancel.load(Ordering::SeqCst),
        "AntigravityChatProvider must send ACP session/cancel on interrupt"
    );
    assert_eq!(
        transport.terminated_flags(),
        vec![true],
        "interrupted ACP connection must be terminated cleanly"
    );
}

#[tokio::test]
async fn antigravity_acp_auto_edit_approves_workspace_edits_but_gates_privileged_actions() {
    let transport = Arc::new(ScriptedAcpTransport::new());
    let recorded_opts: Arc<StdMutex<Vec<String>>> = Arc::new(StdMutex::new(Vec::new()));
    let rec_clone = Arc::clone(&recorded_opts);

    transport.push_connection(move |_wd, mut rx, tx, _alive| {
        let rec = Arc::clone(&rec_clone);
        async move {
            let init = rx.recv().await.unwrap();
            tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
                .await
                .unwrap();
            let snew = rx.recv().await.unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": snew["id"],
                "result": { "sessionId": "acp_auto_edit_1" }
            }))
            .await
            .unwrap();
            let prompt = rx.recv().await.unwrap();

            // 1. Non-privileged workspace edit with confined path -> auto-approved under AutoEdit.
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": 101,
                "method": "session/request_permission",
                "params": {
                    "toolCall": {
                        "title": "Edit src/lib.rs",
                        "kind": "edit",
                        "locations": [{ "path": "src/lib.rs" }]
                    },
                    "options": [
                        { "optionId": "allow_edit", "kind": "allow_once" },
                        { "optionId": "reject_edit", "kind": "reject_once" }
                    ]
                }
            }))
            .await
            .unwrap();
            let r1 = rx.recv().await.unwrap();
            rec.lock().unwrap().push(
                r1["result"]["outcome"]["optionId"]
                    .as_str()
                    .unwrap()
                    .to_string(),
            );

            // 2. Privileged infra command (`terraform apply`) -> MUST NOT auto-approve even in AutoEdit!
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": 102,
                "method": "session/request_permission",
                "params": {
                    "toolCall": { "title": "Run terraform apply -auto-approve", "kind": "execute" },
                    "options": [
                        { "optionId": "allow_infra", "kind": "allow_once" },
                        { "optionId": "reject_infra", "kind": "reject_once" }
                    ]
                }
            }))
            .await
            .unwrap();
            let r2 = rx.recv().await.unwrap();
            rec.lock().unwrap().push(
                r2["result"]["outcome"]["optionId"]
                    .as_str()
                    .unwrap()
                    .to_string(),
            );

            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt["id"],
                "result": { "stopReason": "end_turn", "text": "Policy checked" }
            }))
            .await
            .unwrap();
        }
    });

    let provider = AntigravityChatProvider::with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    );
    let req = sample_turn_request("turn_auto_edit", 1, ChatAutonomyMode::AutoEdit);
    let (tx, mut rx) = mpsc::channel(16);
    let out = provider.run_turn(req, tx).await.expect("auto_edit turn");
    assert_eq!(out.final_text.as_deref(), Some("Policy checked"));
    assert_eq!(
        *recorded_opts.lock().unwrap(),
        vec!["allow_edit", "reject_infra"]
    );
    let mut saw_auto_approved = false;
    let mut saw_privileged_approval_req = false;
    while let Ok(ev) = rx.try_recv() {
        match ev {
            ChatTurnEvent::ApprovalResolved {
                approved: true,
                resolution,
                ..
            } if resolution == "auto_approved" => {
                saw_auto_approved = true;
            }
            ChatTurnEvent::ApprovalRequested {
                action: ActionType::ModifyInfrastructure,
                ..
            } => {
                saw_privileged_approval_req = true;
            }
            _ => {}
        }
    }
    assert!(saw_auto_approved);
    assert!(saw_privileged_approval_req);
}

#[tokio::test]
async fn antigravity_acp_reuses_live_pool_and_restarts_on_cwd_or_mcp_change() {
    let transport = Arc::new(ScriptedAcpTransport::new());

    // Connection 1 stays alive across Turn 1 and Turn 2 (no MCP, identical cwd & autonomy).
    transport.push_connection(move |wd, mut rx, tx, _alive| async move {
        assert_eq!(wd.as_deref(), Some(Path::new("/tmp/wt-alpha")));
        let init = rx.recv().await.unwrap();
        tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
            .await
            .unwrap();
        let snew = rx.recv().await.unwrap();
        assert_eq!(snew["method"], "session/new");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": snew["id"],
            "result": { "sessionId": "acp_pooled_1" }
        }))
        .await
        .unwrap();

        // Turn 1 prompt (id = 3)
        let p1 = rx.recv().await.unwrap();
        assert_eq!(p1["method"], "session/prompt");
        assert_eq!(p1["id"], 3);
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": p1["id"],
            "result": { "stopReason": "end_turn", "text": "Pooled turn 1" }
        }))
        .await
        .unwrap();

        // Turn 2 prompt on the SAME live connection without re-initializing (id = 4)
        let p2 = rx.recv().await.unwrap();
        assert_eq!(p2["method"], "session/prompt");
        assert_eq!(p2["id"], 4);
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": p2["id"],
            "result": { "stopReason": "end_turn", "text": "Pooled turn 2" }
        }))
        .await
        .unwrap();

        // Keep alive until Turn 3 changes cwd and terminates this connection.
        let _ = rx.recv().await;
    });

    // Connection 2: cwd changed to /tmp/wt-beta -> MUST call session/new, NOT session/load.
    transport.push_connection(move |wd, mut rx, tx, _alive| async move {
        assert_eq!(wd.as_deref(), Some(Path::new("/tmp/wt-beta")));
        let init = rx.recv().await.unwrap();
        tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
            .await
            .unwrap();
        let snew = rx.recv().await.unwrap();
        assert_eq!(
            snew["method"], "session/new",
            "cwd change must start a fresh session/new"
        );
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": snew["id"],
            "result": { "sessionId": "acp_fresh_beta" }
        }))
        .await
        .unwrap();
        let p3 = rx.recv().await.unwrap();
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": p3["id"],
            "result": { "stopReason": "end_turn", "text": "Beta turn 3" }
        }))
        .await
        .unwrap();
    });

    let provider = AntigravityChatProvider::with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    );

    let req1 = sample_turn_request("turn_p1", 1, ChatAutonomyMode::ApprovalRequired);
    let (tx1, _rx1) = mpsc::channel(8);
    let out1 = provider.run_turn(req1.clone(), tx1).await.unwrap();
    assert_eq!(out1.final_text.as_deref(), Some("Pooled turn 1"));
    let h1 = out1.new_handle.unwrap();

    let mut req2 = sample_turn_request("turn_p2", 2, ChatAutonomyMode::ApprovalRequired);
    req2.existing_handle = Some(h1.clone());
    let (tx2, mut rx2) = mpsc::channel(8);
    let out2 = provider.run_turn(req2, tx2).await.unwrap();
    assert_eq!(out2.final_text.as_deref(), Some("Pooled turn 2"));
    assert_eq!(
        transport.connect_cwds().len(),
        1,
        "identical (cwd, has_mcp, autonomy) must reuse the active live ACP connection"
    );
    let mut saw_resumed = false;
    while let Ok(ev) = rx2.try_recv() {
        if let ChatTurnEvent::TurnStarted {
            resumed_session, ..
        } = ev
        {
            saw_resumed = resumed_session;
        }
    }
    assert!(saw_resumed);

    // Turn 3 changes cwd -> must terminate old pooled connection and open a fresh session/new.
    let mut req3 = sample_turn_request("turn_p3", 3, ChatAutonomyMode::ApprovalRequired);
    req3.existing_handle = Some(h1);
    req3.working_directory = Some("/tmp/wt-beta".into());
    let (tx3, _rx3) = mpsc::channel(8);
    let out3 = provider.run_turn(req3, tx3).await.unwrap();
    assert_eq!(out3.final_text.as_deref(), Some("Beta turn 3"));
    assert_eq!(out3.new_handle.unwrap()["session_id"], "acp_fresh_beta");
    assert_eq!(transport.connect_cwds().len(), 2);
    assert!(
        transport.terminated_flags()[0],
        "stale pooled ACP connection must be terminated when cwd changes"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn std_acp_chat_transport_spawns_real_stdio_process_clears_env_and_streams() {
    // Verify parent Cargo env vars actually exist in this test process so the test proves
    // `env_clear()` genuinely scrubbed them rather than checking an unset variable.
    assert!(
        std::env::var_os("CARGO_PKG_NAME").is_some(),
        "CARGO_PKG_NAME must be present in test runner environment"
    );
    assert!(
        std::env::var_os("CARGO_MANIFEST_DIR").is_some(),
        "CARGO_MANIFEST_DIR must be present in test runner environment"
    );
    let script = r#"
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":1,"result":{}}\n'
      ;;
    *'"method":"session/new"'*)
      printf '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"real_stdio_sess"}}\n'
      ;;
    *'"method":"session/prompt"'*)
      printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"real_stdio_sess","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"stdio-ok pkg=%s dir=%s git=%s:%s:%s bash_env=%s cwd=%s"}}}}\n' "${CARGO_PKG_NAME:-clean}" "${CARGO_MANIFEST_DIR:-clean}" "${GIT_CONFIG_GLOBAL:-unset}" "${GIT_CONFIG_SYSTEM:-unset}" "${GIT_PAGER:-unset}" "${BASH_ENV:-unset}" "$(pwd)"
      printf '{"jsonrpc":"2.0","id":3,"result":{"stopReason":"end_turn"}}\n'
      ;;
  esac
done
"#;
    // Intentionally set `config.working_directory` to prove `PlanReadOnly` / unbound turns
    // ignore it and run inside a fresh ephemeral 0700 sandbox dir.
    let cfg = AcpHarnessConfig {
        binary: "/bin/sh".to_string(),
        args: vec!["-c".to_string(), script.to_string()],
        inherit_user_home: false,
        working_directory: Some(PathBuf::from("/var/tmp")),
        ..AcpHarnessConfig::default()
    };
    let provider = AntigravityChatProvider::new(cfg).expect("valid ACP config");
    let mut req = sample_turn_request("turn_stdio", 1, ChatAutonomyMode::PlanReadOnly);
    req.working_directory = None;
    let (tx, _rx) = mpsc::channel(16);
    let out = provider
        .run_turn(req, tx)
        .await
        .expect("real stdio ACP subprocess turn must succeed");
    let reply = out.final_text.as_deref().expect("final_text");
    assert!(
        reply.starts_with("stdio-ok pkg=clean dir=clean git=unset:unset:unset bash_env=unset cwd="),
        "ordinary /chat must scrub parent Cargo env vars without suppressing host git config, got: {reply}"
    );
    assert!(
        reply.contains("dispatch-acp-chat-") && !reply.contains("cwd=/var/tmp"),
        "PlanReadOnly must execute in ephemeral 0700 sandbox rather than config.working_directory, got: {reply}"
    );
    assert_eq!(out.new_handle.unwrap()["session_id"], "real_stdio_sess");

    // Comms-room-scoped ACP spawns MUST neutralize host git config, pager, and BASH_ENV.
    let mut comms_req =
        sample_turn_request("turn_stdio_comms", 2, ChatAutonomyMode::ApprovalRequired);
    comms_req.working_directory = None;
    let mut comms_bridge =
        McpBridgeConfig::new("http://127.0.0.1:8080", RuntimeSecret::new("tok_stdio"))
            .with_comms_room_scoped(true);
    comms_bridge.extra_env.insert(
        "DISPATCH_COMMS_ROOM_ID".to_string(),
        "room_stdio_git_iso".to_string(),
    );
    comms_req.mcp_bridge = Some(comms_bridge);
    let (tx2, _rx2) = mpsc::channel(16);
    let comms_out = provider
        .run_turn(comms_req, tx2)
        .await
        .expect("real stdio comms ACP subprocess turn must succeed");
    let comms_reply = comms_out.final_text.as_deref().expect("comms final_text");
    assert!(
        comms_reply.starts_with(
            "stdio-ok pkg=clean dir=clean git=/dev/null:/dev/null:cat bash_env=/dev/null cwd="
        ),
        "comms-room ACP spawns must isolate GIT_CONFIG_GLOBAL/GIT_CONFIG_SYSTEM/GIT_PAGER/BASH_ENV, got: {comms_reply}"
    );
}

#[tokio::test]
async fn antigravity_acp_pool_lru_eviction_load_session_false_and_cross_chunk_redaction() {
    let transport = Arc::new(ScriptedAcpTransport::new());
    let split_secret_a = "ghp_1234567890abcdef";
    let split_secret_b = "1234567890abcdef1234";

    // 3 pooled non-MCP sessions (cap = 2 -> session 1 evicted & terminated on session 3).
    for idx in 1..=3usize {
        let sid = format!("acp_lru_{idx}");
        transport.push_connection(move |_wd, mut rx, tx, _alive| {
            let sid = sid.clone();
            async move {
                let init = rx.recv().await.unwrap();
                tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
                    .await
                    .unwrap();
                let snew = rx.recv().await.unwrap();
                tx.send(json!({ "jsonrpc": "2.0", "id": snew["id"], "result": { "sessionId": sid } }))
                    .await
                    .unwrap();
                let prompt = rx.recv().await.unwrap();
                // Split a GitHub token across two separate DeltaText chunks on session 1!
                if idx == 1 {
                    tx.send(json!({
                        "jsonrpc": "2.0",
                        "method": "session/update",
                        "params": {
                            "sessionId": sid,
                            "update": {
                                "sessionUpdate": "agent_message_chunk",
                                "content": { "type": "text", "text": format!("leak={split_secret_a}") }
                            }
                        }
                    }))
                    .await
                    .unwrap();
                    tx.send(json!({
                        "jsonrpc": "2.0",
                        "method": "session/update",
                        "params": {
                            "sessionId": sid,
                            "update": {
                                "sessionUpdate": "agent_message_chunk",
                                "content": { "type": "text", "text": split_secret_b }
                            }
                        }
                    }))
                    .await
                    .unwrap();
                }
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": prompt["id"],
                    "result": { "stopReason": "end_turn", "text": if idx == 1 { "" } else { "ok" } }
                }))
                .await
                .unwrap();
                let _ = rx.recv().await;
            }
        });
    }

    // Connection 4: `agentCapabilities.loadSession == false` -> skips `session/load` and
    // immediately calls `session/new` on the same connection.
    transport.push_connection(move |_wd, mut rx, tx, _alive| async move {
        let init = rx.recv().await.unwrap();
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": init["id"],
            "result": { "agentCapabilities": { "loadSession": false } }
        }))
        .await
        .unwrap();
        let snew = rx.recv().await.unwrap();
        assert_eq!(
            snew["method"], "session/new",
            "loadSession: false must fall back directly to session/new without calling session/load"
        );
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": snew["id"],
            "result": { "sessionId": "acp_noload_4" }
        }))
        .await
        .unwrap();
        let prompt = rx.recv().await.unwrap();
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": prompt["id"],
            "result": { "stopReason": "end_turn", "text": "Fallback session/new ok" }
        }))
        .await
        .unwrap();
    });

    let provider = AntigravityChatProvider::with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    )
    .with_pool_limits(2, Duration::from_secs(180));

    let mut req1 = sample_turn_request("t_lru_1", 1, ChatAutonomyMode::ApprovalRequired);
    req1.session_id = ChatSessionId::new("chat_lru_1").unwrap();
    let (tx1, _rx1) = mpsc::channel(16);
    let out1 = provider.run_turn(req1, tx1).await.unwrap();
    let final1 = out1.final_text.as_deref().unwrap();
    assert!(
        !final1.contains(split_secret_a) || !final1.contains(split_secret_b),
        "cross-chunk split secret must be redacted in assembled final_text, got: {final1}"
    );

    let mut req2 = sample_turn_request("t_lru_2", 1, ChatAutonomyMode::ApprovalRequired);
    req2.session_id = ChatSessionId::new("chat_lru_2").unwrap();
    let (tx2, _rx2) = mpsc::channel(16);
    provider.run_turn(req2, tx2).await.unwrap();

    let mut req3 = sample_turn_request("t_lru_3", 1, ChatAutonomyMode::ApprovalRequired);
    req3.session_id = ChatSessionId::new("chat_lru_3").unwrap();
    let (tx3, _rx3) = mpsc::channel(16);
    provider.run_turn(req3, tx3).await.unwrap();

    // Pool cap = 2 -> session 1 (LRU) must have been evicted and terminated!
    assert_eq!(transport.terminated_flags(), vec![true, false, false]);

    // Explicit `evict_session` terminates session 2 immediately!
    provider
        .evict_session(
            &OrgId::new("org_1").unwrap(),
            &ChatSessionId::new("chat_lru_2").unwrap(),
        )
        .await;
    assert_eq!(transport.terminated_flags(), vec![true, true, false]);

    // Session 4 with existing handle + `loadSession: false` -> falls back to `session/new`.
    let mut req4 = sample_turn_request("t_noload_4", 2, ChatAutonomyMode::ApprovalRequired);
    req4.session_id = ChatSessionId::new("chat_noload_4").unwrap();
    req4.existing_handle = Some(json!({
        "provider": "antigravity",
        "session_id": "acp_old_id",
        "cwd": "/tmp/wt-alpha",
        "has_mcp": false,
        "autonomy": "approval_required"
    }));
    let (tx4, _rx4) = mpsc::channel(16);
    let out4 = provider.run_turn(req4, tx4).await.unwrap();
    assert_eq!(out4.final_text.as_deref(), Some("Fallback session/new ok"));
    assert_eq!(out4.new_handle.unwrap()["session_id"], "acp_noload_4");
}

#[tokio::test]
async fn acp_falls_back_to_set_config_option_when_set_model_fails() {
    let transport = Arc::new(ScriptedAcpTransport::new());
    transport.push_connection(move |_wd, mut rx, tx, _alive| async move {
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
                "sessionId": "agy_cfg_1",
                "configOptions": [{ "id": "model", "currentValue": "gemini-4-carbon-low" }]
            }
        }))
        .await
        .unwrap();

        let set_model = rx.recv().await.expect("session/set_model");
        assert_eq!(set_model["method"], "session/set_model");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": set_model["id"],
            "error": { "code": -32601, "message": "Method not found" }
        }))
        .await
        .unwrap();

        let set_cfg = rx.recv().await.expect("session/set_config_option");
        assert_eq!(set_cfg["method"], "session/set_config_option");
        assert_eq!(set_cfg["params"]["configId"], "model");
        assert_eq!(set_cfg["params"]["value"], "gemini-4-neon-high");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": set_cfg["id"],
            "result": {
                "configOptions": [{ "id": "model", "currentValue": "gemini-4-neon-high" }]
            }
        }))
        .await
        .unwrap();

        let prompt = rx.recv().await.expect("session/prompt");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": prompt["id"],
            "result": { "stopReason": "end_turn", "text": "Fallback ok" }
        }))
        .await
        .unwrap();
    });

    let provider = AntigravityChatProvider::with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    );
    let mut req = sample_turn_request("t_cfg_fb", 1, ChatAutonomyMode::ApprovalRequired);
    req.model = Some("gemini-4-neon-high".to_string());
    let (ev_tx, _ev_rx) = mpsc::channel(16);
    let out = provider
        .run_turn(req, ev_tx)
        .await
        .expect("config option fallback must succeed");

    assert_eq!(out.model.as_deref(), Some("gemini-4-neon-high"));
    assert_eq!(out.final_text.as_deref(), Some("Fallback ok"));
}

#[tokio::test]
async fn acp_fails_closed_when_requested_model_is_rejected() {
    let transport = Arc::new(ScriptedAcpTransport::new());
    let saw_prompt = Arc::new(AtomicBool::new(false));
    let saw_prompt_srv = Arc::clone(&saw_prompt);
    transport.push_connection(move |_wd, mut rx, tx, _alive| {
        let saw_prompt_inner = Arc::clone(&saw_prompt_srv);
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
                    "sessionId": "cur_rej_1",
                    "models": { "currentModelId": "auto" }
                }
            }))
            .await
            .unwrap();

            let set_model = rx.recv().await.expect("session/set_config_option");
            assert_eq!(set_model["method"], "session/set_config_option");
            assert_eq!(set_model["params"]["configId"], "model");
            assert_eq!(set_model["params"]["value"], "cursor-grok-4.6-high");
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": set_model["id"],
                "error": { "code": -32602, "message": "Invalid model value" }
            }))
            .await
            .unwrap();

            if let Some(extra) = rx.recv().await
                && extra.get("method").and_then(Value::as_str) == Some("session/prompt")
            {
                saw_prompt_inner.store(true, Ordering::SeqCst);
            }
        }
    });

    let provider = AcpChatProvider::cursor_local_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    );
    let mut req = sample_turn_request("t_rej_model", 1, ChatAutonomyMode::ApprovalRequired);
    req.model = Some("cursor-grok-4.6-high".to_string());
    let (ev_tx, _ev_rx) = mpsc::channel(16);
    let err = provider
        .run_turn(req, ev_tx)
        .await
        .expect_err("rejected model must fail closed");

    assert!(
        !saw_prompt.load(Ordering::SeqCst),
        "session/prompt must not be sent after model rejection"
    );
    match err {
        ChatProviderError::Unavailable { reason, retryable } => {
            assert!(!retryable);
            assert!(reason.contains("rejected requested model `cursor-grok-4.6-high`"));
            assert!(reason.contains("Invalid model value"));
        }
        other => panic!("expected Unavailable error, got {other:?}"),
    }
}

#[tokio::test]
async fn acp_normalizes_usage_update_and_emits_context_usage_from_updates_and_prompt_result() {
    let mut subagents = HashMap::new();
    let ev_zero = normalize_acp_notification_with_subagents(
        "session/update",
        &json!({
            "update": {
                "sessionUpdate": "usage_update",
                "used": 0,
                "size": 1048576
            }
        }),
        &mut subagents,
    );
    assert_eq!(
        ev_zero,
        Some(ChatTurnEvent::ContextUsageUpdated {
            used_tokens: 0,
            max_tokens: 1048576,
        })
    );

    let ev_meta = normalize_acp_notification_with_subagents(
        "session/update",
        &json!({
            "update": {
                "sessionUpdate": "usage_update",
                "size": 1048576,
                "_meta": {
                    "antigravity": {
                        "turnUsage": {
                            "inputTokens": 11816,
                            "outputTokens": 17,
                            "totalTokens": 11833
                        }
                    }
                }
            }
        }),
        &mut subagents,
    );
    assert_eq!(
        ev_meta,
        Some(ChatTurnEvent::ContextUsageUpdated {
            used_tokens: 11833,
            max_tokens: 1048576,
        })
    );

    // End-to-end ACP turn: handshake emits `usage_update` (used=0, size=1048576),
    // live turn emits `usage_update` (used=11000, size=1048576), and `session/prompt`
    // `end_turn` reports higher `usage.totalTokens = 11833` -> all emitted in order.
    let transport = Arc::new(ScriptedAcpTransport::new());
    transport.push_connection(move |_wd, mut rx, tx, _alive| async move {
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
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "usage_update",
                    "used": 0,
                    "size": 1048576
                }
            }
        }))
        .await
        .unwrap();
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": snew["id"],
            "result": {
                "sessionId": "agy_usage_1",
                "models": { "currentModelId": "gemini-4-neon-high" }
            }
        }))
        .await
        .unwrap();

        let prompt = rx.recv().await.expect("session/prompt");
        tx.send(json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "usage_update",
                    "used": 11000,
                    "size": 1048576
                }
            }
        }))
        .await
        .unwrap();
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": prompt["id"],
            "result": {
                "stopReason": "end_turn",
                "text": "Usage ok",
                "usage": {
                    "inputTokens": 11816,
                    "outputTokens": 17,
                    "totalTokens": 11833
                }
            }
        }))
        .await
        .unwrap();
    });

    let provider = AntigravityChatProvider::with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    );
    let mut req = sample_turn_request("t_usage", 1, ChatAutonomyMode::ApprovalRequired);
    req.model = None;
    let (ev_tx, mut ev_rx) = mpsc::channel(16);
    let out = provider
        .run_turn(req, ev_tx)
        .await
        .expect("usage turn must succeed");

    assert_eq!(out.model.as_deref(), Some("gemini-4-neon-high"));
    let mut usage_events = Vec::new();
    while let Ok(ev) = ev_rx.try_recv() {
        if let ChatTurnEvent::ContextUsageUpdated {
            used_tokens,
            max_tokens,
        } = ev
        {
            usage_events.push((used_tokens, max_tokens));
        }
    }
    assert_eq!(
        usage_events,
        vec![(0, 1048576), (11000, 1048576), (11833, 1048576)]
    );
}

#[tokio::test]
async fn acp_set_model_clears_stale_pre_switch_observed_model_while_preserving_usage() {
    let transport = Arc::new(ScriptedAcpTransport::new());
    transport.push_connection(move |_wd, mut rx, tx, _alive| async move {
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
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "current_model_update",
                    "modelId": "auto-smart[optimize_for=balanced]"
                }
            }
        }))
        .await
        .unwrap();
        tx.send(json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "usage_update",
                    "used": 0,
                    "size": 1048576
                }
            }
        }))
        .await
        .unwrap();
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": snew["id"],
            "result": { "sessionId": "cur_stale_1" }
        }))
        .await
        .unwrap();

        let set_base = rx.recv().await.expect("session/set_config_option(model)");
        assert_eq!(set_base["method"], "session/set_config_option");
        assert_eq!(set_base["params"]["configId"], "model");
        assert_eq!(set_base["params"]["value"], "grok-4.6");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": set_base["id"],
            "result": {}
        }))
        .await
        .unwrap();

        let set_effort = rx.recv().await.expect("session/set_config_option(effort)");
        assert_eq!(set_effort["method"], "session/set_config_option");
        assert_eq!(set_effort["params"]["configId"], "effort");
        assert_eq!(set_effort["params"]["value"], "high");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": set_effort["id"],
            "result": {}
        }))
        .await
        .unwrap();

        let set_fast = rx.recv().await.expect("session/set_config_option(fast)");
        assert_eq!(set_fast["method"], "session/set_config_option");
        assert_eq!(set_fast["params"]["configId"], "fast");
        assert_eq!(set_fast["params"]["value"], "true");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": set_fast["id"],
            "result": {}
        }))
        .await
        .unwrap();

        let prompt = rx.recv().await.expect("session/prompt");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": prompt["id"],
            "result": { "stopReason": "end_turn", "text": "Switched cleanly" }
        }))
        .await
        .unwrap();
    });

    let provider = AcpChatProvider::cursor_local_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    );
    let mut req = sample_turn_request("t_stale_obs", 1, ChatAutonomyMode::ApprovalRequired);
    req.model = Some("grok-4.6[effort=high,fast=true]".to_string());
    let (ev_tx, mut ev_rx) = mpsc::channel(16);
    let out = provider
        .run_turn(req, ev_tx)
        .await
        .expect("turn must succeed");

    assert_eq!(
        out.model.as_deref(),
        Some("grok-4.6[effort=high,fast=true]")
    );
    assert_eq!(
        out.new_handle
            .as_ref()
            .and_then(|h| h.get("model"))
            .and_then(Value::as_str),
        Some("grok-4.6[effort=high,fast=true]")
    );
    let mut started_model = None;
    let mut saw_usage = false;
    while let Ok(ev) = ev_rx.try_recv() {
        match ev {
            ChatTurnEvent::TurnStarted { model, .. } => started_model = model,
            ChatTurnEvent::ContextUsageUpdated {
                used_tokens: 0,
                max_tokens: 1048576,
            } => saw_usage = true,
            _ => {}
        }
    }
    assert_eq!(
        started_model.as_deref(),
        Some("grok-4.6[effort=high,fast=true]")
    );
    assert!(
        saw_usage,
        "handshake observed_usage must be preserved across model switch"
    );
}

#[tokio::test]
async fn acp_resumed_session_set_model_unknown_session_returns_handle_expired() {
    let transport = Arc::new(ScriptedAcpTransport::new());
    transport.push_connection(move |_wd, mut rx, tx, _alive| async move {
        let init = rx.recv().await.expect("initialize");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": init["id"],
            "result": { "protocolVersion": 1 }
        }))
        .await
        .unwrap();

        let sload = rx.recv().await.expect("session/load");
        assert_eq!(sload["method"], "session/load");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": sload["id"],
            "result": {
                "sessionId": "cur_resumed_1",
                "models": { "currentModelId": "auto" }
            }
        }))
        .await
        .unwrap();

        let set_model = rx.recv().await.expect("session/set_config_option");
        assert_eq!(set_model["method"], "session/set_config_option");
        assert_eq!(set_model["params"]["configId"], "model");
        assert_eq!(set_model["params"]["value"], "grok-4.6");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": set_model["id"],
            "error": { "code": -32001, "message": "unknown session" }
        }))
        .await
        .unwrap();
    });

    let provider = AcpChatProvider::cursor_local_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    );
    let mut req = sample_turn_request("t_res_exp", 2, ChatAutonomyMode::ApprovalRequired);
    req.model = Some("grok-4.6[effort=high,fast=true]".to_string());
    req.existing_handle = Some(json!({
        "provider": "cursor_acp",
        "session_id": "cur_resumed_1",
        "cwd": "/tmp/wt-alpha",
        "has_mcp": false,
        "autonomy": "approval_required",
    }));
    let (ev_tx, _ev_rx) = mpsc::channel(16);
    let err = provider
        .run_turn(req, ev_tx)
        .await
        .expect_err("unknown session on resumed set_model must expire handle");

    match err {
        ChatProviderError::HandleExpired { reason } => {
            assert!(
                reason.contains("unknown session"),
                "unexpected reason: {reason}"
            );
        }
        other => panic!("expected HandleExpired, got {other:?}"),
    }
}

#[tokio::test]
async fn acp_set_model_preserves_original_rejection_and_classifies_internal_errors_retryable() {
    // 1. `session/set_model` fails with -32602 while `session/set_config_option` returns -32601:
    //    must preserve the original -32602 rejection message (non-retryable).
    let transport = Arc::new(ScriptedAcpTransport::new());
    transport.push_connection(move |_wd, mut rx, tx, _alive| async move {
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
                "sessionId": "agy_preserve_1",
                "configOptions": [{ "id": "model", "currentValue": "auto" }]
            }
        }))
        .await
        .unwrap();

        let set_model = rx.recv().await.expect("session/set_model");
        assert_eq!(set_model["method"], "session/set_model");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": set_model["id"],
            "error": { "code": -32602, "message": "Invalid model value: bad-slug" }
        }))
        .await
        .unwrap();

        let set_cfg = rx.recv().await.expect("session/set_config_option");
        assert_eq!(set_cfg["method"], "session/set_config_option");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": set_cfg["id"],
            "error": { "code": -32601, "message": "Method not found" }
        }))
        .await
        .unwrap();
    });

    let provider = AntigravityChatProvider::with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    );
    let mut req = sample_turn_request("t_preserve_err", 1, ChatAutonomyMode::ApprovalRequired);
    req.model = Some("bad-slug".to_string());
    let (ev_tx, _ev_rx) = mpsc::channel(16);
    let err = provider
        .run_turn(req, ev_tx)
        .await
        .expect_err("must fail with original -32602 rejection");
    match err {
        ChatProviderError::Unavailable { reason, retryable } => {
            assert!(!retryable);
            assert!(reason.contains("Invalid model value: bad-slug"));
            assert!(!reason.contains("Method not found"));
        }
        other => panic!("expected Unavailable(retryable=false), got {other:?}"),
    }

    // 2. Transient internal error (-32603) on `session/set_model` is classified retryable: true.
    let transport2 = Arc::new(ScriptedAcpTransport::new());
    transport2.push_connection(move |_wd, mut rx, tx, _alive| async move {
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
                "sessionId": "agy_int_1",
                "models": { "currentModelId": "auto" }
            }
        }))
        .await
        .unwrap();

        let set_model = rx.recv().await.expect("session/set_model");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": set_model["id"],
            "error": { "code": -32603, "message": "Internal server error" }
        }))
        .await
        .unwrap();
    });
    let provider2 = AntigravityChatProvider::with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport2) as Arc<dyn AcpChatTransport>,
    );
    let mut req2 = sample_turn_request("t_int_err", 1, ChatAutonomyMode::ApprovalRequired);
    req2.model = Some("gemini-4-neon-high".to_string());
    let (ev_tx2, _ev_rx2) = mpsc::channel(16);
    let err2 = provider2
        .run_turn(req2, ev_tx2)
        .await
        .expect_err("internal error must fail turn");
    match err2 {
        ChatProviderError::Unavailable { reason, retryable } => {
            assert!(retryable, "internal error should be retryable");
            assert!(reason.contains("`session/set_model` error"));
            assert!(reason.contains("Internal server error"));
        }
        other => panic!("expected Unavailable(retryable=true), got {other:?}"),
    }
}

#[test]
fn acp_set_model_error_classification_distinguishes_transient_auth_and_session_expiry() {
    // -32603 mentioning "model" is a transient internal error, never a permanent bad-model rejection.
    assert!(!is_acp_model_rejection_error(
        Some(-32603),
        "Model service temporarily unavailable"
    ));
    let transient = classify_acp_set_model_error(
        "cursor",
        "grok-4.6[effort=high]",
        true,
        Some(-32603),
        "Model service temporarily unavailable",
        &[],
    );
    assert!(matches!(
        transient,
        ChatProviderError::Unavailable {
            retryable: true,
            ..
        }
    ));

    // -32001 auth failure is NOT session expiration.
    assert!(!is_acp_set_model_session_expired_error(
        Some(-32001),
        "Authentication required: please log in"
    ));
    let auth_err = classify_acp_set_model_error(
        "cursor",
        "grok-4.6[effort=high]",
        true,
        Some(-32001),
        "Authentication required: please log in",
        &[],
    );
    assert!(matches!(
        auth_err,
        ChatProviderError::Unavailable {
            retryable: true,
            ..
        }
    ));

    // -32002 contextual message mentioning "model" AND "session not found" IS session expiration.
    assert!(is_acp_set_model_session_expired_error(
        Some(-32002),
        "Cannot set model: session not found"
    ));
    assert!(!is_acp_model_rejection_error(
        Some(-32002),
        "Cannot set model: session not found"
    ));
    let expired = classify_acp_set_model_error(
        "cursor",
        "grok-4.6[effort=high]",
        true,
        Some(-32002),
        "Cannot set model: session not found",
        &[],
    );
    assert!(matches!(expired, ChatProviderError::HandleExpired { .. }));
}

#[tokio::test]
async fn acp_plan_read_only_switches_to_plan_mode_and_declines_permissions_for_antigravity_and_cursor()
 {
    // 1. Antigravity ACP: advertises ["default", "accept-edits", "plan"], starts in "default".
    //    Under PlanReadOnly, must detach cwd & mcpServers, send session/set_mode("plan"),
    //    and decline session/request_permission with `declined_read_only`.
    let agy_transport = Arc::new(ScriptedAcpTransport::new());
    let agy_seen_wd = Arc::new(StdMutex::new(Option::<Option<PathBuf>>::None));
    let agy_seen_wd_c = Arc::clone(&agy_seen_wd);
    let agy_perm_outcome = Arc::new(StdMutex::new(Option::<Value>::None));
    let agy_perm_outcome_c = Arc::clone(&agy_perm_outcome);
    agy_transport.push_connection(move |wd, mut rx, tx, _alive| {
        let agy_seen_wd_c = Arc::clone(&agy_seen_wd_c);
        let agy_perm_outcome_c = Arc::clone(&agy_perm_outcome_c);
        async move {
            *agy_seen_wd_c.lock().unwrap() = Some(wd);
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
            assert_eq!(snew["params"]["mcpServers"], json!([]));
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": snew["id"],
                "result": {
                    "sessionId": "agy_plan_1",
                    "modes": {
                        "currentModeId": "default",
                        "availableModes": [
                            { "id": "default", "name": "Default" },
                            { "id": "accept-edits", "name": "Accept Edits" },
                            { "id": "plan", "name": "Plan" }
                        ]
                    }
                }
            }))
            .await
            .unwrap();

            let set_mode = rx.recv().await.expect("session/set_mode");
            assert_eq!(set_mode["method"], "session/set_mode");
            assert_eq!(set_mode["params"]["sessionId"], "agy_plan_1");
            assert_eq!(set_mode["params"]["modeId"], "plan");
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": set_mode["id"],
                "result": {}
            }))
            .await
            .unwrap();

            let prompt = rx.recv().await.expect("session/prompt");
            assert_eq!(prompt["method"], "session/prompt");
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": 901,
                "method": "session/request_permission",
                "params": {
                    "toolCall": { "kind": "edit", "title": "Write README.md", "locations": [{ "path": "README.md" }] },
                    "options": [
                        { "optionId": "allow_1", "kind": "allow_once" },
                        { "optionId": "reject_1", "kind": "reject_once" }
                    ]
                }
            }))
            .await
            .unwrap();
            let perm_reply = rx.recv().await.expect("permission reply");
            *agy_perm_outcome_c.lock().unwrap() = Some(perm_reply["result"]["outcome"].clone());

            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt["id"],
                "result": { "stopReason": "end_turn", "text": "Plan drafted read-only." }
            }))
            .await
            .unwrap();
        }
    });

    let agy = AcpChatProvider::antigravity_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&agy_transport) as Arc<dyn AcpChatTransport>,
    );
    let mut req = sample_turn_request("t_agy_plan", 1, ChatAutonomyMode::PlanReadOnly);
    req.working_directory = Some("/tmp/should-be-detached".to_string());
    req.mcp_bridge = Some(McpBridgeConfig {
        endpoint_url: "http://127.0.0.1:8080".to_string(),
        worker_token: RuntimeSecret::new("tok_plan_detached"),
        extra_env: std::collections::BTreeMap::new(),
        comms_room_scoped: false,
    });
    let (ev_tx, mut ev_rx) = mpsc::channel(16);
    let out = agy
        .run_turn(req, ev_tx)
        .await
        .expect("agy plan turn succeeds");
    assert_eq!(out.final_text.as_deref(), Some("Plan drafted read-only."));
    assert_eq!(*agy_seen_wd.lock().unwrap(), Some(None));
    assert_eq!(
        agy_perm_outcome.lock().unwrap().as_ref(),
        Some(&json!({ "outcome": "selected", "optionId": "reject_1" }))
    );
    let mut saw_declined_read_only = false;
    while let Ok(ev) = ev_rx.try_recv() {
        if let ChatTurnEvent::ApprovalResolved {
            approved: false,
            resolution,
            ..
        } = ev
            && resolution == "declined_read_only"
        {
            saw_declined_read_only = true;
        }
    }
    assert!(saw_declined_read_only);

    // 2. Cursor ACP: advertises ["agent", "plan", "ask"], starts in "agent".
    //    Tests session/set_mode(-32601) fallback to session/set_config_option(configId: "mode", value: "plan").
    let cur_transport = Arc::new(ScriptedAcpTransport::new());
    cur_transport.push_connection(move |wd, mut rx, tx, _alive| async move {
        assert!(wd.is_none(), "PlanReadOnly must detach working_directory");
        let init = rx.recv().await.expect("initialize");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": init["id"],
            "result": {
                "protocolVersion": 1,
                "authMethods": [{ "id": "cursor_login" }]
            }
        }))
        .await
        .unwrap();

        let auth = rx.recv().await.expect("authenticate");
        assert_eq!(auth["method"], "authenticate");
        assert_eq!(auth["params"]["methodId"], "cursor_login");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": auth["id"],
            "result": {}
        }))
        .await
        .unwrap();

        let snew = rx.recv().await.expect("session/new");
        assert_eq!(snew["params"]["mcpServers"], json!([]));
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": snew["id"],
            "result": {
                "sessionId": "cur_plan_1",
                "configOptions": [{
                    "id": "mode",
                    "currentValue": "agent",
                    "options": [
                        { "value": "agent" },
                        { "value": "plan" },
                        { "value": "ask" }
                    ]
                }]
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
            "error": { "code": -32601, "message": "Method not found" }
        }))
        .await
        .unwrap();

        let set_cfg = rx.recv().await.expect("session/set_config_option");
        assert_eq!(set_cfg["method"], "session/set_config_option");
        assert_eq!(set_cfg["params"]["configId"], "mode");
        assert_eq!(set_cfg["params"]["value"], "plan");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": set_cfg["id"],
            "result": {
                "configOptions": [{ "id": "mode", "currentValue": "plan" }]
            }
        }))
        .await
        .unwrap();

        let prompt = rx.recv().await.expect("session/prompt");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": prompt["id"],
            "result": { "stopReason": "end_turn", "text": "Cursor plan mode ready." }
        }))
        .await
        .unwrap();
    });

    let cur = AcpChatProvider::cursor_local_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&cur_transport) as Arc<dyn AcpChatTransport>,
    );
    let cur_req = sample_turn_request("t_cur_plan", 1, ChatAutonomyMode::PlanReadOnly);
    let (ev_tx2, _ev_rx2) = mpsc::channel(16);
    let cur_out = cur
        .run_turn(cur_req, ev_tx2)
        .await
        .expect("cursor plan turn succeeds");
    assert_eq!(
        cur_out.final_text.as_deref(),
        Some("Cursor plan mode ready.")
    );

    // 3. Non-fatal rejection of session/set_mode: turn still succeeds while declining permissions.
    let nf_transport = Arc::new(ScriptedAcpTransport::new());
    nf_transport.push_connection(move |_wd, mut rx, tx, _alive| async move {
        let init = rx.recv().await.expect("initialize");
        tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": { "protocolVersion": 1 } }))
            .await
            .unwrap();
        let snew = rx.recv().await.expect("session/new");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": snew["id"],
            "result": {
                "sessionId": "agy_nf_1",
                "modes": {
                    "currentModeId": "default",
                    "availableModes": [{ "id": "default" }, { "id": "plan" }]
                }
            }
        }))
        .await
        .unwrap();
        let set_mode = rx.recv().await.expect("session/set_mode");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": set_mode["id"],
            "error": { "code": -32000, "message": "mode switch temporarily unavailable" }
        }))
        .await
        .unwrap();
        let prompt = rx.recv().await.expect("session/prompt");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": prompt["id"],
            "result": { "stopReason": "end_turn", "text": "Fallback guardrails held." }
        }))
        .await
        .unwrap();
    });
    let agy_nf = AcpChatProvider::antigravity_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&nf_transport) as Arc<dyn AcpChatTransport>,
    );
    let nf_req = sample_turn_request("t_agy_nf", 1, ChatAutonomyMode::PlanReadOnly);
    let (ev_tx3, _ev_rx3) = mpsc::channel(16);
    let nf_out = agy_nf
        .run_turn(nf_req, ev_tx3)
        .await
        .expect("non-fatal set_mode rejection must not abort turn");
    assert_eq!(
        nf_out.final_text.as_deref(),
        Some("Fallback guardrails held.")
    );
}

#[tokio::test]
async fn acp_interactive_autonomy_steps_out_of_plan_mode_and_never_sets_accept_edits() {
    // 1. Antigravity starting in "plan" under AutoEdit/ApprovalRequired/FullAccess steps to "default",
    //    never "accept-edits".
    for mode in [
        ChatAutonomyMode::ApprovalRequired,
        ChatAutonomyMode::AutoEdit,
        ChatAutonomyMode::FullAccess,
    ] {
        let transport = Arc::new(ScriptedAcpTransport::new());
        transport.push_connection(move |_wd, mut rx, tx, _alive| async move {
            let init = rx.recv().await.expect("initialize");
            tx.send(
                json!({ "jsonrpc": "2.0", "id": init["id"], "result": { "protocolVersion": 1 } }),
            )
            .await
            .unwrap();
            let snew = rx.recv().await.expect("session/new");
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": snew["id"],
                "result": {
                    "sessionId": "agy_step_out",
                    "modes": {
                        "currentModeId": "plan",
                        "availableModes": [
                            { "id": "default" },
                            { "id": "accept-edits" },
                            { "id": "plan" }
                        ]
                    }
                }
            }))
            .await
            .unwrap();

            let set_mode = rx.recv().await.expect("session/set_mode");
            assert_eq!(set_mode["method"], "session/set_mode");
            assert_eq!(
                set_mode["params"]["modeId"], "default",
                "interactive autonomy must return to default, never accept-edits"
            );
            tx.send(json!({ "jsonrpc": "2.0", "id": set_mode["id"], "result": {} }))
                .await
                .unwrap();

            let prompt = rx.recv().await.expect("session/prompt");
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt["id"],
                "result": { "stopReason": "end_turn", "text": "Interactive ready" }
            }))
            .await
            .unwrap();
        });
        let agy = AcpChatProvider::antigravity_with_transport(
            AcpHarnessConfig::default(),
            Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
        );
        let req = sample_turn_request("t_step_agy", 1, mode);
        let (ev_tx, _ev_rx) = mpsc::channel(16);
        agy.run_turn(req, ev_tx).await.expect("turn succeeds");
    }

    // 2. Cursor starting in "plan" with ["agent", "plan", "ask"] steps back to "agent".
    let cur_transport = Arc::new(ScriptedAcpTransport::new());
    cur_transport.push_connection(move |_wd, mut rx, tx, _alive| async move {
        let init = rx.recv().await.expect("initialize");
        tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": { "protocolVersion": 1 } }))
            .await
            .unwrap();
        let snew = rx.recv().await.expect("session/new");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": snew["id"],
            "result": {
                "sessionId": "cur_step_out",
                "modes": {
                    "currentModeId": "plan",
                    "availableModes": [{ "id": "agent" }, { "id": "plan" }, { "id": "ask" }]
                }
            }
        }))
        .await
        .unwrap();
        let set_mode = rx.recv().await.expect("session/set_mode");
        assert_eq!(set_mode["method"], "session/set_mode");
        assert_eq!(set_mode["params"]["modeId"], "agent");
        tx.send(json!({ "jsonrpc": "2.0", "id": set_mode["id"], "result": {} }))
            .await
            .unwrap();
        let prompt = rx.recv().await.expect("session/prompt");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": prompt["id"],
            "result": { "stopReason": "end_turn", "text": "Cursor agent mode ready" }
        }))
        .await
        .unwrap();
    });
    let cur = AcpChatProvider::cursor_local_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&cur_transport) as Arc<dyn AcpChatTransport>,
    );
    let req = sample_turn_request("t_step_cur", 1, ChatAutonomyMode::ApprovalRequired);
    let (ev_tx, _ev_rx) = mpsc::channel(16);
    cur.run_turn(req, ev_tx)
        .await
        .expect("cursor turn succeeds");

    // 3. Antigravity starting in "accept-edits" under ApprovalRequired resets back to "default",
    //    and Cursor starting in "ask" under ApprovalRequired resets back to "agent".
    let agy_ae_transport = Arc::new(ScriptedAcpTransport::new());
    agy_ae_transport.push_connection(move |_wd, mut rx, tx, _alive| async move {
        let init = rx.recv().await.expect("initialize");
        tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": { "protocolVersion": 1 } }))
            .await
            .unwrap();
        let snew = rx.recv().await.expect("session/new");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": snew["id"],
            "result": {
                "sessionId": "agy_reset_ae",
                "modes": {
                    "currentModeId": "accept-edits",
                    "availableModes": [
                        { "id": "default" },
                        { "id": "accept-edits" },
                        { "id": "plan" }
                    ]
                }
            }
        }))
        .await
        .unwrap();
        let set_mode = rx.recv().await.expect("session/set_mode");
        assert_eq!(set_mode["method"], "session/set_mode");
        assert_eq!(set_mode["params"]["modeId"], "default");
        tx.send(json!({ "jsonrpc": "2.0", "id": set_mode["id"], "result": {} }))
            .await
            .unwrap();
        let prompt = rx.recv().await.expect("session/prompt");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": prompt["id"],
            "result": { "stopReason": "end_turn", "text": "Reset from accept-edits" }
        }))
        .await
        .unwrap();
    });
    let agy_ae = AcpChatProvider::antigravity_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&agy_ae_transport) as Arc<dyn AcpChatTransport>,
    );
    let (ev_tx_ae, _ev_rx_ae) = mpsc::channel(16);
    agy_ae
        .run_turn(
            sample_turn_request("t_reset_ae", 1, ChatAutonomyMode::ApprovalRequired),
            ev_tx_ae,
        )
        .await
        .expect("agy reset from accept-edits succeeds");

    let cur_ask_transport = Arc::new(ScriptedAcpTransport::new());
    cur_ask_transport.push_connection(move |_wd, mut rx, tx, _alive| async move {
        let init = rx.recv().await.expect("initialize");
        tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": { "protocolVersion": 1 } }))
            .await
            .unwrap();
        let snew = rx.recv().await.expect("session/new");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": snew["id"],
            "result": {
                "sessionId": "cur_reset_ask",
                "modes": {
                    "currentModeId": "ask",
                    "availableModes": [{ "id": "agent" }, { "id": "plan" }, { "id": "ask" }]
                }
            }
        }))
        .await
        .unwrap();
        let set_mode = rx.recv().await.expect("session/set_mode");
        assert_eq!(set_mode["method"], "session/set_mode");
        assert_eq!(set_mode["params"]["modeId"], "agent");
        tx.send(json!({ "jsonrpc": "2.0", "id": set_mode["id"], "result": {} }))
            .await
            .unwrap();
        let prompt = rx.recv().await.expect("session/prompt");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": prompt["id"],
            "result": { "stopReason": "end_turn", "text": "Reset from ask" }
        }))
        .await
        .unwrap();
    });
    let cur_ask = AcpChatProvider::cursor_local_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&cur_ask_transport) as Arc<dyn AcpChatTransport>,
    );
    let (ev_tx_ask, _ev_rx_ask) = mpsc::channel(16);
    cur_ask
        .run_turn(
            sample_turn_request("t_reset_ask", 1, ChatAutonomyMode::ApprovalRequired),
            ev_tx_ask,
        )
        .await
        .expect("cursor reset from ask succeeds");
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn std_acp_chat_transport_connect_with_sandbox_sets_os_sandbox_active_appropriately() {
    let supported = matches!(
        super::super::super::os_sandbox::probe_os_sandbox(),
        super::super::super::os_sandbox::OsSandboxProbeStatus::Supported { .. }
    );
    let ws = tempfile::tempdir().expect("ws tempdir");

    // 1. WorkspaceWrite with inherit_user_home=false -> active iff Landlock is supported.
    let cfg_confined = AcpHarnessConfig {
        binary: "/bin/sh".to_string(),
        args: vec!["-c".to_string(), "sleep 30".to_string()],
        inherit_user_home: false,
        ..AcpHarnessConfig::default()
    };
    let transport_confined = StdAcpChatTransport::new(cfg_confined);
    let (mut conn_ws, _) = transport_confined
        .connect_with_sandbox(Some(ws.path()), false, AcpOsSandboxMode::WorkspaceWrite)
        .await
        .expect("spawn WorkspaceWrite");
    assert_eq!(conn_ws.os_sandbox_active(), supported);
    conn_ws.terminate().await;

    // 2. Disabled (FullAccess) -> never active.
    let (mut conn_disabled, _) = transport_confined
        .connect_with_sandbox(Some(ws.path()), false, AcpOsSandboxMode::Disabled)
        .await
        .expect("spawn Disabled");
    assert!(!conn_disabled.os_sandbox_active());
    conn_disabled.terminate().await;

    // 3. WorkspaceWrite with inherit_user_home=true -> never active.
    let cfg_inherit = AcpHarnessConfig {
        binary: "/bin/sh".to_string(),
        args: vec!["-c".to_string(), "sleep 30".to_string()],
        inherit_user_home: true,
        ..AcpHarnessConfig::default()
    };
    let transport_inherit = StdAcpChatTransport::new(cfg_inherit);
    let (mut conn_inherit, _) = transport_inherit
        .connect_with_sandbox(Some(ws.path()), false, AcpOsSandboxMode::WorkspaceWrite)
        .await
        .expect("spawn inherit_user_home");
    assert!(!conn_inherit.os_sandbox_active());
    conn_inherit.terminate().await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn std_acp_chat_transport_connect_with_sandbox_fails_closed_on_landlock_prepare_error() {
    let cfg_confined = AcpHarnessConfig {
        binary: "/bin/sh".to_string(),
        args: vec!["-c".to_string(), "sleep 30".to_string()],
        inherit_user_home: false,
        ..AcpHarnessConfig::default()
    };
    let transport_confined = StdAcpChatTransport::new(cfg_confined);
    let err = match transport_confined
        .connect_with_sandbox(
            Some(Path::new("/")),
            false,
            AcpOsSandboxMode::WorkspaceWrite,
        )
        .await
    {
        Ok((mut conn, _)) => {
            conn.terminate().await;
            panic!(
                "WorkspaceWrite sandbox preparation with `/` must fail closed and refuse to spawn"
            );
        }
        Err(err) => err,
    };
    match err {
        ChatProviderError::Unavailable { reason, retryable } => {
            assert!(
                !retryable,
                "sandbox preparation failure must not be retryable"
            );
            assert!(
                reason.contains("Linux Landlock workspace sandbox"),
                "unexpected failure reason: {reason}"
            );
        }
        other => panic!("expected ChatProviderError::Unavailable, got {other:?}"),
    }
}

#[tokio::test]
async fn acp_provider_passes_expected_os_sandbox_mode_per_autonomy() {
    let cases = [
        (ChatAutonomyMode::FullAccess, AcpOsSandboxMode::Disabled),
        (
            ChatAutonomyMode::PlanReadOnly,
            AcpOsSandboxMode::WorkspaceWrite,
        ),
        (
            ChatAutonomyMode::ApprovalRequired,
            AcpOsSandboxMode::WorkspaceWrite,
        ),
        (ChatAutonomyMode::AutoEdit, AcpOsSandboxMode::WorkspaceWrite),
        (
            ChatAutonomyMode::AutoApprove,
            AcpOsSandboxMode::WorkspaceWrite,
        ),
    ];

    let transport = Arc::new(ScriptedAcpTransport::new());
    for idx in 0..cases.len() {
        transport.push_connection(move |_wd, mut rx, tx, _alive| async move {
            let init = rx.recv().await.unwrap();
            tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
                .await
                .unwrap();
            let snew = rx.recv().await.unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": snew["id"],
                "result": { "sessionId": format!("acp_mode_sess_{idx}") }
            }))
            .await
            .unwrap();
            let prompt = rx.recv().await.unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt["id"],
                "result": { "stopReason": "end_turn", "text": "ok" }
            }))
            .await
            .unwrap();
            let _ = rx.recv().await;
        });
    }

    let provider = AcpChatProvider::antigravity_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    );

    for (idx, (autonomy, _expected)) in cases.iter().enumerate() {
        let mut req = sample_turn_request(&format!("t_mode_{idx}"), (idx + 1) as i64, *autonomy);
        req.session_id = ChatSessionId::new(format!("chat_mode_{idx}")).unwrap();
        let (ev_tx, _ev_rx) = mpsc::channel(16);
        provider.run_turn(req, ev_tx).await.expect("turn ok");
    }

    let expected_modes: Vec<AcpOsSandboxMode> = cases.iter().map(|(_, m)| *m).collect();
    assert_eq!(transport.connect_sandbox_modes(), expected_modes);
}
