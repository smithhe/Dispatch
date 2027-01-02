use super::super::*;
use super::helpers::{ScriptedAcpTransport, sample_turn_request};

#[tokio::test]
async fn acp_warm_mcp_pool_reuses_single_process_rotates_token_file_and_wipes_between_turns() {
    for runtime in [RuntimeKind::Antigravity, RuntimeKind::CursorCloud] {
        let transport = Arc::new(ScriptedAcpTransport::new());
        let token_path_slot: Arc<StdMutex<Option<PathBuf>>> = Arc::new(StdMutex::new(None));
        let observed_tokens: Arc<StdMutex<Vec<String>>> = Arc::new(StdMutex::new(Vec::new()));
        let token_path_c = Arc::clone(&token_path_slot);
        let observed_c = Arc::clone(&observed_tokens);

        transport.push_connection(move |_wd, mut rx, tx, _alive| {
            let token_path_slot = Arc::clone(&token_path_c);
            let observed_tokens = Arc::clone(&observed_c);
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
                assert_eq!(snew["method"], "session/new");
                let mcp_env = snew["params"]["mcpServers"][0]["env"]
                    .as_array()
                    .expect("mcpServers[0].env");
                assert!(
                    !mcp_env.iter().any(|e| e["name"] == "DISPATCH_WORKER_TOKEN"),
                    "static DISPATCH_WORKER_TOKEN must not be set on ACP mcpServers"
                );
                let tf_path = PathBuf::from(
                    mcp_env
                        .iter()
                        .find(|e| e["name"] == "DISPATCH_WORKER_TOKEN_FILE")
                        .and_then(|e| e["value"].as_str())
                        .expect("DISPATCH_WORKER_TOKEN_FILE must be set"),
                );
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt as _;
                    let dir_mode = std::fs::symlink_metadata(tf_path.parent().unwrap())
                        .unwrap()
                        .permissions()
                        .mode()
                        & 0o777;
                    let file_mode = std::fs::symlink_metadata(&tf_path)
                        .unwrap()
                        .permissions()
                        .mode()
                        & 0o777;
                    assert_eq!(dir_mode, 0o700, "token directory must be 0700");
                    assert_eq!(file_mode, 0o600, "token file must be 0600");
                }
                *token_path_slot.lock().unwrap() = Some(tf_path.clone());
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": snew["id"],
                    "result": { "sessionId": "acp_warm_mcp_1" }
                }))
                .await
                .unwrap();

                let prompt1 = rx.recv().await.expect("prompt 1");
                assert_eq!(prompt1["method"], "session/prompt");
                observed_tokens
                    .lock()
                    .unwrap()
                    .push(std::fs::read_to_string(&tf_path).expect("read tok_1"));
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": prompt1["id"],
                    "result": { "stopReason": "end_turn", "text": "Turn 1 warm ok" }
                }))
                .await
                .unwrap();

                let prompt2 = rx.recv().await.expect("prompt 2 on same pooled process");
                assert_eq!(prompt2["method"], "session/prompt");
                observed_tokens
                    .lock()
                    .unwrap()
                    .push(std::fs::read_to_string(&tf_path).expect("read tok_2"));
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": prompt2["id"],
                    "result": { "stopReason": "end_turn", "text": "Turn 2 warm ok" }
                }))
                .await
                .unwrap();

                let _ = rx.recv().await;
            }
        });

        let provider = AcpChatProvider::with_transport(
            runtime,
            AcpHarnessConfig::default(),
            Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
        );

        let mut req1 = sample_turn_request("t_warm_1", 1, ChatAutonomyMode::ApprovalRequired);
        let mut bridge1 =
            McpBridgeConfig::new("http://127.0.0.1:8080", RuntimeSecret::new("dsp_wrk_tok_1"));
        bridge1
            .extra_env
            .insert("DISPATCH_CHAT_SESSION_ID".to_string(), "chat_1".to_string());
        bridge1
            .extra_env
            .insert("DISPATCH_CHAT_TURN_ID".to_string(), "t_warm_1".to_string());
        req1.mcp_bridge = Some(bridge1);
        let (tx1, mut rx1) = mpsc::channel(16);
        let out1 = provider.run_turn(req1.clone(), tx1).await.expect("turn 1");
        assert_eq!(out1.final_text.as_deref(), Some("Turn 1 warm ok"));
        let mut resumed1 = true;
        while let Ok(ev) = rx1.try_recv() {
            if let ChatTurnEvent::TurnStarted {
                resumed_session, ..
            } = ev
            {
                resumed1 = resumed_session;
            }
        }
        assert!(!resumed1);

        let tf_path = token_path_slot.lock().unwrap().clone().expect("token path");
        assert_eq!(
            std::fs::read(&tf_path).expect("idle token file"),
            b"",
            "token file must be wiped to 0 bytes between turns"
        );
        assert_eq!(transport.terminated_flags(), vec![false]);

        let mut req2 = sample_turn_request("t_warm_2", 2, ChatAutonomyMode::ApprovalRequired);
        req2.existing_handle = out1.new_handle.clone();
        let mut bridge2 =
            McpBridgeConfig::new("http://127.0.0.1:8080", RuntimeSecret::new("dsp_wrk_tok_2"));
        bridge2
            .extra_env
            .insert("DISPATCH_CHAT_SESSION_ID".to_string(), "chat_1".to_string());
        bridge2
            .extra_env
            .insert("DISPATCH_CHAT_TURN_ID".to_string(), "t_warm_2".to_string());
        req2.mcp_bridge = Some(bridge2);
        let (tx2, mut rx2) = mpsc::channel(16);
        let out2 = provider.run_turn(req2, tx2).await.expect("turn 2");
        assert_eq!(out2.final_text.as_deref(), Some("Turn 2 warm ok"));
        let mut resumed2 = false;
        while let Ok(ev) = rx2.try_recv() {
            if let ChatTurnEvent::TurnStarted {
                resumed_session, ..
            } = ev
            {
                resumed2 = resumed_session;
            }
        }
        assert!(resumed2, "turn 2 must report resumed_session == true");
        assert_eq!(
            transport.connect_cwds().len(),
            1,
            "both MCP-attached turns must share 1 single connect() call"
        );
        assert_eq!(
            *observed_tokens.lock().unwrap(),
            vec!["dsp_wrk_tok_1".to_string(), "dsp_wrk_tok_2".to_string()]
        );
        assert_eq!(
            std::fs::read(&tf_path).expect("idle token file after turn 2"),
            b""
        );
    }
}

#[tokio::test]
async fn acp_warm_mcp_pool_wipes_token_file_and_removes_dir_on_error_and_interrupt() {
    // 1. Prompt error wipes token file, terminates connection, and removes temp dir on drop.
    {
        let transport = Arc::new(ScriptedAcpTransport::new());
        let token_path_slot: Arc<StdMutex<Option<PathBuf>>> = Arc::new(StdMutex::new(None));
        let tp = Arc::clone(&token_path_slot);
        transport.push_connection(move |_wd, mut rx, tx, _alive| {
            let tp = Arc::clone(&tp);
            async move {
                let init = rx.recv().await.unwrap();
                tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
                    .await
                    .unwrap();
                let snew = rx.recv().await.unwrap();
                let tf = PathBuf::from(
                    snew["params"]["mcpServers"][0]["env"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .find(|e| e["name"] == "DISPATCH_WORKER_TOKEN_FILE")
                        .unwrap()["value"]
                        .as_str()
                        .unwrap(),
                );
                assert_eq!(std::fs::read_to_string(&tf).unwrap(), "dsp_wrk_err_tok");
                *tp.lock().unwrap() = Some(tf);
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": snew["id"],
                    "result": { "sessionId": "acp_err_mcp" }
                }))
                .await
                .unwrap();
                let prompt = rx.recv().await.unwrap();
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": prompt["id"],
                    "error": { "code": -32000, "message": "upstream failure" }
                }))
                .await
                .unwrap();
            }
        });

        let provider = AcpChatProvider::antigravity_with_transport(
            AcpHarnessConfig::default(),
            Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
        );
        let mut req = sample_turn_request("t_mcp_err", 1, ChatAutonomyMode::ApprovalRequired);
        req.mcp_bridge = Some(McpBridgeConfig::new(
            "http://127.0.0.1:8080",
            RuntimeSecret::new("dsp_wrk_err_tok"),
        ));
        let (ev_tx, _ev_rx) = mpsc::channel(8);
        assert!(provider.run_turn(req, ev_tx).await.is_err());
        assert_eq!(transport.terminated_flags(), vec![true]);
        let tf = token_path_slot.lock().unwrap().clone().unwrap();
        assert!(
            !tf.exists() && !tf.parent().unwrap().exists(),
            "error exit must wipe token file and remove temp dir"
        );
    }

    // 2. Owner interrupt wipes token file immediately, terminates connection, and removes temp dir.
    {
        let transport = Arc::new(ScriptedAcpTransport::new());
        let token_path_slot: Arc<StdMutex<Option<PathBuf>>> = Arc::new(StdMutex::new(None));
        let tp = Arc::clone(&token_path_slot);
        let prompt_started = Arc::new(tokio::sync::Notify::new());
        let ps = Arc::clone(&prompt_started);

        transport.push_connection(move |_wd, mut rx, tx, _alive| {
            let tp = Arc::clone(&tp);
            let ps = Arc::clone(&ps);
            async move {
                let init = rx.recv().await.unwrap();
                tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
                    .await
                    .unwrap();
                let snew = rx.recv().await.unwrap();
                let tf = PathBuf::from(
                    snew["params"]["mcpServers"][0]["env"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .find(|e| e["name"] == "DISPATCH_WORKER_TOKEN_FILE")
                        .unwrap()["value"]
                        .as_str()
                        .unwrap(),
                );
                assert_eq!(std::fs::read_to_string(&tf).unwrap(), "dsp_wrk_int_tok");
                *tp.lock().unwrap() = Some(tf);
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": snew["id"],
                    "result": { "sessionId": "acp_int_mcp" }
                }))
                .await
                .unwrap();
                let prompt = rx.recv().await.unwrap();
                ps.notify_one();
                if let Some(cancel) = rx.recv().await
                    && cancel["method"] == "session/cancel"
                {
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

        let provider = Arc::new(AcpChatProvider::antigravity_with_transport(
            AcpHarnessConfig::default(),
            Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
        ));
        let mut req = sample_turn_request("t_mcp_int", 1, ChatAutonomyMode::ApprovalRequired);
        req.mcp_bridge = Some(McpBridgeConfig::new(
            "http://127.0.0.1:8080",
            RuntimeSecret::new("dsp_wrk_int_tok"),
        ));
        let sid = req.session_id.clone();
        let tid = req.turn_id.clone();
        let (ev_tx, _ev_rx) = mpsc::channel(8);
        let p_run = Arc::clone(&provider);
        let run_task = tokio::spawn(async move { p_run.run_turn(req, ev_tx).await });

        prompt_started.notified().await;
        provider
            .interrupt_turn(&sid, &tid, "owner stopped")
            .await
            .unwrap();
        let err = run_task.await.unwrap().expect_err("must interrupt");
        assert!(matches!(err, ChatProviderError::Interrupted { .. }));
        assert_eq!(transport.terminated_flags(), vec![true]);
        let tf = token_path_slot.lock().unwrap().clone().unwrap();
        assert!(
            !tf.exists() && !tf.parent().unwrap().exists(),
            "interrupt exit must wipe token file and remove temp dir"
        );
    }
}

#[tokio::test]
async fn acp_warm_mcp_pool_evicts_and_respawns_on_cwd_autonomy_mcp_or_extra_env_change() {
    let transport = Arc::new(ScriptedAcpTransport::new());
    let captured_token_dirs: Arc<StdMutex<Vec<Option<PathBuf>>>> =
        Arc::new(StdMutex::new(Vec::new()));

    for idx in 1..=6 {
        let dirs = Arc::clone(&captured_token_dirs);
        transport.push_connection(move |_wd, mut rx, tx, _alive| {
            let dirs = Arc::clone(&dirs);
            async move {
                let init = rx.recv().await.unwrap();
                tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
                    .await
                    .unwrap();
                let sframe = rx.recv().await.unwrap();
                let tf_dir = sframe["params"]["mcpServers"]
                    .as_array()
                    .and_then(|arr| arr.first())
                    .and_then(|s| s["env"].as_array())
                    .and_then(|env| {
                        env.iter()
                            .find(|e| e["name"] == "DISPATCH_WORKER_TOKEN_FILE")
                            .and_then(|e| e["value"].as_str())
                    })
                    .and_then(|p| Path::new(p).parent().map(Path::to_path_buf));
                dirs.lock().unwrap().push(tf_dir);
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": sframe["id"],
                    "result": { "sessionId": format!("acp_evict_{idx}") }
                }))
                .await
                .unwrap();
                let prompt = rx.recv().await.unwrap();
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": prompt["id"],
                    "result": { "stopReason": "end_turn", "text": format!("reply {idx}") }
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

    let make_chat_bridge = |tok: &str, scope_id: &str| {
        let mut b = McpBridgeConfig::new("http://127.0.0.1:8080", RuntimeSecret::new(tok));
        b.extra_env
            .insert("DISPATCH_CHAT_SESSION_ID".to_string(), scope_id.to_string());
        b
    };

    // 1. Baseline MCP-attached turn (cwd=/tmp/wt-alpha, ApprovalRequired, chat_scope_1).
    let mut req1 = sample_turn_request("t_ev_1", 1, ChatAutonomyMode::ApprovalRequired);
    req1.mcp_bridge = Some(make_chat_bridge("dsp_wrk_ev_1", "chat_scope_1"));
    let (tx, _rx) = mpsc::channel(8);
    let out1 = provider.run_turn(req1, tx).await.unwrap();
    let dir1 = captured_token_dirs.lock().unwrap()[0].clone().unwrap();
    assert!(dir1.exists());

    // 2. Change `extra_env` (`DISPATCH_CHAT_SESSION_ID`: chat_scope_1 -> chat_scope_2) => evict + respawn!
    let mut req2 = sample_turn_request("t_ev_2", 2, ChatAutonomyMode::ApprovalRequired);
    req2.existing_handle = out1.new_handle.clone();
    req2.mcp_bridge = Some(make_chat_bridge("dsp_wrk_ev_2", "chat_scope_2"));
    let (tx, _rx) = mpsc::channel(8);
    let out2 = provider.run_turn(req2, tx).await.unwrap();
    assert_eq!(transport.connect_cwds().len(), 2);
    assert!(transport.terminated_flags()[0]);
    assert!(
        !dir1.exists(),
        "evicted session 1 token dir must be removed"
    );

    // 3. Change `working_directory` => evict + respawn!
    let mut req3 = sample_turn_request("t_ev_3", 3, ChatAutonomyMode::ApprovalRequired);
    req3.existing_handle = out2.new_handle.clone();
    req3.working_directory = Some("/tmp/wt-beta".to_string());
    req3.mcp_bridge = Some(make_chat_bridge("dsp_wrk_ev_3", "chat_scope_2"));
    let (tx, _rx) = mpsc::channel(8);
    let out3 = provider.run_turn(req3, tx).await.unwrap();
    assert_eq!(transport.connect_cwds().len(), 3);
    assert!(transport.terminated_flags()[1]);

    // 4. Change `effective_autonomy` (ApprovalRequired -> AutoEdit) => evict + respawn!
    let mut req4 = sample_turn_request("t_ev_4", 4, ChatAutonomyMode::AutoEdit);
    req4.existing_handle = out3.new_handle.clone();
    req4.working_directory = Some("/tmp/wt-beta".to_string());
    req4.mcp_bridge = Some(make_chat_bridge("dsp_wrk_ev_4", "chat_scope_2"));
    let (tx, _rx) = mpsc::channel(8);
    let out4 = provider.run_turn(req4, tx).await.unwrap();
    assert_eq!(transport.connect_cwds().len(), 4);
    assert!(transport.terminated_flags()[2]);

    // 5. Change `has_mcp` (Some -> None) => evict + respawn!
    let mut req5 = sample_turn_request("t_ev_5", 5, ChatAutonomyMode::AutoEdit);
    req5.existing_handle = out4.new_handle.clone();
    req5.working_directory = Some("/tmp/wt-beta".to_string());
    req5.mcp_bridge = None;
    let (tx, _rx) = mpsc::channel(8);
    let out5 = provider.run_turn(req5, tx).await.unwrap();
    assert_eq!(transport.connect_cwds().len(), 5);
    assert!(transport.terminated_flags()[3]);

    // 6. Change `has_mcp` (None -> Some) => evict + respawn!
    let mut req6 = sample_turn_request("t_ev_6", 6, ChatAutonomyMode::AutoEdit);
    req6.existing_handle = out5.new_handle.clone();
    req6.working_directory = Some("/tmp/wt-beta".to_string());
    req6.mcp_bridge = Some(make_chat_bridge("dsp_wrk_ev_6", "chat_scope_2"));
    let (tx, _rx) = mpsc::channel(8);
    let _out6 = provider.run_turn(req6, tx).await.unwrap();
    assert_eq!(transport.connect_cwds().len(), 6);
    assert!(transport.terminated_flags()[4]);
    assert!(!transport.terminated_flags()[5]);
}

#[tokio::test]
async fn acp_warm_mcp_pool_falls_back_to_cold_session_load_with_fresh_token_file_after_process_death()
 {
    let transport = Arc::new(ScriptedAcpTransport::new());
    let conn1_alive_slot: Arc<StdMutex<Option<Arc<AtomicBool>>>> = Arc::new(StdMutex::new(None));
    let token_paths: Arc<StdMutex<Vec<PathBuf>>> = Arc::new(StdMutex::new(Vec::new()));

    let alive_c = Arc::clone(&conn1_alive_slot);
    let tp1 = Arc::clone(&token_paths);
    transport.push_connection(move |_wd, mut rx, tx, alive| {
        let alive_c = Arc::clone(&alive_c);
        let tp1 = Arc::clone(&tp1);
        async move {
            *alive_c.lock().unwrap() = Some(Arc::clone(&alive));
            let init = rx.recv().await.unwrap();
            tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
                .await
                .unwrap();
            let snew = rx.recv().await.unwrap();
            let tf = PathBuf::from(
                snew["params"]["mcpServers"][0]["env"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|e| e["name"] == "DISPATCH_WORKER_TOKEN_FILE")
                    .unwrap()["value"]
                    .as_str()
                    .unwrap(),
            );
            assert_eq!(std::fs::read_to_string(&tf).unwrap(), "dsp_wrk_die_1");
            tp1.lock().unwrap().push(tf);
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": snew["id"],
                "result": { "sessionId": "acp_die_sess" }
            }))
            .await
            .unwrap();
            let prompt = rx.recv().await.unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt["id"],
                "result": { "stopReason": "end_turn", "text": "Before crash" }
            }))
            .await
            .unwrap();
            let _ = rx.recv().await;
        }
    });

    let tp2 = Arc::clone(&token_paths);
    transport.push_connection(move |_wd, mut rx, tx, _alive| {
        let tp2 = Arc::clone(&tp2);
        async move {
            let init = rx.recv().await.unwrap();
            tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
                .await
                .unwrap();
            let sload = rx.recv().await.unwrap();
            assert_eq!(sload["method"], "session/load");
            assert_eq!(sload["params"]["sessionId"], "acp_die_sess");
            let tf = PathBuf::from(
                sload["params"]["mcpServers"][0]["env"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|e| e["name"] == "DISPATCH_WORKER_TOKEN_FILE")
                    .unwrap()["value"]
                    .as_str()
                    .unwrap(),
            );
            assert_eq!(std::fs::read_to_string(&tf).unwrap(), "dsp_wrk_die_2");
            tp2.lock().unwrap().push(tf);
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": sload["id"],
                "result": { "sessionId": "acp_die_sess" }
            }))
            .await
            .unwrap();
            let prompt = rx.recv().await.unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt["id"],
                "result": { "stopReason": "end_turn", "text": "Recovered via session/load" }
            }))
            .await
            .unwrap();
            let _ = rx.recv().await;
        }
    });

    let provider = AcpChatProvider::antigravity_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    );

    let mut req1 = sample_turn_request("t_die_1", 1, ChatAutonomyMode::ApprovalRequired);
    req1.mcp_bridge = Some(McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("dsp_wrk_die_1"),
    ));
    let (tx1, _rx1) = mpsc::channel(8);
    let out1 = provider.run_turn(req1, tx1).await.unwrap();

    // Simulate unexpected child process exit between turns.
    conn1_alive_slot
        .lock()
        .unwrap()
        .as_ref()
        .unwrap()
        .store(false, Ordering::SeqCst);

    let mut req2 = sample_turn_request("t_die_2", 2, ChatAutonomyMode::ApprovalRequired);
    req2.existing_handle = out1.new_handle;
    req2.mcp_bridge = Some(McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("dsp_wrk_die_2"),
    ));
    let (tx2, mut rx2) = mpsc::channel(8);
    let out2 = provider.run_turn(req2, tx2).await.unwrap();
    assert_eq!(
        out2.final_text.as_deref(),
        Some("Recovered via session/load")
    );
    assert_eq!(transport.connect_cwds().len(), 2);

    let paths = token_paths.lock().unwrap().clone();
    assert_eq!(paths.len(), 2);
    assert_ne!(
        paths[0], paths[1],
        "cold respawn must create a fresh token file path"
    );
    assert!(
        !paths[0].parent().unwrap().exists(),
        "dead pooled session's token dir must be cleaned up"
    );
    assert_eq!(std::fs::read(&paths[1]).unwrap(), b"");

    let mut saw_resumed = false;
    while let Ok(ev) = rx2.try_recv() {
        if let ChatTurnEvent::TurnStarted {
            resumed_session: true,
            ..
        } = ev
        {
            saw_resumed = true;
        }
    }
    assert!(saw_resumed);
}

#[tokio::test]
async fn acp_warm_mcp_pool_evict_session_and_provider_drop_terminate_and_remove_token_dirs() {
    let transport = Arc::new(ScriptedAcpTransport::new());
    let token_dirs: Arc<StdMutex<Vec<PathBuf>>> = Arc::new(StdMutex::new(Vec::new()));

    for idx in 1..=2 {
        let dirs = Arc::clone(&token_dirs);
        transport.push_connection(move |_wd, mut rx, tx, _alive| {
            let dirs = Arc::clone(&dirs);
            async move {
                let init = rx.recv().await.unwrap();
                tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
                    .await
                    .unwrap();
                let snew = rx.recv().await.unwrap();
                let tf = PathBuf::from(
                    snew["params"]["mcpServers"][0]["env"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .find(|e| e["name"] == "DISPATCH_WORKER_TOKEN_FILE")
                        .unwrap()["value"]
                        .as_str()
                        .unwrap(),
                );
                dirs.lock()
                    .unwrap()
                    .push(tf.parent().unwrap().to_path_buf());
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": snew["id"],
                    "result": { "sessionId": format!("acp_drop_sess_{idx}") }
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
            }
        });
    }

    let provider = AcpChatProvider::antigravity_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    );

    let mut req1 = sample_turn_request("t_evict_1", 1, ChatAutonomyMode::ApprovalRequired);
    req1.session_id = ChatSessionId::new("chat_evict_a").unwrap();
    req1.mcp_bridge = Some(McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("dsp_wrk_evict_a"),
    ));
    let (tx1, _rx1) = mpsc::channel(8);
    provider.run_turn(req1.clone(), tx1).await.unwrap();

    let mut req2 = sample_turn_request("t_evict_2", 1, ChatAutonomyMode::ApprovalRequired);
    req2.session_id = ChatSessionId::new("chat_evict_b").unwrap();
    req2.mcp_bridge = Some(McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("dsp_wrk_evict_b"),
    ));
    let (tx2, _rx2) = mpsc::channel(8);
    provider.run_turn(req2, tx2).await.unwrap();

    let dirs = token_dirs.lock().unwrap().clone();
    assert_eq!(dirs.len(), 2);
    assert!(dirs[0].exists());
    assert!(dirs[1].exists());

    // `evict_session` terminates session A and deletes its token directory from disk.
    provider.evict_session(&req1.org_id, &req1.session_id).await;
    assert_eq!(transport.terminated_flags(), vec![true, false]);
    assert!(
        !dirs[0].exists(),
        "evict_session must remove session A token directory"
    );
    assert!(dirs[1].exists());

    // Dropping the provider removes remaining pooled session B's token directory from disk.
    drop(provider);
    assert!(
        !dirs[1].exists(),
        "dropping AcpChatProvider must remove pooled session B token directory"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn acp_warm_mcp_pool_fails_closed_and_terminates_when_token_clear_fails() {
    use std::os::unix::fs::PermissionsExt as _;

    let transport = Arc::new(ScriptedAcpTransport::new());
    let token_dir_slot: Arc<StdMutex<Option<PathBuf>>> = Arc::new(StdMutex::new(None));
    let td = Arc::clone(&token_dir_slot);

    transport.push_connection(move |_wd, mut rx, tx, _alive| {
        let td = Arc::clone(&td);
        async move {
            let init = rx.recv().await.unwrap();
            tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
                .await
                .unwrap();
            let snew = rx.recv().await.unwrap();
            let tf = PathBuf::from(
                snew["params"]["mcpServers"][0]["env"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|e| e["name"] == "DISPATCH_WORKER_TOKEN_FILE")
                    .unwrap()["value"]
                    .as_str()
                    .unwrap(),
            );
            let dir = tf.parent().unwrap().to_path_buf();
            *td.lock().unwrap() = Some(dir.clone());
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": snew["id"],
                "result": { "sessionId": "acp_clear_fail" }
            }))
            .await
            .unwrap();

            let prompt = rx.recv().await.unwrap();
            // Make the token directory read-only (`0o500`) mid-turn so both atomic rename
            // replacement AND `remove_file` fail when `clear_and_disarm` runs on turn end.
            std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o500))
                .expect("chmod 0o500 token dir");
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt["id"],
                "result": { "stopReason": "end_turn", "text": "completed with unwritable dir" }
            }))
            .await
            .unwrap();
            let _ = rx.recv().await;
        }
    });

    let provider = AcpChatProvider::antigravity_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    );

    let mut req = sample_turn_request("t_clear_fail", 1, ChatAutonomyMode::ApprovalRequired);
    req.mcp_bridge = Some(McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("dsp_wrk_clear_fail"),
    ));
    let (tx, _rx) = mpsc::channel(8);
    let out = provider
        .run_turn(req, tx)
        .await
        .expect("turn output still returns cleanly");
    assert_eq!(
        out.final_text.as_deref(),
        Some("completed with unwritable dir")
    );

    // Restore `0o700` and remove the leftover directory cleanly regardless of assertions.
    if let Some(dir) = token_dir_slot.lock().unwrap().clone() {
        let _ = std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700));
        let _ = std::fs::remove_dir_all(&dir);
    }

    assert_eq!(
        transport.terminated_flags(),
        vec![true],
        "session whose token file failed to clear must be terminated immediately"
    );
    assert!(
        provider.live_sessions.lock().unwrap().is_empty(),
        "uncleared session must NEVER be returned to live_sessions"
    );
}

#[tokio::test]
async fn acp_warm_pool_invalidates_session_when_clearing_explicit_model_back_to_default() {
    for runtime in [RuntimeKind::Antigravity, RuntimeKind::CursorCloud] {
        let transport = Arc::new(ScriptedAcpTransport::new());
        let set_model_calls: Arc<StdMutex<Vec<String>>> = Arc::new(StdMutex::new(Vec::new()));

        // Connection 1: serves turn 1 (`model-a`) and warm-reused turn 2 (`model-b`).
        let sm1 = Arc::clone(&set_model_calls);
        transport.push_connection(move |_wd, mut rx, tx, _alive| {
            let sm1 = Arc::clone(&sm1);
            async move {
                let init = rx.recv().await.unwrap();
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": init["id"],
                    "result": { "protocolVersion": 1 }
                }))
                .await
                .unwrap();

                let snew = rx.recv().await.unwrap();
                assert_eq!(snew["method"], "session/new");
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": snew["id"],
                    "result": {
                        "sessionId": "acp_model_sess",
                        "models": { "currentModelId": "default-model" }
                    }
                }))
                .await
                .unwrap();

                // Turn 1 sets `model-a`.
                let set1 = rx.recv().await.unwrap();
                let val1 = set1["params"]["modelId"]
                    .as_str()
                    .or_else(|| set1["params"]["value"].as_str())
                    .expect("model-a value")
                    .to_string();
                assert_eq!(val1, "model-a");
                sm1.lock().unwrap().push(val1);
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": set1["id"],
                    "result": { "models": { "currentModelId": "model-a" } }
                }))
                .await
                .unwrap();

                let p1 = rx.recv().await.unwrap();
                assert_eq!(p1["method"], "session/prompt");
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": p1["id"],
                    "result": { "stopReason": "end_turn", "text": "reply a" }
                }))
                .await
                .unwrap();

                // Turn 2 warm-reuses conn 1 and switches to `model-b`.
                let set2 = rx.recv().await.unwrap();
                let val2 = set2["params"]["modelId"]
                    .as_str()
                    .or_else(|| set2["params"]["value"].as_str())
                    .expect("model-b value")
                    .to_string();
                assert_eq!(val2, "model-b");
                sm1.lock().unwrap().push(val2);
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": set2["id"],
                    "result": { "models": { "currentModelId": "model-b" } }
                }))
                .await
                .unwrap();

                let p2 = rx.recv().await.unwrap();
                assert_eq!(p2["method"], "session/prompt");
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": p2["id"],
                    "result": { "stopReason": "end_turn", "text": "reply b" }
                }))
                .await
                .unwrap();

                let _ = rx.recv().await;
            }
        });

        // Connection 2: fresh process spawned when clearing model (`Some("model-b")` -> `None`).
        transport.push_connection(move |_wd, mut rx, tx, _alive| async move {
            let init = rx.recv().await.unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": init["id"],
                "result": { "protocolVersion": 1 }
            }))
            .await
            .unwrap();

            let sload = rx.recv().await.unwrap();
            assert_eq!(sload["method"], "session/load");
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": sload["id"],
                "result": {
                    "sessionId": "acp_model_sess",
                    "models": { "currentModelId": "default-model" }
                }
            }))
            .await
            .unwrap();

            // No set_model / set_config_option must be sent when model is cleared to None!
            let p3 = rx.recv().await.unwrap();
            assert_eq!(
                p3["method"], "session/prompt",
                "clearing model must go straight to session/prompt on fresh default-model process"
            );
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": p3["id"],
                "result": { "stopReason": "end_turn", "text": "reply default" }
            }))
            .await
            .unwrap();
            let _ = rx.recv().await;
        });

        let provider = AcpChatProvider::with_transport(
            runtime,
            AcpHarnessConfig::default(),
            Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
        );

        // Turn 1: explicit `model-a`.
        let mut req1 = sample_turn_request("t_mod_1", 1, ChatAutonomyMode::ApprovalRequired);
        req1.model = Some("model-a".to_string());
        let (tx1, _rx1) = mpsc::channel(8);
        let out1 = provider.run_turn(req1, tx1).await.expect("turn 1");
        assert_eq!(out1.model.as_deref(), Some("model-a"));
        assert_eq!(transport.connect_cwds().len(), 1);

        // Turn 2: explicit `model-b` reuses pooled conn 1 and updates `requested_model`.
        let mut req2 = sample_turn_request("t_mod_2", 2, ChatAutonomyMode::ApprovalRequired);
        req2.existing_handle = out1.new_handle.clone();
        req2.model = Some("model-b".to_string());
        let (tx2, _rx2) = mpsc::channel(8);
        let out2 = provider.run_turn(req2, tx2).await.expect("turn 2");
        assert_eq!(out2.model.as_deref(), Some("model-b"));
        assert_eq!(
            transport.connect_cwds().len(),
            1,
            "Some(model-a) -> Some(model-b) should warm-reuse the pooled process"
        );
        assert_eq!(transport.terminated_flags(), vec![false]);

        // Turn 3: `model: None` (clear_model) MUST invalidate conn 1 and spawn fresh conn 2!
        let mut req3 = sample_turn_request("t_mod_3", 3, ChatAutonomyMode::ApprovalRequired);
        req3.existing_handle = out2.new_handle.clone();
        req3.model = None;
        let (tx3, _rx3) = mpsc::channel(8);
        let out3 = provider.run_turn(req3, tx3).await.expect("turn 3");
        assert_eq!(
            out3.model.as_deref(),
            Some("default-model"),
            "clearing model must revert to harness default instead of staying stuck on model-b"
        );
        assert_eq!(
            transport.connect_cwds().len(),
            2,
            "Some(model) -> None must invalidate pooled process and spawn fresh"
        );
        assert_eq!(transport.terminated_flags(), vec![true, false]);
        assert_eq!(
            *set_model_calls.lock().unwrap(),
            vec!["model-a".to_string(), "model-b".to_string()]
        );
    }
}

#[tokio::test]
async fn acp_comms_room_scoped_turn_terminates_immediately_without_pooling() {
    let transport = Arc::new(ScriptedAcpTransport::new());
    let token_dir_slot: Arc<StdMutex<Option<PathBuf>>> = Arc::new(StdMutex::new(None));
    let td = Arc::clone(&token_dir_slot);

    transport.push_connection(move |_wd, mut rx, tx, _alive| {
        let td = Arc::clone(&td);
        async move {
            let init = rx.recv().await.unwrap();
            tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
                .await
                .unwrap();
            let snew = rx.recv().await.unwrap();
            let tf = PathBuf::from(
                snew["params"]["mcpServers"][0]["env"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|e| e["name"] == "DISPATCH_WORKER_TOKEN_FILE")
                    .unwrap()["value"]
                    .as_str()
                    .unwrap(),
            );
            *td.lock().unwrap() = Some(tf.parent().unwrap().to_path_buf());
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": snew["id"],
                "result": { "sessionId": "acp_comms_ephemeral" }
            }))
            .await
            .unwrap();
            let prompt = rx.recv().await.unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt["id"],
                "result": { "stopReason": "end_turn", "text": "room message posted" }
            }))
            .await
            .unwrap();
            let _ = rx.recv().await;
        }
    });

    let provider = AcpChatProvider::antigravity_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    );

    let mut req = sample_turn_request("t_comms_1", 1, ChatAutonomyMode::PlanReadOnly);
    req.working_directory = None;
    let mut bridge = McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("dsp_wrk_comms_1"),
    )
    .with_comms_room_scoped(true);
    bridge.extra_env.insert(
        "DISPATCH_COMMS_ROOM_ID".to_string(),
        "room_ephem".to_string(),
    );
    req.mcp_bridge = Some(bridge);

    let (tx, _rx) = mpsc::channel(8);
    let out = provider.run_turn(req, tx).await.expect("comms turn ok");
    assert_eq!(out.final_text.as_deref(), Some("room message posted"));
    assert_eq!(
        transport.terminated_flags(),
        vec![true],
        "non-resumable comms_room_scoped turn must terminate immediately instead of pooling"
    );
    assert!(
        provider.live_sessions.lock().unwrap().is_empty(),
        "comms_room_scoped turn must never park a child in live_sessions"
    );
    let dir = token_dir_slot.lock().unwrap().clone().unwrap();
    assert!(
        !dir.exists(),
        "comms_room_scoped token dir must be removed immediately when turn terminates"
    );
}

#[tokio::test]
async fn acp_warm_pool_idle_ttl_expires_and_terminates_without_subsequent_turn() {
    let transport = Arc::new(ScriptedAcpTransport::new());
    let token_dir_slot: Arc<StdMutex<Option<PathBuf>>> = Arc::new(StdMutex::new(None));
    let td = Arc::clone(&token_dir_slot);

    transport.push_connection(move |_wd, mut rx, tx, _alive| {
        let td = Arc::clone(&td);
        async move {
            let init = rx.recv().await.unwrap();
            tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
                .await
                .unwrap();
            let snew = rx.recv().await.unwrap();
            let tf = PathBuf::from(
                snew["params"]["mcpServers"][0]["env"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|e| e["name"] == "DISPATCH_WORKER_TOKEN_FILE")
                    .unwrap()["value"]
                    .as_str()
                    .unwrap(),
            );
            *td.lock().unwrap() = Some(tf.parent().unwrap().to_path_buf());
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": snew["id"],
                "result": { "sessionId": "acp_ttl_sess" }
            }))
            .await
            .unwrap();
            let prompt = rx.recv().await.unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt["id"],
                "result": { "stopReason": "end_turn", "text": "parked for ttl" }
            }))
            .await
            .unwrap();
            let _ = rx.recv().await;
        }
    });

    let provider = AcpChatProvider::antigravity_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    )
    .with_pool_limits(4, Duration::from_millis(60));

    let mut req = sample_turn_request("t_ttl_1", 1, ChatAutonomyMode::ApprovalRequired);
    req.mcp_bridge = Some(McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("dsp_wrk_ttl_1"),
    ));
    let (tx, _rx) = mpsc::channel(8);
    provider.run_turn(req, tx).await.expect("turn ok");

    // Immediately after turn 1, session is warm-pooled and alive.
    assert_eq!(transport.terminated_flags(), vec![false]);
    assert_eq!(provider.live_sessions.lock().unwrap().len(), 1);
    let dir = token_dir_slot.lock().unwrap().clone().unwrap();
    assert!(dir.exists());

    // Without calling `run_turn` again, the background idle-TTL sweeper must expire and
    // terminate the pooled child and clean up its token directory.
    let mut expired = false;
    for _ in 0..40 {
        if transport.terminated_flags() == vec![true]
            && provider.live_sessions.lock().unwrap().is_empty()
        {
            expired = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        expired,
        "pooled session must expire and terminate automatically after idle TTL without another turn"
    );
    assert!(
        !dir.exists(),
        "expired session token dir must be cleaned up automatically"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn acp_mcp_capability_probe_falls_back_to_static_token_for_legacy_binary_and_pools_for_capable_wrapper()
 {
    use std::os::unix::fs::PermissionsExt as _;

    let bin_dir = tempfile::tempdir().expect("tempdir for fake mcp binaries");

    // 1. Legacy `dispatch-mcp` script: exits non-zero on `--print-capabilities` (just like
    //    older `dispatch-mcp` when `DISPATCH_WORKER_TOKEN` is unset).
    let legacy_bin = bin_dir.path().join("dispatch-mcp-legacy");
    std::fs::write(&legacy_bin, "#!/usr/bin/env bash\nexit 1\n").unwrap();
    std::fs::set_permissions(&legacy_bin, std::fs::Permissions::from_mode(0o755)).unwrap();

    let transport_legacy = Arc::new(ScriptedAcpTransport::new());
    transport_legacy.push_connection(move |_wd, mut rx, tx, _alive| async move {
        let init = rx.recv().await.unwrap();
        tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
            .await
            .unwrap();
        let snew = rx.recv().await.unwrap();
        let mcp_env = snew["params"]["mcpServers"][0]["env"]
            .as_array()
            .expect("mcp env");
        assert!(
            !mcp_env
                .iter()
                .any(|e| e["name"] == "DISPATCH_WORKER_TOKEN_FILE"),
            "legacy mcp_bin must NOT receive DISPATCH_WORKER_TOKEN_FILE"
        );
        assert_eq!(
            mcp_env
                .iter()
                .find(|e| e["name"] == "DISPATCH_WORKER_TOKEN")
                .and_then(|e| e["value"].as_str()),
            Some("dsp_wrk_legacy_static"),
            "legacy mcp_bin must receive static DISPATCH_WORKER_TOKEN fallback"
        );
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": snew["id"],
            "result": { "sessionId": "acp_legacy_mcp" }
        }))
        .await
        .unwrap();
        let prompt = rx.recv().await.unwrap();
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": prompt["id"],
            "result": { "stopReason": "end_turn", "text": "legacy fallback ok" }
        }))
        .await
        .unwrap();
        let _ = rx.recv().await;
    });

    let legacy_provider = AcpChatProvider::antigravity_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport_legacy) as Arc<dyn AcpChatTransport>,
    )
    .with_mcp_bin(legacy_bin.to_string_lossy().to_string())
    .with_mcp_capability_probing(true);

    let mut req_legacy = sample_turn_request("t_leg_1", 1, ChatAutonomyMode::ApprovalRequired);
    req_legacy.mcp_bridge = Some(McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("dsp_wrk_legacy_static"),
    ));
    let (tx, _rx) = mpsc::channel(8);
    let out_legacy = legacy_provider
        .run_turn(req_legacy, tx)
        .await
        .expect("legacy turn ok");
    assert_eq!(out_legacy.final_text.as_deref(), Some("legacy fallback ok"));
    assert_eq!(
        transport_legacy.terminated_flags(),
        vec![true],
        "legacy static-token MCP session must terminate at turn end instead of pooling"
    );
    assert!(legacy_provider.live_sessions.lock().unwrap().is_empty());

    // 2. Modern wrapper script (`#!/usr/bin/env bash`): verifies no worker token env leaked
    //    during probe and emits `{"dynamic_token_file":true}`.
    let modern_bin = bin_dir.path().join("dispatch-mcp-modern");
    std::fs::write(
        &modern_bin,
        "#!/usr/bin/env bash\nif [ -n \"${DISPATCH_WORKER_TOKEN:-}\" ]; then exit 2; fi\nif [ \"$1\" = \"--print-capabilities\" ]; then printf '{\"dynamic_token_file\":true}\\n'; exit 0; fi\nexit 1\n",
    )
    .unwrap();
    std::fs::set_permissions(&modern_bin, std::fs::Permissions::from_mode(0o755)).unwrap();

    let transport_modern = Arc::new(ScriptedAcpTransport::new());
    transport_modern.push_connection(move |_wd, mut rx, tx, _alive| async move {
        let init = rx.recv().await.unwrap();
        tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
            .await
            .unwrap();
        let snew = rx.recv().await.unwrap();
        let mcp_env = snew["params"]["mcpServers"][0]["env"]
            .as_array()
            .expect("mcp env");
        assert!(
            mcp_env
                .iter()
                .any(|e| e["name"] == "DISPATCH_WORKER_TOKEN_FILE"),
            "modern mcp_bin wrapper must receive DISPATCH_WORKER_TOKEN_FILE"
        );
        assert!(
            !mcp_env.iter().any(|e| e["name"] == "DISPATCH_WORKER_TOKEN"),
            "modern mcp_bin wrapper must NOT receive static DISPATCH_WORKER_TOKEN"
        );
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": snew["id"],
            "result": { "sessionId": "acp_modern_mcp" }
        }))
        .await
        .unwrap();
        let prompt = rx.recv().await.unwrap();
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": prompt["id"],
            "result": { "stopReason": "end_turn", "text": "modern pooled ok" }
        }))
        .await
        .unwrap();
        let _ = rx.recv().await;
    });

    let modern_provider = AcpChatProvider::antigravity_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport_modern) as Arc<dyn AcpChatTransport>,
    )
    .with_mcp_bin(modern_bin.to_string_lossy().to_string())
    .with_mcp_capability_probing(true);

    let mut req_modern = sample_turn_request("t_mod_cap_1", 1, ChatAutonomyMode::ApprovalRequired);
    req_modern.mcp_bridge = Some(McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("dsp_wrk_modern_dyn"),
    ));
    let (tx, _rx) = mpsc::channel(8);
    let out_modern = modern_provider
        .run_turn(req_modern, tx)
        .await
        .expect("modern turn ok");
    assert_eq!(out_modern.final_text.as_deref(), Some("modern pooled ok"));
    assert_eq!(
        transport_modern.terminated_flags(),
        vec![false],
        "capable mcp_bin session must stay warm-pooled"
    );
    assert_eq!(modern_provider.live_sessions.lock().unwrap().len(), 1);
}

#[cfg(unix)]
#[test]
fn acp_mcp_capability_probe_kills_stdout_holding_descendant_and_respects_deadline() {
    use std::os::unix::fs::PermissionsExt as _;

    let bin_dir = tempfile::tempdir().expect("tempdir for descendant probe scripts");

    // Wrapper exits 0 after printing capability JSON while leaving a sleeping descendant
    // process holding stdout open in the same process group.
    let descendant_bin = bin_dir.path().join("dispatch-mcp-descendant-stdout");
    std::fs::write(
        &descendant_bin,
        "#!/bin/sh\nsleep 30 &\nprintf '{\"dynamic_token_file\":true}\\n'\nexit 0\n",
    )
    .unwrap();
    std::fs::set_permissions(&descendant_bin, std::fs::Permissions::from_mode(0o755)).unwrap();

    let started = Instant::now();
    let supported = probe_mcp_dynamic_token_file_blocking(&descendant_bin.to_string_lossy());
    let elapsed = started.elapsed();
    assert!(
        supported,
        "probe must parse capability JSON after killing descendant holding stdout open"
    );
    assert!(
        elapsed < Duration::from_secs(2),
        "probe must not hang waiting on sleeping descendant holding stdout open (took {elapsed:?})"
    );

    // Wrapper hangs indefinitely with a sleeping child: must abort promptly at the 2s deadline.
    let hanging_bin = bin_dir.path().join("dispatch-mcp-hanging");
    std::fs::write(&hanging_bin, "#!/bin/sh\nsleep 30 &\nwait\n").unwrap();
    std::fs::set_permissions(&hanging_bin, std::fs::Permissions::from_mode(0o755)).unwrap();

    let hang_started = Instant::now();
    let hang_supported = probe_mcp_dynamic_token_file_blocking(&hanging_bin.to_string_lossy());
    let hang_elapsed = hang_started.elapsed();
    assert!(!hang_supported, "hanging probe must return false");
    assert!(
        hang_elapsed < Duration::from_secs(4),
        "hanging probe must terminate promptly near the 2s deadline (took {hang_elapsed:?})"
    );
}

#[cfg(unix)]
#[test]
fn acp_mcp_capability_probe_timeout_does_not_poison_cache() {
    use std::os::unix::fs::PermissionsExt as _;

    let bin_dir = tempfile::tempdir().expect("tempdir for timeout cache test");
    let marker = bin_dir.path().join("fast-path-enabled");
    let flaky_bin = bin_dir.path().join("dispatch-mcp-flaky-timeout");
    std::fs::write(
        &flaky_bin,
        format!(
            "#!/bin/sh\nif [ -f '{}' ]; then\n  printf '{{\"dynamic_token_file\":true}}\\n'\n  exit 0\nfi\nsleep 10\n",
            marker.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&flaky_bin, std::fs::Permissions::from_mode(0o755)).unwrap();

    let meta_before = std::fs::metadata(&flaky_bin).unwrap();
    let bin_str = flaky_bin.to_string_lossy().to_string();

    // First probe times out (>2s) -> must return false and NOT cache the transient timeout.
    assert!(
        !probe_mcp_dynamic_token_file_blocking(&bin_str),
        "timed-out probe must return false"
    );

    // Enable the fast path via external marker file without touching `flaky_bin` so its
    // canonical path, mtime, and byte length remain identical.
    std::fs::write(&marker, "ready").unwrap();
    let meta_after = std::fs::metadata(&flaky_bin).unwrap();
    assert_eq!(meta_before.modified().ok(), meta_after.modified().ok());
    assert_eq!(meta_before.len(), meta_after.len());

    // Second probe of the exact same binary must re-run and succeed.
    assert!(
        probe_mcp_dynamic_token_file_blocking(&bin_str),
        "transient timeout must not poison capability cache for subsequent probes"
    );
}

#[tokio::test]
async fn acp_evict_all_sessions_terminates_all_pooled_processes() {
    let transport = Arc::new(ScriptedAcpTransport::new());
    for idx in 0..2 {
        transport.push_connection(move |_wd, mut rx, tx, _alive| async move {
            let init = rx.recv().await.unwrap();
            tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
                .await
                .unwrap();
            let snew = rx.recv().await.unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": snew["id"],
                "result": { "sessionId": format!("acp_evict_all_{idx}") }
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

    let provider = AntigravityChatProvider::with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    );

    let mut req1 = sample_turn_request("t_ea_1", 1, ChatAutonomyMode::ApprovalRequired);
    req1.session_id = ChatSessionId::new("chat_ea_1").unwrap();
    let (tx1, _rx1) = mpsc::channel(8);
    provider.run_turn(req1, tx1).await.expect("turn 1 ok");

    let mut req2 = sample_turn_request("t_ea_2", 1, ChatAutonomyMode::ApprovalRequired);
    req2.session_id = ChatSessionId::new("chat_ea_2").unwrap();
    let (tx2, _rx2) = mpsc::channel(8);
    provider.run_turn(req2, tx2).await.expect("turn 2 ok");

    assert_eq!(transport.terminated_flags(), vec![false, false]);
    provider.evict_all_sessions().await;
    assert_eq!(transport.terminated_flags(), vec![true, true]);
    assert!(provider.0.live_sessions.lock().unwrap().is_empty());
}

#[tokio::test]
async fn acp_evict_all_sessions_during_in_flight_turn_prevents_repooling_and_terminates_session() {
    let transport = Arc::new(ScriptedAcpTransport::new());
    let prompt_started = Arc::new(tokio::sync::Notify::new());
    let release_prompt = Arc::new(tokio::sync::Notify::new());
    let ps = Arc::clone(&prompt_started);
    let rp = Arc::clone(&release_prompt);

    transport.push_connection(move |_wd, mut rx, tx, _alive| {
        let ps = Arc::clone(&ps);
        let rp = Arc::clone(&rp);
        async move {
            let init = rx.recv().await.unwrap();
            tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
                .await
                .unwrap();
            let snew = rx.recv().await.unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": snew["id"],
                "result": { "sessionId": "acp_inflight_evict" }
            }))
            .await
            .unwrap();
            let prompt = rx.recv().await.unwrap();
            // Signal that the turn is actively in flight, then wait for `evict_all_sessions`.
            ps.notify_one();
            rp.notified().await;
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt["id"],
                "result": { "stopReason": "end_turn", "text": "completed after eviction" }
            }))
            .await
            .unwrap();
            let _ = rx.recv().await;
        }
    });

    let provider = Arc::new(AcpChatProvider::antigravity_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    ));

    let req = sample_turn_request("t_inflight_evict", 1, ChatAutonomyMode::ApprovalRequired);
    let (tx, _rx) = mpsc::channel(8);
    let p_turn = Arc::clone(&provider);
    let turn_handle = tokio::spawn(async move { p_turn.run_turn(req, tx).await });

    // Wait until the prompt is in flight, then invoke `evict_all_sessions()`.
    prompt_started.notified().await;
    provider.evict_all_sessions().await;

    // Release the in-flight turn so it attempts to return its session to the pool.
    release_prompt.notify_one();
    let out = turn_handle.await.unwrap().expect("in-flight turn ok");
    assert_eq!(out.final_text.as_deref(), Some("completed after eviction"));

    // Because `pool_closed` is set and `pool_epoch` advanced during the turn, the session must
    // be terminated and NOT re-pooled.
    assert_eq!(
        transport.terminated_flags(),
        vec![true],
        "in-flight session must be terminated on return_to_pool after evict_all_sessions"
    );
    assert!(
        provider.live_sessions.lock().unwrap().is_empty(),
        "in-flight session must NOT be re-pooled after evict_all_sessions"
    );

    // Even a subsequent turn started AFTER `evict_all_sessions()` must not re-pool because
    // `pool_closed` is permanently latched.
    transport.push_connection(move |_wd, mut rx, tx, _alive| async move {
        let init = rx.recv().await.unwrap();
        tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
            .await
            .unwrap();
        let snew = rx.recv().await.unwrap();
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": snew["id"],
            "result": { "sessionId": "acp_post_close" }
        }))
        .await
        .unwrap();
        let prompt = rx.recv().await.unwrap();
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": prompt["id"],
            "result": { "stopReason": "end_turn", "text": "post close" }
        }))
        .await
        .unwrap();
        let _ = rx.recv().await;
    });
    let req2 = sample_turn_request("t_post_close", 2, ChatAutonomyMode::ApprovalRequired);
    let (tx2, _rx2) = mpsc::channel(8);
    provider
        .run_turn(req2, tx2)
        .await
        .expect("post-close turn ok");
    assert_eq!(
        transport.terminated_flags(),
        vec![true, true],
        "retired provider must terminate session instead of re-pooling after pool_closed"
    );
    assert!(
        provider.live_sessions.lock().unwrap().is_empty(),
        "retired provider must remain empty after pool_closed"
    );
    assert!(
        !provider.sweep_task_active.load(Ordering::Acquire),
        "retired provider must not re-arm idle sweeper after pool_closed"
    );
}

#[tokio::test]
async fn acp_evict_all_sessions_awaits_in_flight_idle_sweeper_teardown() {
    struct BlockingTerminateConn {
        inner: Box<dyn AcpChatConnection>,
        terminate_entered: Arc<tokio::sync::Notify>,
        terminate_release: Arc<tokio::sync::Notify>,
        terminate_finished: Arc<AtomicBool>,
    }

    #[async_trait]
    impl AcpChatConnection for BlockingTerminateConn {
        async fn send_frame(&mut self, frame: Value) -> Result<(), ChatProviderError> {
            self.inner.send_frame(frame).await
        }

        async fn recv_frame(&mut self) -> Result<Option<Value>, ChatProviderError> {
            self.inner.recv_frame().await
        }

        fn drain_stale_frames(&mut self) {
            self.inner.drain_stale_frames();
        }

        fn is_alive(&self) -> bool {
            self.inner.is_alive()
        }

        async fn terminate(&mut self) {
            self.terminate_entered.notify_one();
            self.terminate_release.notified().await;
            self.inner.terminate().await;
            self.terminate_finished.store(true, Ordering::SeqCst);
        }
    }

    struct BlockingTerminateTransport {
        inner: Arc<ScriptedAcpTransport>,
        terminate_entered: Arc<tokio::sync::Notify>,
        terminate_release: Arc<tokio::sync::Notify>,
        terminate_finished: Arc<AtomicBool>,
    }

    #[async_trait]
    impl AcpChatTransport for BlockingTerminateTransport {
        async fn connect(
            &self,
            working_directory: Option<&Path>,
            isolate_git_config: bool,
        ) -> Result<(Box<dyn AcpChatConnection>, PathBuf), ChatProviderError> {
            let (conn, cwd) = self
                .inner
                .connect(working_directory, isolate_git_config)
                .await?;
            Ok((
                Box::new(BlockingTerminateConn {
                    inner: conn,
                    terminate_entered: Arc::clone(&self.terminate_entered),
                    terminate_release: Arc::clone(&self.terminate_release),
                    terminate_finished: Arc::clone(&self.terminate_finished),
                }),
                cwd,
            ))
        }
    }

    let inner_transport = Arc::new(ScriptedAcpTransport::new());
    inner_transport.push_connection(move |_wd, mut rx, tx, _alive| async move {
        let init = rx.recv().await.unwrap();
        tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
            .await
            .unwrap();
        let snew = rx.recv().await.unwrap();
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": snew["id"],
            "result": { "sessionId": "acp_sweeper_sync" }
        }))
        .await
        .unwrap();
        let prompt = rx.recv().await.unwrap();
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": prompt["id"],
            "result": { "stopReason": "end_turn", "text": "parked for sweeper" }
        }))
        .await
        .unwrap();
        let _ = rx.recv().await;
    });

    let terminate_entered = Arc::new(tokio::sync::Notify::new());
    let terminate_release = Arc::new(tokio::sync::Notify::new());
    let terminate_finished = Arc::new(AtomicBool::new(false));
    let transport = Arc::new(BlockingTerminateTransport {
        inner: Arc::clone(&inner_transport),
        terminate_entered: Arc::clone(&terminate_entered),
        terminate_release: Arc::clone(&terminate_release),
        terminate_finished: Arc::clone(&terminate_finished),
    });

    let provider = Arc::new(
        AcpChatProvider::antigravity_with_transport(
            AcpHarnessConfig::default(),
            transport as Arc<dyn AcpChatTransport>,
        )
        .with_pool_limits(4, Duration::from_millis(25)),
    );

    let req = sample_turn_request("t_sweep_sync", 1, ChatAutonomyMode::ApprovalRequired);
    let (tx, _rx) = mpsc::channel(8);
    provider.run_turn(req, tx).await.expect("turn ok");

    // Wait until the idle sweeper pops the expired session and blocks inside `terminate()`.
    tokio::time::timeout(Duration::from_secs(2), terminate_entered.notified())
        .await
        .expect("idle sweeper must enter terminate() after TTL");

    // Start `evict_all_sessions()` while the sweeper is mid-teardown.
    let p_evict = Arc::clone(&provider);
    let evict_done = Arc::new(AtomicBool::new(false));
    let ed = Arc::clone(&evict_done);
    let evict_task = tokio::spawn(async move {
        p_evict.evict_all_sessions().await;
        ed.store(true, Ordering::SeqCst);
    });

    // `evict_all_sessions()` must NOT return while the sweeper's `terminate()` is still in
    // flight.
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert!(
        !evict_done.load(Ordering::SeqCst),
        "evict_all_sessions must wait for in-flight idle sweeper teardown to finish"
    );

    // Release the sweeper teardown and verify `evict_all_sessions()` completes strictly after.
    terminate_release.notify_one();
    tokio::time::timeout(Duration::from_secs(2), evict_task)
        .await
        .expect("evict_all_sessions must complete once sweeper teardown finishes")
        .unwrap();
    assert!(terminate_finished.load(Ordering::SeqCst));
    assert!(provider.live_sessions.lock().unwrap().is_empty());
}
