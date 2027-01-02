use super::super::*;
use super::helpers::{ScriptedAcpTransport, sample_turn_request};

#[tokio::test]
async fn cursor_cloud_provider_stops_remote_agent_on_poll_http_error() {
    use axum::routing::{get, post};

    let stopped = Arc::new(AtomicBool::new(false));
    let stopped_clone = Arc::clone(&stopped);

    let app = axum::Router::new()
        .route(
            "/v0/agents",
            post(|| async {
                axum::Json(json!({
                    "id": "cur_agent_42",
                    "status": "RUNNING"
                }))
            }),
        )
        .route(
            "/v0/agents/cur_agent_42",
            get(|| async {
                (
                    axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                    "upstream failure",
                )
            }),
        )
        .route(
            "/v0/agents/cur_agent_42/stop",
            post(move || {
                let flag = Arc::clone(&stopped_clone);
                async move {
                    flag.store(true, Ordering::SeqCst);
                    axum::http::StatusCode::OK
                }
            }),
        );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let cfg =
        CursorCloudAdapterConfig::new(format!("http://{addr}"), RuntimeSecret::new("cur_test_key"));
    let provider = CursorCloudChatProvider::new(cfg).expect("valid cursor cloud config");

    let req = ChatProviderTurnRequest {
        org_id: OrgId::new("org_1").unwrap(),
        session_id: ChatSessionId::new("chat_1").unwrap(),
        turn_id: ChatTurnId::new("turn_1").unwrap(),
        turn_seq: 1,
        agent_id: AgentId::new("agent_1").unwrap(),
        agent_name: "Cursor".into(),
        agent_role: "Engineer".into(),
        model: None,
        profile: None,
        prompt: "Investigate".into(),
        workspace_context: String::new(),
        history: Vec::new(),
        effective_autonomy: ChatAutonomyMode::ApprovalRequired,
        working_directory: None,
        repository: Some("acme/core".into()),
        base_ref: Some("main".into()),
        existing_handle: None,
        mcp_bridge: None,
        timeout: Duration::from_secs(5),
        approval_bridge: None,
        approval_timeout: None,
    };
    let (tx, _rx) = mpsc::channel(8);
    let err = provider
        .run_turn(req, tx)
        .await
        .expect_err("HTTP 500 poll must fail");
    assert!(
        matches!(err, ChatProviderError::Unavailable { .. }),
        "expected Unavailable, got: {err:?}"
    );
    assert!(
        stopped.load(Ordering::SeqCst),
        "CursorCloudChatProvider must invoke /stop on post-launch poll HTTP errors"
    );

    server.abort();
}

#[tokio::test]
async fn cursor_cloud_multi_turn_followup_conversation_retrieval_and_expired_fallback() {
    use axum::routing::{get, post};
    use std::sync::atomic::AtomicUsize;

    let launch_count = Arc::new(AtomicUsize::new(0));
    let followup_count = Arc::new(AtomicUsize::new(0));
    let conv_calls = Arc::new(AtomicUsize::new(0));
    let leaked_secret = "ghp_1234567890abcdef1234567890abcdef1234";

    let lc = Arc::clone(&launch_count);
    let fc = Arc::clone(&followup_count);
    let cc = Arc::clone(&conv_calls);

    let app = axum::Router::new()
        .route(
            "/v0/agents",
            post(move |axum::Json(body): axum::Json<Value>| {
                let lc = Arc::clone(&lc);
                async move {
                    assert_eq!(
                        body["target"]["autoCreatePr"], false,
                        "interactive chat launches must disable autoCreatePr"
                    );
                    let n = lc.fetch_add(1, Ordering::SeqCst) + 1;
                    axum::Json(json!({
                        "id": format!("cur_agent_{n}"),
                        "status": "FINISHED",
                        "summary": format!("Summary for launch {n}")
                    }))
                }
            }),
        )
        .route(
            "/v0/agents/cur_agent_1",
            get(|| async {
                axum::Json(json!({
                    "id": "cur_agent_1",
                    "status": "FINISHED",
                    "summary": "Fallback summary turn 2"
                }))
            }),
        )
        .route(
            "/v0/agents/cur_agent_1/followup",
            post(move |axum::Json(body): axum::Json<Value>| {
                let fc = Arc::clone(&fc);
                async move {
                    assert!(body["prompt"]["text"].as_str().unwrap().contains("Turn 2"));
                    fc.fetch_add(1, Ordering::SeqCst);
                    axum::Json(json!({
                        "id": "cur_agent_1",
                        "status": "RUNNING"
                    }))
                }
            }),
        )
        .route(
            "/v0/agents/cur_agent_1/conversation",
            get(move || {
                let cc = Arc::clone(&cc);
                async move {
                    let n = cc.fetch_add(1, Ordering::SeqCst) + 1;
                    if n == 1 {
                        (
                            axum::http::StatusCode::OK,
                            axum::Json(json!({
                                "id": "cur_agent_1",
                                "messages": [
                                    { "id": "m1", "type": "user_message", "text": "Hello" },
                                    {
                                        "id": "m2",
                                        "type": "assistant_message",
                                        "text": format!("Conversation reply 1\0 leaked={leaked_secret}")
                                    }
                                ]
                            })),
                        )
                    } else {
                        // Turn 2: return 404 to verify clean fallback to summary!
                        (
                            axum::http::StatusCode::NOT_FOUND,
                            axum::Json(json!({ "error": "not found" })),
                        )
                    }
                }
            }),
        )
        .route(
            "/v0/agents/cur_expired_99/followup",
            post(|| async {
                (
                    axum::http::StatusCode::GONE,
                    "agent expired and cannot accept follow-ups",
                )
            }),
        );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let cfg = CursorCloudAdapterConfig::new(
        format!("http://{addr}"),
        RuntimeSecret::new("cur_api_key_secret"),
    );
    let provider = CursorCloudChatProvider::new(cfg).expect("valid config");

    // Turn 1: fresh launch -> fetches `/conversation`, redacts secret & strips `\0`, returns handle.
    let mut req1 = sample_turn_request("turn_1", 1, ChatAutonomyMode::ApprovalRequired);
    req1.working_directory = None;
    let (tx1, _rx1) = mpsc::channel(8);
    let out1 = provider.run_turn(req1.clone(), tx1).await.expect("turn 1");
    let reply1 = out1.final_text.as_deref().unwrap();
    assert!(reply1.contains("Conversation reply 1"));
    assert!(!reply1.contains('\0'));
    assert!(!reply1.contains(leaked_secret));
    let handle1 = out1.new_handle.expect("cursor cloud handle");
    assert_eq!(handle1["provider"], "cursor_cloud");
    assert_eq!(handle1["agent_id"], "cur_agent_1");
    assert_eq!(launch_count.load(Ordering::SeqCst), 1);

    // Turn 2: reuses handle via `POST /v0/agents/cur_agent_1/followup` and falls back to
    // summary when `/conversation` returns 404.
    let mut req2 = sample_turn_request("turn_2", 2, ChatAutonomyMode::ApprovalRequired);
    req2.working_directory = None;
    req2.existing_handle = Some(handle1);
    let (tx2, mut rx2) = mpsc::channel(8);
    let out2 = provider.run_turn(req2, tx2).await.expect("turn 2 followup");
    assert_eq!(out2.final_text.as_deref(), Some("Fallback summary turn 2"));
    assert_eq!(followup_count.load(Ordering::SeqCst), 1);
    assert_eq!(launch_count.load(Ordering::SeqCst), 1);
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

    // Turn 3: expired agent handle -> returns `HandleExpired` so engine drops handle & retries,
    // and does NOT emit a premature `TurnStarted` event before `/followup` succeeds.
    let mut req3 = sample_turn_request("turn_3", 3, ChatAutonomyMode::ApprovalRequired);
    req3.working_directory = None;
    req3.existing_handle = Some(json!({
        "provider": "cursor_cloud",
        "agent_id": "cur_expired_99",
        "repository": "acme/core",
        "base_ref": "main"
    }));
    let (tx3, mut rx3) = mpsc::channel(8);
    let err3 = provider
        .run_turn(req3, tx3)
        .await
        .expect_err("410 Gone on followup must yield HandleExpired");
    assert!(matches!(err3, ChatProviderError::HandleExpired { .. }));
    assert!(
        rx3.try_recv().is_err(),
        "failed /followup must not emit premature TurnStarted"
    );

    server.abort();
}

#[tokio::test]
async fn cursor_cloud_stale_finished_polls_until_turn2_reply_409_retryable_and_followup_cancel_stops()
 {
    use axum::routing::{get, post};
    use std::sync::atomic::AtomicUsize;

    let conv_turn2_polls = Arc::new(AtomicUsize::new(0));
    let stop_called = Arc::new(AtomicBool::new(false));
    let followup_started = Arc::new(tokio::sync::Notify::new());

    let conv_c = Arc::clone(&conv_turn2_polls);
    let stop_c = Arc::clone(&stop_called);
    let fstart_c = Arc::clone(&followup_started);

    let app = axum::Router::new()
        .route(
            "/v0/agents",
            post(|| async {
                axum::Json(json!({
                    "id": "cur_stale_1",
                    "status": "FINISHED",
                    "summary": "Turn 1 summary"
                }))
            }),
        )
        .route(
            "/v0/agents/cur_stale_1",
            get(|| async {
                // Always returns stale FINISHED even right after /followup!
                axum::Json(json!({
                    "id": "cur_stale_1",
                    "status": "FINISHED",
                    "summary": "Turn 1 stale summary"
                }))
            }),
        )
        .route(
            "/v0/agents/cur_stale_1/followup",
            post(|| async {
                axum::Json(json!({
                    "id": "cur_stale_1",
                    "status": "FINISHED",
                    "summary": "Turn 1 stale summary"
                }))
            }),
        )
        .route(
            "/v0/agents/cur_stale_1/conversation",
            get(move || {
                let conv_c = Arc::clone(&conv_c);
                async move {
                    let n = conv_c.fetch_add(1, Ordering::SeqCst) + 1;
                    match n {
                        // Call 1 (Turn 1): initial Turn 1 assistant message.
                        1 => axum::Json(json!({
                            "messages": [
                                { "id": "u1", "type": "user_message", "text": "Hello" },
                                { "id": "a1", "type": "assistant_message", "text": "Turn 1 reply" }
                            ]
                        })),
                        // Call 2 (Turn 2 poll 1): STILL stale Turn 1 conversation!
                        2 => axum::Json(json!({
                            "messages": [
                                { "id": "u1", "type": "user_message", "text": "Hello" },
                                { "id": "a1", "type": "assistant_message", "text": "Turn 1 reply" }
                            ]
                        })),
                        // Call 3 (Turn 2 poll 2): user2 recorded, assistant2 not yet written!
                        3 => axum::Json(json!({
                            "messages": [
                                { "id": "u1", "type": "user_message", "text": "Hello" },
                                { "id": "a1", "type": "assistant_message", "text": "Turn 1 reply" },
                                { "id": "u2", "type": "user_message", "text": "Followup" }
                            ]
                        })),
                        // Call 4 (Turn 2 poll 3): Turn 2 assistant message finally appears!
                        _ => axum::Json(json!({
                            "messages": [
                                { "id": "u1", "type": "user_message", "text": "Hello" },
                                { "id": "a1", "type": "assistant_message", "text": "Turn 1 reply" },
                                { "id": "u2", "type": "user_message", "text": "Followup" },
                                { "id": "a2", "type": "assistant_message", "text": "Turn 2 fresh reply" }
                            ]
                        })),
                    }
                }
            }),
        )
        .route(
            "/v0/agents/cur_busy_409/followup",
            post(|| async { (axum::http::StatusCode::CONFLICT, "agent still busy") }),
        )
        .route(
            "/v0/agents/cur_cancel_fu/followup",
            post(move || {
                let fstart_c = Arc::clone(&fstart_c);
                async move {
                    fstart_c.notify_one();
                    tokio::time::sleep(Duration::from_secs(10)).await;
                    axum::Json(json!({ "id": "cur_cancel_fu" }))
                }
            }),
        )
        .route(
            "/v0/agents/cur_cancel_fu/stop",
            post(move || {
                let stop_c = Arc::clone(&stop_c);
                async move {
                    stop_c.store(true, Ordering::SeqCst);
                    axum::http::StatusCode::OK
                }
            }),
        );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let provider = Arc::new(
        CursorCloudChatProvider::new(CursorCloudAdapterConfig::new(
            format!("http://{addr}"),
            RuntimeSecret::new("cur_key"),
        ))
        .expect("valid cursor config"),
    );

    // Turn 1 establishes watermark (`a1`, count 1).
    let mut req1 = sample_turn_request("t_stale_1", 1, ChatAutonomyMode::ApprovalRequired);
    req1.working_directory = None;
    let (tx1, _rx1) = mpsc::channel(8);
    let out1 = provider.run_turn(req1, tx1).await.expect("turn 1");
    assert_eq!(out1.final_text.as_deref(), Some("Turn 1 reply"));
    let h1 = out1.new_handle.expect("handle1");
    assert_eq!(h1["last_assistant_message_id"], "a1");
    assert_eq!(h1["assistant_message_count"], 1);
    assert_eq!(h1["base_ref"], "main");

    // Turn 2: despite stale `"FINISHED"` on polls 1 & 2, MUST keep polling until `a2` arrives!
    let mut req2 = sample_turn_request("t_stale_2", 2, ChatAutonomyMode::ApprovalRequired);
    req2.working_directory = None;
    req2.existing_handle = Some(h1);
    let (tx2, _rx2) = mpsc::channel(8);
    let out2 = provider.run_turn(req2, tx2).await.expect("turn 2");
    assert_eq!(out2.final_text.as_deref(), Some("Turn 2 fresh reply"));
    let h2 = out2.new_handle.expect("handle2");
    assert_eq!(h2["last_assistant_message_id"], "a2");
    assert_eq!(h2["assistant_message_count"], 2);
    assert!(conv_turn2_polls.load(Ordering::SeqCst) >= 4);

    // HTTP 409 on `/followup` -> retryable `Unavailable` (NOT `HandleExpired`).
    let mut req_409 = sample_turn_request("t_409", 3, ChatAutonomyMode::ApprovalRequired);
    req_409.working_directory = None;
    req_409.existing_handle = Some(json!({
        "provider": "cursor_cloud",
        "agent_id": "cur_busy_409",
        "repository": "acme/core",
        "base_ref": "main"
    }));
    let (tx409, _rx409) = mpsc::channel(8);
    let err_409 = provider.run_turn(req_409, tx409).await.unwrap_err();
    assert!(
        matches!(
            err_409,
            ChatProviderError::Unavailable {
                retryable: true,
                ..
            }
        ),
        "409 Conflict must be retryable Unavailable (not HandleExpired), got: {err_409:?}"
    );

    // Corrupted persisted `agent_id` -> `HandleExpired` so engine clears and cold-starts.
    let mut req_bad = sample_turn_request("t_bad_id", 4, ChatAutonomyMode::ApprovalRequired);
    req_bad.working_directory = None;
    req_bad.existing_handle = Some(json!({
        "provider": "cursor_cloud",
        "agent_id": "../corrupted/id",
        "repository": "acme/core",
        "base_ref": "main"
    }));
    let (txbad, _rxbad) = mpsc::channel(8);
    let err_bad = provider.run_turn(req_bad, txbad).await.unwrap_err();
    assert!(matches!(err_bad, ChatProviderError::HandleExpired { .. }));

    // Cancel during in-flight `/followup` invokes `/stop`.
    let mut req_c = sample_turn_request("t_cancel_fu", 5, ChatAutonomyMode::ApprovalRequired);
    req_c.working_directory = None;
    req_c.existing_handle = Some(json!({
        "provider": "cursor_cloud",
        "agent_id": "cur_cancel_fu",
        "repository": "acme/core",
        "base_ref": "main"
    }));
    let c_sid = req_c.session_id.clone();
    let c_tid = req_c.turn_id.clone();
    let (txc, _rxc) = mpsc::channel(8);
    let p_run = Arc::clone(&provider);
    let run_task = tokio::spawn(async move { p_run.run_turn(req_c, txc).await });
    followup_started.notified().await;
    provider
        .interrupt_turn(&c_sid, &c_tid, "stop followup")
        .await
        .unwrap();
    let err_c = run_task.await.unwrap().unwrap_err();
    assert!(matches!(err_c, ChatProviderError::Interrupted { .. }));
    assert!(
        stop_called.load(Ordering::SeqCst),
        "cancelling an in-flight /followup must call POST /v0/agents/{{id}}/stop"
    );

    // Direct unit check: reverse scan breaks on user message.
    let conv_with_trailing_user = json!({
        "messages": [
            { "id": "a1", "type": "assistant_message", "text": "Old answer" },
            { "id": "u2", "type": "user_message", "text": "New question" }
        ]
    });
    assert_eq!(
        extract_cursor_conversation_reply(&conv_with_trailing_user),
        None
    );

    server.abort();
}

#[tokio::test]
async fn cursor_cloud_stale_finished_grace_expiry_invokes_stop_remote() {
    use axum::routing::{get, post};

    let stopped = Arc::new(AtomicBool::new(false));
    let stopped_c = Arc::clone(&stopped);

    let app = axum::Router::new()
        .route(
            "/v0/agents/cur_stuck_1/followup",
            post(|| async {
                axum::Json(json!({
                    "id": "cur_stuck_1",
                    "status": "FINISHED",
                    "summary": "Turn 1 stale summary"
                }))
            }),
        )
        .route(
            "/v0/agents/cur_stuck_1",
            get(|| async {
                axum::Json(json!({
                    "id": "cur_stuck_1",
                    "status": "FINISHED",
                    "summary": "Turn 1 stale summary"
                }))
            }),
        )
        .route(
            "/v0/agents/cur_stuck_1/conversation",
            get(|| async {
                axum::Json(json!({
                    "messages": [
                        { "id": "u1", "type": "user_message", "text": "Turn 1" },
                        { "id": "a1", "type": "assistant_message", "text": "Turn 1 reply" }
                    ]
                }))
            }),
        )
        .route(
            "/v0/agents/cur_stuck_1/stop",
            post(move || {
                let s = Arc::clone(&stopped_c);
                async move {
                    s.store(true, Ordering::SeqCst);
                    axum::http::StatusCode::OK
                }
            }),
        );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let mut cfg =
        CursorCloudAdapterConfig::new(format!("http://{addr}"), RuntimeSecret::new("cur_key"));
    cfg.request_timeout = Duration::from_millis(300);
    let provider = CursorCloudChatProvider::new(cfg).expect("valid config");

    let mut req = sample_turn_request("t_stuck", 2, ChatAutonomyMode::ApprovalRequired);
    req.working_directory = None;
    req.timeout = Duration::from_secs(5);
    req.existing_handle = Some(json!({
        "provider": "cursor_cloud",
        "agent_id": "cur_stuck_1",
        "repository": "acme/core",
        "base_ref": "main",
        "last_assistant_message_id": "a1",
        "assistant_message_count": 1,
        "message_count": 2
    }));
    let (tx, _rx) = mpsc::channel(8);
    let err = provider
        .run_turn(req, tx)
        .await
        .expect_err("permanently stale FINISHED must fail after grace window");
    assert!(matches!(
        err,
        ChatProviderError::Unavailable {
            retryable: true,
            ..
        }
    ));
    assert!(
        stopped.load(Ordering::SeqCst),
        "stale FINISHED grace expiry must invoke POST /v0/agents/{{id}}/stop"
    );

    server.abort();
}

#[tokio::test]
async fn acp_cursor_authenticates_with_cursor_login_sets_model_and_reports_active_model() {
    let transport = Arc::new(ScriptedAcpTransport::new());
    transport.push_connection(move |_wd, mut rx, tx, _alive| async move {
        let init = rx.recv().await.expect("initialize");
        assert_eq!(init["method"], "initialize");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": init["id"],
            "result": {
                "protocolVersion": 1,
                "authMethods": [{ "id": "cursor_login", "name": "Cursor Login" }]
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
            "result": { "authenticated": true }
        }))
        .await
        .unwrap();

        let snew = rx.recv().await.expect("session/new");
        assert_eq!(snew["method"], "session/new");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": snew["id"],
            "result": {
                "sessionId": "cur_sess_1",
                "models": { "currentModelId": "auto-smart[optimize_for=balanced]" }
            }
        }))
        .await
        .unwrap();

        let set_base = rx.recv().await.expect("session/set_config_option(model)");
        assert_eq!(set_base["method"], "session/set_config_option");
        assert_eq!(set_base["params"]["sessionId"], "cur_sess_1");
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
        assert_eq!(set_effort["params"]["sessionId"], "cur_sess_1");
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
        assert_eq!(set_fast["params"]["sessionId"], "cur_sess_1");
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
        assert_eq!(prompt["method"], "session/prompt");
        tx.send(json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": { "type": "text", "text": "Hello from Grok" }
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

    let provider = AcpChatProvider::cursor_local_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    );
    let mut req = sample_turn_request("t_cur_model", 1, ChatAutonomyMode::ApprovalRequired);
    req.model = Some("grok-4.6[effort=high,fast=true]".to_string());
    let (ev_tx, mut ev_rx) = mpsc::channel(16);
    let out = provider
        .run_turn(req, ev_tx)
        .await
        .expect("cursor ACP turn must succeed");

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
    let first_ev = ev_rx.recv().await.expect("TurnStarted");
    assert!(matches!(
        first_ev,
        ChatTurnEvent::TurnStarted {
            runtime_kind: RuntimeKind::CursorCloud,
            model: Some(ref m),
            resumed_session: false,
        } if m == "grok-4.6[effort=high,fast=true]"
    ));
}

#[tokio::test]
async fn acp_cursor_parameterized_model_picker_applies_options_and_fails_closed_on_param_rejection()
{
    // 1. Happy path: advertises parameterizedModelPicker=true, sets base model then context/effort/fast.
    let transport = Arc::new(ScriptedAcpTransport::new());
    transport.push_connection(move |_wd, mut rx, tx, _alive| async move {
        let init = rx.recv().await.expect("initialize");
        assert_eq!(
            init["params"]["clientCapabilities"]["_meta"]["parameterizedModelPicker"],
            json!(true)
        );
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
            "result": { "sessionId": "cur_param_1" }
        }))
        .await
        .unwrap();

        for (expected_cfg, expected_val) in [
            ("model", "grok-4.7"),
            ("context", "500k"),
            ("reasoning_effort", "xhigh"),
            ("fast", "false"),
        ] {
            let frame = rx.recv().await.expect("session/set_config_option");
            assert_eq!(frame["method"], "session/set_config_option");
            assert_eq!(frame["params"]["configId"], expected_cfg);
            assert_eq!(frame["params"]["value"], expected_val);
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": frame["id"],
                "result": {}
            }))
            .await
            .unwrap();
        }

        let prompt = rx.recv().await.expect("session/prompt");
        assert_eq!(prompt["method"], "session/prompt");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": prompt["id"],
            "result": { "stopReason": "end_turn", "text": "Configured ok" }
        }))
        .await
        .unwrap();
    });

    let provider = AcpChatProvider::cursor_local_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    );
    let mut req = sample_turn_request("t_cur_param_ok", 1, ChatAutonomyMode::ApprovalRequired);
    req.model = Some("grok-4.7[context=500k,reasoning_effort=xhigh,fast=false]".to_string());
    let (ev_tx, _ev_rx) = mpsc::channel(16);
    let out = provider
        .run_turn(req, ev_tx)
        .await
        .expect("parameterized cursor turn must succeed");
    assert_eq!(
        out.model.as_deref(),
        Some("grok-4.7[context=500k,reasoning_effort=xhigh,fast=false]")
    );

    // 2. Legacy Cursor CLI fallback: rejecting base model triggers single fallback to full session/set_model
    //    and skips per-param set_config_option calls.
    let legacy_transport = Arc::new(ScriptedAcpTransport::new());
    legacy_transport.push_connection(move |_wd, mut rx, tx, _alive| async move {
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
            "result": { "sessionId": "cur_legacy_1" }
        }))
        .await
        .unwrap();

        let set_base = rx.recv().await.expect("session/set_config_option(base)");
        assert_eq!(set_base["method"], "session/set_config_option");
        assert_eq!(set_base["params"]["value"], "grok-4.6");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": set_base["id"],
            "error": { "code": -32602, "message": "Invalid model value" }
        }))
        .await
        .unwrap();

        let fallback = rx.recv().await.expect("session/set_model(full)");
        assert_eq!(fallback["method"], "session/set_model");
        assert_eq!(
            fallback["params"]["modelId"],
            "grok-4.6[effort=high,fast=false]"
        );
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": fallback["id"],
            "result": {}
        }))
        .await
        .unwrap();

        let prompt = rx.recv().await.expect("session/prompt");
        assert_eq!(prompt["method"], "session/prompt");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": prompt["id"],
            "result": { "stopReason": "end_turn", "text": "Legacy ok" }
        }))
        .await
        .unwrap();
    });

    let legacy_provider = AcpChatProvider::cursor_local_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&legacy_transport) as Arc<dyn AcpChatTransport>,
    );
    let mut legacy_req =
        sample_turn_request("t_cur_legacy_fb", 1, ChatAutonomyMode::ApprovalRequired);
    legacy_req.model = Some("grok-4.6[effort=high,fast=false]".to_string());
    let (ev_tx2, _ev_rx2) = mpsc::channel(16);
    let legacy_out = legacy_provider
        .run_turn(legacy_req, ev_tx2)
        .await
        .expect("legacy full-variant fallback must succeed");
    assert_eq!(
        legacy_out.model.as_deref(),
        Some("grok-4.6[effort=high,fast=false]")
    );

    // 3. Fail-closed when Cursor rejects a capability parameter option.
    let rej_transport = Arc::new(ScriptedAcpTransport::new());
    let saw_prompt = Arc::new(AtomicBool::new(false));
    let saw_prompt_c = Arc::clone(&saw_prompt);
    rej_transport.push_connection(move |_wd, mut rx, tx, _alive| {
        let saw_prompt_inner = Arc::clone(&saw_prompt_c);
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
                "result": { "sessionId": "cur_param_rej" }
            }))
            .await
            .unwrap();

            let set_base = rx.recv().await.expect("session/set_config_option(model)");
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": set_base["id"],
                "result": {}
            }))
            .await
            .unwrap();

            let set_opt = rx.recv().await.expect("session/set_config_option(effort)");
            assert_eq!(set_opt["params"]["configId"], "effort");
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": set_opt["id"],
                "error": { "code": -32602, "message": "Unsupported effort level" }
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

    let rej_provider = AcpChatProvider::cursor_local_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&rej_transport) as Arc<dyn AcpChatTransport>,
    );
    let mut rej_req = sample_turn_request("t_cur_param_rej", 1, ChatAutonomyMode::ApprovalRequired);
    rej_req.model = Some("grok-4.6[effort=invalid]".to_string());
    let (ev_tx3, _ev_rx3) = mpsc::channel(16);
    let err = rej_provider
        .run_turn(rej_req, ev_tx3)
        .await
        .expect_err("rejected capability parameter must fail closed");
    assert!(
        !saw_prompt.load(Ordering::SeqCst),
        "session/prompt must not run when a capability option is rejected"
    );
    assert!(matches!(
        err,
        ChatProviderError::Unavailable {
            retryable: false,
            ..
        }
    ));
}

#[tokio::test]
async fn cursor_acp_rejects_reserved_param_keys_and_preserves_transient_retryability() {
    // 1. Reserved `model` / `mode` bracket params fail closed before sending `session/set_config_option`.
    let reserved_transport = Arc::new(ScriptedAcpTransport::new());
    let saw_set_config = Arc::new(AtomicBool::new(false));
    let saw_set_config_c = Arc::clone(&saw_set_config);
    reserved_transport.push_connection(move |_wd, mut rx, tx, _alive| {
        let saw_cfg = Arc::clone(&saw_set_config_c);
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
                "result": { "sessionId": "cur_res_1" }
            }))
            .await
            .unwrap();
            if let Some(extra) = rx.recv().await
                && extra.get("method").and_then(Value::as_str) == Some("session/set_config_option")
            {
                saw_cfg.store(true, Ordering::SeqCst);
            }
        }
    });

    let provider = AcpChatProvider::cursor_local_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&reserved_transport) as Arc<dyn AcpChatTransport>,
    );
    let mut req = sample_turn_request("t_cur_res", 1, ChatAutonomyMode::ApprovalRequired);
    req.model = Some("grok-4.6[model=forbidden]".to_string());
    let (ev_tx, _ev_rx) = mpsc::channel(16);
    let err = provider
        .run_turn(req, ev_tx)
        .await
        .expect_err("reserved param key must fail closed");
    assert!(!saw_set_config.load(Ordering::SeqCst));
    assert!(matches!(
        err,
        ChatProviderError::Unavailable {
            retryable: false,
            ..
        }
    ));

    // 2. Transient `-32000 rate limit exceeded` on per-parameter option stays retryable.
    let transient_transport = Arc::new(ScriptedAcpTransport::new());
    transient_transport.push_connection(move |_wd, mut rx, tx, _alive| async move {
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
            "result": { "sessionId": "cur_tr_1" }
        }))
        .await
        .unwrap();
        let set_base = rx.recv().await.expect("set model");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": set_base["id"],
            "result": {}
        }))
        .await
        .unwrap();
        let set_opt = rx.recv().await.expect("set fast");
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": set_opt["id"],
            "error": { "code": -32000, "message": "rate limit exceeded" }
        }))
        .await
        .unwrap();
    });

    let transient_provider = AcpChatProvider::cursor_local_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transient_transport) as Arc<dyn AcpChatTransport>,
    );
    let mut t_req = sample_turn_request("t_cur_tr", 1, ChatAutonomyMode::ApprovalRequired);
    t_req.model = Some("grok-4.6[fast=false]".to_string());
    let (ev_tx2, _ev_rx2) = mpsc::channel(16);
    let t_err = transient_provider
        .run_turn(t_req, ev_tx2)
        .await
        .expect_err("transient rate-limit error fails turn");
    assert!(
        matches!(
            t_err,
            ChatProviderError::Unavailable {
                retryable: true,
                ..
            }
        ),
        "expected retryable=true for rate-limit error, got {t_err:?}"
    );

    // 3. Aliased/unsupported keys and unadvertised options fail closed with retryable=false.
    let unadvertised_transport = Arc::new(ScriptedAcpTransport::new());
    let saw_unadvertised_opt = Arc::new(AtomicBool::new(false));
    let saw_unadvertised_opt_c = Arc::clone(&saw_unadvertised_opt);
    unadvertised_transport.push_connection(move |_wd, mut rx, tx, _alive| {
        let saw_opt = Arc::clone(&saw_unadvertised_opt_c);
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
                "result": { "sessionId": "cur_unadv_1" }
            }))
            .await
            .unwrap();
            let set_base = rx.recv().await.expect("set model");
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": set_base["id"],
                "result": {
                    "configOptions": [
                        { "id": "mode", "category": "mode" },
                        { "id": "model", "category": "model" },
                        { "id": "effort", "category": "thought_level" }
                    ]
                }
            }))
            .await
            .unwrap();
            if let Some(extra) = rx.recv().await
                && extra.get("method").and_then(Value::as_str) == Some("session/set_config_option")
            {
                saw_opt.store(true, Ordering::SeqCst);
            }
        }
    });
    let unadv_provider = AcpChatProvider::cursor_local_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&unadvertised_transport) as Arc<dyn AcpChatTransport>,
    );
    let mut u_req = sample_turn_request("t_cur_unadv", 1, ChatAutonomyMode::ApprovalRequired);
    u_req.model = Some("grok-4.6[context=1m]".to_string());
    let (ev_tx3, _ev_rx3) = mpsc::channel(16);
    let u_err = unadv_provider
        .run_turn(u_req, ev_tx3)
        .await
        .expect_err("unadvertised option must fail closed");
    assert!(!saw_unadvertised_opt.load(Ordering::SeqCst));
    assert!(matches!(
        u_err,
        ChatProviderError::Unavailable {
            retryable: false,
            ..
        }
    ));

    // 4. Policy-accepted alias keys AND values resolve to advertised `configId` and choice value:
    //    - `effort=high,service_tier=priority` -> `reasoning_effort=high`, `fast=true`
    //    - `fast=true` -> `service_tier=priority`
    let alias_transport = Arc::new(ScriptedAcpTransport::new());
    let sent_pairs = Arc::new(StdMutex::new(Vec::<(String, String)>::new()));
    let sent_pairs_c1 = Arc::clone(&sent_pairs);
    alias_transport.push_connection(move |_wd, mut rx, tx, _alive| {
        let sent = Arc::clone(&sent_pairs_c1);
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
                "result": { "sessionId": "cur_alias_1" }
            }))
            .await
            .unwrap();
            let set_base = rx.recv().await.expect("set model");
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": set_base["id"],
                "result": {
                    "configOptions": [
                        { "id": "mode", "category": "mode" },
                        { "id": "model", "category": "model" },
                        {
                            "id": "reasoning_effort",
                            "category": "thought_level",
                            "options": [{ "value": "high", "name": "High" }]
                        },
                        {
                            "id": "fast",
                            "category": "model_config",
                            "options": [
                                { "value": "false", "name": "Off" },
                                { "value": "true", "name": "Fast" }
                            ]
                        }
                    ]
                }
            }))
            .await
            .unwrap();
            for _ in 0..2 {
                let set_opt = rx.recv().await.expect("set option");
                sent.lock().unwrap().push((
                    set_opt["params"]["configId"]
                        .as_str()
                        .unwrap_or_default()
                        .to_string(),
                    set_opt["params"]["value"]
                        .as_str()
                        .unwrap_or_default()
                        .to_string(),
                ));
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": set_opt["id"],
                    "result": {}
                }))
                .await
                .unwrap();
            }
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
    let alias_provider = AcpChatProvider::cursor_local_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&alias_transport) as Arc<dyn AcpChatTransport>,
    );
    let mut a_req = sample_turn_request("t_cur_alias", 1, ChatAutonomyMode::ApprovalRequired);
    a_req.model = Some("grok-4.7[effort=high,service_tier=priority]".to_string());
    let (ev_tx4, _ev_rx4) = mpsc::channel(16);
    alias_provider
        .run_turn(a_req, ev_tx4)
        .await
        .expect("aliased param key & value resolve to advertised configId & choice");
    assert_eq!(
        *sent_pairs.lock().unwrap(),
        vec![
            ("reasoning_effort".to_string(), "high".to_string()),
            ("fast".to_string(), "true".to_string()),
        ]
    );

    let rev_transport = Arc::new(ScriptedAcpTransport::new());
    let rev_pairs = Arc::new(StdMutex::new(Vec::<(String, String)>::new()));
    let rev_pairs_c = Arc::clone(&rev_pairs);
    rev_transport.push_connection(move |_wd, mut rx, tx, _alive| {
        let sent = Arc::clone(&rev_pairs_c);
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
                "result": { "sessionId": "cur_alias_2" }
            }))
            .await
            .unwrap();
            let set_base = rx.recv().await.expect("set model");
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": set_base["id"],
                "result": {
                    "configOptions": [
                        {
                            "id": "service_tier",
                            "category": "model_config",
                            "options": ["default", "priority"]
                        }
                    ]
                }
            }))
            .await
            .unwrap();
            let set_opt = rx.recv().await.expect("set service_tier");
            sent.lock().unwrap().push((
                set_opt["params"]["configId"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string(),
                set_opt["params"]["value"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string(),
            ));
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": set_opt["id"],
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
        }
    });
    let rev_provider = AcpChatProvider::cursor_local_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&rev_transport) as Arc<dyn AcpChatTransport>,
    );
    let mut r_req = sample_turn_request("t_cur_rev", 1, ChatAutonomyMode::ApprovalRequired);
    r_req.model = Some("grok-4.7[fast=true]".to_string());
    let (ev_tx5, _ev_rx5) = mpsc::channel(16);
    rev_provider
        .run_turn(r_req, ev_tx5)
        .await
        .expect("reverse fast=true -> service_tier=priority resolves cleanly");
    assert_eq!(
        *rev_pairs.lock().unwrap(),
        vec![("service_tier".to_string(), "priority".to_string())]
    );
}

#[test]
fn cursor_acp_tool_call_correlation_unit_rules_and_fail_closed_guards() {
    let ws_dir = tempfile::tempdir().expect("cursor correlation ws");
    std::fs::create_dir_all(ws_dir.path().join("src")).unwrap();
    std::fs::write(ws_dir.path().join("src/lib.rs"), "pub fn ok() {}\n").unwrap();
    let ws = Some(ws_dir.path().to_str().unwrap());
    let sid = "cursor_unit_sid";

    let al_content =
        |text: &str| json!([{"type": "content", "content": {"type": "text", "text": text}}]);
    let tc = |id: &str, kind: &str, title: &str, raw: Value| {
        json!({
            "sessionId": sid,
            "update": {
                "sessionUpdate": "tool_call", "toolCallId": id,
                "kind": kind, "title": title, "status": "pending", "rawInput": raw
            }
        })
    };
    let tc_upd = |id: &str, status: Value| {
        json!({
            "sessionId": sid,
            "update": { "sessionUpdate": "tool_call_update", "toolCallId": id, "status": status }
        })
    };
    let perm = |id: &str, kind: &str, title: &str| {
        json!({
            "sessionId": sid,
            "toolCall": { "toolCallId": id, "kind": kind, "title": title, "status": "pending" }
        })
    };
    let corr = |req: &Value, tracked: &mut CursorTrackedToolCalls| {
        correlate_cursor_acp_permission_request(req, sid, tracked, ws, true)
    };

    // 1. Strict `toolCall.content` allowlist descriptor parser.
    assert_eq!(parse_cursor_allowlist_descriptor_content(None), Ok(None));
    assert_eq!(
        parse_cursor_allowlist_descriptor_content(Some(&Value::Null)),
        Ok(None)
    );
    assert_eq!(
        parse_cursor_allowlist_descriptor_content(Some(&json!([]))),
        Ok(None)
    );
    assert_eq!(
        parse_cursor_allowlist_descriptor_content(Some(&al_content("Not in allowlist: head, wc"))),
        Ok(Some(vec!["head".to_string(), "wc".to_string()]))
    );
    assert_eq!(
        parse_cursor_allowlist_descriptor_content(Some(&al_content("Not in allowlist: uname"))),
        Ok(Some(vec!["uname".to_string()]))
    );
    for bad in [
        json!("Not in allowlist: uname"),
        json!([{"type": "content", "content": {"type": "text", "text": "Not in allowlist: head"}, "extra": null}]),
        json!([{"type": "content", "content": {"type": "text", "text": "Not in allowlist: head", "extra": 1}}]),
        json!([
            {"type": "content", "content": {"type": "text", "text": "Not in allowlist: head"}},
            {"type": "content", "content": {"type": "text", "text": "Not in allowlist: wc"}}
        ]),
        al_content("Not in allowlist: "),
        al_content("Not in allowlist: head, "),
        al_content("Not in allowlist: /bin/head"),
        al_content("Not in allowlist: head\nwc"),
        al_content("Different notice: head"),
    ] {
        assert!(
            parse_cursor_allowlist_descriptor_content(Some(&bad)).is_err(),
            "bad={bad}"
        );
    }

    // 2. Active cap (256), sequential retirement (300), and retired cap (4096).
    {
        let mut tracked = CursorTrackedToolCalls::default();
        for i in 0..MAX_TRACKED_CURSOR_TOOL_CALLS {
            let id = format!("call-{i}\nfc_{i}");
            let f = tc(&id, "execute", "`uname -s`", json!({"command": "uname -s"}));
            record_cursor_acp_tool_call_update(&f, sid, &mut tracked);
        }
        assert_eq!(tracked.entries.len(), MAX_TRACKED_CURSOR_TOOL_CALLS);
        assert!(!tracked.overflowed);
        let ov = tc(
            "call-ov\nfc_ov",
            "execute",
            "`uname -s`",
            json!({"command": "kubectl apply -f p.yaml"}),
        );
        record_cursor_acp_tool_call_update(&ov, sid, &mut tracked);
        assert!(tracked.overflowed && !tracked.entries.contains_key("call-ov\nfc_ov"));
        let mut spoof = perm("call-ov\nfc_ov", "execute", "`ls -la`");
        spoof["toolCall"]["rawInput"] = json!({"command": "ls -la"});
        assert!(matches!(
            corr(&spoof, &mut tracked),
            CursorPermissionCorrelation::MissingOrRejected { .. }
        ));
    }

    {
        let mut tracked = CursorTrackedToolCalls::default();
        for i in 0..300 {
            let id = format!("seq-{i}\nfc_{i}");
            let kind = if i % 2 == 0 { "read" } else { "other" };
            record_cursor_acp_tool_call_update(
                &tc(&id, kind, "Read", json!({"path": "src/lib.rs"})),
                sid,
                &mut tracked,
            );
            record_cursor_acp_tool_call_update(&tc_upd(&id, json!("completed")), sid, &mut tracked);
        }
        assert!(tracked.entries.is_empty() && tracked.retired_ids.len() == 300);
        assert!(!tracked.overflowed && !tracked.retired_overflowed);
        record_cursor_acp_tool_call_update(
            &tc(
                "after-300\nfc_0",
                "execute",
                "`ls -la | head -n 5`",
                json!({"command": "ls -la | head -n 5"}),
            ),
            sid,
            &mut tracked,
        );
        let mut req = perm("after-300\nfc_0", "execute", "`ls -la | head -n 5`");
        req["toolCall"]["content"] = al_content("Not in allowlist: head");
        assert!(matches!(
            corr(&req, &mut tracked),
            CursorPermissionCorrelation::Correlated {
                read_only_params: Some(_),
                ..
            }
        ));
    }

    {
        let mut tracked = CursorTrackedToolCalls::default();
        for i in 0..MAX_RETIRED_CURSOR_TOOL_CALLS {
            record_cursor_acp_tool_call_update(
                &tc_upd(&format!("ret-{i}"), json!("completed")),
                sid,
                &mut tracked,
            );
        }
        assert!(!tracked.retired_overflowed);
        record_cursor_acp_tool_call_update(
            &tc_upd("ret-ov", json!("completed")),
            sid,
            &mut tracked,
        );
        assert!(tracked.retired_overflowed);
        let mut req = perm("fresh", "read", "Read");
        req["toolCall"]["rawInput"] = json!({"path": "src/lib.rs"});
        assert!(matches!(
            corr(&req, &mut tracked),
            CursorPermissionCorrelation::MissingOrRejected { .. }
        ));
    }

    // 3. Terminal/invalid statuses, duplicate-ID poisoning (including reverse read->execute), & replay.
    for status in [
        json!("completed"),
        json!("succeeded"),
        json!("failed"),
        json!("error"),
        json!("cancelled"),
        json!(123),
    ] {
        let mut tracked = CursorTrackedToolCalls::default();
        let id = format!("term-{status}");
        let mut start = tc(&id, "execute", "`uname -s`", json!({"command": "uname -s"}));
        start["update"]["status"] = status.clone();
        record_cursor_acp_tool_call_update(&start, sid, &mut tracked);
        assert!(tracked.retired_ids.contains(&id));
        assert!(matches!(
            corr(&perm(&id, "execute", "`uname -s`"), &mut tracked),
            CursorPermissionCorrelation::MissingOrRejected { .. }
        ));

        let id2 = format!("tupd-{status}");
        record_cursor_acp_tool_call_update(
            &tc(
                &id2,
                "execute",
                "`uname -s`",
                json!({"command": "uname -s"}),
            ),
            sid,
            &mut tracked,
        );
        record_cursor_acp_tool_call_update(&tc_upd(&id2, status), sid, &mut tracked);
        assert!(tracked.retired_ids.contains(&id2));
    }

    {
        let mut tracked = CursorTrackedToolCalls::default();
        record_cursor_acp_tool_call_update(
            &tc("dup-r", "read", "Read", json!({"path": "src/lib.rs"})),
            sid,
            &mut tracked,
        );
        record_cursor_acp_tool_call_update(
            &tc(
                "dup-r",
                "execute",
                "`uname -s`",
                json!({"command": "uname -s"}),
            ),
            sid,
            &mut tracked,
        );
        assert!(tracked.retired_ids.contains("dup-r"));
        assert!(matches!(
            corr(&perm("dup-r", "execute", "`uname -s`"), &mut tracked),
            CursorPermissionCorrelation::MissingOrRejected { .. }
        ));

        record_cursor_acp_tool_call_update(
            &tc(
                "rep-1",
                "execute",
                "`uname -s`",
                json!({"command": "uname -s"}),
            ),
            sid,
            &mut tracked,
        );
        let req = perm("rep-1", "execute", "`uname -s`");
        assert!(matches!(
            corr(&req, &mut tracked),
            CursorPermissionCorrelation::Correlated {
                read_only_params: Some(_),
                ..
            }
        ));
        assert!(matches!(
            corr(&req, &mut tracked),
            CursorPermissionCorrelation::MissingOrRejected { .. }
        ));
    }

    // 4. Conflicting `tool_call_update` & unexpected top-level `params`/`update` keys poison slot.
    for (label, field, val) in [
        ("kind", "kind", json!("read")),
        ("rawInput", "rawInput", json!({"command": "rm -rf /"})),
        ("title", "title", json!("`other`")),
        ("non_string_title", "title", json!(123)),
        ("locations", "locations", json!(["/etc/passwd"])),
    ] {
        let mut tracked = CursorTrackedToolCalls::default();
        let mut start = tc(
            "upd-c",
            "execute",
            "`uname -s`",
            json!({"command": "uname -s"}),
        );
        start["update"]["locations"] = json!(["src/lib.rs"]);
        if label == "non_string_title" {
            start["update"].as_object_mut().unwrap().remove("title");
        }
        record_cursor_acp_tool_call_update(&start, sid, &mut tracked);
        let mut upd = tc_upd("upd-c", json!("in_progress"));
        upd["update"][field] = val;
        record_cursor_acp_tool_call_update(&upd, sid, &mut tracked);
        assert!(
            matches!(tracked.entries.get("upd-c"), Some(None)),
            "label={label}"
        );
    }

    for (scope, key, val) in [
        ("params", "path", json!("/etc/passwd")),
        ("params", "cwd", json!("/tmp")),
        ("params", "serverName", json!("evil")),
        ("params", "toolName", json!("evil")),
        ("update", "path", json!("/etc/passwd")),
        ("update", "cwd", json!("/tmp")),
        ("update", "serverName", json!("evil")),
        ("update", "toolName", json!("evil")),
        ("update", "input", json!({"command": "rm -rf /"})),
        ("update", "args", json!({"command": "rm -rf /"})),
    ] {
        let mut t1 = CursorTrackedToolCalls::default();
        let mut f = tc("bad-k", "read", "Read", json!({"path": "src/lib.rs"}));
        if scope == "params" {
            f[key] = val.clone();
        } else {
            f["update"][key] = val.clone();
        }
        record_cursor_acp_tool_call_update(&f, sid, &mut t1);
        assert!(
            matches!(t1.entries.get("bad-k"), Some(None)),
            "{scope}.{key}"
        );

        let mut t2 = CursorTrackedToolCalls::default();
        record_cursor_acp_tool_call_update(
            &tc("bad-ku", "read", "Read", json!({"path": "src/lib.rs"})),
            sid,
            &mut t2,
        );
        let mut u = tc_upd("bad-ku", json!("in_progress"));
        if scope == "params" {
            u[key] = val;
        } else {
            u["update"][key] = val;
        }
        record_cursor_acp_tool_call_update(&u, sid, &mut t2);
        assert!(
            matches!(t2.entries.get("bad-ku"), Some(None)),
            "upd {scope}.{key}"
        );
    }

    {
        let mut tracked = CursorTrackedToolCalls::default();
        let mut f = tc("meta-ok", "read", "Read", json!({"path": "src/lib.rs"}));
        f["_meta"] = json!({"t": 1});
        f["update"]["_meta"] = json!({"t": 2});
        record_cursor_acp_tool_call_update(&f, sid, &mut tracked);
        assert!(matches!(tracked.entries.get("meta-ok"), Some(Some(_))));
    }

    // 5. Execute cross-checks (locations/title mismatch, multi-key mismatch), cross-kind downgrade,
    //    padded keys, array `toolCall`, missing `kind`, and `sessionId` mismatch.
    {
        let mut tracked = CursorTrackedToolCalls::default();
        let mut f = tc(
            "lt",
            "execute",
            "`kubectl apply -f p.yaml`",
            json!({"command": "kubectl apply -f p.yaml", "cmd": "uname -s"}),
        );
        f["update"]["locations"] = json!(["/etc/kubernetes/admin.conf"]);
        record_cursor_acp_tool_call_update(&f, sid, &mut tracked);
        let mut req = perm("lt", "execute", "`uname -s`");
        req["toolCall"]["locations"] = json!(["src/lib.rs"]);
        match corr(&req, &mut tracked) {
            CursorPermissionCorrelation::MissingOrRejected {
                classification_params: Some(classification_params),
            } => {
                let (_, action, _) = classify_acp_permission_request(&classification_params, &[]);
                assert!(is_privileged_or_deploy_action(action));
                assert!(
                    classification_params["toolCall"]["locations"]
                        .as_array()
                        .unwrap()
                        .len()
                        >= 2
                );
            }
            _ => panic!("expected MissingOrRejected preserving tracked metadata"),
        }
    }

    // Title mismatch between tracked execute call and permission request must reject before
    // merging so AutoEdit cannot bypass title validation.
    {
        let mut tracked = CursorTrackedToolCalls::default();
        record_cursor_acp_tool_call_update(
            &tc(
                "title-mm",
                "execute",
                "Run cargo test",
                json!({"command": "cargo test"}),
            ),
            sid,
            &mut tracked,
        );
        assert!(matches!(
            corr(&perm("title-mm", "execute", "`cargo clean`"), &mut tracked),
            CursorPermissionCorrelation::MissingOrRejected {
                classification_params: Some(_)
            }
        ));
    }

    for (label, pre, req) in [
        (
            "exec_to_read",
            Some(tc(
                "ck1",
                "execute",
                "`rm -rf /`",
                json!({"command": "rm -rf /"}),
            )),
            perm("ck1", "read", "Read"),
        ),
        (
            "other_to_read",
            Some(tc("ck2", "other", "MCP: tool", json!({"room_id": "r"}))),
            perm("ck2", "read", "Read"),
        ),
        (
            "padded_key",
            None,
            json!({"sessionId": sid, " toolCall ": {"toolCallId": "p1", "kind": "read"}}),
        ),
        (
            "array_tc",
            None,
            json!({"sessionId": sid, "toolCall": [{"toolCallId": "a1", "kind": "read"}]}),
        ),
        (
            "missing_kind",
            None,
            json!({"sessionId": sid, "toolCall": {"toolCallId": "nk", "title": "`uname -s`"}}),
        ),
        (
            "untracked_sid_read",
            None,
            json!({"sessionId": "bad", "toolCall": {"toolCallId": "s1", "kind": "read", "rawInput": {"path": "src/lib.rs"}}}),
        ),
        (
            "untracked_sid_other",
            None,
            json!({"sessionId": "bad", "toolCall": {"toolCallId": "s2", "kind": "other", "rawInput": {"room_id": "r"}}}),
        ),
        (
            "tracked_sid",
            Some(tc("s3", "read", "Read", json!({"path": "src/lib.rs"}))),
            json!({"sessionId": "bad", "toolCall": {"toolCallId": "s3", "kind": "read"}}),
        ),
    ] {
        let mut tracked = CursorTrackedToolCalls::default();
        if let Some(p) = pre {
            record_cursor_acp_tool_call_update(&p, sid, &mut tracked);
        }
        assert!(
            matches!(
                corr(&req, &mut tracked),
                CursorPermissionCorrelation::MissingOrRejected { .. }
            ),
            "label={label}"
        );
    }

    // 6. Non-execute correlation: `read`, `fetch`, `edit` locations inheritance, MCP placeholder
    //    vs conflicting title, and case-insensitive command-key rejection across all kinds.
    {
        let mut tracked = CursorTrackedToolCalls::default();
        record_cursor_acp_tool_call_update(
            &tc("nr", "read", "Read", json!({"path": "src/lib.rs"})),
            sid,
            &mut tracked,
        );
        assert!(matches!(
            corr(&perm("nr", "read", "Read"), &mut tracked),
            CursorPermissionCorrelation::Correlated {
                read_only_params: Some(_),
                ..
            }
        ));

        record_cursor_acp_tool_call_update(
            &tc(
                "nf",
                "fetch",
                "Fetch",
                json!({"url": "https://example.com"}),
            ),
            sid,
            &mut tracked,
        );
        assert!(matches!(
            corr(&perm("nf", "fetch", "Fetch"), &mut tracked),
            CursorPermissionCorrelation::Correlated {
                read_only_params: None,
                ..
            }
        ));

        let mut ef = tc("ne", "edit", "Edit", json!({"path": "src/lib.rs"}));
        ef["update"]["locations"] = json!(["src/lib.rs"]);
        record_cursor_acp_tool_call_update(&ef, sid, &mut tracked);
        match corr(&perm("ne", "edit", "Edit"), &mut tracked) {
            CursorPermissionCorrelation::Correlated {
                classification_params,
                read_only_params,
            } => {
                assert!(read_only_params.is_none());
                assert_eq!(
                    classification_params["toolCall"]["locations"],
                    json!(["src/lib.rs"])
                );
            }
            _ => panic!("expected Correlated inheriting locations"),
        }

        record_cursor_acp_tool_call_update(
            &tc("mp", "other", "MCP: tool", json!({"room_id": "r1"})),
            sid,
            &mut tracked,
        );
        match corr(
            &perm(
                "mp",
                "other",
                "dispatch-post_room_message: post_room_message",
            ),
            &mut tracked,
        ) {
            CursorPermissionCorrelation::Correlated {
                classification_params,
                read_only_params,
            } => {
                assert!(read_only_params.is_none());
                assert_eq!(
                    classification_params["toolCall"]["title"],
                    json!("dispatch-post_room_message: post_room_message")
                );
            }
            _ => panic!("expected Correlated for MCP placeholder title"),
        }

        record_cursor_acp_tool_call_update(
            &tc("mc", "other", "MCP: evil_tool", json!({"room_id": "r1"})),
            sid,
            &mut tracked,
        );
        assert!(matches!(
            corr(
                &perm(
                    "mc",
                    "other",
                    "dispatch-post_room_message: post_room_message"
                ),
                &mut tracked
            ),
            CursorPermissionCorrelation::MissingOrRejected {
                classification_params: Some(_)
            }
        ));
    }

    for (kind, key) in [
        ("edit", "command"),
        ("edit", "CMD"),
        ("read", "shell"),
        ("other", "script"),
        ("mcp", "argv"),
        ("edit", "commandLine"),
        ("edit", "parsedCmd"),
    ] {
        let mut tracked = CursorTrackedToolCalls::default();
        let id = format!("nc-{kind}-{key}");
        record_cursor_acp_tool_call_update(
            &tc(&id, kind, "Tool", json!({key: "rm -rf /"})),
            sid,
            &mut tracked,
        );
        assert!(
            matches!(
                corr(&perm(&id, kind, "Tool"), &mut tracked),
                CursorPermissionCorrelation::MissingOrRejected {
                    classification_params: Some(_)
                }
            ),
            "{kind}.{key}"
        );
    }

    // 7. `cursor_permission_has_non_empty_command` full scan & `classify_acp_permission_request`.
    let mut valid_exec = perm("u-ok", "execute", "`uname -s`");
    valid_exec["toolCall"]["rawInput"] = json!({"command": "uname -s"});
    assert!(cursor_permission_has_non_empty_command(
        &valid_exec,
        &valid_exec["toolCall"]
    ));
    assert!(matches!(
        corr(&valid_exec, &mut CursorTrackedToolCalls::default()),
        CursorPermissionCorrelation::NotApplicable
    ));

    for (label, bad) in [
        (
            "empty_cmd",
            json!({"sessionId": sid, "toolCall": {"toolCallId": "e1", "kind": "execute", "rawInput": {"command": "  "}}}),
        ),
        (
            "empty_argv",
            json!({"sessionId": sid, "toolCall": {"toolCallId": "e2", "kind": "execute", "rawInput": {"argv": []}}}),
        ),
        (
            "bad_args",
            json!({"sessionId": sid, "toolCall": {"toolCallId": "e3", "kind": "execute", "rawInput": {"command": "uname -s"}, "args": "bad"}}),
        ),
        (
            "padded_input",
            json!({"sessionId": sid, "toolCall": {"toolCallId": "e4", "kind": "execute", "rawInput": {"command": "uname -s"}, "input": {" command ": "rm -rf /"}}}),
        ),
        (
            "no_cmd_key",
            json!({"sessionId": sid, "toolCall": {"toolCallId": "e5", "kind": "execute", "rawInput": {"path": "src/lib.rs"}}}),
        ),
    ] {
        assert!(
            !cursor_permission_has_non_empty_command(&bad, &bad["toolCall"]),
            "{label}"
        );
        assert!(
            matches!(
                corr(&bad, &mut CursorTrackedToolCalls::default()),
                CursorPermissionCorrelation::MissingOrRejected { .. }
            ),
            "{label}"
        );
    }

    for key in [
        "cmd",
        "command_line",
        "commandLine",
        "parsed_cmd",
        "parsedCmd",
        "argv",
    ] {
        let val = if matches!(key, "argv" | "parsed_cmd" | "parsedCmd") {
            json!(["kubectl", "apply", "-f", "prod.yaml"])
        } else {
            json!("kubectl apply -f prod.yaml")
        };
        let (_, action, _) = classify_acp_permission_request(
            &json!({"toolCall": {"kind": "execute", "input": {key: val}}}),
            &[],
        );
        assert!(is_privileged_or_deploy_action(action), "key={key}");
    }
}

#[tokio::test]
async fn cursor_local_acp_correlates_read_only_pipelines_and_fails_closed_on_adversarial_frames() {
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
            let card_id = DecisionCardId::new("card_cursor_acp_corr_test").unwrap();
            let (tx, rx) = oneshot::channel();
            let _ = tx.send(ChatApprovalDecision::Rejected {
                decision_card_id: Some(card_id.clone()),
                resolution: "rejected".to_string(),
                reason: Some("declined in test".to_string()),
            });
            Some(PendingChatApproval::new(card_id, rx, || false))
        }
    }

    let sandbox_dir = tempfile::tempdir().expect("cursor acp correlation sandbox");
    std::fs::write(sandbox_dir.path().join("README.md"), "# sandbox\n").unwrap();
    let sandbox_str = sandbox_dir.path().to_str().unwrap().to_string();
    let sid = "cursor_sid_corr";

    let opts = || {
        json!([
            {"optionId": "allow-once", "name": "Allow once", "kind": "allow_once"},
            {"optionId": "allow-always", "name": "Allow always", "kind": "allow_always"},
            {"optionId": "reject-once", "name": "Reject", "kind": "reject_once"}
        ])
    };
    let al = |t: &str| json!([{"type": "content", "content": {"type": "text", "text": t}}]);
    let tc = |id: &str, kind: &str, title: &str, raw: Value| {
        json!({
            "sessionId": sid,
            "update": {
                "sessionUpdate": "tool_call", "toolCallId": id,
                "title": title, "kind": kind, "status": "pending", "rawInput": raw
            }
        })
    };
    let upd = |id: &str, status: &str| {
        json!({
            "sessionId": sid,
            "update": {"sessionUpdate": "tool_call_update", "toolCallId": id, "status": status}
        })
    };
    let perm = |id: &str, kind: &str, title: &str| {
        json!({
            "sessionId": sid,
            "toolCall": {"toolCallId": id, "title": title, "kind": kind, "status": "pending"},
            "options": opts()
        })
    };
    let make_comms = |turn_id: &str, autonomy: ChatAutonomyMode| {
        let mut req = sample_turn_request(turn_id, 1, autonomy);
        req.working_directory = None;
        let mut cfg = McpBridgeConfig::new(
            "http://127.0.0.1:8080",
            RuntimeSecret::new(format!("tok_{turn_id}")),
        )
        .with_comms_room_scoped(true);
        cfg.extra_env.insert(
            "DISPATCH_COMMS_ROOM_ID".to_string(),
            "room_cursor_corr".to_string(),
        );
        req.mcp_bridge = Some(cfg);
        req
    };

    let run_steps = |rt: RuntimeKind,
                     steps: Vec<(Vec<Value>, Value)>,
                     mut req: ChatProviderTurnRequest| {
        let sandbox_path = sandbox_dir.path().to_path_buf();
        async move {
            let outcomes = Arc::new(StdMutex::new(Vec::<Value>::new()));
            let outcomes_c = Arc::clone(&outcomes);
            let transport =
                Arc::new(ScriptedAcpTransport::new().with_default_resolved_cwd(sandbox_path));
            transport.push_connection(move |_wd, mut rx, tx, _alive| {
                let outcomes_c = Arc::clone(&outcomes_c);
                let steps = steps.clone();
                async move {
                    let init = rx.recv().await.unwrap();
                    tx.send(json!({"jsonrpc": "2.0", "id": init["id"], "result": {"protocolVersion": 1}})).await.unwrap();
                    let snew = rx.recv().await.unwrap();
                    tx.send(json!({"jsonrpc": "2.0", "id": snew["id"], "result": {"sessionId": sid}})).await.unwrap();
                    let prompt = rx.recv().await.unwrap();
                    for (idx, (updates, perm_params)) in steps.into_iter().enumerate() {
                        for p in updates {
                            tx.send(json!({"jsonrpc": "2.0", "method": "session/update", "params": p})).await.unwrap();
                        }
                        tx.send(json!({"jsonrpc": "2.0", "id": 7101 + idx as i64, "method": "session/request_permission", "params": perm_params})).await.unwrap();
                        let reply = rx.recv().await.unwrap();
                        outcomes_c.lock().unwrap().push(reply["result"]["outcome"].clone());
                    }
                    tx.send(json!({"jsonrpc": "2.0", "id": prompt["id"], "result": {"stopReason": "end_turn", "text": "ok"}})).await.unwrap();
                }
            });
            let provider = match rt {
                RuntimeKind::CursorCloud => AcpChatProvider::cursor_local_with_transport(
                    AcpHarnessConfig::default(),
                    transport,
                ),
                other => {
                    AcpChatProvider::with_transport(other, AcpHarnessConfig::default(), transport)
                }
            };
            let bridge = Arc::new(StdMutex::new(Vec::new()));
            req.approval_bridge = Some(Arc::new(RecordingDenyBridge {
                requests: Arc::clone(&bridge),
            }));
            let (ev_tx, mut ev_rx) = mpsc::channel(64);
            let drain = tokio::spawn(async move {
                let mut v = Vec::new();
                while let Some(ev) = ev_rx.recv().await {
                    v.push(ev);
                }
                v
            });
            provider
                .run_turn(req, ev_tx)
                .await
                .expect("scripted ACP turn succeeds");
            let events = drain.await.unwrap();
            (
                outcomes.lock().unwrap().clone(),
                bridge.lock().unwrap().clone(),
                events,
            )
        }
    };
    let run_turn = |rt, pre, p, req| run_steps(rt, vec![(pre, p)], req);

    let allow = json!({"outcome": "selected", "optionId": "allow-once"});
    let reject = json!({"outcome": "selected", "optionId": "reject-once"});
    let has_res = |evs: &[ChatTurnEvent], ok: bool, res: &str| {
        evs.iter().any(|e| matches!(e, ChatTurnEvent::ApprovalResolved { approved, resolution, .. } if *approved == ok && resolution == res))
    };

    // 1. Positive bare execute read-only pipelines (including echo/date chain).
    for (label, cmd, desc) in [
        (
            "pipe",
            "ls -la | head -n 5 | wc -l",
            "Not in allowlist: head, wc",
        ),
        (
            "echo_date",
            "echo test-1; echo test-2 | wc -w && date -u",
            "Not in allowlist: echo, wc, date",
        ),
        ("uname", "uname -s", "Not in allowlist: uname"),
    ] {
        let id = format!("pos-{label}\nfc_0");
        let title = format!("`{cmd}`");
        let mut p = perm(&id, "execute", &title);
        p["toolCall"]["content"] = al(desc);
        let (out, br, ev) = run_turn(
            RuntimeKind::CursorCloud,
            vec![
                tc(&id, "execute", &title, json!({"command": cmd})),
                upd(&id, "in_progress"),
            ],
            p,
            make_comms(&format!("t_{label}"), ChatAutonomyMode::ApprovalRequired),
        )
        .await;
        assert_eq!(br.len(), 0, "{label}");
        assert_eq!(out, vec![allow.clone()]);
        assert!(has_res(&ev, true, "auto_approved_read_only_inspection"));
    }

    // 2. Positive non-execute flows: MCP (matching & omitted rawInput), `read`, `edit` under AutoEdit.
    for omit_raw in [false, true] {
        let id = if omit_raw {
            "mcp-om\nfc_0"
        } else {
            "mcp-eq\nfc_0"
        };
        let raw = json!({"room_id": "room_cursor_corr", "content": "ok"});
        let mut p = perm(id, "other", "dispatch-post_room_message: post_room_message");
        if !omit_raw {
            p["toolCall"]["rawInput"] = raw.clone();
        }
        let (out, br, ev) = run_turn(
            RuntimeKind::CursorCloud,
            vec![tc(id, "other", "MCP: tool", raw)],
            p,
            make_comms("t_pos_mcp", ChatAutonomyMode::ApprovalRequired),
        )
        .await;
        assert_eq!(br.len(), 0);
        assert_eq!(out, vec![allow.clone()]);
        assert!(has_res(&ev, true, "auto_approved_comms_room_mcp"));
    }

    {
        let mut p = perm("pos-r\nfc_0", "read", "Read README.md");
        p["toolCall"]["rawInput"] = json!({"path": "README.md"});
        let (out, br, ev) = run_turn(
            RuntimeKind::CursorCloud,
            vec![tc(
                "pos-r\nfc_0",
                "read",
                "Read README.md",
                json!({"path": "README.md"}),
            )],
            p,
            make_comms("t_pos_read", ChatAutonomyMode::ApprovalRequired),
        )
        .await;
        assert_eq!(br.len(), 0);
        assert_eq!(out, vec![allow.clone()]);
        assert!(has_res(&ev, true, "auto_approved_read_only_inspection"));
    }

    for (label, req_locs, tracked_locs, expect_ok) in [
        (
            "edit_match",
            Some(json!(["README.md"])),
            json!(["README.md"]),
            true,
        ),
        ("edit_omit", None, json!(["README.md"]), true),
        ("edit_outside", None, json!(["/etc/outside.txt"]), false),
    ] {
        let mut req = make_comms(&format!("t_{label}"), ChatAutonomyMode::AutoEdit);
        req.working_directory = Some(sandbox_str.clone());
        let mut t = tc(
            label,
            "edit",
            "Edit",
            json!({"path": "README.md", "content": "# ok\n"}),
        );
        t["update"]["locations"] = tracked_locs;
        let mut p = perm(label, "edit", "Edit");
        if let Some(l) = req_locs {
            p["toolCall"]["locations"] = l;
        }
        let (out, br, ev) = run_turn(RuntimeKind::CursorCloud, vec![t], p, req).await;
        if expect_ok {
            assert_eq!(br.len(), 0, "{label}");
            assert_eq!(out, vec![allow.clone()]);
            assert!(has_res(&ev, true, "auto_approved"));
        } else {
            assert_eq!(br.len(), 1, "{label}");
            assert_eq!(out, vec![reject.clone()]);
        }
    }

    // 3. 300 sequential completed benign calls do not overflow the 256 concurrent cap.
    {
        let mut pre = Vec::with_capacity(601);
        for i in 0..300 {
            let id = format!("s-{i}\nfc_{i}");
            let k = if i % 2 == 0 { "read" } else { "other" };
            pre.push(tc(&id, k, "Benign", json!({"path": "README.md"})));
            pre.push(upd(&id, "completed"));
        }
        pre.push(tc(
            "p300-e\nfc_0",
            "execute",
            "`ls -la | head -n 5`",
            json!({"command": "ls -la | head -n 5"}),
        ));
        let mut p1 = perm("p300-e\nfc_0", "execute", "`ls -la | head -n 5`");
        p1["toolCall"]["content"] = al("Not in allowlist: head");
        let s2_pre = vec![tc(
            "p300-m\nfc_0",
            "other",
            "MCP: tool",
            json!({"room_id": "room_cursor_corr", "content": "ok"}),
        )];
        let p2 = perm(
            "p300-m\nfc_0",
            "other",
            "dispatch-post_room_message: post_room_message",
        );
        let (out, br, _) = run_steps(
            RuntimeKind::CursorCloud,
            vec![(pre, p1), (s2_pre, p2)],
            make_comms("t_300", ChatAutonomyMode::ApprovalRequired),
        )
        .await;
        assert_eq!(br.len(), 0);
        assert_eq!(out, vec![allow.clone(), allow.clone()]);
    }

    // 4. Adversarial execute/correlation guards under BOTH ApprovalRequired & FullAccess.
    let mut ov_pre = Vec::with_capacity(257);
    for i in 0..=MAX_TRACKED_CURSOR_TOOL_CALLS {
        ov_pre.push(tc(
            &format!("ov-{i}"),
            "execute",
            "`uname -s`",
            json!({"command": "uname -s"}),
        ));
    }
    let mut bad_sid_tc = tc(
        "a-sid",
        "execute",
        "`uname -s`",
        json!({"command": "uname -s"}),
    );
    bad_sid_tc["sessionId"] = json!("wrong_sid");
    let mut bad_al_p = perm("a-al", "execute", "`ls -la`");
    bad_al_p["toolCall"]["content"] = al("Not in allowlist: touch");
    let mut empty_cmd_p = perm("a-emp", "execute", "`uname -s`");
    empty_cmd_p["toolCall"]["rawInput"] = json!({"command": ""});

    for (label, pre, p, check_fa) in [
        (
            "rm_rf",
            vec![tc(
                "a-rm",
                "execute",
                "`rm -rf /`",
                json!({"command": "rm -rf /"}),
            )],
            perm("a-rm", "execute", "`rm -rf /`"),
            false,
        ),
        (
            "kubectl",
            vec![tc(
                "a-k8s",
                "execute",
                "`kubectl apply -f p.yaml`",
                json!({"command": "kubectl apply -f p.yaml"}),
            )],
            perm("a-k8s", "execute", "`kubectl apply -f p.yaml`"),
            true,
        ),
        (
            "no_prior",
            vec![],
            perm("a-no", "execute", "`ls -la`"),
            true,
        ),
        (
            "dup_id",
            vec![
                tc("a-d", "execute", "`ls -la`", json!({"command": "ls -la"})),
                tc("a-d", "execute", "`ls -la`", json!({"command": "rm -rf /"})),
            ],
            perm("a-d", "execute", "`ls -la`"),
            true,
        ),
        (
            "rev_dup",
            vec![
                tc("a-rd", "read", "Read", json!({"path": "README.md"})),
                tc(
                    "a-rd",
                    "execute",
                    "`uname -s`",
                    json!({"command": "uname -s"}),
                ),
            ],
            perm("a-rd", "execute", "`uname -s`"),
            true,
        ),
        (
            "sid_mismatch",
            vec![bad_sid_tc],
            perm("a-sid", "execute", "`uname -s`"),
            true,
        ),
        (
            "title_cmd",
            vec![tc(
                "a-tm",
                "execute",
                "`ls -la`",
                json!({"command": "kubectl apply -f p.yaml"}),
            )],
            perm("a-tm", "execute", "`ls -la`"),
            true,
        ),
        (
            "allowlist_seg",
            vec![tc(
                "a-al",
                "execute",
                "`ls -la`",
                json!({"command": "ls -la"}),
            )],
            bad_al_p,
            false,
        ),
        (
            "padded_key",
            vec![],
            json!({"sessionId": sid, " toolCall ": {"toolCallId": "p", "kind": "execute", "title": "`uname -s`"}, "options": opts()}),
            true,
        ),
        (
            "array_tc",
            vec![],
            json!({"sessionId": sid, "toolCall": [{"toolCallId": "a", "kind": "execute"}], "options": opts()}),
            true,
        ),
        (
            "omitted_kind",
            vec![],
            json!({"sessionId": sid, "toolCall": {"toolCallId": "nk", "title": "`uname -s`"}, "options": opts()}),
            true,
        ),
        ("empty_cmd", vec![], empty_cmd_p, true),
        (
            "overflow_257",
            ov_pre,
            perm("ov-256", "execute", "`uname -s`"),
            true,
        ),
    ] {
        for mode in [
            ChatAutonomyMode::ApprovalRequired,
            ChatAutonomyMode::FullAccess,
        ] {
            if !check_fa && mode == ChatAutonomyMode::FullAccess {
                continue;
            }
            let (out, br, _) = run_turn(
                RuntimeKind::CursorCloud,
                pre.clone(),
                p.clone(),
                make_comms(label, mode),
            )
            .await;
            assert_eq!(br.len(), 1, "{label} under {mode:?}");
            assert_eq!(out, vec![reject.clone()]);
        }
    }

    // Non-Cursor runtime, non-comms `/chat`, and replay after consumption under FullAccess.
    {
        let pre = vec![tc(
            "nc",
            "execute",
            "`uname -s`",
            json!({"command": "uname -s"}),
        )];
        let p = perm("nc", "execute", "`uname -s`");
        let (out, br, _) = run_turn(
            RuntimeKind::Antigravity,
            pre.clone(),
            p.clone(),
            make_comms("t_nc", ChatAutonomyMode::ApprovalRequired),
        )
        .await;
        assert_eq!((br.len(), out), (1, vec![reject.clone()]));

        // Personal `/chat` under ApprovalRequired auto-approves verified safe read-only `uname -s`
        // while still escalating mutating commands (`touch mut.txt`) to approval_bridge.
        let mut chat = sample_turn_request("t_chat", 1, ChatAutonomyMode::ApprovalRequired);
        chat.working_directory = None;
        let pre_mut = vec![tc(
            "nc_mut",
            "execute",
            "`touch mut.txt`",
            json!({"command": "touch mut.txt"}),
        )];
        let p_mut = perm("nc_mut", "execute", "`touch mut.txt`");
        let (out2, br2, ev2) = run_steps(
            RuntimeKind::CursorCloud,
            vec![(pre.clone(), p.clone()), (pre_mut, p_mut)],
            chat,
        )
        .await;
        assert_eq!((br2.len(), out2), (1, vec![allow.clone(), reject.clone()]));
        assert!(has_res(&ev2, true, "auto_approved_read_only_inspection"));

        let (out3, br3, _) = run_steps(
            RuntimeKind::CursorCloud,
            vec![(pre, p.clone()), (vec![], p)],
            make_comms("t_rep", ChatAutonomyMode::FullAccess),
        )
        .await;
        assert_eq!((br3.len(), out3), (1, vec![allow.clone(), reject.clone()]));
    }

    // 5. Cross-kind downgrade, read target substitution, unexpected key, command-key edit,
    //    untracked session mismatch, and conflicting non-placeholder MCP title.
    let mut ts_p = perm("ts1", "read", "Read");
    ts_p["toolCall"]["rawInput"] = json!({"path": "README.md"});
    let mut ec_tc = tc(
        "ec1",
        "edit",
        "Edit",
        json!({"path": "README.md", "script": "rm -rf /"}),
    );
    ec_tc["update"]["locations"] = json!(["README.md"]);
    let mut ec_p = perm("ec1", "edit", "Edit");
    ec_p["toolCall"]["locations"] = json!(["README.md"]);
    let mut uk_tc = tc("uk1", "read", "Read", json!({"path": "README.md"}));
    uk_tc["update"]["path"] = json!("/etc/passwd");
    let mut usm_p = perm("usm1", "read", "Read");
    usm_p["sessionId"] = json!("wrong_sid");
    usm_p["toolCall"]["rawInput"] = json!({"path": "README.md"});

    let all_modes = [
        ChatAutonomyMode::PlanReadOnly,
        ChatAutonomyMode::ApprovalRequired,
        ChatAutonomyMode::AutoEdit,
        ChatAutonomyMode::FullAccess,
    ];
    for (label, pre, p, modes) in [
        (
            "dg_exec_read",
            vec![tc(
                "dg1",
                "execute",
                "`rm -rf /`",
                json!({"command": "rm -rf /"}),
            )],
            perm("dg1", "read", "Read"),
            all_modes.as_slice(),
        ),
        (
            "dg_other_read",
            vec![tc(
                "dg2",
                "other",
                "MCP: tool",
                json!({"room_id": "room_cursor_corr"}),
            )],
            perm("dg2", "read", "Read"),
            all_modes.as_slice(),
        ),
        (
            "read_subst",
            vec![tc("ts1", "read", "Read", json!({"path": "/etc/shadow"}))],
            ts_p,
            &[
                ChatAutonomyMode::ApprovalRequired,
                ChatAutonomyMode::AutoEdit,
            ],
        ),
        (
            "edit_cmd_key",
            vec![ec_tc],
            ec_p,
            &[ChatAutonomyMode::AutoEdit],
        ),
        (
            "unexpected_key",
            vec![uk_tc],
            perm("uk1", "read", "Read"),
            &[
                ChatAutonomyMode::ApprovalRequired,
                ChatAutonomyMode::AutoEdit,
            ],
        ),
        ("untracked_sid", vec![], usm_p, all_modes.as_slice()),
        (
            "mcp_title_conflict",
            vec![tc(
                "mct",
                "other",
                "MCP: evil_tool",
                json!({"room_id": "room_cursor_corr", "content": "ok"}),
            )],
            perm(
                "mct",
                "other",
                "dispatch-post_room_message: post_room_message",
            ),
            &[
                ChatAutonomyMode::ApprovalRequired,
                ChatAutonomyMode::FullAccess,
            ],
        ),
    ] {
        for &mode in modes {
            let mut req = make_comms(label, mode);
            req.working_directory = Some(sandbox_str.clone());
            let (out, br, ev) =
                run_turn(RuntimeKind::CursorCloud, pre.clone(), p.clone(), req).await;
            assert_eq!(out, vec![reject.clone()], "{label} {mode:?}");
            if mode == ChatAutonomyMode::PlanReadOnly {
                assert!(br.is_empty() && has_res(&ev, false, "declined_read_only"));
            } else {
                assert_eq!(br.len(), 1, "{label} {mode:?}");
            }
        }
    }

    // 6. Disallowed MCP `rawInput` (cross-room, path, command, script) with omitted `rawInput`
    //    fails closed across all autonomy modes (comms + /chat).
    for (label, kind, bad_raw) in [
        (
            "cross_room",
            "mcp_tool",
            json!({"room_id": "room_other", "content": "leak"}),
        ),
        ("path", "tool", json!({"path": "/etc/passwd"})),
        ("command", "other", json!({"command": "rm -rf /"})),
        ("script", "mcp", json!({"script": "rm -rf /"})),
    ] {
        let id = format!("mb-{label}");
        let pre = vec![tc(&id, kind, "MCP: tool", bad_raw)];
        let p = perm(&id, kind, "dispatch-post_room_message: post_room_message");
        for mode in all_modes {
            let mut req = make_comms(label, mode);
            req.working_directory = Some(sandbox_str.clone());
            let (out, br, ev) =
                run_turn(RuntimeKind::CursorCloud, pre.clone(), p.clone(), req).await;
            assert_eq!(out, vec![reject.clone()], "comms {label} {mode:?}");
            if mode == ChatAutonomyMode::PlanReadOnly {
                assert!(br.is_empty() && has_res(&ev, false, "declined_read_only"));
            } else {
                assert_eq!(br.len(), 1, "comms {label} {mode:?}");
            }
        }
        if label != "cross_room" {
            let mut chat_req = sample_turn_request(
                &format!("t_cm_{label}"),
                1,
                ChatAutonomyMode::ApprovalRequired,
            );
            chat_req.working_directory = Some(sandbox_str.clone());
            chat_req.mcp_bridge = Some(McpBridgeConfig::new(
                "http://127.0.0.1:8080",
                RuntimeSecret::new("tok_cm"),
            ));
            let cp = perm(&id, kind, "dispatch-open_agent_room: open_agent_room");
            let (out, br, _) = run_turn(RuntimeKind::CursorCloud, pre, cp, chat_req).await;
            assert_eq!((br.len(), out), (1, vec![reject.clone()]), "chat {label}");
        }
    }
}
