use super::super::*;

async fn codex_compact_ws_handshake<S>(ws: &mut S, resolved_thread_id: &str)
where
    S: StreamExt<Item = Result<Message, tokio_tungstenite::tungstenite::Error>>
        + SinkExt<Message, Error = tokio_tungstenite::tungstenite::Error>
        + Unpin,
{
    let _ = ws.next().await.unwrap().unwrap(); // initialize
    ws.send(Message::Text(
        json!({ "jsonrpc": "2.0", "id": 1, "result": {} })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    let _ = ws.next().await.unwrap().unwrap(); // initialized
    let _ = ws.next().await.unwrap().unwrap(); // thread/resume
    ws.send(Message::Text(
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "result": { "thread": { "id": resolved_thread_id } }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let _ = ws.next().await.unwrap().unwrap(); // thread/compact/start
}

fn codex_compact_req(thread_id: &str, timeout: Duration) -> ChatSessionCompactRequest {
    ChatSessionCompactRequest {
        org_id: OrgId::new("org_cmp_test").unwrap(),
        session_id: ChatSessionId::new("cses_cmp_test").unwrap(),
        existing_handle: json!({ "provider": "codex", "thread_id": thread_id }),
        working_directory: Some("/tmp".to_string()),
        timeout,
    }
}

#[tokio::test]
async fn codex_compact_session_v2_ws_flow_ignores_pre_usage_and_preserves_handle_metadata() {
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let observed_methods = Arc::new(StdMutex::new(Vec::<String>::new()));
    let observed_methods_srv = Arc::clone(&observed_methods);
    let observed_resume_params = Arc::new(StdMutex::new(Value::Null));
    let observed_resume_params_srv = Arc::clone(&observed_resume_params);
    let observed_init_params = Arc::new(StdMutex::new(Value::Null));
    let observed_init_params_srv = Arc::clone(&observed_init_params);

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();

        // 1. initialize
        let init_val: Value =
            serde_json::from_str(&ws.next().await.unwrap().unwrap().into_text().unwrap()).unwrap();
        observed_methods_srv
            .lock()
            .unwrap()
            .push(init_val["method"].as_str().unwrap().to_string());
        *observed_init_params_srv.lock().unwrap() = init_val["params"].clone();
        ws.send(Message::Text(
            json!({ "jsonrpc": "2.0", "id": 1, "result": {} })
                .to_string()
                .into(),
        ))
        .await
        .unwrap();

        // 2. initialized
        let initd_val: Value =
            serde_json::from_str(&ws.next().await.unwrap().unwrap().into_text().unwrap()).unwrap();
        observed_methods_srv
            .lock()
            .unwrap()
            .push(initd_val["method"].as_str().unwrap().to_string());

        // 3. thread/resume — emit stale pre-compaction usage before responding
        let resume_val: Value =
            serde_json::from_str(&ws.next().await.unwrap().unwrap().into_text().unwrap()).unwrap();
        observed_methods_srv
            .lock()
            .unwrap()
            .push(resume_val["method"].as_str().unwrap().to_string());
        *observed_resume_params_srv.lock().unwrap() = resume_val["params"].clone();
        for frame in [
            json!({
                "jsonrpc": "2.0",
                "method": "thread/tokenUsage/updated",
                "params": {
                    "threadId": "thr_codex_resolved_42",
                    "tokenUsage": {
                        "last": { "totalTokens": 185_000 },
                        "modelContextWindow": 200_000
                    }
                }
            }),
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "result": { "thread": { "id": "thr_codex_resolved_42" } }
            }),
        ] {
            ws.send(Message::Text(frame.to_string().into()))
                .await
                .unwrap();
        }

        // 4. thread/compact/start
        let cmp_val: Value =
            serde_json::from_str(&ws.next().await.unwrap().unwrap().into_text().unwrap()).unwrap();
        observed_methods_srv
            .lock()
            .unwrap()
            .push(cmp_val["method"].as_str().unwrap().to_string());
        assert_eq!(cmp_val["params"]["threadId"], "thr_codex_resolved_42");

        // 5. Standard Codex v2 flow with cross-thread noise and exact usage attribution
        for frame in [
            json!({ "jsonrpc": "2.0", "id": 3, "result": {} }),
            json!({
                "jsonrpc": "2.0",
                "method": "turn/started",
                "params": { "threadId": "thr_codex_resolved_42", "turn": { "id": "turn_cmp_1" } }
            }),
            json!({
                "jsonrpc": "2.0",
                "method": "item/started",
                "params": {
                    "threadId": "thr_codex_resolved_42",
                    "item": { "id": "item_cmp_1", "type": "contextCompaction" }
                }
            }),
            json!({
                "jsonrpc": "2.0",
                "method": "thread/tokenUsage/updated",
                "params": {
                    "threadId": "thr_other_unrelated",
                    "turnId": "turn_cmp_1",
                    "tokenUsage": {
                        "last": { "totalTokens": 999_999 },
                        "modelContextWindow": 1_000_000
                    }
                }
            }),
            json!({
                "jsonrpc": "2.0",
                "method": "thread/tokenUsage/updated",
                "params": {
                    "threadId": "thr_codex_resolved_42",
                    "turnId": "turn_cmp_1",
                    "tokenUsage": {
                        "last": { "totalTokens": 28_400 },
                        "modelContextWindow": 258_400
                    }
                }
            }),
            json!({
                "jsonrpc": "2.0",
                "method": "item/completed",
                "params": {
                    "threadId": "thr_codex_resolved_42",
                    "item": { "id": "item_cmp_1", "type": "contextCompaction" }
                }
            }),
            json!({
                "jsonrpc": "2.0",
                "method": "turn/completed",
                "params": {
                    "threadId": "thr_codex_resolved_42",
                    "turn": { "id": "turn_cmp_1", "status": "completed", "error": null }
                }
            }),
        ] {
            ws.send(Message::Text(frame.to_string().into()))
                .await
                .unwrap();
        }
        let _ = ws.next().await;
    });

    let provider = CodexChatProvider::new(
        CodexAdapterConfig::new(format!("ws://{addr}")).with_enforce_public_ws_ip(false),
    )
    .unwrap();

    let existing_handle = json!({
        "provider": "codex",
        "thread_id": "thr_codex_initial_42",
        "cwd": null,
        "has_mcp": true,
        "autonomy": "approval_required",
        "comms_room_scoped": false
    });
    let out = provider
        .compact_session(ChatSessionCompactRequest {
            org_id: OrgId::new("org_cmp_ws").unwrap(),
            session_id: ChatSessionId::new("cses_cmp_ws").unwrap(),
            existing_handle,
            working_directory: None,
            timeout: Duration::from_secs(5),
        })
        .await
        .expect("native codex compact must succeed");
    server.await.unwrap();

    assert_eq!(
        *observed_methods.lock().unwrap(),
        vec![
            "initialize",
            "initialized",
            "thread/resume",
            "thread/compact/start"
        ]
    );
    assert_eq!(
        observed_init_params.lock().unwrap()["capabilities"]["experimentalApi"],
        true
    );

    let resume_params = observed_resume_params.lock().unwrap().clone();
    assert_eq!(resume_params["threadId"], "thr_codex_initial_42");
    assert_eq!(resume_params["sandbox"], "read-only");
    assert_eq!(resume_params["approvalPolicy"], "untrusted");
    let ephemeral_cwd = resume_params["cwd"].as_str().expect("ephemeral cwd passed");
    assert!(!ephemeral_cwd.is_empty());
    assert!(
        !std::path::Path::new(ephemeral_cwd).exists(),
        "ephemeral sandbox dir must be cleaned up on Drop"
    );

    assert_eq!(out.used_tokens, Some(28_400));
    assert_eq!(out.max_tokens, Some(258_400));
    let updated = out.updated_handle.expect("updated_handle returned");
    assert_eq!(updated["thread_id"], "thr_codex_resolved_42");
    assert_eq!(updated["provider"], "codex");
    assert_eq!(updated["cwd"], Value::Null);
    assert_eq!(updated["has_mcp"], true);
    assert_eq!(updated["autonomy"], "approval_required");
    assert_eq!(updated["comms_room_scoped"], false);
}

#[tokio::test]
async fn codex_compact_session_buffers_and_replays_pre_ack_notifications() {
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        codex_compact_ws_handshake(&mut ws, "thr_race_1").await;

        // Emit all compaction notifications BEFORE the `id: 3` ack.
        for frame in [
            json!({
                "jsonrpc": "2.0",
                "method": "turn/started",
                "params": { "threadId": "thr_race_1", "turn": { "id": "turn_race_1" } }
            }),
            json!({
                "jsonrpc": "2.0",
                "method": "thread/tokenUsage/updated",
                "params": {
                    "threadId": "thr_race_1",
                    "turnId": "turn_race_1",
                    "tokenUsage": {
                        "last": { "totalTokens": 12_345 },
                        "modelContextWindow": 200_000
                    }
                }
            }),
            json!({
                "jsonrpc": "2.0",
                "method": "item/completed",
                "params": {
                    "threadId": "thr_race_1",
                    "turnId": "turn_race_1",
                    "item": { "id": "c1", "type": "contextCompaction" }
                }
            }),
            json!({
                "jsonrpc": "2.0",
                "method": "turn/completed",
                "params": {
                    "threadId": "thr_race_1",
                    "turn": { "id": "turn_race_1", "status": "completed" }
                }
            }),
            json!({ "jsonrpc": "2.0", "id": 3, "result": {} }),
        ] {
            ws.send(Message::Text(frame.to_string().into()))
                .await
                .unwrap();
        }
        let _ = ws.next().await;
    });

    let provider = CodexChatProvider::new(
        CodexAdapterConfig::new(format!("ws://{addr}")).with_enforce_public_ws_ip(false),
    )
    .unwrap();
    let out = provider
        .compact_session(codex_compact_req("thr_race_1", Duration::from_secs(5)))
        .await
        .expect("pre-ack notifications must be replayed on ack");
    server.await.unwrap();

    assert_eq!(out.used_tokens, Some(12_345));
    assert_eq!(out.max_tokens, Some(200_000));
    assert_eq!(out.updated_handle.unwrap()["thread_id"], "thr_race_1");
}

#[tokio::test]
async fn codex_compact_session_error_mapping_and_handle_expiry() {
    use tokio::net::TcpListener;

    // 1. Missing thread_id maps to HandleExpired without opening WS.
    let dummy = CodexChatProvider::new(
        CodexAdapterConfig::new("ws://127.0.0.1:9").with_enforce_public_ws_ip(false),
    )
    .unwrap();
    let missing_err = dummy
        .compact_session(ChatSessionCompactRequest {
            org_id: OrgId::new("org_cmp_err").unwrap(),
            session_id: ChatSessionId::new("cses_cmp_err").unwrap(),
            existing_handle: json!({ "provider": "codex" }),
            working_directory: None,
            timeout: Duration::from_secs(2),
        })
        .await
        .expect_err("missing thread_id must fail");
    assert!(matches!(
        missing_err,
        ChatProviderError::HandleExpired { .. }
    ));

    // 2. -32601 on thread/compact/start -> UnsupportedCapability("thread/compact/start").
    // 3. "Thread not found" on thread/compact/start -> HandleExpired.
    // 4. Failed turn/completed -> retryable Unavailable.
    for (tag, frames, check) in [
        (
            "method_not_found",
            vec![json!({
                "jsonrpc": "2.0",
                "id": 3,
                "error": { "code": -32601, "message": "Method not found" }
            })],
            Box::new(|err: ChatProviderError| {
                assert_eq!(
                    err,
                    ChatProviderError::UnsupportedCapability("thread/compact/start")
                );
            }) as Box<dyn FnOnce(ChatProviderError)>,
        ),
        (
            "thread_not_found",
            vec![json!({
                "jsonrpc": "2.0",
                "id": 3,
                "error": { "code": -32000, "message": "Thread not found: thr_gone" }
            })],
            Box::new(|err: ChatProviderError| {
                assert!(matches!(err, ChatProviderError::HandleExpired { .. }));
            }),
        ),
        (
            "turn_failed",
            vec![
                json!({ "jsonrpc": "2.0", "id": 3, "result": {} }),
                json!({
                    "jsonrpc": "2.0",
                    "method": "turn/completed",
                    "params": {
                        "threadId": "thr_err",
                        "turn": {
                            "id": "turn_f1",
                            "status": "failed",
                            "error": { "message": "upstream rate limit" }
                        }
                    }
                }),
            ],
            Box::new(|err: ChatProviderError| {
                assert!(matches!(
                    err,
                    ChatProviderError::Unavailable {
                        retryable: true,
                        ref reason
                    } if reason.contains("upstream rate limit")
                ));
            }),
        ),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            codex_compact_ws_handshake(&mut ws, "thr_err").await;
            for frame in frames {
                ws.send(Message::Text(frame.to_string().into()))
                    .await
                    .unwrap();
            }
        });
        let provider = CodexChatProvider::new(
            CodexAdapterConfig::new(format!("ws://{addr}")).with_enforce_public_ws_ip(false),
        )
        .unwrap();
        let err = provider
            .compact_session(codex_compact_req("thr_err", Duration::from_secs(5)))
            .await
            .expect_err("expected compaction error");
        srv.await.unwrap();
        check(err);
        let _ = tag;
    }

    // 5. Non-thread errors on thread/resume stay Unavailable (never HandleExpired).
    for err_msg in ["authentication token expired", "model not found"] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let msg_owned = err_msg.to_string();
        let srv = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            let _ = ws.next().await;
            ws.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": 1, "result": {} })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
            let _ = ws.next().await;
            let _ = ws.next().await;
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": 2,
                    "error": { "code": -32000, "message": msg_owned }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();
        });
        let provider = CodexChatProvider::new(
            CodexAdapterConfig::new(format!("ws://{addr}")).with_enforce_public_ws_ip(false),
        )
        .unwrap();
        let err = provider
            .compact_session(codex_compact_req("thr_keep_me", Duration::from_secs(5)))
            .await
            .expect_err("non-thread resume error must fail");
        srv.await.unwrap();
        assert!(
            matches!(err, ChatProviderError::Unavailable { .. }),
            "`{err_msg}` must map to Unavailable, got {err:?}"
        );
    }
}

#[tokio::test]
async fn codex_compact_session_rejects_server_requests_during_handshake_and_compaction() {
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let replies = Arc::new(StdMutex::new(Vec::<Value>::new()));
    let replies_srv = Arc::clone(&replies);

    let srv = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();

        let _ = ws.next().await; // initialize
        ws.send(Message::Text(
            json!({ "jsonrpc": "2.0", "id": 1, "result": {} })
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
        let _ = ws.next().await; // initialized
        let _ = ws.next().await; // thread/resume

        // Server request during handshake (`thread/resume`)
        ws.send(Message::Text(
            json!({
                "jsonrpc": "2.0",
                "id": 77,
                "method": "item/commandExecution/requestApproval",
                "params": { "command": "echo hi" }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
        let r1: Value =
            serde_json::from_str(&ws.next().await.unwrap().unwrap().into_text().unwrap()).unwrap();
        replies_srv.lock().unwrap().push(r1);

        ws.send(Message::Text(
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "result": { "thread": { "id": "thr_req" } }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
        let _ = ws.next().await; // thread/compact/start
        ws.send(Message::Text(
            json!({ "jsonrpc": "2.0", "id": 3, "result": { "turnId": "turn_req_1" } })
                .to_string()
                .into(),
        ))
        .await
        .unwrap();

        // Server request during compaction loop
        ws.send(Message::Text(
            json!({
                "jsonrpc": "2.0",
                "id": 99,
                "method": "item/commandExecution/requestApproval",
                "params": { "command": "rm -rf /" }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
        let r2: Value =
            serde_json::from_str(&ws.next().await.unwrap().unwrap().into_text().unwrap()).unwrap();
        replies_srv.lock().unwrap().push(r2);

        ws.send(Message::Text(
            json!({
                "jsonrpc": "2.0",
                "method": "turn/completed",
                "params": {
                    "threadId": "thr_req",
                    "turn": { "id": "turn_req_1", "status": "completed" }
                }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
        let _ = ws.next().await;
    });

    let provider = CodexChatProvider::new(
        CodexAdapterConfig::new(format!("ws://{addr}")).with_enforce_public_ws_ip(false),
    )
    .unwrap();
    let out = provider
        .compact_session(codex_compact_req("thr_req", Duration::from_secs(5)))
        .await
        .expect("compaction must decline server requests and complete");
    srv.await.unwrap();

    let captured = replies.lock().unwrap().clone();
    assert_eq!(captured.len(), 2);
    assert_eq!(captured[0]["id"], 77);
    assert_eq!(captured[0]["error"]["code"], -32601);
    assert_eq!(captured[1]["id"], 99);
    assert_eq!(captured[1]["error"]["code"], -32601);
    assert_eq!(out.updated_handle.unwrap()["thread_id"], "thr_req");
}

#[tokio::test]
async fn codex_compact_session_legacy_thread_compacted_resolves_after_grace_on_open_ws() {
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let srv = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        codex_compact_ws_handshake(&mut ws, "thr_legacy").await;

        for frame in [
            json!({ "jsonrpc": "2.0", "id": 3, "result": {} }),
            json!({
                "jsonrpc": "2.0",
                "method": "thread/tokenUsage/updated",
                "params": {
                    "threadId": "thr_legacy",
                    "turnId": "turn_legacy_1",
                    "tokenUsage": {
                        "last": { "totalTokens": 15_000 },
                        "modelContextWindow": 200_000
                    }
                }
            }),
            json!({
                "jsonrpc": "2.0",
                "method": "thread/compacted",
                "params": { "threadId": "thr_legacy", "turnId": "turn_legacy_1" }
            }),
        ] {
            ws.send(Message::Text(frame.to_string().into()))
                .await
                .unwrap();
        }
        // Keep WS open so the 300ms grace window drives resolution.
        let _ = ws.next().await;
    });

    let provider = CodexChatProvider::new(
        CodexAdapterConfig::new(format!("ws://{addr}")).with_enforce_public_ws_ip(false),
    )
    .unwrap();
    let out = provider
        .compact_session(codex_compact_req("thr_legacy", Duration::from_secs(5)))
        .await
        .expect("legacy thread/compacted must resolve after grace on open WS");
    srv.await.unwrap();

    assert_eq!(out.used_tokens, Some(15_000));
    assert_eq!(out.max_tokens, Some(200_000));
}

#[tokio::test]
async fn codex_compact_session_unexpected_close_and_timeout_fail_closed() {
    use tokio::net::TcpListener;

    // 1. Unexpected WS close right after ack without compaction confirmation fails closed.
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            codex_compact_ws_handshake(&mut ws, "thr_close").await;
            ws.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": 3, "result": {} })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
            let _ = ws.close(None).await;
        });
        let provider = CodexChatProvider::new(
            CodexAdapterConfig::new(format!("ws://{addr}")).with_enforce_public_ws_ip(false),
        )
        .unwrap();
        let err = provider
            .compact_session(codex_compact_req("thr_close", Duration::from_secs(5)))
            .await
            .expect_err("close without compaction confirmation must fail closed");
        srv.await.unwrap();
        assert!(matches!(
            err,
            ChatProviderError::Unavailable {
                retryable: true,
                ref reason
            } if reason.contains("closed before completion")
        ));
    }

    // 2. Timeout without compaction confirmation fails closed.
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            codex_compact_ws_handshake(&mut ws, "thr_timeout").await;
            ws.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": 3, "result": {} })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
            let _ = ws.next().await;
        });
        let provider = CodexChatProvider::new(
            CodexAdapterConfig::new(format!("ws://{addr}")).with_enforce_public_ws_ip(false),
        )
        .unwrap();
        let err = provider
            .compact_session(codex_compact_req("thr_timeout", Duration::from_millis(120)))
            .await
            .expect_err("timeout without confirmation must fail closed");
        srv.await.unwrap();
        assert!(matches!(
            err,
            ChatProviderError::Unavailable {
                retryable: true,
                ref reason
            } if reason.contains("timed out")
        ));
    }
}

#[test]
fn codex_handle_expired_error_classification_requires_thread_or_session_context() {
    for non_expired in [
        json!({ "code": -32000, "message": "authentication token expired" }),
        json!({ "code": -32000, "message": "model not found: gpt-99" }),
        json!({ "code": -32601, "message": "Method not found" }),
        json!({ "code": -32000, "message": "file not found in workspace" }),
    ] {
        assert!(!is_codex_handle_expired_error(&non_expired));
    }

    for expired in [
        json!({ "code": -32000, "message": "Thread not found: thr_123" }),
        json!({ "code": -32000, "message": "session expired" }),
        json!({ "code": -32000, "message": "unknown thread id" }),
        json!({ "code": -32000, "message": "no rollout found" }),
        json!({ "code": -32000, "message": "conversation does not exist" }),
    ] {
        assert!(is_codex_handle_expired_error(&expired));
    }
}

#[test]
fn codex_compact_tracker_pinned_mode_correlates_turn_and_fails_closed() {
    let mk_err = |msg: &str| ChatProviderError::Unavailable {
        reason: msg.to_string(),
        retryable: true,
    };

    // Explicit ack pins "t1": ignores unrelated turns and resolves on matching outcome.
    let mut tracker = CodexCompactTracker::default();
    assert!(tracker.on_compact_ack(Some("t1".to_string())).is_none());
    assert!(!tracker.should_arm_grace());
    assert!(
        tracker
            .on_event(CompactEvent::TurnStarted("other".to_string()))
            .is_none()
    );
    assert!(
        tracker
            .on_event(CompactEvent::TurnOutcome {
                turn_id: Some("other".to_string()),
                outcome: Err(mk_err("unrelated failure")),
            })
            .is_none()
    );
    assert!(
        tracker
            .on_event(CompactEvent::CompactionItem {
                turn_id: Some("other".to_string()),
                completed: true,
            })
            .is_none()
    );
    // Unrelated marker must NOT allow clean close to succeed for "t1".
    assert!(tracker.resolve_on_exit(true, mk_err("closed")).is_err());

    // Matching usage updates preserve max_tokens when later update omits it.
    tracker.on_event(CompactEvent::TokenUsage {
        turn_id: Some("t1".to_string()),
        usage: (18_000, Some(258_400)),
    });
    tracker.on_event(CompactEvent::TokenUsage {
        turn_id: Some("t1".to_string()),
        usage: (14_200, None),
    });
    assert!(matches!(
        tracker.on_event(CompactEvent::TurnOutcome {
            turn_id: Some("t1".to_string()),
            outcome: Ok(()),
        }),
        Some(Ok(()))
    ));
    assert_eq!(tracker.resolved_usage(), Some((14_200, Some(258_400))));

    // Pinned with matching marker resolves on clean close, but fails on timeout.
    let mut close_ok = CodexCompactTracker::default();
    assert!(close_ok.on_compact_ack(Some("t1".to_string())).is_none());
    assert!(
        close_ok
            .on_event(CompactEvent::CompactionItem {
                turn_id: Some("t1".to_string()),
                completed: true,
            })
            .is_none()
    );
    assert!(close_ok.resolve_on_exit(false, mk_err("timeout")).is_err());
    assert!(close_ok.resolve_on_exit(true, mk_err("closed")).is_ok());

    // Untagged failure in Pinned mode fails closed immediately.
    let mut untagged_fail = CodexCompactTracker::default();
    assert!(
        untagged_fail
            .on_compact_ack(Some("t1".to_string()))
            .is_none()
    );
    assert!(matches!(
        untagged_fail.on_event(CompactEvent::TurnOutcome {
            turn_id: None,
            outcome: Err(mk_err("untagged pinned failure")),
        }),
        Some(Err(ChatProviderError::Unavailable { ref reason, .. }))
            if reason.contains("untagged pinned failure")
    ));
}

#[test]
fn codex_compact_tracker_unpinned_v2_promotion_and_usage_attribution() {
    let mk_err = |msg: &str| ChatProviderError::Unavailable {
        reason: msg.to_string(),
        retryable: true,
    };

    let mut tracker = CodexCompactTracker::default();
    assert!(tracker.on_compact_ack(None).is_none());
    assert!(
        tracker
            .on_event(CompactEvent::TurnStarted("t_live".to_string()))
            .is_none()
    );
    // Untagged compaction item promotes live active_turn to Pinned("t_live").
    assert!(
        tracker
            .on_event(CompactEvent::CompactionItem {
                turn_id: None,
                completed: false,
            })
            .is_none()
    );
    // Subsequent stray turn cannot overwrite Pinned("t_live").
    assert!(
        tracker
            .on_event(CompactEvent::TurnStarted("stray".to_string()))
            .is_none()
    );
    assert!(
        tracker
            .on_event(CompactEvent::TurnOutcome {
                turn_id: Some("stray".to_string()),
                outcome: Err(mk_err("stray err")),
            })
            .is_none()
    );
    tracker.on_event(CompactEvent::TokenUsage {
        turn_id: Some("t_live".to_string()),
        usage: (19_500, Some(200_000)),
    });
    assert!(
        tracker
            .on_event(CompactEvent::CompactionItem {
                turn_id: None,
                completed: true,
            })
            .is_none()
    );
    assert!(matches!(
        tracker.on_event(CompactEvent::TurnOutcome {
            turn_id: Some("t_live".to_string()),
            outcome: Ok(()),
        }),
        Some(Ok(()))
    ));
    assert_eq!(tracker.resolved_usage(), Some((19_500, Some(200_000))));
}

#[test]
fn codex_compact_tracker_pre_ack_replay_and_out_of_order_events() {
    let mk_err = |msg: &str| ChatProviderError::Unavailable {
        reason: msg.to_string(),
        retryable: true,
    };

    // 1. Pre-ack out-of-order: turn/completed arrives BEFORE item/completed, both before ack.
    let mut ooo = CodexCompactTracker::default();
    assert!(
        ooo.on_event(CompactEvent::TokenUsage {
            turn_id: Some("t1".to_string()),
            usage: (9_100, Some(128_000)),
        })
        .is_none()
    );
    assert!(
        ooo.on_event(CompactEvent::TurnOutcome {
            turn_id: Some("t1".to_string()),
            outcome: Ok(()),
        })
        .is_none()
    );
    assert!(
        ooo.on_event(CompactEvent::CompactionItem {
            turn_id: Some("t1".to_string()),
            completed: true,
        })
        .is_none()
    );
    assert!(matches!(ooo.on_compact_ack(None), Some(Ok(()))));
    assert_eq!(ooo.resolved_usage(), Some((9_100, Some(128_000))));
    // Duplicate ack is a no-op.
    assert!(ooo.on_compact_ack(Some("ignored".to_string())).is_none());

    // 2. Pre-ack untagged compaction completion resolves via grace after empty ack.
    let mut pre_untagged = CodexCompactTracker::default();
    assert!(
        pre_untagged
            .on_event(CompactEvent::CompactionItem {
                turn_id: None,
                completed: true,
            })
            .is_none()
    );
    assert!(pre_untagged.on_compact_ack(None).is_none());
    assert!(pre_untagged.should_arm_grace());
    assert!(
        pre_untagged
            .resolve_on_exit(false, mk_err("timeout"))
            .is_ok()
    );

    // 3. Pre-ack thread/compacted("old") + turn/failed("old") fails closed in BOTH orders.
    let mut forward = CodexCompactTracker::default();
    forward.on_event(CompactEvent::ThreadCompacted(Some("old".to_string())));
    forward.on_event(CompactEvent::TurnOutcome {
        turn_id: Some("old".to_string()),
        outcome: Err(mk_err("pre-ack forward failure")),
    });
    assert!(matches!(
        forward.on_compact_ack(None),
        Some(Err(ChatProviderError::Unavailable { ref reason, .. }))
            if reason.contains("pre-ack forward failure")
    ));

    let mut reverse = CodexCompactTracker::default();
    reverse.on_event(CompactEvent::TurnOutcome {
        turn_id: Some("old".to_string()),
        outcome: Err(mk_err("pre-ack reverse failure")),
    });
    reverse.on_event(CompactEvent::ThreadCompacted(Some("old".to_string())));
    assert!(reverse.on_compact_ack(None).is_none());
    assert!(reverse.should_arm_grace());
    assert!(matches!(
        reverse.resolve_on_exit(false, mk_err("timeout")),
        Err(ChatProviderError::Unavailable { ref reason, .. })
            if reason.contains("pre-ack reverse failure")
    ));

    let mut reverse_transport = CodexCompactTracker::default();
    reverse_transport.on_event(CompactEvent::TurnOutcome {
        turn_id: Some("old".to_string()),
        outcome: Err(mk_err("pre-ack reverse transport")),
    });
    reverse_transport.on_event(CompactEvent::ThreadCompacted(Some("old".to_string())));
    assert!(reverse_transport.on_compact_ack(None).is_none());
    assert!(matches!(
        reverse_transport.resolve_on_transport_error(mk_err("ws reset")),
        ChatProviderError::Unavailable { ref reason, .. }
            if reason.contains("pre-ack reverse transport")
    ));

    // 4. Pre-ack stray turn without compaction marker is ignored; real turn still succeeds.
    let mut stray = CodexCompactTracker::default();
    stray.on_event(CompactEvent::TurnOutcome {
        turn_id: Some("stale_prior".to_string()),
        outcome: Ok(()),
    });
    assert!(stray.on_compact_ack(None).is_none());
    assert!(!stray.should_arm_grace());
    assert!(stray.resolve_on_exit(true, mk_err("closed")).is_err());

    // 5. Queue cap prevents unbounded pre-ack buffering.
    let mut capped = CodexCompactTracker::default();
    for i in 0..(MAX_PRE_ACK_COMPACT_EVENTS + 16) {
        assert!(
            capped
                .on_event(CompactEvent::TokenUsage {
                    turn_id: Some(format!("t_{i}")),
                    usage: (i as u64, None),
                })
                .is_none()
        );
    }
    assert!(capped.on_compact_ack(None).is_none());
    assert_eq!(capped.turns.len(), MAX_PRE_ACK_COMPACT_EVENTS);
}

#[test]
fn codex_compact_tracker_markerless_stray_turn_never_confirms_compaction() {
    let mk_err = |msg: &str| ChatProviderError::Unavailable {
        reason: msg.to_string(),
        retryable: true,
    };

    let mut tracker = CodexCompactTracker::default();
    assert!(tracker.on_compact_ack(None).is_none());
    tracker.on_event(CompactEvent::TurnStarted("stray".to_string()));
    tracker.on_event(CompactEvent::TokenUsage {
        turn_id: Some("stray".to_string()),
        usage: (190_000, Some(200_000)),
    });
    assert!(
        tracker
            .on_event(CompactEvent::TurnOutcome {
                turn_id: Some("stray".to_string()),
                outcome: Ok(()),
            })
            .is_none()
    );
    assert!(!tracker.should_arm_grace());
    assert!(tracker.resolve_on_exit(true, mk_err("closed")).is_err());

    // Subsequent real compaction turn succeeds with its own usage.
    tracker.on_event(CompactEvent::TurnStarted("real".to_string()));
    tracker.on_event(CompactEvent::CompactionItem {
        turn_id: None,
        completed: false,
    });
    tracker.on_event(CompactEvent::TokenUsage {
        turn_id: Some("real".to_string()),
        usage: (22_000, Some(200_000)),
    });
    assert!(matches!(
        tracker.on_event(CompactEvent::TurnOutcome {
            turn_id: Some("real".to_string()),
            outcome: Ok(()),
        }),
        Some(Ok(()))
    ));
    assert_eq!(tracker.resolved_usage(), Some((22_000, Some(200_000))));
}

#[test]
fn codex_compact_tracker_legacy_markers_grace_and_cancellation() {
    let mk_err = |msg: &str| ChatProviderError::Unavailable {
        reason: msg.to_string(),
        retryable: true,
    };

    // 1. Legacy thread/compacted arms grace and is cancelled by a newly starting turn.
    let mut cancel_by_turn = CodexCompactTracker::default();
    assert!(cancel_by_turn.on_compact_ack(None).is_none());
    cancel_by_turn.on_event(CompactEvent::ThreadCompacted(Some("old".to_string())));
    assert!(cancel_by_turn.should_arm_grace());
    cancel_by_turn.on_event(CompactEvent::TurnStarted("new_turn".to_string()));
    assert!(!cancel_by_turn.should_arm_grace());
    assert!(
        cancel_by_turn
            .resolve_on_exit(true, mk_err("closed"))
            .is_err()
    );

    // 2. Untagged item/started cancels stale legacy marker and blocks stale tagged thread/compacted.
    let mut cancel_by_item = CodexCompactTracker::default();
    assert!(cancel_by_item.on_compact_ack(None).is_none());
    cancel_by_item.on_event(CompactEvent::ThreadCompacted(Some("old".to_string())));
    assert!(cancel_by_item.should_arm_grace());
    cancel_by_item.on_event(CompactEvent::CompactionItem {
        turn_id: None,
        completed: false,
    });
    assert!(!cancel_by_item.should_arm_grace());
    cancel_by_item.on_event(CompactEvent::ThreadCompacted(Some("stale_2".to_string())));
    assert!(!cancel_by_item.should_arm_grace());
    cancel_by_item.on_event(CompactEvent::CompactionItem {
        turn_id: None,
        completed: true,
    });
    assert!(cancel_by_item.should_arm_grace());
    assert!(
        cancel_by_item
            .resolve_on_exit(false, mk_err("timeout"))
            .is_ok()
    );

    // 3. Live active_turn + matching/untagged thread/compacted marks active_turn as having
    //    a compaction marker without promoting it; non-matching tagged thread/compacted is ignored.
    let mut promote = CodexCompactTracker::default();
    assert!(promote.on_compact_ack(None).is_none());
    promote.on_event(CompactEvent::TurnStarted("live".to_string()));
    promote.on_event(CompactEvent::ThreadCompacted(Some("other".to_string())));
    assert!(!promote.should_arm_grace());
    promote.on_event(CompactEvent::TokenUsage {
        turn_id: Some("live".to_string()),
        usage: (16_400, Some(258_400)),
    });
    promote.on_event(CompactEvent::ThreadCompacted(None));
    assert!(matches!(
        promote.on_event(CompactEvent::TurnOutcome {
            turn_id: Some("live".to_string()),
            outcome: Ok(()),
        }),
        Some(Ok(()))
    ));
    assert_eq!(promote.resolved_usage(), Some((16_400, Some(258_400))));
}

#[test]
fn codex_compact_tracker_idle_post_ack_failure_and_reset() {
    let mk_err = |msg: &str| ChatProviderError::Unavailable {
        reason: msg.to_string(),
        retryable: true,
    };

    // 1. Idle post-ack failure (tagged or untagged) arms grace and surfaces on exit/transport.
    for turn_id in [None, Some("unstarted_err".to_string())] {
        let mut exit_t = CodexCompactTracker::default();
        assert!(exit_t.on_compact_ack(None).is_none());
        assert!(
            exit_t
                .on_event(CompactEvent::TurnOutcome {
                    turn_id: turn_id.clone(),
                    outcome: Err(mk_err("idle post-ack boom")),
                })
                .is_none()
        );
        assert!(exit_t.should_arm_grace());
        assert!(matches!(
            exit_t.resolve_on_exit(false, mk_err("timeout")),
            Err(ChatProviderError::Unavailable { ref reason, .. })
                if reason.contains("idle post-ack boom")
        ));

        let mut ws_t = CodexCompactTracker::default();
        assert!(ws_t.on_compact_ack(None).is_none());
        assert!(
            ws_t.on_event(CompactEvent::TurnOutcome {
                turn_id,
                outcome: Err(mk_err("idle transport boom")),
            })
            .is_none()
        );
        assert!(matches!(
            ws_t.resolve_on_transport_error(mk_err("ws reset")),
            ChatProviderError::Unavailable { ref reason, .. }
                if reason.contains("idle transport boom")
        ));
    }

    // 2. Starting a new turn/item clears stale idle_post_ack_err and lets real compaction succeed.
    let mut reset_turn = CodexCompactTracker::default();
    assert!(reset_turn.on_compact_ack(None).is_none());
    reset_turn.on_event(CompactEvent::TurnOutcome {
        turn_id: None,
        outcome: Err(mk_err("stale err")),
    });
    assert!(reset_turn.should_arm_grace());
    reset_turn.on_event(CompactEvent::TurnStarted("real".to_string()));
    assert!(!reset_turn.should_arm_grace());
    reset_turn.on_event(CompactEvent::CompactionItem {
        turn_id: None,
        completed: true,
    });
    assert!(matches!(
        reset_turn.on_event(CompactEvent::TurnOutcome {
            turn_id: Some("real".to_string()),
            outcome: Ok(()),
        }),
        Some(Ok(()))
    ));

    let mut reset_untagged = CodexCompactTracker::default();
    assert!(reset_untagged.on_compact_ack(None).is_none());
    reset_untagged.on_event(CompactEvent::TurnOutcome {
        turn_id: Some("stale".to_string()),
        outcome: Err(mk_err("stale err")),
    });
    reset_untagged.on_event(CompactEvent::CompactionItem {
        turn_id: None,
        completed: false,
    });
    assert!(!reset_untagged.should_arm_grace());
    reset_untagged.on_event(CompactEvent::CompactionItem {
        turn_id: None,
        completed: true,
    });
    assert!(
        reset_untagged
            .resolve_on_exit(false, mk_err("timeout"))
            .is_ok()
    );

    // 3. Post-ack error arriving out-of-order before tagged item/completed(Some(id)) still fails closed.
    let mut ooo_err = CodexCompactTracker::default();
    assert!(ooo_err.on_compact_ack(None).is_none());
    assert!(
        ooo_err
            .on_event(CompactEvent::TurnOutcome {
                turn_id: Some("t_fail".to_string()),
                outcome: Err(mk_err("out-of-order failure")),
            })
            .is_none()
    );
    assert!(matches!(
        ooo_err.on_event(CompactEvent::CompactionItem {
            turn_id: Some("t_fail".to_string()),
            completed: true,
        }),
        Some(Err(ChatProviderError::Unavailable { ref reason, .. }))
            if reason.contains("out-of-order failure")
    ));

    // 4. Unrelated post-ack error during live active_turn does not arm grace while live,
    //    is cleared if active_turn promotes to Pinned, and surfaces if active_turn was a stray.
    let mut stray_then_err = CodexCompactTracker::default();
    assert!(stray_then_err.on_compact_ack(None).is_none());
    stray_then_err.on_event(CompactEvent::TurnStarted("stray".to_string()));
    stray_then_err.on_event(CompactEvent::TurnOutcome {
        turn_id: Some("other".to_string()),
        outcome: Err(mk_err("other failed")),
    });
    assert!(!stray_then_err.should_arm_grace());
    assert!(
        stray_then_err
            .on_event(CompactEvent::TurnOutcome {
                turn_id: Some("stray".to_string()),
                outcome: Ok(()),
            })
            .is_none()
    );
    assert!(stray_then_err.should_arm_grace());
    assert!(matches!(
        stray_then_err.resolve_on_exit(false, mk_err("timeout")),
        Err(ChatProviderError::Unavailable { ref reason, .. })
            if reason.contains("other failed")
    ));
}

#[test]
fn codex_compact_tracker_pre_ack_pinned_ignores_untagged_and_drains_usage() {
    let mk_err = |msg: &str| ChatProviderError::Unavailable {
        reason: msg.to_string(),
        retryable: true,
    };

    // 1. Pre-ack untagged item/completed does not mark pinned ack turn complete.
    let mut stale_item = CodexCompactTracker::default();
    stale_item.on_event(CompactEvent::CompactionItem {
        turn_id: Some("turn_B".to_string()),
        completed: false,
    });
    stale_item.on_event(CompactEvent::CompactionItem {
        turn_id: None,
        completed: true,
    });
    assert!(
        stale_item
            .on_compact_ack(Some("turn_A".to_string()))
            .is_none()
    );
    assert!(stale_item.resolve_on_exit(true, mk_err("closed")).is_err());

    // 2. Pre-ack untagged turn/failed does not abort pinned ack turn.
    let mut stale_fail = CodexCompactTracker::default();
    stale_fail.on_event(CompactEvent::TurnOutcome {
        turn_id: None,
        outcome: Err(mk_err("pre-ack untagged failure")),
    });
    assert!(
        stale_fail
            .on_compact_ack(Some("turn_A".to_string()))
            .is_none()
    );
    assert!(matches!(
        stale_fail.on_event(CompactEvent::TurnOutcome {
            turn_id: Some("turn_A".to_string()),
            outcome: Ok(()),
        }),
        Some(Ok(()))
    ));

    // 3. Pre-ack trailing TokenUsage after terminal turn/completed is preserved.
    let mut trailing_usage = CodexCompactTracker::default();
    trailing_usage.on_event(CompactEvent::TurnOutcome {
        turn_id: Some("t1".to_string()),
        outcome: Ok(()),
    });
    trailing_usage.on_event(CompactEvent::TokenUsage {
        turn_id: Some("t1".to_string()),
        usage: (11_500, Some(200_000)),
    });
    assert!(matches!(
        trailing_usage.on_compact_ack(Some("t1".to_string())),
        Some(Ok(()))
    ));
    assert_eq!(
        trailing_usage.resolved_usage(),
        Some((11_500, Some(200_000)))
    );
}

#[test]
fn codex_compact_tracker_unpinned_edge_cases_and_active_turn_isolation() {
    let mk_err = |msg: &str| ChatProviderError::Unavailable {
        reason: msg.to_string(),
        retryable: true,
    };

    // 1. Post-ack untagged failure followed by tagged item/completed fails closed immediately.
    let mut untagged_then_item = CodexCompactTracker::default();
    assert!(untagged_then_item.on_compact_ack(None).is_none());
    assert!(
        untagged_then_item
            .on_event(CompactEvent::TurnOutcome {
                turn_id: None,
                outcome: Err(mk_err("untagged boom")),
            })
            .is_none()
    );
    assert!(matches!(
        untagged_then_item.on_event(CompactEvent::CompactionItem {
            turn_id: Some("t1".to_string()),
            completed: true,
        }),
        Some(Err(ChatProviderError::Unavailable { ref reason, .. }))
            if reason.contains("untagged boom")
    ));

    // 2. Pre-ack TurnStarted does not latch active_turn, avoiding false abort or blocking post-ack start.
    let mut stale_start_fail = CodexCompactTracker::default();
    stale_start_fail.on_event(CompactEvent::TurnStarted("old".to_string()));
    stale_start_fail.on_event(CompactEvent::TurnOutcome {
        turn_id: Some("old".to_string()),
        outcome: Err(mk_err("old failed")),
    });
    assert!(stale_start_fail.on_compact_ack(None).is_none());

    let mut stale_start_then_real = CodexCompactTracker::default();
    stale_start_then_real.on_event(CompactEvent::TurnStarted("old".to_string()));
    assert!(stale_start_then_real.on_compact_ack(None).is_none());
    stale_start_then_real.on_event(CompactEvent::TurnStarted("real".to_string()));
    stale_start_then_real.on_event(CompactEvent::CompactionItem {
        turn_id: None,
        completed: true,
    });
    assert!(matches!(
        stale_start_then_real.on_event(CompactEvent::TurnOutcome {
            turn_id: Some("real".to_string()),
            outcome: Ok(()),
        }),
        Some(Ok(()))
    ));

    // 3. active_turn + thread/compacted arms grace and resolves Ok on grace expiry with usage.
    let mut active_grace = CodexCompactTracker::default();
    assert!(active_grace.on_compact_ack(None).is_none());
    active_grace.on_event(CompactEvent::TurnStarted("t1".to_string()));
    active_grace.on_event(CompactEvent::TokenUsage {
        turn_id: Some("t1".to_string()),
        usage: (15_300, Some(258_400)),
    });
    active_grace.on_event(CompactEvent::ThreadCompacted(None));
    assert!(active_grace.should_arm_grace());
    assert!(
        active_grace
            .resolve_on_exit(false, mk_err("timeout"))
            .is_ok()
    );
    assert_eq!(active_grace.resolved_usage(), Some((15_300, Some(258_400))));

    // 4. Live active_turn is never masked by unrelated failure on exit or transport error.
    let mut live_exit = CodexCompactTracker::default();
    assert!(live_exit.on_compact_ack(None).is_none());
    live_exit.on_event(CompactEvent::TurnStarted("live".to_string()));
    live_exit.on_event(CompactEvent::TurnOutcome {
        turn_id: Some("other".to_string()),
        outcome: Err(mk_err("other failed")),
    });
    assert!(matches!(
        live_exit.resolve_on_exit(true, mk_err("stream closed")),
        Err(ChatProviderError::Unavailable { ref reason, .. })
            if reason.contains("stream closed")
    ));
    assert!(matches!(
        live_exit.resolve_on_exit(false, mk_err("timed out")),
        Err(ChatProviderError::Unavailable { ref reason, .. })
            if reason.contains("timed out")
    ));
    assert!(matches!(
        live_exit.resolve_on_transport_error(mk_err("ws reset")),
        ChatProviderError::Unavailable { ref reason, .. }
            if reason.contains("ws reset")
    ));
}

#[test]
fn codex_compact_tracker_pre_ack_turn_pinning_and_isolation_guards() {
    let mk_err = |msg: &str| ChatProviderError::Unavailable {
        reason: msg.to_string(),
        retryable: true,
    };

    // 1. Pre-ack TurnStarted + empty ack + untagged compaction items pins the pre-ack turn
    //    and preserves its usage attribution.
    let mut pre_ack_pin = CodexCompactTracker::default();
    pre_ack_pin.on_event(CompactEvent::TurnStarted("t1".to_string()));
    assert!(pre_ack_pin.on_compact_ack(None).is_none());
    assert!(
        pre_ack_pin
            .on_event(CompactEvent::CompactionItem {
                turn_id: None,
                completed: false,
            })
            .is_none()
    );
    pre_ack_pin.on_event(CompactEvent::TokenUsage {
        turn_id: Some("t1".to_string()),
        usage: (12_400, Some(200_000)),
    });
    assert!(
        pre_ack_pin
            .on_event(CompactEvent::CompactionItem {
                turn_id: None,
                completed: true,
            })
            .is_none()
    );
    assert!(matches!(
        pre_ack_pin.on_event(CompactEvent::TurnOutcome {
            turn_id: Some("t1".to_string()),
            outcome: Ok(()),
        }),
        Some(Ok(()))
    ));
    assert_eq!(pre_ack_pin.resolved_usage(), Some((12_400, Some(200_000))));

    // Pre-ack TurnStarted + TurnOutcome(Err) + untagged marker fails closed on empty ack.
    for marker in [
        CompactEvent::ThreadCompacted(None),
        CompactEvent::CompactionItem {
            turn_id: None,
            completed: true,
        },
    ] {
        let mut fail_closed = CodexCompactTracker::default();
        fail_closed.on_event(CompactEvent::TurnStarted("t1".to_string()));
        fail_closed.on_event(CompactEvent::TurnOutcome {
            turn_id: Some("t1".to_string()),
            outcome: Err(mk_err("pre-ack turn failed")),
        });
        fail_closed.on_event(marker);
        assert!(matches!(
            fail_closed.on_compact_ack(None),
            Some(Err(ChatProviderError::Unavailable { ref reason, .. }))
                if reason.contains("pre-ack turn failed")
        ));
    }

    // 2. Once active_turn sees a compaction marker, a competing tagged item cannot hijack it.
    let mut isolated = CodexCompactTracker::default();
    assert!(isolated.on_compact_ack(None).is_none());
    isolated.on_event(CompactEvent::TurnStarted("live".to_string()));
    isolated.on_event(CompactEvent::TokenUsage {
        turn_id: Some("live".to_string()),
        usage: (18_200, Some(200_000)),
    });
    isolated.on_event(CompactEvent::ThreadCompacted(None));
    assert!(isolated.should_arm_grace());
    assert!(
        isolated
            .on_event(CompactEvent::CompactionItem {
                turn_id: Some("other".to_string()),
                completed: true,
            })
            .is_none()
    );
    assert!(isolated.should_arm_grace());
    assert!(isolated.resolve_on_exit(false, mk_err("timeout")).is_ok());
    assert_eq!(isolated.resolved_usage(), Some((18_200, Some(200_000))));

    // 3. Out-of-order cached Err for active_turn fails closed on ThreadCompacted, exit, and transport error.
    for pre_ack_err in [true, false] {
        let mut ooo_compacted = CodexCompactTracker::default();
        if pre_ack_err {
            ooo_compacted.on_event(CompactEvent::TurnOutcome {
                turn_id: Some("t1".to_string()),
                outcome: Err(mk_err("ooo cached err")),
            });
            assert!(ooo_compacted.on_compact_ack(None).is_none());
        } else {
            assert!(ooo_compacted.on_compact_ack(None).is_none());
            assert!(
                ooo_compacted
                    .on_event(CompactEvent::TurnOutcome {
                        turn_id: Some("t1".to_string()),
                        outcome: Err(mk_err("ooo cached err")),
                    })
                    .is_none()
            );
        }
        ooo_compacted.on_event(CompactEvent::TurnStarted("t1".to_string()));
        assert!(matches!(
            ooo_compacted.on_event(CompactEvent::ThreadCompacted(None)),
            Some(Err(ChatProviderError::Unavailable { ref reason, .. }))
                if reason.contains("ooo cached err")
        ));
    }

    let mut ooo_exit = CodexCompactTracker::default();
    assert!(ooo_exit.on_compact_ack(None).is_none());
    ooo_exit.on_event(CompactEvent::TurnOutcome {
        turn_id: Some("t1".to_string()),
        outcome: Err(mk_err("ooo exit err")),
    });
    ooo_exit.on_event(CompactEvent::TurnStarted("t1".to_string()));
    assert!(ooo_exit.should_arm_grace());
    assert!(matches!(
        ooo_exit.resolve_on_exit(false, mk_err("timeout")),
        Err(ChatProviderError::Unavailable { ref reason, .. })
            if reason.contains("ooo exit err")
    ));

    let mut ooo_transport = CodexCompactTracker::default();
    assert!(ooo_transport.on_compact_ack(None).is_none());
    ooo_transport.on_event(CompactEvent::TurnOutcome {
        turn_id: Some("t1".to_string()),
        outcome: Err(mk_err("ooo transport err")),
    });
    ooo_transport.on_event(CompactEvent::TurnStarted("t1".to_string()));
    assert!(matches!(
        ooo_transport.resolve_on_transport_error(mk_err("ws reset")),
        ChatProviderError::Unavailable { ref reason, .. }
            if reason.contains("ooo transport err")
    ));

    // 4. Unrelated tagged idle error does not clobber a pending untagged idle error.
    let mut keep_untagged = CodexCompactTracker::default();
    assert!(keep_untagged.on_compact_ack(None).is_none());
    assert!(
        keep_untagged
            .on_event(CompactEvent::TurnOutcome {
                turn_id: None,
                outcome: Err(mk_err("untagged")),
            })
            .is_none()
    );
    assert!(
        keep_untagged
            .on_event(CompactEvent::TurnOutcome {
                turn_id: Some("other".to_string()),
                outcome: Err(mk_err("other")),
            })
            .is_none()
    );
    assert!(matches!(
        keep_untagged.on_event(CompactEvent::CompactionItem {
            turn_id: Some("t1".to_string()),
            completed: true,
        }),
        Some(Err(ChatProviderError::Unavailable { ref reason, .. }))
            if reason == "untagged"
    ));

    // 5. Pinning pre_ack_turn on completed untagged item preserves pending untagged error.
    let mut pre_ack_untagged_err = CodexCompactTracker::default();
    pre_ack_untagged_err.on_event(CompactEvent::TurnStarted("t1".to_string()));
    assert!(pre_ack_untagged_err.on_compact_ack(None).is_none());
    assert!(
        pre_ack_untagged_err
            .on_event(CompactEvent::TurnOutcome {
                turn_id: None,
                outcome: Err(mk_err("post-ack untagged err")),
            })
            .is_none()
    );
    assert!(matches!(
        pre_ack_untagged_err.on_event(CompactEvent::CompactionItem {
            turn_id: None,
            completed: true,
        }),
        Some(Err(ChatProviderError::Unavailable { ref reason, .. }))
            if reason == "post-ack untagged err"
    ));

    // 6. Pre-ack TurnStarted clears stale legacy marker and does not interrupt untagged compaction.
    let mut clear_stale_legacy = CodexCompactTracker::default();
    clear_stale_legacy.on_event(CompactEvent::TurnStarted("old".to_string()));
    clear_stale_legacy.on_event(CompactEvent::ThreadCompacted(None));
    clear_stale_legacy.on_event(CompactEvent::TurnStarted("real".to_string()));
    clear_stale_legacy.on_event(CompactEvent::TurnOutcome {
        turn_id: Some("real".to_string()),
        outcome: Err(mk_err("real failed")),
    });
    assert!(clear_stale_legacy.on_compact_ack(None).is_none());
    assert!(!clear_stale_legacy.should_arm_grace());
    assert!(matches!(
        clear_stale_legacy.resolve_on_exit(false, mk_err("timeout")),
        Err(ChatProviderError::Unavailable { ref reason, .. })
            if reason == "timeout"
    ));

    let mut untagged_ignores_pre_ack_turn = CodexCompactTracker::default();
    untagged_ignores_pre_ack_turn.on_event(CompactEvent::CompactionItem {
        turn_id: None,
        completed: false,
    });
    untagged_ignores_pre_ack_turn.on_event(CompactEvent::TurnStarted("other".to_string()));
    untagged_ignores_pre_ack_turn.on_event(CompactEvent::CompactionItem {
        turn_id: None,
        completed: true,
    });
    assert!(untagged_ignores_pre_ack_turn.on_compact_ack(None).is_none());
    assert!(untagged_ignores_pre_ack_turn.should_arm_grace());
    assert!(
        untagged_ignores_pre_ack_turn
            .resolve_on_exit(false, mk_err("timeout"))
            .is_ok()
    );
}

#[test]
fn codex_compact_tracker_overflow_and_sticky_failure_fail_closed() {
    let mk_err = |msg: &str| ChatProviderError::Unavailable {
        reason: msg.to_string(),
        retryable: true,
    };

    // 1. Pre-ack lifecycle overflow fails closed explicitly instead of silently dropping.
    let mut pre_overflow = CodexCompactTracker::default();
    for i in 0..MAX_PRE_ACK_COMPACT_EVENTS {
        assert!(
            pre_overflow
                .on_event(CompactEvent::TurnStarted(format!("pre_{i}")))
                .is_none()
        );
    }
    assert!(matches!(
        pre_overflow.on_event(CompactEvent::TurnOutcome {
            turn_id: Some("pre_0".to_string()),
            outcome: Ok(()),
        }),
        Some(Err(ChatProviderError::Unavailable { ref reason, .. }))
            if reason.contains("pre-ack event queue overflowed")
    ));
    // Terminal result is emitted at most once and exit never resolves Ok.
    assert!(pre_overflow.on_compact_ack(None).is_none());
    assert!(
        pre_overflow
            .resolve_on_exit(true, mk_err("closed"))
            .is_err()
    );

    // 1b. Pre-ack TokenUsage burst and untagged TokenUsage cannot trigger
    //     PreAckQueueOverflow for real lifecycle events, and evicted telemetry keys are pruned.
    let mut pre_telemetry_burst = CodexCompactTracker::default();
    assert!(
        pre_telemetry_burst
            .on_event(CompactEvent::TokenUsage {
                turn_id: None,
                usage: (50, None),
            })
            .is_none()
    );
    assert_eq!(pre_telemetry_burst.core.pre_ack_len(), 0);
    for i in 0..(MAX_PRE_ACK_COMPACT_EVENTS + 4) {
        assert!(
            pre_telemetry_burst
                .on_event(CompactEvent::TokenUsage {
                    turn_id: Some(format!("burst_{i}")),
                    usage: (100 + i as u64, Some(10_000)),
                })
                .is_none()
        );
    }
    assert_eq!(
        pre_telemetry_burst.core.pre_ack_len(),
        MAX_PRE_ACK_COMPACT_EVENTS
    );
    assert!(
        pre_telemetry_burst
            .on_event(CompactEvent::TurnStarted("real_compact_turn".to_string()))
            .is_none()
    );
    assert!(!pre_telemetry_burst.turns.contains_key("burst_0"));
    assert!(
        pre_telemetry_burst
            .on_event(CompactEvent::ThreadCompacted(None))
            .is_none()
    );
    assert!(!pre_telemetry_burst.turns.contains_key("burst_1"));
    assert!(pre_telemetry_burst.on_compact_ack(None).is_none());
    assert!(pre_telemetry_burst.should_arm_grace());
    assert!(
        pre_telemetry_burst
            .resolve_on_exit(false, mk_err("timeout"))
            .is_ok()
    );

    // 2. Bounded tracked-turn table fails closed when filled with lifecycle turns.
    let mut turn_overflow = CodexCompactTracker::default();
    assert!(turn_overflow.on_compact_ack(None).is_none());
    for i in 0..MAX_TRACKED_COMPACT_TURNS {
        assert!(
            turn_overflow
                .on_event(CompactEvent::TurnOutcome {
                    turn_id: Some(format!("turn_{i}")),
                    outcome: Ok(()),
                })
                .is_none()
        );
    }
    assert!(matches!(
        turn_overflow.on_event(CompactEvent::TurnOutcome {
            turn_id: Some("turn_overflow".to_string()),
            outcome: Ok(()),
        }),
        Some(Err(ChatProviderError::Unavailable { ref reason, .. }))
            if reason.contains("tracked-turn limit exceeded")
    ));
    assert!(
        turn_overflow
            .resolve_on_exit(true, mk_err("closed"))
            .is_err()
    );

    // 3. Sticky per-turn failure cannot be masked by a later Ok on the same turn.
    let mut sticky = CodexCompactTracker::default();
    assert!(sticky.on_compact_ack(None).is_none());
    assert!(
        sticky
            .on_event(CompactEvent::TurnOutcome {
                turn_id: Some("t1".to_string()),
                outcome: Err(mk_err("sticky boom")),
            })
            .is_none()
    );
    assert!(
        sticky
            .on_event(CompactEvent::ThreadCompacted(Some("t1".to_string())))
            .is_none()
    );
    assert!(
        sticky
            .on_event(CompactEvent::TurnStarted("t1".to_string()))
            .is_none()
    );
    assert!(matches!(
        sticky.on_event(CompactEvent::TurnOutcome {
            turn_id: Some("t1".to_string()),
            outcome: Ok(()),
        }),
        Some(Err(ChatProviderError::Unavailable { ref reason, .. }))
            if reason.contains("sticky boom")
    ));

    // 4. Pending post-ack untagged failure supersedes cached Ok on tagged item completion.
    let mut untagged_vs_ok = CodexCompactTracker::default();
    assert!(untagged_vs_ok.on_compact_ack(None).is_none());
    assert!(
        untagged_vs_ok
            .on_event(CompactEvent::TurnOutcome {
                turn_id: None,
                outcome: Err(mk_err("untagged beats ok")),
            })
            .is_none()
    );
    assert!(
        untagged_vs_ok
            .on_event(CompactEvent::TurnOutcome {
                turn_id: Some("t1".to_string()),
                outcome: Ok(()),
            })
            .is_none()
    );
    assert!(matches!(
        untagged_vs_ok.on_event(CompactEvent::CompactionItem {
            turn_id: Some("t1".to_string()),
            completed: true,
        }),
        Some(Err(ChatProviderError::Unavailable { ref reason, .. }))
            if reason.contains("untagged beats ok")
    ));

    // 5. Pre-ack untagged failure followed by pre-ack untagged completion fails closed.
    let mut pre_untagged_err = CodexCompactTracker::default();
    pre_untagged_err.on_event(CompactEvent::TurnOutcome {
        turn_id: None,
        outcome: Err(mk_err("pre-ack untagged fail")),
    });
    pre_untagged_err.on_event(CompactEvent::CompactionItem {
        turn_id: None,
        completed: true,
    });
    assert!(pre_untagged_err.on_compact_ack(None).is_none());
    assert!(matches!(
        pre_untagged_err.resolve_on_exit(false, mk_err("timeout")),
        Err(ChatProviderError::Unavailable { ref reason, .. })
            if reason.contains("pre-ack untagged fail")
    ));
}

#[tokio::test]
async fn codex_compact_failed_legacy_candidate_survives_untagged_completion_ws_and_tracker() {
    use tokio::net::TcpListener;

    let mk_err = |msg: &str| ChatProviderError::Unavailable {
        reason: msg.to_string(),
        retryable: true,
    };

    // 1. Tracker regression for pre-ack TurnStarted(B) -> Err(A) -> ThreadCompacted(A) ->
    //    ack({}) followed by untagged ThreadCompacted(None), CompactionItem(None, true),
    //    or tagged CompactionItem(Some(B), true).
    for followup in [
        CompactEvent::ThreadCompacted(None),
        CompactEvent::CompactionItem {
            turn_id: None,
            completed: true,
        },
        CompactEvent::CompactionItem {
            turn_id: Some("turn_B".to_string()),
            completed: true,
        },
    ] {
        let mut tracker = CodexCompactTracker::default();
        assert!(
            tracker
                .on_event(CompactEvent::TurnStarted("turn_B".to_string()))
                .is_none()
        );
        assert!(
            tracker
                .on_event(CompactEvent::TurnOutcome {
                    turn_id: Some("turn_A".to_string()),
                    outcome: Err(mk_err("legacy candidate A failed")),
                })
                .is_none()
        );
        assert!(
            tracker
                .on_event(CompactEvent::ThreadCompacted(Some("turn_A".to_string())))
                .is_none()
        );
        assert!(tracker.on_compact_ack(None).is_none());
        assert!(tracker.should_arm_grace());

        let res = tracker.on_event(followup);
        assert!(!matches!(res, Some(Ok(()))));
        assert!(matches!(
            tracker.resolve_on_exit(false, mk_err("timeout")),
            Err(ChatProviderError::Unavailable { ref reason, .. })
                if reason.contains("legacy candidate A failed")
        ));
        assert!(matches!(
            tracker.resolve_on_exit(true, mk_err("closed")),
            Err(ChatProviderError::Unavailable { ref reason, .. })
                if reason.contains("legacy candidate A failed")
        ));
        assert!(matches!(
            tracker.resolve_on_transport_error(mk_err("ws reset")),
            ChatProviderError::Unavailable { ref reason, .. }
                if reason.contains("legacy candidate A failed")
        ));
    }

    // 1b. Direct failed legacy candidate (no pre-ack TurnStarted) + cached Ok(B) + tagged
    //     CompactionItem(Some(B), true) preserves legacy candidate A failure.
    let mut tagged_followup = CodexCompactTracker::default();
    assert!(
        tagged_followup
            .on_event(CompactEvent::TurnOutcome {
                turn_id: Some("turn_A".to_string()),
                outcome: Err(mk_err("legacy candidate A failed")),
            })
            .is_none()
    );
    assert!(
        tagged_followup
            .on_event(CompactEvent::ThreadCompacted(Some("turn_A".to_string())))
            .is_none()
    );
    assert!(tagged_followup.on_compact_ack(None).is_none());
    assert!(
        tagged_followup
            .on_event(CompactEvent::TurnOutcome {
                turn_id: Some("turn_B".to_string()),
                outcome: Ok(()),
            })
            .is_none()
    );
    assert!(
        tagged_followup
            .on_event(CompactEvent::CompactionItem {
                turn_id: Some("turn_B".to_string()),
                completed: true,
            })
            .is_none()
    );
    assert!(matches!(
        tagged_followup.resolve_on_exit(true, mk_err("closed")),
        Err(ChatProviderError::Unavailable { ref reason, .. })
            if reason.contains("legacy candidate A failed")
    ));
    assert!(matches!(
        tagged_followup.resolve_on_transport_error(mk_err("ws reset")),
        ChatProviderError::Unavailable { ref reason, .. }
            if reason.contains("legacy candidate A failed")
    ));

    // 2. Tracker regression for untagged Err + cached Ok(t1) + item/started(t1) failing closed
    //    and cached Ok(t1) + item/started(t1) requiring a completion marker.
    let mut untagged_item_started = CodexCompactTracker::default();
    assert!(untagged_item_started.on_compact_ack(None).is_none());
    assert!(
        untagged_item_started
            .on_event(CompactEvent::TurnOutcome {
                turn_id: None,
                outcome: Err(mk_err("untagged beats item/started")),
            })
            .is_none()
    );
    assert!(
        untagged_item_started
            .on_event(CompactEvent::TurnOutcome {
                turn_id: Some("t1".to_string()),
                outcome: Ok(()),
            })
            .is_none()
    );
    assert!(matches!(
        untagged_item_started.on_event(CompactEvent::CompactionItem {
            turn_id: Some("t1".to_string()),
            completed: false,
        }),
        Some(Err(ChatProviderError::Unavailable { ref reason, .. }))
            if reason.contains("untagged beats item/started")
    ));

    let mut marker_required = CodexCompactTracker::default();
    assert!(marker_required.on_compact_ack(None).is_none());
    assert!(
        marker_required
            .on_event(CompactEvent::TurnOutcome {
                turn_id: Some("t1".to_string()),
                outcome: Ok(()),
            })
            .is_none()
    );
    assert!(
        marker_required
            .on_event(CompactEvent::CompactionItem {
                turn_id: Some("t1".to_string()),
                completed: false,
            })
            .is_none()
    );
    assert!(
        marker_required
            .resolve_on_exit(true, mk_err("closed"))
            .is_err()
    );

    // 3. End-to-end WebSocket regression for both post-ack untagged completions on open WS
    //    (grace expiry) and clean WS close.
    for (idx, post_ack_frame, close_after) in [
        (
            0usize,
            json!({
                "jsonrpc": "2.0",
                "method": "thread/compacted",
                "params": { "threadId": "thr_legacy_fail_0" }
            }),
            false,
        ),
        (
            1usize,
            json!({
                "jsonrpc": "2.0",
                "method": "item/completed",
                "params": {
                    "threadId": "thr_legacy_fail_1",
                    "item": { "type": "contextCompaction" }
                }
            }),
            true,
        ),
    ] {
        let thread_id = format!("thr_legacy_fail_{idx}");
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let thread_id_srv = thread_id.clone();

        let srv = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            codex_compact_ws_handshake(&mut ws, &thread_id_srv).await;

            for frame in [
                json!({
                    "jsonrpc": "2.0",
                    "method": "turn/started",
                    "params": {
                        "threadId": thread_id_srv,
                        "turn": { "id": "turn_B" }
                    }
                }),
                json!({
                    "jsonrpc": "2.0",
                    "method": "turn/completed",
                    "params": {
                        "threadId": thread_id_srv,
                        "turn": {
                            "id": "turn_A",
                            "status": "failed",
                            "error": { "message": "legacy turn A compaction failed" }
                        }
                    }
                }),
                json!({
                    "jsonrpc": "2.0",
                    "method": "thread/compacted",
                    "params": {
                        "threadId": thread_id_srv,
                        "turnId": "turn_A"
                    }
                }),
                json!({ "jsonrpc": "2.0", "id": 3, "result": {} }),
                post_ack_frame,
            ] {
                ws.send(Message::Text(frame.to_string().into()))
                    .await
                    .unwrap();
            }

            if close_after {
                let _ = ws.close(None).await;
            } else {
                let _ = ws.next().await;
            }
        });

        let provider = CodexChatProvider::new(
            CodexAdapterConfig::new(format!("ws://{addr}")).with_enforce_public_ws_ip(false),
        )
        .unwrap();
        let err = provider
            .compact_session(codex_compact_req(&thread_id, Duration::from_secs(5)))
            .await
            .expect_err("failed legacy candidate A must never resolve Ok on untagged completion");
        srv.await.unwrap();
        assert!(matches!(
            err,
            ChatProviderError::Unavailable {
                retryable: true,
                ref reason
            } if reason.contains("legacy turn A compaction failed")
        ));
    }
}

#[test]
fn codex_compact_tracker_id_allocator_skips_occupied_on_wrap_and_fails_closed_on_exhaustion() {
    let mk_err = |msg: &str| ChatProviderError::Unavailable {
        reason: msg.to_string(),
        retryable: true,
    };

    // 1. TurnKey wrap skips occupied TurnKey(1) instead of colliding with active turn.
    let mut turn_wrap = CodexCompactTracker::default();
    assert!(turn_wrap.on_compact_ack(None).is_none());
    assert!(
        turn_wrap
            .on_event(CompactEvent::TurnStarted("t1".to_string()))
            .is_none()
    );
    assert_eq!(turn_wrap.turns.get("t1"), Some(&TurnKey(1)));

    turn_wrap.next_turn_key = u32::MAX;
    assert!(
        turn_wrap
            .on_event(CompactEvent::TurnOutcome {
                turn_id: Some("t_max".to_string()),
                outcome: Ok(()),
            })
            .is_none()
    );
    assert_eq!(turn_wrap.turns.get("t_max"), Some(&TurnKey(u32::MAX)));
    assert_eq!(turn_wrap.next_turn_key, 1);

    // Next allocation wraps past 0, sees TurnKey(1) is occupied by "t1", and picks TurnKey(2).
    assert!(
        turn_wrap
            .on_event(CompactEvent::TurnOutcome {
                turn_id: Some("t_wrap".to_string()),
                outcome: Err(mk_err("wrapped turn err")),
            })
            .is_none()
    );
    assert_eq!(turn_wrap.turns.get("t_wrap"), Some(&TurnKey(2)));
    assert_eq!(turn_wrap.turns.get("t1"), Some(&TurnKey(1)));

    // 2. CompactErrorId wrap skips occupied CompactErrorId(1) instead of clobbering it.
    let mut err_wrap = CodexCompactTracker::default();
    assert!(err_wrap.on_compact_ack(None).is_none());
    assert!(
        err_wrap
            .on_event(CompactEvent::TurnOutcome {
                turn_id: Some("t1".to_string()),
                outcome: Err(mk_err("first error")),
            })
            .is_none()
    );
    assert!(err_wrap.errors.contains_key(&CompactErrorId(1)));

    err_wrap.next_error_id = u32::MAX;
    assert!(
        err_wrap
            .on_event(CompactEvent::TurnOutcome {
                turn_id: Some("t2".to_string()),
                outcome: Err(mk_err("max error")),
            })
            .is_none()
    );
    assert!(err_wrap.errors.contains_key(&CompactErrorId(u32::MAX)));
    assert_eq!(err_wrap.next_error_id, 1);

    assert!(
        err_wrap
            .on_event(CompactEvent::TurnOutcome {
                turn_id: Some("t3".to_string()),
                outcome: Err(mk_err("wrapped error")),
            })
            .is_none()
    );
    assert!(err_wrap.errors.contains_key(&CompactErrorId(2)));
    assert!(matches!(
        err_wrap.errors.get(&CompactErrorId(1)),
        Some(ChatProviderError::Unavailable { reason, .. }) if reason == "first error"
    ));

    // 3. Exhausted bounded probe fails closed and never resolves Ok.
    let mut exhausted = CodexCompactTracker::default();
    assert!(exhausted.on_compact_ack(None).is_none());
    assert!(
        exhausted
            .on_event(CompactEvent::TurnStarted("t1".to_string()))
            .is_none()
    );
    exhausted.next_turn_key = 1;
    assert!(
        exhausted
            .intern_turn_id_with_probes("t2".to_string(), 1)
            .is_none()
    );
    exhausted
        .errors
        .insert(CompactErrorId(1), mk_err("occupied"));
    exhausted.next_error_id = 1;
    assert!(
        exhausted
            .store_error_with_probes(mk_err("blocked"), 1)
            .is_none()
    );

    let latched = exhausted.latch_id_exhaustion_failure("turn key");
    assert!(matches!(
        latched,
        Some(Err(ChatProviderError::Unavailable { ref reason, .. }))
            if reason.contains("allocator exhausted")
    ));
    assert!(!exhausted.should_arm_grace());
    assert!(
        exhausted
            .on_event(CompactEvent::ThreadCompacted(None))
            .is_none()
    );
    assert!(matches!(
        exhausted.resolve_on_exit(true, mk_err("closed")),
        Err(ChatProviderError::Unavailable { ref reason, .. })
            if reason.contains("allocator exhausted")
    ));
    assert!(matches!(
        exhausted.resolve_on_transport_error(mk_err("ws reset")),
        ChatProviderError::Unavailable { ref reason, .. }
            if reason.contains("allocator exhausted")
    ));
}
