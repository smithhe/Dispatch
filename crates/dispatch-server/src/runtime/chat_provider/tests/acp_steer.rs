use super::super::*;
use super::helpers::{ScriptedAcpTransport, sample_turn_request};

#[tokio::test]
async fn acp_mid_turn_steer_cancels_and_reprompts_same_session_for_antigravity_and_cursor() {
    for runtime_kind in [RuntimeKind::Antigravity, RuntimeKind::CursorCloud] {
        let transport = Arc::new(ScriptedAcpTransport::new());
        let first_prompt_started = Arc::new(tokio::sync::Notify::new());
        let first_prompt_started_srv = Arc::clone(&first_prompt_started);
        let received_frames = Arc::new(StdMutex::new(Vec::<Value>::new()));
        let received_frames_srv = Arc::clone(&received_frames);
        let alive_after_cancel = Arc::new(AtomicBool::new(false));
        let alive_after_cancel_srv = Arc::clone(&alive_after_cancel);

        transport.push_connection(move |_wd, mut rx, tx, alive| {
            let first_prompt_started_srv = Arc::clone(&first_prompt_started_srv);
            let received_frames_srv = Arc::clone(&received_frames_srv);
            let alive_after_cancel_srv = Arc::clone(&alive_after_cancel_srv);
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
                let session_id = format!("acp_steer_{}", runtime_kind.as_str());
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": snew["id"],
                    "result": { "sessionId": session_id }
                }))
                .await
                .unwrap();

                let prompt1 = rx.recv().await.unwrap();
                let prompt1_id = prompt1["id"].clone();
                received_frames_srv.lock().unwrap().push(prompt1);

                tx.send(json!({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {
                        "sessionId": session_id,
                        "update": {
                            "sessionUpdate": "agent_message_chunk",
                            "content": { "type": "text", "text": "Working on plan A." }
                        }
                    }
                }))
                .await
                .unwrap();
                first_prompt_started_srv.notify_one();

                // Expect `session/cancel` without killing the live connection.
                let cancel = rx.recv().await.unwrap();
                received_frames_srv.lock().unwrap().push(cancel);
                alive_after_cancel_srv.store(alive.load(Ordering::SeqCst), Ordering::SeqCst);

                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": prompt1_id,
                    "result": { "stopReason": "cancelled" }
                }))
                .await
                .unwrap();

                // Expect follow-up `session/prompt` on the same sessionId with steer guidance.
                let prompt2 = rx.recv().await.unwrap();
                let prompt2_id = prompt2["id"].clone();
                received_frames_srv.lock().unwrap().push(prompt2);

                tx.send(json!({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {
                        "sessionId": session_id,
                        "update": {
                            "sessionUpdate": "agent_message_chunk",
                            "content": { "type": "text", "text": "Switched to plan B." }
                        }
                    }
                }))
                .await
                .unwrap();
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": prompt2_id,
                    "result": { "stopReason": "end_turn" }
                }))
                .await
                .unwrap();

                // Keep connection open while provider returns it to the pool.
                let _ = rx.recv().await;
            }
        });

        let cfg = AcpHarnessConfig {
            cancel_grace: Duration::from_secs(2),
            ..AcpHarnessConfig::default()
        };
        let provider: Arc<dyn HarnessProvider> = match runtime_kind {
            RuntimeKind::Antigravity => Arc::new(AntigravityChatProvider::with_transport(
                cfg,
                Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
            )),
            RuntimeKind::CursorCloud => Arc::new(AcpChatProvider::cursor_local_with_transport(
                cfg,
                Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
            )),
            _ => unreachable!(),
        };
        assert!(provider.capabilities().supports_steer);

        let req = sample_turn_request(
            &format!("t_acp_steer_{}", runtime_kind.as_str()),
            1,
            ChatAutonomyMode::ApprovalRequired,
        );
        let sid = req.session_id.clone();
        let tid = req.turn_id.clone();

        // Empty / whitespace steer guidance is rejected cleanly.
        assert_eq!(
            provider.steer_turn(&sid, &tid, "   ").await,
            Err(ChatProviderError::Unavailable {
                reason: "steer guidance must not be empty".to_string(),
                retryable: false,
            })
        );

        let (ev_tx, _ev_rx) = mpsc::channel(32);
        let run_provider = Arc::clone(&provider);
        let turn_task = tokio::spawn(async move { run_provider.run_turn(req, ev_tx).await });

        first_prompt_started.notified().await;
        tokio::time::sleep(Duration::from_millis(20)).await;

        provider
            .steer_turn(&sid, &tid, "  Switch to plan B now  ")
            .await
            .expect("mid-turn steer must succeed on active ACP turn");

        let out = turn_task
            .await
            .unwrap()
            .expect("steered ACP turn must complete cleanly");
        assert!(!out.interrupted);
        assert_eq!(
            out.final_text.as_deref(),
            Some("Working on plan A.\n\nSwitched to plan B."),
            "pre-steer and post-steer output must be paragraph-separated"
        );
        assert!(
            alive_after_cancel.load(Ordering::SeqCst),
            "steer session/cancel must not terminate the live ACP connection"
        );

        let frames = received_frames.lock().unwrap();
        assert_eq!(frames.len(), 3, "expected prompt1, session/cancel, prompt2");
        assert_eq!(frames[0]["method"], "session/prompt");
        assert_eq!(frames[1]["method"], "session/cancel");
        assert_eq!(
            frames[1]["params"]["sessionId"],
            format!("acp_steer_{}", runtime_kind.as_str())
        );
        assert_eq!(frames[2]["method"], "session/prompt");
        assert_eq!(
            frames[2]["params"]["sessionId"],
            format!("acp_steer_{}", runtime_kind.as_str())
        );
        assert_ne!(frames[2]["id"], frames[0]["id"]);
        assert_eq!(
            frames[2]["params"]["prompt"][0]["text"],
            "Switch to plan B now"
        );
        assert_eq!(transport.connect_cwds.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn acp_mid_turn_steer_handles_jsonrpc_cancel_error_and_late_permission_request() {
    // 1. JSON-RPC cancellation error (-32800) on the cancelled prompt still dispatches steer.
    {
        let transport = Arc::new(ScriptedAcpTransport::new());
        let started = Arc::new(tokio::sync::Notify::new());
        let started_srv = Arc::clone(&started);
        let steer_text = Arc::new(StdMutex::new(None::<String>));
        let steer_text_srv = Arc::clone(&steer_text);

        transport.push_connection(move |_wd, mut rx, tx, _alive| {
            let started_srv = Arc::clone(&started_srv);
            let steer_text_srv = Arc::clone(&steer_text_srv);
            async move {
                let init = rx.recv().await.unwrap();
                tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": { "protocolVersion": 1 } }))
                    .await
                    .unwrap();
                let snew = rx.recv().await.unwrap();
                tx.send(json!({ "jsonrpc": "2.0", "id": snew["id"], "result": { "sessionId": "acp_cancel_err" } }))
                    .await
                    .unwrap();
                let prompt1 = rx.recv().await.unwrap();
                started_srv.notify_one();

                let cancel = rx.recv().await.unwrap();
                assert_eq!(cancel["method"], "session/cancel");
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": prompt1["id"],
                    "error": { "code": -32800, "message": "Request cancelled" }
                }))
                .await
                .unwrap();

                let prompt2 = rx.recv().await.unwrap();
                assert_eq!(prompt2["method"], "session/prompt");
                *steer_text_srv.lock().unwrap() = prompt2["params"]["prompt"][0]["text"]
                    .as_str()
                    .map(str::to_string);
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {
                        "sessionId": "acp_cancel_err",
                        "update": {
                            "sessionUpdate": "agent_message_chunk",
                            "content": { "type": "text", "text": "Handled -32800 cancel cleanly." }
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
            }
        });

        let provider = Arc::new(AcpChatProvider::antigravity_with_transport(
            AcpHarnessConfig {
                cancel_grace: Duration::from_secs(2),
                ..AcpHarnessConfig::default()
            },
            Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
        ));
        let req = sample_turn_request("t_acp_steer_32800", 1, ChatAutonomyMode::ApprovalRequired);
        let sid = req.session_id.clone();
        let tid = req.turn_id.clone();
        let (ev_tx, _ev_rx) = mpsc::channel(16);
        let run_p = Arc::clone(&provider);
        let handle = tokio::spawn(async move { run_p.run_turn(req, ev_tx).await });

        started.notified().await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        provider
            .steer_turn(&sid, &tid, "Use strict schema")
            .await
            .expect("steer must succeed even when cancelled prompt returns -32800");
        let out = handle.await.unwrap().expect("turn must complete");
        assert_eq!(
            steer_text.lock().unwrap().as_deref(),
            Some("Use strict schema")
        );
        assert_eq!(
            out.final_text.as_deref(),
            Some("Handled -32800 cancel cleanly.")
        );
    }

    // 2. Late `session/request_permission` arriving while `steer_cancel_deadline` is active
    //    is auto-declined (`reject_once`) without invoking the approval bridge.
    {
        struct NeverCalledApprovalBridge {
            called: Arc<AtomicBool>,
        }
        #[async_trait]
        impl ChatApprovalBridge for NeverCalledApprovalBridge {
            async fn request_approval(
                &self,
                _req: ChatApprovalRequest,
            ) -> Option<PendingChatApproval> {
                self.called.store(true, Ordering::SeqCst);
                None
            }
        }

        let transport = Arc::new(ScriptedAcpTransport::new());
        let started = Arc::new(tokio::sync::Notify::new());
        let started_srv = Arc::clone(&started);
        let perm_reply_option = Arc::new(StdMutex::new(None::<String>));
        let perm_reply_option_srv = Arc::clone(&perm_reply_option);

        transport.push_connection(move |_wd, mut rx, tx, _alive| {
            let started_srv = Arc::clone(&started_srv);
            let perm_reply_option_srv = Arc::clone(&perm_reply_option_srv);
            async move {
                let init = rx.recv().await.unwrap();
                tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": { "protocolVersion": 1 } }))
                    .await
                    .unwrap();
                let snew = rx.recv().await.unwrap();
                tx.send(json!({ "jsonrpc": "2.0", "id": snew["id"], "result": { "sessionId": "acp_late_perm" } }))
                    .await
                    .unwrap();
                let prompt1 = rx.recv().await.unwrap();
                started_srv.notify_one();

                let cancel = rx.recv().await.unwrap();
                assert_eq!(cancel["method"], "session/cancel");

                // Late permission request from the cancelling prompt arrives before `stopReason: "cancelled"`.
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": 9901,
                    "method": "session/request_permission",
                    "params": {
                        "toolCall": {
                            "kind": "edit",
                            "title": "Edit src/old.rs",
                            "rawInput": { "path": "src/old.rs", "content": "stale" }
                        },
                        "options": [
                            { "optionId": "opt_allow", "kind": "allow_once" },
                            { "optionId": "opt_reject", "kind": "reject_once" }
                        ]
                    }
                }))
                .await
                .unwrap();

                let perm_reply = rx.recv().await.unwrap();
                assert_eq!(perm_reply["id"], 9901);
                *perm_reply_option_srv.lock().unwrap() = perm_reply["result"]["outcome"]["optionId"]
                    .as_str()
                    .map(str::to_string);

                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": prompt1["id"],
                    "result": { "stopReason": "cancelled" }
                }))
                .await
                .unwrap();

                let prompt2 = rx.recv().await.unwrap();
                assert_eq!(prompt2["method"], "session/prompt");
                assert_eq!(
                    prompt2["params"]["prompt"][0]["text"],
                    "Skip old edit and check tests"
                );
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {
                        "sessionId": "acp_late_perm",
                        "update": {
                            "sessionUpdate": "agent_message_chunk",
                            "content": { "type": "text", "text": "Checked tests instead." }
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
            }
        });

        let provider = Arc::new(AcpChatProvider::cursor_local_with_transport(
            AcpHarnessConfig {
                cancel_grace: Duration::from_secs(2),
                ..AcpHarnessConfig::default()
            },
            Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
        ));
        let approval_called = Arc::new(AtomicBool::new(false));
        let mut req = sample_turn_request("t_acp_late_perm", 1, ChatAutonomyMode::ApprovalRequired);
        req.approval_bridge = Some(Arc::new(NeverCalledApprovalBridge {
            called: Arc::clone(&approval_called),
        }));
        let sid = req.session_id.clone();
        let tid = req.turn_id.clone();
        let (ev_tx, _ev_rx) = mpsc::channel(16);
        let run_p = Arc::clone(&provider);
        let handle = tokio::spawn(async move { run_p.run_turn(req, ev_tx).await });

        started.notified().await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        provider
            .steer_turn(&sid, &tid, "Skip old edit and check tests")
            .await
            .expect("steer must proceed past auto-declined late permission request");
        let out = handle.await.unwrap().expect("turn must complete");
        assert!(
            !approval_called.load(Ordering::SeqCst),
            "late permission request during steer cancel must not create an approval card"
        );
        assert_eq!(
            perm_reply_option.lock().unwrap().as_deref(),
            Some("opt_reject")
        );
        assert_eq!(out.final_text.as_deref(), Some("Checked tests instead."));
    }
}

#[tokio::test]
async fn acp_mid_turn_steer_rejects_while_awaiting_approval_without_disturbing_wait() {
    struct ControllableApprovalBridge {
        requested: Arc<tokio::sync::Notify>,
        decision_tx: Arc<StdMutex<Option<oneshot::Sender<ChatApprovalDecision>>>>,
    }
    #[async_trait]
    impl ChatApprovalBridge for ControllableApprovalBridge {
        async fn request_approval(&self, _req: ChatApprovalRequest) -> Option<PendingChatApproval> {
            let card_id = DecisionCardId::new("card_steer_blocked").unwrap();
            let (tx, rx) = oneshot::channel();
            *self.decision_tx.lock().unwrap() = Some(tx);
            self.requested.notify_one();
            Some(PendingChatApproval::new(card_id, rx, || true))
        }
    }

    let transport = Arc::new(ScriptedAcpTransport::new());
    let observed_option = Arc::new(StdMutex::new(None::<String>));
    let observed_option_srv = Arc::clone(&observed_option);

    transport.push_connection(move |_wd, mut rx, tx, _alive| {
        let observed_option_srv = Arc::clone(&observed_option_srv);
        async move {
            let init = rx.recv().await.unwrap();
            tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": { "protocolVersion": 1 } }))
                .await
                .unwrap();
            let snew = rx.recv().await.unwrap();
            tx.send(json!({ "jsonrpc": "2.0", "id": snew["id"], "result": { "sessionId": "acp_appr_steer" } }))
                .await
                .unwrap();
            let prompt1 = rx.recv().await.unwrap();

            tx.send(json!({
                "jsonrpc": "2.0",
                "id": 9902,
                "method": "session/request_permission",
                "params": {
                    "toolCall": {
                        "kind": "edit",
                        "title": "Edit src/lib.rs",
                        "rawInput": { "path": "src/lib.rs", "content": "fn ok() {}" }
                    },
                    "options": [
                        { "optionId": "allow_once_id", "kind": "allow_once" },
                        { "optionId": "reject_once_id", "kind": "reject_once" }
                    ]
                }
            }))
            .await
            .unwrap();

            let perm_reply = rx.recv().await.unwrap();
            assert_eq!(perm_reply["id"], 9902);
            *observed_option_srv.lock().unwrap() = perm_reply["result"]["outcome"]["optionId"]
                .as_str()
                .map(str::to_string);

            tx.send(json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": "acp_appr_steer",
                    "update": {
                        "sessionUpdate": "agent_message_chunk",
                        "content": { "type": "text", "text": "Approved edit applied." }
                    }
                }
            }))
            .await
            .unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt1["id"],
                "result": { "stopReason": "end_turn" }
            }))
            .await
            .unwrap();
        }
    });

    let provider = Arc::new(AcpChatProvider::antigravity_with_transport(
        AcpHarnessConfig {
            cancel_grace: Duration::from_secs(2),
            ..AcpHarnessConfig::default()
        },
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    ));
    let requested = Arc::new(tokio::sync::Notify::new());
    let decision_tx = Arc::new(StdMutex::new(None));
    let mut req = sample_turn_request("t_acp_steer_appr", 1, ChatAutonomyMode::ApprovalRequired);
    req.approval_bridge = Some(Arc::new(ControllableApprovalBridge {
        requested: Arc::clone(&requested),
        decision_tx: Arc::clone(&decision_tx),
    }));
    let sid = req.session_id.clone();
    let tid = req.turn_id.clone();
    let (ev_tx, _ev_rx) = mpsc::channel(16);
    let run_p = Arc::clone(&provider);
    let handle = tokio::spawn(async move { run_p.run_turn(req, ev_tx).await });

    requested.notified().await;
    tokio::time::sleep(Duration::from_millis(20)).await;

    let err = provider
        .steer_turn(&sid, &tid, "Change direction")
        .await
        .expect_err("steer must be rejected while awaiting approval");
    assert_eq!(
        err,
        ChatProviderError::Unavailable {
            reason: "cannot steer while awaiting approval".to_string(),
            retryable: true,
        }
    );

    // Resolving the approval still succeeds undisturbed.
    let tx = decision_tx.lock().unwrap().take().unwrap();
    tx.send(ChatApprovalDecision::Approved {
        decision_card_id: DecisionCardId::new("card_steer_blocked").unwrap(),
        resolution: "approved".to_string(),
    })
    .unwrap();

    let out = handle
        .await
        .unwrap()
        .expect("turn must complete after approval");
    assert_eq!(
        observed_option.lock().unwrap().as_deref(),
        Some("allow_once_id")
    );
    assert_eq!(out.final_text.as_deref(), Some("Approved edit applied."));
}

#[tokio::test]
async fn acp_mid_turn_steer_owner_stop_wins_and_cancel_timeout_fails_cleanly() {
    // 1. Owner Stop (`interrupt_turn`) during a pending steer wins immediately, fails steer ack
    //    with `"cannot steer an interrupted turn"`, and returns `Interrupted`.
    {
        let transport = Arc::new(ScriptedAcpTransport::new());
        let started = Arc::new(tokio::sync::Notify::new());
        let started_srv = Arc::clone(&started);
        let cancel_seen = Arc::new(tokio::sync::Notify::new());
        let cancel_seen_srv = Arc::clone(&cancel_seen);

        transport.push_connection(move |_wd, mut rx, tx, _alive| {
            let started_srv = Arc::clone(&started_srv);
            let cancel_seen_srv = Arc::clone(&cancel_seen_srv);
            async move {
                let init = rx.recv().await.unwrap();
                tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": { "protocolVersion": 1 } }))
                    .await
                    .unwrap();
                let snew = rx.recv().await.unwrap();
                tx.send(json!({ "jsonrpc": "2.0", "id": snew["id"], "result": { "sessionId": "acp_stop_wins" } }))
                    .await
                    .unwrap();
                let prompt1 = rx.recv().await.unwrap();
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {
                        "sessionId": "acp_stop_wins",
                        "update": {
                            "sessionUpdate": "agent_message_chunk",
                            "content": { "type": "text", "text": "Partial before stop." }
                        }
                    }
                }))
                .await
                .unwrap();
                started_srv.notify_one();

                // First `session/cancel` comes from `steer_turn`; hold response until owner Stop arrives.
                let cancel1 = rx.recv().await.unwrap();
                assert_eq!(cancel1["method"], "session/cancel");
                cancel_seen_srv.notify_one();

                // Second `session/cancel` comes from `graceful_acp_cancel` on owner Stop.
                let _cancel2 = rx.recv().await;
                let _ = tx
                    .send(json!({
                        "jsonrpc": "2.0",
                        "id": prompt1["id"],
                        "result": { "stopReason": "cancelled" }
                    }))
                    .await;
            }
        });

        let provider = Arc::new(AcpChatProvider::antigravity_with_transport(
            AcpHarnessConfig {
                cancel_grace: Duration::from_secs(2),
                ..AcpHarnessConfig::default()
            },
            Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
        ));
        let req = sample_turn_request("t_acp_stop_wins", 1, ChatAutonomyMode::ApprovalRequired);
        let sid = req.session_id.clone();
        let tid = req.turn_id.clone();
        let (ev_tx, _ev_rx) = mpsc::channel(16);
        let run_p = Arc::clone(&provider);
        let turn_task = tokio::spawn(async move { run_p.run_turn(req, ev_tx).await });

        started.notified().await;
        tokio::time::sleep(Duration::from_millis(20)).await;

        let steer_p = Arc::clone(&provider);
        let steer_sid = sid.clone();
        let steer_tid = tid.clone();
        let steer_task = tokio::spawn(async move {
            steer_p
                .steer_turn(&steer_sid, &steer_tid, "Actually try option C")
                .await
        });

        cancel_seen.notified().await;
        provider
            .interrupt_turn(&sid, &tid, "owner hit stop")
            .await
            .expect("interrupt_turn must succeed");

        let steer_err = tokio::time::timeout(Duration::from_secs(2), steer_task)
            .await
            .expect("steer_turn must not hang when owner Stop arrives")
            .unwrap()
            .expect_err("steer_turn must fail when owner Stop wins");
        assert_eq!(
            steer_err,
            ChatProviderError::Unavailable {
                reason: "cannot steer an interrupted turn".to_string(),
                retryable: false,
            }
        );

        let turn_err = tokio::time::timeout(Duration::from_secs(2), turn_task)
            .await
            .expect("run_turn must terminate promptly on owner Stop")
            .unwrap()
            .expect_err("run_turn must return Interrupted");
        assert!(
            matches!(
                turn_err,
                ChatProviderError::Interrupted {
                    partial_text: Some(ref text),
                    ref reason,
                } if text == "Partial before stop." && reason == "owner hit stop"
            ),
            "unexpected turn_err: {turn_err:?}"
        );
    }

    // 2. Steer cancel timeout (`steer_cancel_timeout` exceeded) fails steer ack cleanly without hanging.
    {
        let transport = Arc::new(ScriptedAcpTransport::new());
        let started = Arc::new(tokio::sync::Notify::new());
        let started_srv = Arc::clone(&started);

        transport.push_connection(move |_wd, mut rx, tx, _alive| {
            let started_srv = Arc::clone(&started_srv);
            async move {
                let init = rx.recv().await.unwrap();
                tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": { "protocolVersion": 1 } }))
                    .await
                    .unwrap();
                let snew = rx.recv().await.unwrap();
                tx.send(json!({ "jsonrpc": "2.0", "id": snew["id"], "result": { "sessionId": "acp_cancel_timeout" } }))
                    .await
                    .unwrap();
                let _prompt1 = rx.recv().await.unwrap();
                started_srv.notify_one();

                // Ignore `session/cancel` and never send the cancelled response.
                let _cancel = rx.recv().await;
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        });

        let provider = Arc::new(
            AcpChatProvider::cursor_local_with_transport(
                AcpHarnessConfig::default(),
                Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
            )
            .with_steer_cancel_timeout(Duration::from_millis(60)),
        );
        let req = sample_turn_request("t_acp_steer_timeout", 1, ChatAutonomyMode::ApprovalRequired);
        let sid = req.session_id.clone();
        let tid = req.turn_id.clone();
        let (ev_tx, _ev_rx) = mpsc::channel(16);
        let run_p = Arc::clone(&provider);
        let turn_task = tokio::spawn(async move { run_p.run_turn(req, ev_tx).await });

        started.notified().await;
        tokio::time::sleep(Duration::from_millis(20)).await;

        let steer_err = tokio::time::timeout(
            Duration::from_secs(2),
            provider.steer_turn(&sid, &tid, "Pivot now"),
        )
        .await
        .expect("steer_turn must not hang past cancel_grace")
        .expect_err("steer_turn must fail on cancel_grace timeout");
        assert_eq!(
            steer_err,
            ChatProviderError::Unavailable {
                reason: "cursor ACP steer cancel timed out".to_string(),
                retryable: true,
            }
        );

        let turn_err = tokio::time::timeout(Duration::from_secs(2), turn_task)
            .await
            .expect("run_turn must terminate cleanly on steer cancel timeout")
            .unwrap()
            .expect_err("run_turn must fail on steer cancel timeout");
        assert_eq!(
            turn_err,
            ChatProviderError::Unavailable {
                reason: "cursor ACP steer cancel timed out".to_string(),
                retryable: true,
            }
        );
    }

    // 3. Multiple rapid steers arriving during the cancel window combine with "\n\n" and all ack Ok(()).
    {
        let transport = Arc::new(ScriptedAcpTransport::new());
        let started = Arc::new(tokio::sync::Notify::new());
        let started_srv = Arc::clone(&started);
        let cancel_seen = Arc::new(tokio::sync::Notify::new());
        let cancel_seen_srv = Arc::clone(&cancel_seen);
        let release_cancel = Arc::new(tokio::sync::Notify::new());
        let release_cancel_srv = Arc::clone(&release_cancel);
        let combined_prompt = Arc::new(StdMutex::new(None::<String>));
        let combined_prompt_srv = Arc::clone(&combined_prompt);

        transport.push_connection(move |_wd, mut rx, tx, _alive| {
            let started_srv = Arc::clone(&started_srv);
            let cancel_seen_srv = Arc::clone(&cancel_seen_srv);
            let release_cancel_srv = Arc::clone(&release_cancel_srv);
            let combined_prompt_srv = Arc::clone(&combined_prompt_srv);
            async move {
                let init = rx.recv().await.unwrap();
                tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": { "protocolVersion": 1 } }))
                    .await
                    .unwrap();
                let snew = rx.recv().await.unwrap();
                tx.send(json!({ "jsonrpc": "2.0", "id": snew["id"], "result": { "sessionId": "acp_multi_steer" } }))
                    .await
                    .unwrap();
                let prompt1 = rx.recv().await.unwrap();
                started_srv.notify_one();

                let cancel = rx.recv().await.unwrap();
                assert_eq!(cancel["method"], "session/cancel");
                cancel_seen_srv.notify_one();
                release_cancel_srv.notified().await;

                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": prompt1["id"],
                    "result": { "stopReason": "cancelled" }
                }))
                .await
                .unwrap();

                let prompt2 = rx.recv().await.unwrap();
                assert_eq!(prompt2["method"], "session/prompt");
                *combined_prompt_srv.lock().unwrap() = prompt2["params"]["prompt"][0]["text"]
                    .as_str()
                    .map(str::to_string);
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": prompt2["id"],
                    "result": { "stopReason": "end_turn", "text": "Merged both steers." }
                }))
                .await
                .unwrap();
            }
        });

        let provider = Arc::new(AcpChatProvider::antigravity_with_transport(
            AcpHarnessConfig {
                cancel_grace: Duration::from_secs(2),
                ..AcpHarnessConfig::default()
            },
            Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
        ));
        let req = sample_turn_request("t_acp_multi_steer", 1, ChatAutonomyMode::ApprovalRequired);
        let sid = req.session_id.clone();
        let tid = req.turn_id.clone();
        let (ev_tx, _ev_rx) = mpsc::channel(16);
        let run_p = Arc::clone(&provider);
        let turn_task = tokio::spawn(async move { run_p.run_turn(req, ev_tx).await });

        started.notified().await;
        tokio::time::sleep(Duration::from_millis(20)).await;

        let p1 = Arc::clone(&provider);
        let s1 = sid.clone();
        let t1 = tid.clone();
        let steer1 = tokio::spawn(async move { p1.steer_turn(&s1, &t1, "First note").await });

        cancel_seen.notified().await;
        let p2 = Arc::clone(&provider);
        let s2 = sid.clone();
        let t2 = tid.clone();
        let steer2 = tokio::spawn(async move { p2.steer_turn(&s2, &t2, "Second note").await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        release_cancel.notify_one();

        steer1
            .await
            .unwrap()
            .expect("first rapid steer must ack Ok");
        steer2
            .await
            .unwrap()
            .expect("second rapid steer must ack Ok");

        let out = turn_task.await.unwrap().expect("turn must complete");
        assert_eq!(
            combined_prompt.lock().unwrap().as_deref(),
            Some("First note\n\nSecond note")
        );
        assert_eq!(out.final_text.as_deref(), Some("Merged both steers."));
    }
}

#[tokio::test]
async fn acp_mid_turn_steer_rechecks_owner_stop_before_dispatching_replacement_prompt() {
    let transport = Arc::new(ScriptedAcpTransport::new());
    let prompt1_started = Arc::new(tokio::sync::Notify::new());
    let prompt1_started_srv = Arc::clone(&prompt1_started);
    let prompt1_resp_sent = Arc::new(tokio::sync::Notify::new());
    let prompt1_resp_sent_srv = Arc::clone(&prompt1_resp_sent);
    let saw_replacement_prompt = Arc::new(AtomicBool::new(false));
    let saw_replacement_prompt_srv = Arc::clone(&saw_replacement_prompt);
    let alive_at_end = Arc::new(AtomicBool::new(true));
    let alive_at_end_srv = Arc::clone(&alive_at_end);

    transport.push_connection(move |_wd, mut rx, tx, alive| {
        let prompt1_started_srv = Arc::clone(&prompt1_started_srv);
        let prompt1_resp_sent_srv = Arc::clone(&prompt1_resp_sent_srv);
        let saw_replacement_prompt_srv = Arc::clone(&saw_replacement_prompt_srv);
        let alive_at_end_srv = Arc::clone(&alive_at_end_srv);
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
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": snew["id"],
                "result": { "sessionId": "acp_stop_before_steer_dispatch" }
            }))
            .await
            .unwrap();

            let prompt1 = rx.recv().await.unwrap();
            prompt1_started_srv.notify_one();

            let cancel = rx.recv().await.unwrap();
            assert_eq!(cancel["method"], "session/cancel");

            // Reply to prompt 1 with `end_turn` and direct `result.text`. Because
            // `TurnStarted` already occupies the single slot in `event_tx`, awaiting
            // `event_tx.send(DeltaText)` parks right before dispatching the replacement prompt.
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt1["id"],
                "result": {
                    "stopReason": "end_turn",
                    "text": "Direct text before steer"
                }
            }))
            .await
            .unwrap();
            prompt1_resp_sent_srv.notify_one();

            // Verify NO replacement `session/prompt` arrives before the connection closes.
            while let Some(frame) = rx.recv().await {
                if frame.get("method").and_then(Value::as_str) == Some("session/prompt") {
                    saw_replacement_prompt_srv.store(true, Ordering::SeqCst);
                }
            }
            alive_at_end_srv.store(alive.load(Ordering::SeqCst), Ordering::SeqCst);
        }
    });

    let provider = Arc::new(AcpChatProvider::antigravity_with_transport(
        AcpHarnessConfig {
            cancel_grace: Duration::from_secs(2),
            ..AcpHarnessConfig::default()
        },
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    ));
    let req = sample_turn_request(
        "t_acp_stop_before_steer_dispatch",
        1,
        ChatAutonomyMode::ApprovalRequired,
    );
    let sid = req.session_id.clone();
    let tid = req.turn_id.clone();
    // Capacity 1: `TurnStarted` fills the buffer so `event_tx.send(DeltaText)` in the
    // `end_turn` response handler parks until we drain `ev_rx`.
    let (ev_tx, mut ev_rx) = mpsc::channel(1);
    let run_p = Arc::clone(&provider);
    let turn_task = tokio::spawn(async move { run_p.run_turn(req, ev_tx).await });

    prompt1_started.notified().await;
    tokio::time::sleep(Duration::from_millis(20)).await;

    let steer_p = Arc::clone(&provider);
    let steer_sid = sid.clone();
    let steer_tid = tid.clone();
    let steer_task = tokio::spawn(async move {
        steer_p
            .steer_turn(&steer_sid, &steer_tid, "Do not run this steer")
            .await
    });

    prompt1_resp_sent.notified().await;
    // Let `run_turn` pass its initial `cancel_rx` check and block on `event_tx.send`.
    tokio::time::sleep(Duration::from_millis(30)).await;

    // Owner Stop arrives while `run_turn` is awaiting `event_tx.send`, right before steer dispatch.
    provider
        .interrupt_turn(&sid, &tid, "owner stop right before steer")
        .await
        .expect("interrupt_turn must succeed");

    // Unblock `event_tx.send(...)` by draining `TurnStarted` and the direct `DeltaText`.
    let first_ev = ev_rx.recv().await.expect("expected TurnStarted");
    assert!(matches!(first_ev, ChatTurnEvent::TurnStarted { .. }));
    let second_ev = ev_rx.recv().await.expect("expected direct DeltaText");
    assert!(matches!(
        second_ev,
        ChatTurnEvent::DeltaText { ref delta } if delta == "Direct text before steer"
    ));

    let steer_err = tokio::time::timeout(Duration::from_secs(2), steer_task)
        .await
        .expect("steer_turn must complete promptly")
        .unwrap()
        .expect_err("steer_turn must fail when Owner Stop arrives before dispatch");
    assert_eq!(
        steer_err,
        ChatProviderError::Unavailable {
            reason: "cannot steer an interrupted turn".to_string(),
            retryable: false,
        }
    );

    let turn_err = tokio::time::timeout(Duration::from_secs(2), turn_task)
        .await
        .expect("run_turn must return promptly")
        .unwrap()
        .expect_err("run_turn must return Interrupted");
    assert!(
        matches!(
            turn_err,
            ChatProviderError::Interrupted {
                partial_text: Some(ref text),
                ref reason,
            } if text == "Direct text before steer" && reason == "owner stop right before steer"
        ),
        "unexpected turn_err: {turn_err:?}"
    );
    assert!(
        !saw_replacement_prompt.load(Ordering::SeqCst),
        "replacement session/prompt must never be sent after Owner Stop"
    );
    assert!(
        !alive_at_end.load(Ordering::SeqCst),
        "live connection must be terminated when Owner Stop beats steer dispatch"
    );
}

#[tokio::test]
async fn acp_mid_turn_steer_propagates_fatal_jsonrpc_error_and_allowlists_cancel_errors() {
    // 1. Direct unit checks on `is_acp_prompt_cancelled_error`.
    assert!(is_acp_prompt_cancelled_error(&json!({
        "code": -32800,
        "message": "Request cancelled"
    })));
    assert!(is_acp_prompt_cancelled_error(&json!({
        "code": -32000,
        "message": "Request cancelled"
    })));
    assert!(is_acp_prompt_cancelled_error(&json!({
        "code": -32000,
        "message": "Turn canceled."
    })));
    assert!(is_acp_prompt_cancelled_error(&json!({
        "code": -32000,
        "message": "cancelled"
    })));
    assert!(!is_acp_prompt_cancelled_error(&json!({
        "code": -32001,
        "message": "Authentication required"
    })));
    assert!(!is_acp_prompt_cancelled_error(&json!({
        "code": -32001,
        "message": "Invalid session"
    })));
    assert!(!is_acp_prompt_cancelled_error(&json!({
        "code": -32602,
        "message": "Request cancelled"
    })));
    assert!(!is_acp_prompt_cancelled_error(&json!({
        "code": -32000,
        "message": "Invalid session: request cancelled"
    })));
    assert!(!is_acp_prompt_cancelled_error(&json!({
        "code": -32000,
        "message": "Rate limit exceeded"
    })));
    assert!(!is_acp_prompt_cancelled_error(&json!({
        "code": -32000,
        "message": "Model unavailable"
    })));

    // 2. Fatal JSON-RPC error (-32001 invalid session) during steer cancel is propagated as
    //    `Unavailable` rather than swallowed and reprompted.
    let transport = Arc::new(ScriptedAcpTransport::new());
    let started = Arc::new(tokio::sync::Notify::new());
    let started_srv = Arc::clone(&started);
    let saw_replacement_prompt = Arc::new(AtomicBool::new(false));
    let saw_replacement_prompt_srv = Arc::clone(&saw_replacement_prompt);
    let alive_at_end = Arc::new(AtomicBool::new(true));
    let alive_at_end_srv = Arc::clone(&alive_at_end);

    transport.push_connection(move |_wd, mut rx, tx, alive| {
        let started_srv = Arc::clone(&started_srv);
        let saw_replacement_prompt_srv = Arc::clone(&saw_replacement_prompt_srv);
        let alive_at_end_srv = Arc::clone(&alive_at_end_srv);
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
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": snew["id"],
                "result": { "sessionId": "acp_fatal_err" }
            }))
            .await
            .unwrap();

            let prompt1 = rx.recv().await.unwrap();
            started_srv.notify_one();

            let cancel = rx.recv().await.unwrap();
            assert_eq!(cancel["method"], "session/cancel");

            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt1["id"],
                "error": { "code": -32001, "message": "Invalid session" }
            }))
            .await
            .unwrap();

            while let Some(frame) = rx.recv().await {
                if frame.get("method").and_then(Value::as_str) == Some("session/prompt") {
                    saw_replacement_prompt_srv.store(true, Ordering::SeqCst);
                }
            }
            alive_at_end_srv.store(alive.load(Ordering::SeqCst), Ordering::SeqCst);
        }
    });

    let provider = Arc::new(AcpChatProvider::antigravity_with_transport(
        AcpHarnessConfig {
            cancel_grace: Duration::from_secs(2),
            ..AcpHarnessConfig::default()
        },
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    ));
    let req = sample_turn_request("t_acp_steer_fatal", 1, ChatAutonomyMode::ApprovalRequired);
    let sid = req.session_id.clone();
    let tid = req.turn_id.clone();
    let (ev_tx, _ev_rx) = mpsc::channel(16);
    let run_p = Arc::clone(&provider);
    let turn_task = tokio::spawn(async move { run_p.run_turn(req, ev_tx).await });

    started.notified().await;
    tokio::time::sleep(Duration::from_millis(20)).await;

    let steer_err = tokio::time::timeout(
        Duration::from_secs(2),
        provider.steer_turn(&sid, &tid, "Switch approach"),
    )
    .await
    .expect("steer_turn must fail promptly")
    .expect_err("fatal JSON-RPC error must fail steer_turn");
    assert_eq!(
        steer_err,
        ChatProviderError::Unavailable {
            reason: "antigravity ACP `session/prompt` error: Invalid session".to_string(),
            retryable: true,
        }
    );

    let turn_err = tokio::time::timeout(Duration::from_secs(2), turn_task)
        .await
        .expect("run_turn must fail promptly")
        .unwrap()
        .expect_err("fatal JSON-RPC error must fail run_turn");
    assert_eq!(
        turn_err,
        ChatProviderError::Unavailable {
            reason: "antigravity ACP `session/prompt` error: Invalid session".to_string(),
            retryable: true,
        }
    );
    assert!(
        !saw_replacement_prompt.load(Ordering::SeqCst),
        "fatal JSON-RPC error must not be swallowed to send a replacement prompt"
    );
    assert!(
        !alive_at_end.load(Ordering::SeqCst),
        "live connection must be terminated on fatal JSON-RPC error"
    );
}

#[tokio::test]
async fn acp_mid_turn_steer_discards_stale_dropped_commands_without_cancelling_or_reprompting() {
    // 1. Already-stale steer (`ack.is_closed() == true`) is discarded on recv without sending
    //    `session/cancel` or reprompting.
    {
        let transport = Arc::new(ScriptedAcpTransport::new());
        let started = Arc::new(tokio::sync::Notify::new());
        let started_srv = Arc::clone(&started);
        let finish_prompt = Arc::new(tokio::sync::Notify::new());
        let finish_prompt_srv = Arc::clone(&finish_prompt);
        let saw_cancel = Arc::new(AtomicBool::new(false));
        let saw_cancel_srv = Arc::clone(&saw_cancel);
        let saw_second_prompt = Arc::new(AtomicBool::new(false));
        let saw_second_prompt_srv = Arc::clone(&saw_second_prompt);

        transport.push_connection(move |_wd, mut rx, tx, _alive| {
            let started_srv = Arc::clone(&started_srv);
            let finish_prompt_srv = Arc::clone(&finish_prompt_srv);
            let saw_cancel_srv = Arc::clone(&saw_cancel_srv);
            let saw_second_prompt_srv = Arc::clone(&saw_second_prompt_srv);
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
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": snew["id"],
                    "result": { "sessionId": "acp_stale_recv" }
                }))
                .await
                .unwrap();
                let prompt1 = rx.recv().await.unwrap();
                started_srv.notify_one();

                tokio::select! {
                    _ = finish_prompt_srv.notified() => {}
                    maybe_frame = rx.recv() => {
                        if let Some(frame) = maybe_frame {
                            match frame.get("method").and_then(Value::as_str) {
                                Some("session/cancel") => saw_cancel_srv.store(true, Ordering::SeqCst),
                                Some("session/prompt") => saw_second_prompt_srv.store(true, Ordering::SeqCst),
                                _ => {}
                            }
                        }
                    }
                }

                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": prompt1["id"],
                    "result": { "stopReason": "end_turn", "text": "Completed undisturbed." }
                }))
                .await
                .unwrap();
                let _ = rx.recv().await;
            }
        });

        let provider = Arc::new(AcpChatProvider::antigravity_with_transport(
            AcpHarnessConfig {
                cancel_grace: Duration::from_secs(2),
                ..AcpHarnessConfig::default()
            },
            Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
        ));
        let req = sample_turn_request("t_acp_stale_recv", 1, ChatAutonomyMode::ApprovalRequired);
        let turn_key = (req.session_id.clone(), req.turn_id.clone());
        let (ev_tx, _ev_rx) = mpsc::channel(16);
        let run_p = Arc::clone(&provider);
        let turn_task = tokio::spawn(async move { run_p.run_turn(req, ev_tx).await });

        started.notified().await;
        tokio::time::sleep(Duration::from_millis(20)).await;

        // Inject a stale steer whose ack receiver has already been dropped.
        let (ack_tx, ack_rx) = oneshot::channel();
        drop(ack_rx);
        {
            let map = provider.active_steers.lock().unwrap();
            map.get(&turn_key)
                .expect("active steer channel must be registered")
                .send(AcpSteerCmd {
                    guidance: "Expired guidance".to_string(),
                    ack: ack_tx,
                })
                .unwrap();
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
        finish_prompt.notify_one();

        let out = turn_task
            .await
            .unwrap()
            .expect("turn must finish cleanly after ignoring stale steer");
        assert_eq!(out.final_text.as_deref(), Some("Completed undisturbed."));
        assert!(
            !saw_cancel.load(Ordering::SeqCst),
            "stale steer must not trigger session/cancel"
        );
        assert!(
            !saw_second_prompt.load(Ordering::SeqCst),
            "stale steer must not trigger a replacement session/prompt"
        );
    }

    // 2. Steer that expires AFTER `session/cancel` was sent and before prompt response arrives:
    //    (a) `stopReason: "cancelled"` returns `Unavailable("... ACP steer expired before prompt dispatch")`
    //        without executing dropped guidance.
    {
        let transport = Arc::new(ScriptedAcpTransport::new());
        let started = Arc::new(tokio::sync::Notify::new());
        let started_srv = Arc::clone(&started);
        let cancel_seen = Arc::new(tokio::sync::Notify::new());
        let cancel_seen_srv = Arc::clone(&cancel_seen);
        let release_resp = Arc::new(tokio::sync::Notify::new());
        let release_resp_srv = Arc::clone(&release_resp);
        let saw_second_prompt = Arc::new(AtomicBool::new(false));
        let saw_second_prompt_srv = Arc::clone(&saw_second_prompt);

        transport.push_connection(move |_wd, mut rx, tx, _alive| {
            let started_srv = Arc::clone(&started_srv);
            let cancel_seen_srv = Arc::clone(&cancel_seen_srv);
            let release_resp_srv = Arc::clone(&release_resp_srv);
            let saw_second_prompt_srv = Arc::clone(&saw_second_prompt_srv);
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
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": snew["id"],
                    "result": { "sessionId": "acp_stale_after_cancel" }
                }))
                .await
                .unwrap();
                let prompt1 = rx.recv().await.unwrap();
                started_srv.notify_one();

                let cancel = rx.recv().await.unwrap();
                assert_eq!(cancel["method"], "session/cancel");
                cancel_seen_srv.notify_one();
                release_resp_srv.notified().await;

                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": prompt1["id"],
                    "result": { "stopReason": "cancelled" }
                }))
                .await
                .unwrap();

                while let Some(frame) = rx.recv().await {
                    if frame.get("method").and_then(Value::as_str) == Some("session/prompt") {
                        saw_second_prompt_srv.store(true, Ordering::SeqCst);
                    }
                }
            }
        });

        let provider = Arc::new(AcpChatProvider::antigravity_with_transport(
            AcpHarnessConfig {
                cancel_grace: Duration::from_secs(2),
                ..AcpHarnessConfig::default()
            },
            Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
        ));
        let req = sample_turn_request(
            "t_acp_stale_after_cancel",
            1,
            ChatAutonomyMode::ApprovalRequired,
        );
        let turn_key = (req.session_id.clone(), req.turn_id.clone());
        let (ev_tx, _ev_rx) = mpsc::channel(16);
        let run_p = Arc::clone(&provider);
        let turn_task = tokio::spawn(async move { run_p.run_turn(req, ev_tx).await });

        started.notified().await;
        tokio::time::sleep(Duration::from_millis(20)).await;

        let (ack_tx, ack_rx) = oneshot::channel();
        {
            let map = provider.active_steers.lock().unwrap();
            map.get(&turn_key)
                .unwrap()
                .send(AcpSteerCmd {
                    guidance: "Dropped after cancel".to_string(),
                    ack: ack_tx,
                })
                .unwrap();
        }
        cancel_seen.notified().await;
        // Caller times out and drops `ack_rx` before prompt 1 finishes cancelling.
        drop(ack_rx);
        release_resp.notify_one();

        let turn_err = tokio::time::timeout(Duration::from_secs(2), turn_task)
            .await
            .expect("run_turn must terminate cleanly")
            .unwrap()
            .expect_err("expired steer after cancel must fail as Unavailable");
        assert_eq!(
            turn_err,
            ChatProviderError::Unavailable {
                reason: "antigravity ACP steer expired before prompt dispatch".to_string(),
                retryable: true,
            }
        );
        assert!(
            !saw_second_prompt.load(Ordering::SeqCst),
            "expired steer guidance must never be dispatched"
        );
    }

    // 3. Steer expires AFTER `session/cancel` was sent, and prompt 1 finishes with
    //    `stopReason: "end_turn"`: turn finishes normally without dispatching dropped guidance.
    {
        let transport = Arc::new(ScriptedAcpTransport::new());
        let started = Arc::new(tokio::sync::Notify::new());
        let started_srv = Arc::clone(&started);
        let cancel_seen = Arc::new(tokio::sync::Notify::new());
        let cancel_seen_srv = Arc::clone(&cancel_seen);
        let release_resp = Arc::new(tokio::sync::Notify::new());
        let release_resp_srv = Arc::clone(&release_resp);
        let saw_second_prompt = Arc::new(AtomicBool::new(false));
        let saw_second_prompt_srv = Arc::clone(&saw_second_prompt);

        transport.push_connection(move |_wd, mut rx, tx, _alive| {
            let started_srv = Arc::clone(&started_srv);
            let cancel_seen_srv = Arc::clone(&cancel_seen_srv);
            let release_resp_srv = Arc::clone(&release_resp_srv);
            let saw_second_prompt_srv = Arc::clone(&saw_second_prompt_srv);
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
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": snew["id"],
                    "result": { "sessionId": "acp_stale_end_turn" }
                }))
                .await
                .unwrap();
                let prompt1 = rx.recv().await.unwrap();
                started_srv.notify_one();

                let cancel = rx.recv().await.unwrap();
                assert_eq!(cancel["method"], "session/cancel");
                cancel_seen_srv.notify_one();
                release_resp_srv.notified().await;

                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": prompt1["id"],
                    "result": { "stopReason": "end_turn", "text": "Finished before steer." }
                }))
                .await
                .unwrap();

                while let Some(frame) = rx.recv().await {
                    if frame.get("method").and_then(Value::as_str) == Some("session/prompt") {
                        saw_second_prompt_srv.store(true, Ordering::SeqCst);
                    }
                }
            }
        });

        let provider = Arc::new(AcpChatProvider::cursor_local_with_transport(
            AcpHarnessConfig {
                cancel_grace: Duration::from_secs(2),
                ..AcpHarnessConfig::default()
            },
            Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
        ));
        let req = sample_turn_request(
            "t_acp_stale_end_turn",
            1,
            ChatAutonomyMode::ApprovalRequired,
        );
        let turn_key = (req.session_id.clone(), req.turn_id.clone());
        let (ev_tx, _ev_rx) = mpsc::channel(16);
        let run_p = Arc::clone(&provider);
        let turn_task = tokio::spawn(async move { run_p.run_turn(req, ev_tx).await });

        started.notified().await;
        tokio::time::sleep(Duration::from_millis(20)).await;

        let (ack_tx, ack_rx) = oneshot::channel();
        {
            let map = provider.active_steers.lock().unwrap();
            map.get(&turn_key)
                .unwrap()
                .send(AcpSteerCmd {
                    guidance: "Dropped before end_turn".to_string(),
                    ack: ack_tx,
                })
                .unwrap();
        }
        cancel_seen.notified().await;
        drop(ack_rx);
        release_resp.notify_one();

        let out = tokio::time::timeout(Duration::from_secs(2), turn_task)
            .await
            .expect("run_turn must complete promptly")
            .unwrap()
            .expect("prompt finishing with end_turn after stale steer must succeed normally");
        assert!(!out.interrupted);
        assert_eq!(out.final_text.as_deref(), Some("Finished before steer."));
        assert!(
            !saw_second_prompt.load(Ordering::SeqCst),
            "dropped steer guidance must not be dispatched after end_turn"
        );
    }
}

#[tokio::test]
async fn acp_mid_turn_steer_appends_direct_result_text_after_prior_prompt_streamed_deltas() {
    for field in ["text", "output"] {
        let transport = Arc::new(ScriptedAcpTransport::new());
        let started = Arc::new(tokio::sync::Notify::new());
        let started_srv = Arc::clone(&started);

        transport.push_connection(move |_wd, mut rx, tx, _alive| {
            let started_srv = Arc::clone(&started_srv);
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
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": snew["id"],
                    "result": { "sessionId": format!("acp_direct_{field}") }
                }))
                .await
                .unwrap();

                let prompt1 = rx.recv().await.unwrap();
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {
                        "sessionId": format!("acp_direct_{field}"),
                        "update": {
                            "sessionUpdate": "agent_message_chunk",
                            "content": { "type": "text", "text": "Working on plan A." }
                        }
                    }
                }))
                .await
                .unwrap();
                started_srv.notify_one();

                let cancel = rx.recv().await.unwrap();
                assert_eq!(cancel["method"], "session/cancel");
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": prompt1["id"],
                    "result": { "stopReason": "cancelled" }
                }))
                .await
                .unwrap();

                // Steered follow-up prompt sends NO delta notifications and returns its text
                // exclusively in `result.text` / `result.output`.
                let prompt2 = rx.recv().await.unwrap();
                assert_eq!(prompt2["method"], "session/prompt");
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": prompt2["id"],
                    "result": {
                        "stopReason": "end_turn",
                        field: "Completed plan B directly."
                    }
                }))
                .await
                .unwrap();

                let _ = rx.recv().await;
            }
        });

        let provider = Arc::new(AcpChatProvider::antigravity_with_transport(
            AcpHarnessConfig {
                cancel_grace: Duration::from_secs(2),
                ..AcpHarnessConfig::default()
            },
            Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
        ));
        let req = sample_turn_request(
            &format!("t_acp_direct_{field}"),
            1,
            ChatAutonomyMode::ApprovalRequired,
        );
        let sid = req.session_id.clone();
        let tid = req.turn_id.clone();
        let (ev_tx, mut ev_rx) = mpsc::channel(32);
        let run_p = Arc::clone(&provider);
        let turn_task = tokio::spawn(async move { run_p.run_turn(req, ev_tx).await });

        started.notified().await;
        tokio::time::sleep(Duration::from_millis(20)).await;

        provider
            .steer_turn(&sid, &tid, "Finish directly with plan B")
            .await
            .expect("steer must succeed");

        let out = turn_task
            .await
            .unwrap()
            .expect("steered turn must complete cleanly");

        let mut deltas = Vec::new();
        while let Ok(ev) = ev_rx.try_recv() {
            if let ChatTurnEvent::DeltaText { delta } = ev {
                deltas.push(delta);
            }
        }

        assert_eq!(
            out.final_text.as_deref(),
            Some("Working on plan A.\n\nCompleted plan B directly."),
            "steered prompt result.{field} must be appended after prompt 1 deltas"
        );
        assert_eq!(
            deltas,
            vec![
                "Working on plan A.".to_string(),
                "\n\nCompleted plan B directly.".to_string(),
            ],
            "steered prompt result.{field} must also be emitted as DeltaText"
        );
    }
}

#[tokio::test]
async fn acp_mid_turn_steer_waits_beyond_default_cancel_grace_for_slow_cancel() {
    let default_cfg = AcpHarnessConfig::default();
    assert_eq!(
        default_cfg.cancel_grace,
        Duration::from_millis(200),
        "default AcpHarnessConfig cancel_grace should remain 200ms"
    );
    assert_eq!(DEFAULT_ACP_STEER_CANCEL_TIMEOUT, Duration::from_secs(5));

    let transport = Arc::new(ScriptedAcpTransport::new());
    let started = Arc::new(tokio::sync::Notify::new());
    let started_srv = Arc::clone(&started);

    transport.push_connection(move |_wd, mut rx, tx, _alive| {
        let started_srv = Arc::clone(&started_srv);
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
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": snew["id"],
                "result": { "sessionId": "acp_slow_steer_cancel" }
            }))
            .await
            .unwrap();

            let prompt1 = rx.recv().await.unwrap();
            started_srv.notify_one();

            let cancel = rx.recv().await.unwrap();
            assert_eq!(cancel["method"], "session/cancel");
            // Exceed the 200ms default `cancel_grace` while staying well within the 5s
            // `DEFAULT_ACP_STEER_CANCEL_TIMEOUT`.
            tokio::time::sleep(Duration::from_millis(350)).await;
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt1["id"],
                "result": { "stopReason": "cancelled" }
            }))
            .await
            .unwrap();

            let prompt2 = rx.recv().await.unwrap();
            assert_eq!(prompt2["method"], "session/prompt");
            assert_eq!(
                prompt2["params"]["prompt"][0]["text"],
                "Continue after slow cancel"
            );
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt2["id"],
                "result": {
                    "stopReason": "end_turn",
                    "text": "Completed after 350ms cancel."
                }
            }))
            .await
            .unwrap();
            let _ = rx.recv().await;
        }
    });

    let provider = Arc::new(AcpChatProvider::antigravity_with_transport(
        default_cfg,
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    ));
    let req = sample_turn_request(
        "t_acp_slow_steer_cancel",
        1,
        ChatAutonomyMode::ApprovalRequired,
    );
    let sid = req.session_id.clone();
    let tid = req.turn_id.clone();
    let (ev_tx, _ev_rx) = mpsc::channel(16);
    let run_p = Arc::clone(&provider);
    let turn_task = tokio::spawn(async move { run_p.run_turn(req, ev_tx).await });

    started.notified().await;
    tokio::time::sleep(Duration::from_millis(20)).await;

    provider
        .steer_turn(&sid, &tid, "Continue after slow cancel")
        .await
        .expect("steer must succeed when cancel settles after 350ms with default config");

    let out = turn_task
        .await
        .unwrap()
        .expect("steered turn must complete cleanly");
    assert_eq!(
        out.final_text.as_deref(),
        Some("Completed after 350ms cancel.")
    );
}

#[tokio::test]
async fn acp_mid_turn_steer_does_not_swallow_spontaneous_cancelled_stop_reason() {
    struct SteerOnResumeBridge {
        requested: Arc<tokio::sync::Notify>,
        decision_tx: Arc<StdMutex<Option<oneshot::Sender<ChatApprovalDecision>>>>,
        resume_started: Arc<tokio::sync::Notify>,
        allow_resume: Arc<tokio::sync::Notify>,
    }
    #[async_trait]
    impl ChatApprovalBridge for SteerOnResumeBridge {
        async fn request_approval(&self, _req: ChatApprovalRequest) -> Option<PendingChatApproval> {
            let card_id = DecisionCardId::new("card_spontaneous_cancel").unwrap();
            let (tx, rx) = oneshot::channel();
            *self.decision_tx.lock().unwrap() = Some(tx);
            self.requested.notify_one();
            Some(PendingChatApproval::new(card_id, rx, || true))
        }

        async fn on_approval_wait_finished(&self) -> bool {
            self.resume_started.notify_one();
            self.allow_resume.notified().await;
            true
        }
    }

    let transport = Arc::new(ScriptedAcpTransport::new());
    let send_spontaneous_cancel = Arc::new(tokio::sync::Notify::new());
    let send_spontaneous_cancel_srv = Arc::clone(&send_spontaneous_cancel);
    let cancel_buffered = Arc::new(tokio::sync::Notify::new());
    let cancel_buffered_srv = Arc::clone(&cancel_buffered);
    let saw_replacement_prompt = Arc::new(AtomicBool::new(false));
    let saw_replacement_prompt_srv = Arc::clone(&saw_replacement_prompt);
    let saw_client_cancel = Arc::new(AtomicBool::new(false));
    let saw_client_cancel_srv = Arc::clone(&saw_client_cancel);
    let alive_at_end = Arc::new(AtomicBool::new(true));
    let alive_at_end_srv = Arc::clone(&alive_at_end);

    transport.push_connection(move |_wd, mut rx, tx, alive| {
        let send_spontaneous_cancel_srv = Arc::clone(&send_spontaneous_cancel_srv);
        let cancel_buffered_srv = Arc::clone(&cancel_buffered_srv);
        let saw_replacement_prompt_srv = Arc::clone(&saw_replacement_prompt_srv);
        let saw_client_cancel_srv = Arc::clone(&saw_client_cancel_srv);
        let alive_at_end_srv = Arc::clone(&alive_at_end_srv);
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
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": snew["id"],
                "result": { "sessionId": "acp_spontaneous_cancel" }
            }))
            .await
            .unwrap();

            let prompt1 = rx.recv().await.unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": "acp_spontaneous_cancel",
                    "update": {
                        "sessionUpdate": "agent_message_chunk",
                        "content": { "type": "text", "text": "Partial before harness cancel." }
                    }
                }
            }))
            .await
            .unwrap();

            tx.send(json!({
                "jsonrpc": "2.0",
                "id": 9910,
                "method": "session/request_permission",
                "params": {
                    "toolCall": {
                        "kind": "edit",
                        "title": "Edit src/lib.rs",
                        "rawInput": { "path": "src/lib.rs", "content": "fn x() {}" }
                    },
                    "options": [
                        { "optionId": "allow_once_id", "kind": "allow_once" },
                        { "optionId": "reject_once_id", "kind": "reject_once" }
                    ]
                }
            }))
            .await
            .unwrap();

            send_spontaneous_cancel_srv.notified().await;
            // Spontaneous harness cancellation arrives while paused awaiting approval so it
            // gets buffered into `buffered_acp_frames` without `session/cancel` ever sent.
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt1["id"],
                "result": { "stopReason": "cancelled" }
            }))
            .await
            .unwrap();
            cancel_buffered_srv.notify_one();

            while let Some(frame) = rx.recv().await {
                match frame.get("method").and_then(Value::as_str) {
                    Some("session/prompt") => {
                        saw_replacement_prompt_srv.store(true, Ordering::SeqCst);
                    }
                    Some("session/cancel") => {
                        saw_client_cancel_srv.store(true, Ordering::SeqCst);
                    }
                    _ => {}
                }
            }
            alive_at_end_srv.store(alive.load(Ordering::SeqCst), Ordering::SeqCst);
        }
    });

    let provider = Arc::new(AcpChatProvider::antigravity_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    ));
    let requested = Arc::new(tokio::sync::Notify::new());
    let decision_tx = Arc::new(StdMutex::new(None));
    let resume_started = Arc::new(tokio::sync::Notify::new());
    let allow_resume = Arc::new(tokio::sync::Notify::new());
    let mut req = sample_turn_request(
        "t_acp_spontaneous_cancel",
        1,
        ChatAutonomyMode::ApprovalRequired,
    );
    req.approval_bridge = Some(Arc::new(SteerOnResumeBridge {
        requested: Arc::clone(&requested),
        decision_tx: Arc::clone(&decision_tx),
        resume_started: Arc::clone(&resume_started),
        allow_resume: Arc::clone(&allow_resume),
    }));
    let sid = req.session_id.clone();
    let tid = req.turn_id.clone();
    let (ev_tx, _ev_rx) = mpsc::channel(32);
    let run_p = Arc::clone(&provider);
    let turn_task = tokio::spawn(async move { run_p.run_turn(req, ev_tx).await });

    requested.notified().await;
    send_spontaneous_cancel.notify_one();
    cancel_buffered.notified().await;
    // Allow `run_turn`'s approval loop to buffer the spontaneous `cancelled` response.
    tokio::time::sleep(Duration::from_millis(20)).await;

    let tx = decision_tx.lock().unwrap().take().unwrap();
    tx.send(ChatApprovalDecision::Rejected {
        decision_card_id: Some(DecisionCardId::new("card_spontaneous_cancel").unwrap()),
        resolution: "rejected".to_string(),
        reason: None,
    })
    .unwrap();

    resume_started.notified().await;
    // Enqueue a steer right before `run_turn` pops the buffered spontaneous `"cancelled"`
    // response (`had_steer_cancel == false`).
    let steer_p = Arc::clone(&provider);
    let steer_sid = sid.clone();
    let steer_tid = tid.clone();
    let steer_task = tokio::spawn(async move {
        steer_p
            .steer_turn(&steer_sid, &steer_tid, "Should not run after cancel")
            .await
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    allow_resume.notify_one();

    let steer_err = tokio::time::timeout(Duration::from_secs(2), steer_task)
        .await
        .expect("steer_turn must fail promptly")
        .unwrap()
        .expect_err("steer racing with spontaneous cancellation must fail");
    assert_eq!(steer_err, ChatProviderError::TurnNotRunning);

    let turn_err = tokio::time::timeout(Duration::from_secs(2), turn_task)
        .await
        .expect("run_turn must fail promptly")
        .unwrap()
        .expect_err("spontaneous cancelled stopReason must return Interrupted");
    assert!(
        matches!(
            turn_err,
            ChatProviderError::Interrupted {
                partial_text: Some(ref text),
                ref reason,
            } if text == "Partial before harness cancel."
                && reason == "antigravity ACP turn cancelled"
        ),
        "unexpected turn_err: {turn_err:?}"
    );
    assert!(
        !saw_client_cancel.load(Ordering::SeqCst),
        "had_steer_cancel must have been false (no session/cancel sent)"
    );
    assert!(
        !saw_replacement_prompt.load(Ordering::SeqCst),
        "spontaneous cancelled stopReason must never dispatch a replacement session/prompt"
    );
    assert!(
        !alive_at_end.load(Ordering::SeqCst),
        "live connection must be terminated on spontaneous cancellation"
    );
}

#[tokio::test]
async fn cursor_acp_mid_turn_steer_retires_stale_tool_calls_across_reprompt_and_late_decline() {
    struct RecordingApproveBridge {
        summaries: Arc<StdMutex<Vec<String>>>,
    }
    #[async_trait]
    impl ChatApprovalBridge for RecordingApproveBridge {
        async fn request_approval(&self, req: ChatApprovalRequest) -> Option<PendingChatApproval> {
            let idx = {
                let mut list = self.summaries.lock().unwrap();
                list.push(req.summary);
                list.len()
            };
            let card_id = DecisionCardId::new(format!("card_cursor_steer_{idx}")).unwrap();
            let (tx, rx) = oneshot::channel();
            let _ = tx.send(ChatApprovalDecision::Rejected {
                decision_card_id: Some(card_id.clone()),
                resolution: "rejected".to_string(),
                reason: None,
            });
            Some(PendingChatApproval::new(card_id, rx, || true))
        }
    }

    let ws_dir = tempfile::tempdir().expect("temp workspace dir");
    let transport = Arc::new(ScriptedAcpTransport::new());
    let prompt1_seeded = Arc::new(tokio::sync::Notify::new());
    let prompt1_seeded_srv = Arc::clone(&prompt1_seeded);
    let perm_outcomes = Arc::new(StdMutex::new(Vec::<(u64, Option<String>)>::new()));
    let perm_outcomes_srv = Arc::clone(&perm_outcomes);

    transport.push_connection(move |_wd, mut rx, tx, _alive| {
        let prompt1_seeded_srv = Arc::clone(&prompt1_seeded_srv);
        let perm_outcomes_srv = Arc::clone(&perm_outcomes_srv);
        async move {
            let sid = "cursor_steer_retire_sess";
            let init = rx.recv().await.unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": init["id"],
                "result": { "protocolVersion": 1 }
            }))
            .await
            .unwrap();

            let snew = rx.recv().await.unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": snew["id"],
                "result": { "sessionId": sid }
            }))
            .await
            .unwrap();

            let prompt1 = rx.recv().await.unwrap();

            // Emit 200 non-terminal tracked Cursor tool calls plus one that will trigger a
            // late permission request during steer cancel (201 active entries < 256).
            for idx in 0..200usize {
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {
                        "sessionId": sid,
                        "update": {
                            "sessionUpdate": "tool_call",
                            "toolCallId": format!("stale_call_{idx}"),
                            "kind": "execute",
                            "title": "`ls`",
                            "rawInput": { "command": "ls" }
                        }
                    }
                }))
                .await
                .unwrap();
            }
            tx.send(json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": sid,
                    "update": {
                        "sessionUpdate": "tool_call",
                        "toolCallId": "stale_call_late",
                        "kind": "execute",
                        "title": "`pwd`",
                        "rawInput": { "command": "pwd" }
                    }
                }
            }))
            .await
            .unwrap();
            prompt1_seeded_srv.notify_one();

            let cancel = rx.recv().await.unwrap();
            assert_eq!(cancel["method"], "session/cancel");

            // Late permission request for `stale_call_late` during steer cancel must be
            // auto-declined AND retired without invoking the approval bridge.
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": 7001,
                "method": "session/request_permission",
                "params": {
                    "sessionId": sid,
                    "toolCall": {
                        "toolCallId": "stale_call_late",
                        "kind": "execute",
                        "title": "`pwd`"
                    },
                    "options": [
                        { "optionId": "allow-once", "kind": "allow_once" },
                        { "optionId": "reject-once", "kind": "reject_once" }
                    ]
                }
            }))
            .await
            .unwrap();
            let late_reply = rx.recv().await.unwrap();
            assert_eq!(late_reply["id"], 7001);
            perm_outcomes_srv.lock().unwrap().push((
                7001,
                late_reply["result"]["outcome"]["optionId"]
                    .as_str()
                    .map(str::to_string),
            ));

            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt1["id"],
                "result": { "stopReason": "cancelled" }
            }))
            .await
            .unwrap();

            let prompt2 = rx.recv().await.unwrap();
            assert_eq!(prompt2["method"], "session/prompt");

            // 1. Replaying stale `stale_call_0` from prompt 1 in prompt 2 MUST NOT correlate
            //    (it was retired on steer reprompt) and must fall back to the approval bridge.
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": 7002,
                "method": "session/request_permission",
                "params": {
                    "sessionId": sid,
                    "toolCall": {
                        "toolCallId": "stale_call_0",
                        "kind": "execute",
                        "title": "`ls`"
                    },
                    "options": [
                        { "optionId": "allow-once", "kind": "allow_once" },
                        { "optionId": "reject-once", "kind": "reject_once" }
                    ]
                }
            }))
            .await
            .unwrap();
            let stale_reply = rx.recv().await.unwrap();
            assert_eq!(stale_reply["id"], 7002);
            perm_outcomes_srv.lock().unwrap().push((
                7002,
                stale_reply["result"]["outcome"]["optionId"]
                    .as_str()
                    .map(str::to_string),
            ));

            // 2. Replaying `stale_call_late` also MUST NOT correlate.
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": 7003,
                "method": "session/request_permission",
                "params": {
                    "sessionId": sid,
                    "toolCall": {
                        "toolCallId": "stale_call_late",
                        "kind": "execute",
                        "title": "`pwd`"
                    },
                    "options": [
                        { "optionId": "allow-once", "kind": "allow_once" },
                        { "optionId": "reject-once", "kind": "reject_once" }
                    ]
                }
            }))
            .await
            .unwrap();
            let stale_late_reply = rx.recv().await.unwrap();
            assert_eq!(stale_late_reply["id"], 7003);
            perm_outcomes_srv.lock().unwrap().push((
                7003,
                stale_late_reply["result"]["outcome"]["optionId"]
                    .as_str()
                    .map(str::to_string),
            ));

            // 3. Emit 100 fresh tool calls in prompt 2 (201 + 100 = 301 > MAX_TRACKED_CURSOR_TOOL_CALLS=256).
            //    Because prompt 1's entries were retired on reprompt, capacity was freed and
            //    `fresh_call_99` must correlate and auto-approve cleanly without overflowing.
            for idx in 0..100usize {
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {
                        "sessionId": sid,
                        "update": {
                            "sessionUpdate": "tool_call",
                            "toolCallId": format!("fresh_call_{idx}"),
                            "kind": "execute",
                            "title": "`ls`",
                            "rawInput": { "command": "ls" }
                        }
                    }
                }))
                .await
                .unwrap();
            }
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": 7004,
                "method": "session/request_permission",
                "params": {
                    "sessionId": sid,
                    "toolCall": {
                        "toolCallId": "fresh_call_99",
                        "kind": "execute",
                        "title": "`ls`"
                    },
                    "options": [
                        { "optionId": "allow-once", "kind": "allow_once" },
                        { "optionId": "reject-once", "kind": "reject_once" }
                    ]
                }
            }))
            .await
            .unwrap();
            let fresh_reply = rx.recv().await.unwrap();
            assert_eq!(fresh_reply["id"], 7004);
            perm_outcomes_srv.lock().unwrap().push((
                7004,
                fresh_reply["result"]["outcome"]["optionId"]
                    .as_str()
                    .map(str::to_string),
            ));

            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt2["id"],
                "result": {
                    "stopReason": "end_turn",
                    "text": "Fresh prompt completed."
                }
            }))
            .await
            .unwrap();
        }
    });

    let provider = Arc::new(AcpChatProvider::cursor_local_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    ));
    let bridge_summaries = Arc::new(StdMutex::new(Vec::<String>::new()));
    let mut req = sample_turn_request(
        "t_cursor_steer_retire",
        1,
        ChatAutonomyMode::ApprovalRequired,
    );
    req.working_directory = Some(ws_dir.path().to_string_lossy().into_owned());
    req.approval_bridge = Some(Arc::new(RecordingApproveBridge {
        summaries: Arc::clone(&bridge_summaries),
    }));
    let sid = req.session_id.clone();
    let tid = req.turn_id.clone();
    let (ev_tx, mut ev_rx) = mpsc::channel(512);
    let run_p = Arc::clone(&provider);
    let turn_task = tokio::spawn(async move { run_p.run_turn(req, ev_tx).await });

    prompt1_seeded.notified().await;
    // Let `run_turn` ingest all 201 `tool_call` notifications before steering.
    tokio::time::sleep(Duration::from_millis(40)).await;

    provider
        .steer_turn(&sid, &tid, "Switch to fresh workspace inspection")
        .await
        .expect("steer must succeed");

    let out = turn_task
        .await
        .unwrap()
        .expect("steered cursor turn must complete cleanly");
    assert_eq!(out.final_text.as_deref(), Some("Fresh prompt completed."));

    let outcomes = perm_outcomes.lock().unwrap().clone();
    assert_eq!(
        outcomes,
        vec![
            (7001, Some("reject-once".to_string())),
            (7002, Some("reject-once".to_string())),
            (7003, Some("reject-once".to_string())),
            (7004, Some("allow-once".to_string())),
        ],
        "late request must auto-decline, stale replays must fail closed, and fresh post-steer call must correlate & auto-approve"
    );
    assert_eq!(
        bridge_summaries.lock().unwrap().len(),
        2,
        "only the two stale replays (7002, 7003) should escalate to the approval bridge; late 7001 auto-declines and fresh 7004 auto-approves"
    );

    let mut auto_approved_read_only_count = 0usize;
    while let Ok(ev) = ev_rx.try_recv() {
        if matches!(
            ev,
            ChatTurnEvent::ApprovalResolved {
                approved: true,
                ref resolution,
                ..
            } if resolution == "auto_approved_read_only_inspection"
        ) {
            auto_approved_read_only_count += 1;
        }
    }
    assert_eq!(
        auto_approved_read_only_count, 1,
        "only fresh_call_99 should emit auto_approved_read_only_inspection"
    );
}

#[tokio::test]
async fn acp_mid_turn_steer_rechecks_liveness_before_dispatch_on_end_turn() {
    struct SteerOnResumeBridge {
        requested: Arc<tokio::sync::Notify>,
        decision_tx: Arc<StdMutex<Option<oneshot::Sender<ChatApprovalDecision>>>>,
        resume_started: Arc<tokio::sync::Notify>,
        allow_resume: Arc<tokio::sync::Notify>,
    }
    #[async_trait]
    impl ChatApprovalBridge for SteerOnResumeBridge {
        async fn request_approval(&self, _req: ChatApprovalRequest) -> Option<PendingChatApproval> {
            let card_id = DecisionCardId::new("card_dead_end_turn").unwrap();
            let (tx, rx) = oneshot::channel();
            *self.decision_tx.lock().unwrap() = Some(tx);
            self.requested.notify_one();
            Some(PendingChatApproval::new(card_id, rx, || true))
        }

        async fn on_approval_wait_finished(&self) -> bool {
            self.resume_started.notify_one();
            self.allow_resume.notified().await;
            true
        }
    }

    let transport = Arc::new(ScriptedAcpTransport::new());
    let send_end_turn = Arc::new(tokio::sync::Notify::new());
    let send_end_turn_srv = Arc::clone(&send_end_turn);
    let end_turn_sent = Arc::new(tokio::sync::Notify::new());
    let end_turn_sent_srv = Arc::clone(&end_turn_sent);
    let saw_replacement_prompt = Arc::new(AtomicBool::new(false));
    let saw_replacement_prompt_srv = Arc::clone(&saw_replacement_prompt);
    let saw_client_cancel = Arc::new(AtomicBool::new(false));
    let saw_client_cancel_srv = Arc::clone(&saw_client_cancel);

    transport.push_connection(move |_wd, mut rx, tx, alive| {
        let send_end_turn_srv = Arc::clone(&send_end_turn_srv);
        let end_turn_sent_srv = Arc::clone(&end_turn_sent_srv);
        let saw_replacement_prompt_srv = Arc::clone(&saw_replacement_prompt_srv);
        let saw_client_cancel_srv = Arc::clone(&saw_client_cancel_srv);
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
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": snew["id"],
                "result": { "sessionId": "acp_dead_end_turn" }
            }))
            .await
            .unwrap();

            let prompt1 = rx.recv().await.unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": 9920,
                "method": "session/request_permission",
                "params": {
                    "toolCall": {
                        "kind": "edit",
                        "title": "Edit src/lib.rs",
                        "rawInput": { "path": "src/lib.rs", "content": "fn x() {}" }
                    },
                    "options": [
                        { "optionId": "allow_once_id", "kind": "allow_once" },
                        { "optionId": "reject_once_id", "kind": "reject_once" }
                    ]
                }
            }))
            .await
            .unwrap();

            send_end_turn_srv.notified().await;
            // Prompt finishes with `end_turn` and the child exits (`alive = false`) while
            // keeping `rx` open so `send_frame` would succeed if liveness were not re-checked.
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt1["id"],
                "result": {
                    "stopReason": "end_turn",
                    "text": "Finished cleanly before exit."
                }
            }))
            .await
            .unwrap();
            alive.store(false, Ordering::SeqCst);
            end_turn_sent_srv.notify_one();

            while let Some(frame) = rx.recv().await {
                match frame.get("method").and_then(Value::as_str) {
                    Some("session/prompt") => {
                        saw_replacement_prompt_srv.store(true, Ordering::SeqCst);
                    }
                    Some("session/cancel") => {
                        saw_client_cancel_srv.store(true, Ordering::SeqCst);
                    }
                    _ => {}
                }
            }
        }
    });

    let provider = Arc::new(AcpChatProvider::antigravity_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    ));
    let requested = Arc::new(tokio::sync::Notify::new());
    let decision_tx = Arc::new(StdMutex::new(None));
    let resume_started = Arc::new(tokio::sync::Notify::new());
    let allow_resume = Arc::new(tokio::sync::Notify::new());
    let mut req = sample_turn_request("t_acp_dead_end_turn", 1, ChatAutonomyMode::ApprovalRequired);
    req.approval_bridge = Some(Arc::new(SteerOnResumeBridge {
        requested: Arc::clone(&requested),
        decision_tx: Arc::clone(&decision_tx),
        resume_started: Arc::clone(&resume_started),
        allow_resume: Arc::clone(&allow_resume),
    }));
    let sid = req.session_id.clone();
    let tid = req.turn_id.clone();
    let (ev_tx, mut ev_rx) = mpsc::channel(32);
    let run_p = Arc::clone(&provider);
    let turn_task = tokio::spawn(async move { run_p.run_turn(req, ev_tx).await });

    requested.notified().await;
    send_end_turn.notify_one();
    end_turn_sent.notified().await;
    tokio::time::sleep(Duration::from_millis(20)).await;

    let tx = decision_tx.lock().unwrap().take().unwrap();
    tx.send(ChatApprovalDecision::Rejected {
        decision_card_id: Some(DecisionCardId::new("card_dead_end_turn").unwrap()),
        resolution: "rejected".to_string(),
        reason: None,
    })
    .unwrap();

    resume_started.notified().await;
    let steer_p = Arc::clone(&provider);
    let steer_sid = sid.clone();
    let steer_tid = tid.clone();
    let steer_task = tokio::spawn(async move {
        steer_p
            .steer_turn(&steer_sid, &steer_tid, "Late steer on dead child")
            .await
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    allow_resume.notify_one();

    let steer_err = tokio::time::timeout(Duration::from_secs(2), steer_task)
        .await
        .expect("steer_turn must fail promptly")
        .unwrap()
        .expect_err("steer racing with dead end_turn process must fail with TurnNotRunning");
    assert_eq!(steer_err, ChatProviderError::TurnNotRunning);

    let out = tokio::time::timeout(Duration::from_secs(2), turn_task)
        .await
        .expect("run_turn must complete promptly")
        .unwrap()
        .expect("already-finished end_turn must complete cleanly");
    assert!(!out.interrupted);
    assert_eq!(
        out.final_text.as_deref(),
        Some("Finished cleanly before exit.")
    );

    let mut deltas = Vec::new();
    while let Ok(ev) = ev_rx.try_recv() {
        if let ChatTurnEvent::DeltaText { delta } = ev {
            deltas.push(delta);
        }
    }
    assert_eq!(
        deltas,
        vec!["Finished cleanly before exit.".to_string()],
        "direct result text must not be duplicated on fall-through to end_turn"
    );
    assert!(
        !saw_client_cancel.load(Ordering::SeqCst),
        "no session/cancel should be sent"
    );
    assert!(
        !saw_replacement_prompt.load(Ordering::SeqCst),
        "replacement session/prompt must not be dispatched when connection is not alive"
    );
    assert_eq!(transport.terminated_flags(), vec![true]);
}

#[tokio::test]
async fn acp_mid_turn_steer_treats_spontaneous_cancelled_jsonrpc_error_as_interrupted() {
    // 1. Spontaneous JSON-RPC -32800 error racing with a queued steer (`!had_steer_cancel`)
    //    fails the steer with `TurnNotRunning` and returns `Interrupted` with `partial_text`.
    {
        struct SteerOnResumeBridge {
            requested: Arc<tokio::sync::Notify>,
            decision_tx: Arc<StdMutex<Option<oneshot::Sender<ChatApprovalDecision>>>>,
            resume_started: Arc<tokio::sync::Notify>,
            allow_resume: Arc<tokio::sync::Notify>,
        }
        #[async_trait]
        impl ChatApprovalBridge for SteerOnResumeBridge {
            async fn request_approval(
                &self,
                _req: ChatApprovalRequest,
            ) -> Option<PendingChatApproval> {
                let card_id = DecisionCardId::new("card_spontaneous_32800").unwrap();
                let (tx, rx) = oneshot::channel();
                *self.decision_tx.lock().unwrap() = Some(tx);
                self.requested.notify_one();
                Some(PendingChatApproval::new(card_id, rx, || true))
            }

            async fn on_approval_wait_finished(&self) -> bool {
                self.resume_started.notify_one();
                self.allow_resume.notified().await;
                true
            }
        }

        let transport = Arc::new(ScriptedAcpTransport::new());
        let send_err = Arc::new(tokio::sync::Notify::new());
        let send_err_srv = Arc::clone(&send_err);
        let err_sent = Arc::new(tokio::sync::Notify::new());
        let err_sent_srv = Arc::clone(&err_sent);
        let saw_replacement_prompt = Arc::new(AtomicBool::new(false));
        let saw_replacement_prompt_srv = Arc::clone(&saw_replacement_prompt);
        let saw_client_cancel = Arc::new(AtomicBool::new(false));
        let saw_client_cancel_srv = Arc::clone(&saw_client_cancel);

        transport.push_connection(move |_wd, mut rx, tx, _alive| {
            let send_err_srv = Arc::clone(&send_err_srv);
            let err_sent_srv = Arc::clone(&err_sent_srv);
            let saw_replacement_prompt_srv = Arc::clone(&saw_replacement_prompt_srv);
            let saw_client_cancel_srv = Arc::clone(&saw_client_cancel_srv);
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
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": snew["id"],
                    "result": { "sessionId": "acp_spontaneous_32800_steer" }
                }))
                .await
                .unwrap();

                let prompt1 = rx.recv().await.unwrap();
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {
                        "sessionId": "acp_spontaneous_32800_steer",
                        "update": {
                            "sessionUpdate": "agent_message_chunk",
                            "content": { "type": "text", "text": "Partial before -32800." }
                        }
                    }
                }))
                .await
                .unwrap();

                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": 9930,
                    "method": "session/request_permission",
                    "params": {
                        "toolCall": {
                            "kind": "edit",
                            "title": "Edit src/lib.rs",
                            "rawInput": { "path": "src/lib.rs", "content": "fn x() {}" }
                        },
                        "options": [
                            { "optionId": "allow_once_id", "kind": "allow_once" },
                            { "optionId": "reject_once_id", "kind": "reject_once" }
                        ]
                    }
                }))
                .await
                .unwrap();

                send_err_srv.notified().await;
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": prompt1["id"],
                    "error": { "code": -32800, "message": "Request cancelled" }
                }))
                .await
                .unwrap();
                err_sent_srv.notify_one();

                while let Some(frame) = rx.recv().await {
                    match frame.get("method").and_then(Value::as_str) {
                        Some("session/prompt") => {
                            saw_replacement_prompt_srv.store(true, Ordering::SeqCst);
                        }
                        Some("session/cancel") => {
                            saw_client_cancel_srv.store(true, Ordering::SeqCst);
                        }
                        _ => {}
                    }
                }
            }
        });

        let provider = Arc::new(AcpChatProvider::antigravity_with_transport(
            AcpHarnessConfig::default(),
            Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
        ));
        let requested = Arc::new(tokio::sync::Notify::new());
        let decision_tx = Arc::new(StdMutex::new(None));
        let resume_started = Arc::new(tokio::sync::Notify::new());
        let allow_resume = Arc::new(tokio::sync::Notify::new());
        let mut req = sample_turn_request(
            "t_acp_spontaneous_32800_steer",
            1,
            ChatAutonomyMode::ApprovalRequired,
        );
        req.approval_bridge = Some(Arc::new(SteerOnResumeBridge {
            requested: Arc::clone(&requested),
            decision_tx: Arc::clone(&decision_tx),
            resume_started: Arc::clone(&resume_started),
            allow_resume: Arc::clone(&allow_resume),
        }));
        let sid = req.session_id.clone();
        let tid = req.turn_id.clone();
        let (ev_tx, _ev_rx) = mpsc::channel(32);
        let run_p = Arc::clone(&provider);
        let turn_task = tokio::spawn(async move { run_p.run_turn(req, ev_tx).await });

        requested.notified().await;
        send_err.notify_one();
        err_sent.notified().await;
        tokio::time::sleep(Duration::from_millis(20)).await;

        let tx = decision_tx.lock().unwrap().take().unwrap();
        tx.send(ChatApprovalDecision::Rejected {
            decision_card_id: Some(DecisionCardId::new("card_spontaneous_32800").unwrap()),
            resolution: "rejected".to_string(),
            reason: None,
        })
        .unwrap();

        resume_started.notified().await;
        let steer_p = Arc::clone(&provider);
        let steer_sid = sid.clone();
        let steer_tid = tid.clone();
        let steer_task = tokio::spawn(async move {
            steer_p
                .steer_turn(&steer_sid, &steer_tid, "Should fail on -32800")
                .await
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        allow_resume.notify_one();

        let steer_err = tokio::time::timeout(Duration::from_secs(2), steer_task)
            .await
            .expect("steer_turn must fail promptly")
            .unwrap()
            .expect_err("racing steer must fail with TurnNotRunning");
        assert_eq!(steer_err, ChatProviderError::TurnNotRunning);

        let turn_err = tokio::time::timeout(Duration::from_secs(2), turn_task)
            .await
            .expect("run_turn must fail promptly")
            .unwrap()
            .expect_err("spontaneous -32800 error must return Interrupted");
        assert!(
            matches!(
                turn_err,
                ChatProviderError::Interrupted {
                    partial_text: Some(ref text),
                    ref reason,
                } if text == "Partial before -32800."
                    && reason == "antigravity ACP turn cancelled"
            ),
            "unexpected turn_err: {turn_err:?}"
        );
        assert!(!saw_client_cancel.load(Ordering::SeqCst));
        assert!(!saw_replacement_prompt.load(Ordering::SeqCst));
        assert_eq!(transport.terminated_flags(), vec![true]);
    }

    // 2. Spontaneous JSON-RPC -32800 error with no steer returns `Interrupted` preserving
    //    `partial_text` and terminates the connection.
    {
        let transport = Arc::new(ScriptedAcpTransport::new());
        transport.push_connection(move |_wd, mut rx, tx, _alive| async move {
            let init = rx.recv().await.unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": init["id"],
                "result": { "protocolVersion": 1 }
            }))
            .await
            .unwrap();

            let snew = rx.recv().await.unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": snew["id"],
                "result": { "sessionId": "acp_spontaneous_32800_no_steer" }
            }))
            .await
            .unwrap();

            let prompt1 = rx.recv().await.unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": "acp_spontaneous_32800_no_steer",
                    "update": {
                        "sessionUpdate": "agent_message_chunk",
                        "content": { "type": "text", "text": "Partial without steer." }
                    }
                }
            }))
            .await
            .unwrap();

            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt1["id"],
                "error": { "code": -32800, "message": "Request cancelled" }
            }))
            .await
            .unwrap();
            let _ = rx.recv().await;
        });

        let provider = Arc::new(AcpChatProvider::antigravity_with_transport(
            AcpHarnessConfig::default(),
            Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
        ));
        let req = sample_turn_request(
            "t_acp_spontaneous_32800_no_steer",
            1,
            ChatAutonomyMode::ApprovalRequired,
        );
        let (ev_tx, _ev_rx) = mpsc::channel(16);
        let turn_err = provider
            .run_turn(req, ev_tx)
            .await
            .expect_err("spontaneous -32800 error must return Interrupted");
        assert!(
            matches!(
                turn_err,
                ChatProviderError::Interrupted {
                    partial_text: Some(ref text),
                    ref reason,
                } if text == "Partial without steer."
                    && reason == "antigravity ACP turn cancelled"
            ),
            "unexpected turn_err: {turn_err:?}"
        );
        assert_eq!(transport.terminated_flags(), vec![true]);
    }
}
