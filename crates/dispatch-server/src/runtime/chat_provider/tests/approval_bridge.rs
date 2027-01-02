use super::super::*;
use super::helpers::{ScriptedAcpTransport, sample_turn_request};

#[tokio::test]
async fn approval_pause_caps_buffered_frames_and_cancels_pending_card() {
    struct CountingCancelBridge {
        cancelled: Arc<AtomicBool>,
        _hold_tx: StdMutex<Option<oneshot::Sender<ChatApprovalDecision>>>,
    }
    #[async_trait]
    impl ChatApprovalBridge for CountingCancelBridge {
        async fn request_approval(&self, _req: ChatApprovalRequest) -> Option<PendingChatApproval> {
            let (tx, rx) = oneshot::channel();
            *self._hold_tx.lock().unwrap() = Some(tx);
            Some(PendingChatApproval::new(
                DecisionCardId::new("card_flood").unwrap(),
                rx,
                || true,
            ))
        }

        async fn cancel_approval(
            &self,
            _decision_card_id: &DecisionCardId,
            _resolution: &str,
            _reason: &str,
        ) -> CancelApprovalOutcome {
            self.cancelled.store(true, Ordering::SeqCst);
            CancelApprovalOutcome::Cancelled
        }
    }

    let transport = Arc::new(ScriptedAcpTransport::new());
    transport.push_connection(move |_wd, mut rx, tx, _alive| async move {
        let init = rx.recv().await.unwrap();
        tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
            .await
            .unwrap();
        let snew = rx.recv().await.unwrap();
        tx.send(
            json!({ "jsonrpc": "2.0", "id": snew["id"], "result": { "sessionId": "s_flood" } }),
        )
        .await
        .unwrap();
        let _prompt = rx.recv().await.unwrap();
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": 88,
            "method": "session/request_permission",
            "params": {
                "toolCall": { "title": "Run tool", "kind": "execute" },
                "options": [{ "optionId": "allow_1", "kind": "allow_once" }]
            }
        }))
        .await
        .unwrap();
        // Flood more than MAX_PAUSED_BUFFERED_FRAMES notifications during the approval pause.
        for i in 0..=(MAX_PAUSED_BUFFERED_FRAMES + 5) {
            if tx
                .send(json!({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {
                        "sessionId": "s_flood",
                        "update": {
                            "sessionUpdate": "agent_message_chunk",
                            "content": { "type": "text", "text": format!("spam-{i}") }
                        }
                    }
                }))
                .await
                .is_err()
            {
                break;
            }
        }
    });

    let cancelled = Arc::new(AtomicBool::new(false));
    let bridge = Arc::new(CountingCancelBridge {
        cancelled: Arc::clone(&cancelled),
        _hold_tx: StdMutex::new(None),
    });
    let provider = AntigravityChatProvider::with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    );
    let mut req = sample_turn_request("turn_flood", 1, ChatAutonomyMode::ApprovalRequired);
    req.approval_bridge = Some(bridge);
    let (tx, _rx) = mpsc::channel(16);
    let err = provider
        .run_turn(req, tx)
        .await
        .expect_err("frame flood during approval pause must fail closed");
    assert!(matches!(err, ChatProviderError::Unavailable { .. }));
    assert!(
        cancelled.load(Ordering::SeqCst),
        "exceeding MAX_PAUSED_BUFFERED_FRAMES must cancel the pending DecisionCard"
    );
    assert_eq!(transport.terminated_flags(), vec![true]);
}

#[tokio::test]
async fn approval_timeout_honors_owner_decision_when_owner_wins_db_cas() {
    // Simulates the exact race where the approval timer expires right as the owner wins
    // the DB CAS (`cancel_approval` returns `AlreadyResolved`), and `on_decision_card_resolved`
    // delivers `Approved` on the oneshot shortly thereafter.
    struct OwnerWinsCasBridge {
        decision_tx: StdMutex<Option<oneshot::Sender<ChatApprovalDecision>>>,
    }
    #[async_trait]
    impl ChatApprovalBridge for OwnerWinsCasBridge {
        async fn request_approval(&self, _req: ChatApprovalRequest) -> Option<PendingChatApproval> {
            let (tx, rx) = oneshot::channel();
            *self.decision_tx.lock().unwrap() = Some(tx);
            Some(PendingChatApproval::new(
                DecisionCardId::new("card_owner_cas").unwrap(),
                rx,
                || true,
            ))
        }

        async fn cancel_approval(
            &self,
            _decision_card_id: &DecisionCardId,
            _resolution: &str,
            _reason: &str,
        ) -> CancelApprovalOutcome {
            // Owner already won the DB CAS; spawn delayed delivery of owner's decision.
            if let Some(tx) = self.decision_tx.lock().unwrap().take() {
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(40)).await;
                    let _ = tx.send(ChatApprovalDecision::Approved {
                        decision_card_id: DecisionCardId::new("card_owner_cas").unwrap(),
                        resolution: "approved".to_string(),
                    });
                });
            }
            CancelApprovalOutcome::AlreadyResolved
        }
    }

    // 1. ACP provider: honors owner's `Approved` decision (`allow_cas`) instead of declining/emitting `timed_out`.
    let transport = Arc::new(ScriptedAcpTransport::new());
    let acp_choice = Arc::new(StdMutex::new(String::new()));
    let acp_choice_c = Arc::clone(&acp_choice);
    transport.push_connection(move |_wd, mut rx, tx, _alive| {
        let acp_choice_c = Arc::clone(&acp_choice_c);
        async move {
            let init = rx.recv().await.unwrap();
            tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
                .await
                .unwrap();
            let snew = rx.recv().await.unwrap();
            tx.send(
                json!({ "jsonrpc": "2.0", "id": snew["id"], "result": { "sessionId": "s_cas" } }),
            )
            .await
            .unwrap();
            let prompt = rx.recv().await.unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": 91,
                "method": "session/request_permission",
                "params": {
                    "toolCall": { "title": "Run cargo test", "kind": "execute" },
                    "options": [
                        { "optionId": "allow_cas", "kind": "allow_once" },
                        { "optionId": "reject_cas", "kind": "reject_once" }
                    ]
                }
            }))
            .await
            .unwrap();
            let reply = rx.recv().await.unwrap();
            *acp_choice_c.lock().unwrap() = reply["result"]["outcome"]["optionId"]
                .as_str()
                .unwrap()
                .to_string();
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt["id"],
                "result": { "stopReason": "end_turn", "text": "Owner CAS honored" }
            }))
            .await
            .unwrap();
        }
    });

    let agy = AntigravityChatProvider::with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    );
    let mut req_acp = sample_turn_request("t_cas_acp", 1, ChatAutonomyMode::ApprovalRequired);
    req_acp.approval_timeout = Some(Duration::from_millis(30));
    req_acp.approval_bridge = Some(Arc::new(OwnerWinsCasBridge {
        decision_tx: StdMutex::new(None),
    }));
    let (tx_a, mut rx_a) = mpsc::channel(16);
    let out_a = agy.run_turn(req_acp, tx_a).await.expect("ACP CAS turn");
    assert_eq!(out_a.final_text.as_deref(), Some("Owner CAS honored"));
    assert_eq!(*acp_choice.lock().unwrap(), "allow_cas");
    while let Ok(ev) = rx_a.try_recv() {
        if let ChatTurnEvent::ApprovalResolved { resolution, .. } = ev {
            assert_ne!(
                resolution, "timed_out",
                "must not emit timed_out when owner won DB CAS"
            );
        }
    }

    // 2. Codex provider: honors owner's `Approved` decision (`accept`) instead of declining/emitting `timed_out`.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let codex_choice = Arc::new(StdMutex::new(String::new()));
    let cc_c = Arc::clone(&codex_choice);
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
                        json!({ "jsonrpc": "2.0", "id": val["id"], "result": { "thread": { "id": "thr_cas" } } })
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                }
                Some("turn/start") => {
                    ws.send(Message::Text(
                        json!({ "jsonrpc": "2.0", "id": val["id"], "result": { "turn": { "id": "rt_cas" } } })
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": 701,
                            "method": "item/commandExecution/requestApproval",
                            "params": { "command": "cargo test" }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                    if let Some(Ok(Message::Text(reply))) = ws.next().await {
                        let rv: Value = serde_json::from_str(&reply).unwrap();
                        *cc_c.lock().unwrap() =
                            rv["result"]["decision"].as_str().unwrap().to_string();
                    }
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "method": "turn/completed",
                            "params": { "status": "completed", "finalText": "Codex CAS honored" }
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
    let codex = CodexChatProvider::new(CodexAdapterConfig::new(format!("ws://{addr}")))
        .expect("valid codex");
    let mut req_c = sample_turn_request("t_cas_codex", 1, ChatAutonomyMode::ApprovalRequired);
    req_c.approval_timeout = Some(Duration::from_millis(30));
    req_c.approval_bridge = Some(Arc::new(OwnerWinsCasBridge {
        decision_tx: StdMutex::new(None),
    }));
    let (tx_c, mut rx_c) = mpsc::channel(16);
    let out_c = codex.run_turn(req_c, tx_c).await.expect("Codex CAS turn");
    assert_eq!(out_c.final_text.as_deref(), Some("Codex CAS honored"));
    server.await.unwrap();
    assert_eq!(*codex_choice.lock().unwrap(), "accept");
    while let Ok(ev) = rx_c.try_recv() {
        if let ChatTurnEvent::ApprovalResolved { resolution, .. } = ev {
            assert_ne!(
                resolution, "timed_out",
                "Codex must not emit timed_out when owner won DB CAS"
            );
        }
    }
}

#[tokio::test]
async fn acp_auto_edit_missing_locations_routes_to_approval_bridge_and_cancel_failed_emits_timed_out()
 {
    // Bridge that records whether it was invoked and returns `CancelApprovalOutcome::Failed`
    // to simulate a transient DB error during approval timeout.
    struct FailedCancelBridge {
        requested: Arc<AtomicBool>,
        _hold_tx: StdMutex<Option<oneshot::Sender<ChatApprovalDecision>>>,
    }
    #[async_trait]
    impl ChatApprovalBridge for FailedCancelBridge {
        async fn request_approval(&self, _req: ChatApprovalRequest) -> Option<PendingChatApproval> {
            self.requested.store(true, Ordering::SeqCst);
            let (tx, rx) = oneshot::channel();
            *self._hold_tx.lock().unwrap() = Some(tx);
            Some(PendingChatApproval::new(
                DecisionCardId::new("card_fail_cancel").unwrap(),
                rx,
                || true,
            ))
        }

        async fn cancel_approval(
            &self,
            _decision_card_id: &DecisionCardId,
            _resolution: &str,
            _reason: &str,
        ) -> CancelApprovalOutcome {
            CancelApprovalOutcome::Failed
        }
    }

    let transport = Arc::new(ScriptedAcpTransport::new());
    let recorded_opt = Arc::new(StdMutex::new(String::new()));
    let rec_c = Arc::clone(&recorded_opt);
    transport.push_connection(move |_wd, mut rx, tx, _alive| {
        let rec_c = Arc::clone(&rec_c);
        async move {
            let init = rx.recv().await.unwrap();
            tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
                .await
                .unwrap();
            let snew = rx.recv().await.unwrap();
            tx.send(json!({ "jsonrpc": "2.0", "id": snew["id"], "result": { "sessionId": "s_unverifiable" } }))
                .await
                .unwrap();
            let prompt = rx.recv().await.unwrap();
            // ACP `edit` with NO `locations` / path -> must NOT auto-approve under AutoEdit;
            // must route to approval bridge, time out, emit `timed_out` even on `Failed` DB cancel, and decline.
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": 201,
                "method": "session/request_permission",
                "params": {
                    "toolCall": { "title": "Edit mystery file", "kind": "edit" },
                    "options": [
                        { "optionId": "allow_edit", "kind": "allow_once" },
                        { "optionId": "reject_edit", "kind": "reject_once" }
                    ]
                }
            }))
            .await
            .unwrap();
            let reply = rx.recv().await.unwrap();
            *rec_c.lock().unwrap() = reply["result"]["outcome"]["optionId"]
                .as_str()
                .unwrap()
                .to_string();
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt["id"],
                "result": { "stopReason": "end_turn", "text": "Declined unverifiable edit" }
            }))
            .await
            .unwrap();
        }
    });

    let requested = Arc::new(AtomicBool::new(false));
    let bridge = Arc::new(FailedCancelBridge {
        requested: Arc::clone(&requested),
        _hold_tx: StdMutex::new(None),
    });
    let provider = AntigravityChatProvider::with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    );
    let mut req = sample_turn_request("t_unverifiable", 1, ChatAutonomyMode::AutoEdit);
    req.approval_timeout = Some(Duration::from_millis(30));
    req.approval_bridge = Some(bridge);
    let (tx, mut rx) = mpsc::channel(16);
    let out = provider.run_turn(req, tx).await.expect("turn completes");
    assert_eq!(
        out.final_text.as_deref(),
        Some("Declined unverifiable edit")
    );
    assert!(
        requested.load(Ordering::SeqCst),
        "ACP edit with missing locations must route to approval bridge under AutoEdit"
    );
    assert_eq!(*recorded_opt.lock().unwrap(), "reject_edit");
    let mut saw_timed_out = false;
    while let Ok(ev) = rx.try_recv() {
        if let ChatTurnEvent::ApprovalResolved {
            approved: false,
            resolution,
            ..
        } = ev
            && resolution == "timed_out"
        {
            saw_timed_out = true;
        }
    }
    assert!(
        saw_timed_out,
        "CancelApprovalOutcome::Failed must still emit ApprovalResolved(timed_out) when waiter was removed"
    );
}

#[tokio::test]
async fn approval_timeout_honors_in_flight_owner_decision_when_cancel_failed_and_waiter_already_claimed()
 {
    // Simulates a transient DB error (`CancelApprovalOutcome::Failed`) while
    // `on_decision_card_resolved` has ALREADY claimed the waiter (`take_waiter()` returns `false`)
    // and delivers `Approved` over the oneshot. The provider MUST honor `Approved` instead of
    // declining and creating split-brain.
    struct FailedCancelOwnerClaimedBridge {
        decision_tx: StdMutex<Option<oneshot::Sender<ChatApprovalDecision>>>,
    }
    #[async_trait]
    impl ChatApprovalBridge for FailedCancelOwnerClaimedBridge {
        async fn request_approval(&self, _req: ChatApprovalRequest) -> Option<PendingChatApproval> {
            let (tx, rx) = oneshot::channel();
            *self.decision_tx.lock().unwrap() = Some(tx);
            // Return `false` from `on_drop` to simulate `on_decision_card_resolved` having
            // already popped the waiter from `pending_approvals`.
            Some(PendingChatApproval::new(
                DecisionCardId::new("card_fail_claimed").unwrap(),
                rx,
                || false,
            ))
        }

        async fn cancel_approval(
            &self,
            _decision_card_id: &DecisionCardId,
            _resolution: &str,
            _reason: &str,
        ) -> CancelApprovalOutcome {
            if let Some(tx) = self.decision_tx.lock().unwrap().take() {
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(30)).await;
                    let _ = tx.send(ChatApprovalDecision::Approved {
                        decision_card_id: DecisionCardId::new("card_fail_claimed").unwrap(),
                        resolution: "approved".to_string(),
                    });
                });
            }
            CancelApprovalOutcome::Failed
        }
    }

    let transport = Arc::new(ScriptedAcpTransport::new());
    let acp_choice = Arc::new(StdMutex::new(String::new()));
    let acp_choice_c = Arc::clone(&acp_choice);
    transport.push_connection(move |_wd, mut rx, tx, _alive| {
        let acp_choice_c = Arc::clone(&acp_choice_c);
        async move {
            let init = rx.recv().await.unwrap();
            tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
                .await
                .unwrap();
            let snew = rx.recv().await.unwrap();
            tx.send(
                json!({ "jsonrpc": "2.0", "id": snew["id"], "result": { "sessionId": "s_fc" } }),
            )
            .await
            .unwrap();
            let prompt = rx.recv().await.unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": 401,
                "method": "session/request_permission",
                "params": {
                    "toolCall": { "title": "Run cargo test", "kind": "execute" },
                    "options": [
                        { "optionId": "allow_fc", "kind": "allow_once" },
                        { "optionId": "reject_fc", "kind": "reject_once" }
                    ]
                }
            }))
            .await
            .unwrap();
            let reply = rx.recv().await.unwrap();
            *acp_choice_c.lock().unwrap() = reply["result"]["outcome"]["optionId"]
                .as_str()
                .unwrap()
                .to_string();
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt["id"],
                "result": { "stopReason": "end_turn", "text": "No split-brain" }
            }))
            .await
            .unwrap();
        }
    });

    let agy = AntigravityChatProvider::with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    );
    let mut req = sample_turn_request("t_fc", 1, ChatAutonomyMode::ApprovalRequired);
    req.approval_timeout = Some(Duration::from_millis(25));
    req.approval_bridge = Some(Arc::new(FailedCancelOwnerClaimedBridge {
        decision_tx: StdMutex::new(None),
    }));
    let (tx, mut rx) = mpsc::channel(16);
    let out = agy.run_turn(req, tx).await.expect("ACP turn succeeds");
    assert_eq!(out.final_text.as_deref(), Some("No split-brain"));
    assert_eq!(*acp_choice.lock().unwrap(), "allow_fc");
    while let Ok(ev) = rx.try_recv() {
        if let ChatTurnEvent::ApprovalResolved { resolution, .. } = ev {
            assert_ne!(resolution, "timed_out");
        }
    }

    // Also verify Codex provider honors in-flight owner decision on `Failed` + `!removed_waiter`.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let codex_choice = Arc::new(StdMutex::new(String::new()));
    let cc_c = Arc::clone(&codex_choice);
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
                        json!({ "jsonrpc": "2.0", "id": val["id"], "result": { "thread": { "id": "thr_fc" } } })
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                }
                Some("turn/start") => {
                    ws.send(Message::Text(
                        json!({ "jsonrpc": "2.0", "id": val["id"], "result": { "turn": { "id": "rt_fc" } } })
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": 702,
                            "method": "item/commandExecution/requestApproval",
                            "params": { "command": "cargo test" }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                    if let Some(Ok(Message::Text(reply))) = ws.next().await {
                        let rv: Value = serde_json::from_str(&reply).unwrap();
                        *cc_c.lock().unwrap() =
                            rv["result"]["decision"].as_str().unwrap().to_string();
                    }
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "method": "turn/completed",
                            "params": { "status": "completed", "finalText": "Codex no split-brain" }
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
    let codex = CodexChatProvider::new(CodexAdapterConfig::new(format!("ws://{addr}")))
        .expect("valid codex");
    let mut req_c = sample_turn_request("t_fc_codex", 1, ChatAutonomyMode::ApprovalRequired);
    req_c.approval_timeout = Some(Duration::from_millis(25));
    req_c.approval_bridge = Some(Arc::new(FailedCancelOwnerClaimedBridge {
        decision_tx: StdMutex::new(None),
    }));
    let (tx_c, mut rx_c) = mpsc::channel(16);
    let out_c = codex
        .run_turn(req_c, tx_c)
        .await
        .expect("Codex turn succeeds");
    assert_eq!(out_c.final_text.as_deref(), Some("Codex no split-brain"));
    server.await.unwrap();
    assert_eq!(*codex_choice.lock().unwrap(), "accept");
    while let Ok(ev) = rx_c.try_recv() {
        if let ChatTurnEvent::ApprovalResolved { resolution, .. } = ev {
            assert_ne!(resolution, "timed_out");
        }
    }
}

#[tokio::test]
async fn interrupt_during_drain_wait_emits_approval_resolved_cancelled_when_waiter_removed() {
    struct SlowAlreadyResolvedBridge {
        entered_drain: Arc<tokio::sync::Notify>,
        _hold_tx: StdMutex<Option<oneshot::Sender<ChatApprovalDecision>>>,
    }
    #[async_trait]
    impl ChatApprovalBridge for SlowAlreadyResolvedBridge {
        async fn request_approval(&self, _req: ChatApprovalRequest) -> Option<PendingChatApproval> {
            let (tx, rx) = oneshot::channel();
            *self._hold_tx.lock().unwrap() = Some(tx);
            Some(PendingChatApproval::new(
                DecisionCardId::new("card_drain_int").unwrap(),
                rx,
                || true,
            ))
        }

        async fn cancel_approval(
            &self,
            _decision_card_id: &DecisionCardId,
            _resolution: &str,
            _reason: &str,
        ) -> CancelApprovalOutcome {
            self.entered_drain.notify_one();
            CancelApprovalOutcome::AlreadyResolved
        }
    }

    let transport = Arc::new(ScriptedAcpTransport::new());
    transport.push_connection(move |_wd, mut rx, tx, _alive| async move {
        let init = rx.recv().await.unwrap();
        tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
            .await
            .unwrap();
        let snew = rx.recv().await.unwrap();
        tx.send(json!({ "jsonrpc": "2.0", "id": snew["id"], "result": { "sessionId": "s_di" } }))
            .await
            .unwrap();
        let prompt = rx.recv().await.unwrap();
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": 501,
            "method": "session/request_permission",
            "params": {
                "toolCall": { "title": "Run cargo test", "kind": "execute" },
                "options": [
                    { "optionId": "allow_di", "kind": "allow_once" },
                    { "optionId": "reject_di", "kind": "reject_once" }
                ]
            }
        }))
        .await
        .unwrap();
        let _perm_reply = rx.recv().await;
        let _cancel = rx.recv().await;
        let _ = tx
            .send(json!({
                "jsonrpc": "2.0",
                "id": prompt["id"],
                "result": { "stopReason": "cancelled" }
            }))
            .await;
    });

    let entered_drain = Arc::new(tokio::sync::Notify::new());
    let bridge = Arc::new(SlowAlreadyResolvedBridge {
        entered_drain: Arc::clone(&entered_drain),
        _hold_tx: StdMutex::new(None),
    });
    let provider = Arc::new(AntigravityChatProvider::with_transport(
        AcpHarnessConfig {
            cancel_grace: Duration::from_millis(200),
            ..AcpHarnessConfig::default()
        },
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    ));

    let mut req = sample_turn_request("t_drain_int", 1, ChatAutonomyMode::ApprovalRequired);
    req.approval_timeout = Some(Duration::from_millis(25));
    req.approval_bridge = Some(bridge);
    let sid = req.session_id.clone();
    let tid = req.turn_id.clone();
    let (tx, mut rx) = mpsc::channel(16);
    let p_run = Arc::clone(&provider);
    let run_task = tokio::spawn(async move { p_run.run_turn(req, tx).await });

    entered_drain.notified().await;
    tokio::task::yield_now().await;
    provider
        .interrupt_turn(&sid, &tid, "owner cancelled during drain")
        .await
        .expect("interrupt must succeed");

    let err = run_task.await.unwrap().expect_err("must be interrupted");
    assert!(matches!(err, ChatProviderError::Interrupted { .. }));
    let mut saw_cancelled_approval = false;
    while let Ok(ev) = rx.try_recv() {
        if let ChatTurnEvent::ApprovalResolved {
            approved: false,
            resolution,
            ..
        } = ev
            && resolution == "cancelled"
        {
            saw_cancelled_approval = true;
        }
    }
    assert!(
        saw_cancelled_approval,
        "interrupt during drain_wait with removed_waiter==true must emit ApprovalResolved(cancelled)"
    );
}

#[tokio::test]
async fn approval_wait_suspends_turn_deadline_and_restores_remaining_budget_for_acp_and_codex() {
    struct DelayedApproveBridge {
        delay: Duration,
    }
    #[async_trait]
    impl ChatApprovalBridge for DelayedApproveBridge {
        async fn request_approval(&self, _req: ChatApprovalRequest) -> Option<PendingChatApproval> {
            let card_id = DecisionCardId::new("card_suspend_deadline").unwrap();
            let (tx, rx) = oneshot::channel();
            let delay = self.delay;
            let cid = card_id.clone();
            tokio::spawn(async move {
                tokio::time::sleep(delay).await;
                let _ = tx.send(ChatApprovalDecision::Approved {
                    decision_card_id: cid,
                    resolution: "approved".to_string(),
                });
            });
            Some(PendingChatApproval::new(card_id, rx, || false))
        }
    }

    // 1. ACP: turn timeout = 250ms, harness consumes ~100ms before asking approval, approval
    // takes 350ms (well past original 250ms turn deadline!) under approval_timeout = 1s,
    // then harness takes ~50ms after approval -> must succeed using restored remaining budget!
    let transport = Arc::new(ScriptedAcpTransport::new());
    transport.push_connection(move |_wd, mut rx, tx, _alive| async move {
        let init = rx.recv().await.unwrap();
        tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": { "protocolVersion": 1 } }))
            .await
            .unwrap();
        let snew = rx.recv().await.unwrap();
        tx.send(json!({ "jsonrpc": "2.0", "id": snew["id"], "result": { "sessionId": "acp_suspend_1" } }))
            .await
            .unwrap();
        let prompt = rx.recv().await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": 9101,
            "method": "session/request_permission",
            "params": {
                "toolCall": {
                    "kind": "edit",
                    "title": "Edit src/lib.rs",
                    "rawInput": { "path": "src/lib.rs", "content": "fn ok() {}" }
                },
                "options": [
                    { "optionId": "allow", "kind": "allow_once" },
                    { "optionId": "reject", "kind": "reject_once" }
                ]
            }
        }))
        .await
        .unwrap();
        let reply = rx.recv().await.unwrap();
        assert_eq!(
            reply["result"]["outcome"],
            json!({ "outcome": "selected", "optionId": "allow" })
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": prompt["id"],
            "result": { "stopReason": "end_turn", "text": "completed after suspended approval" }
        }))
        .await
        .unwrap();
    });

    let acp = AcpChatProvider::cursor_local_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    );
    let mut acp_req = sample_turn_request("t_suspend_acp", 1, ChatAutonomyMode::ApprovalRequired);
    acp_req.timeout = Duration::from_millis(250);
    acp_req.approval_timeout = Some(Duration::from_secs(1));
    let mut acp_comms_bridge = McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("tok_suspend_acp"),
    )
    .with_comms_room_scoped(true);
    acp_comms_bridge.extra_env.insert(
        "DISPATCH_COMMS_ROOM_ID".to_string(),
        "room_suspend_acp".to_string(),
    );
    acp_req.mcp_bridge = Some(acp_comms_bridge);
    acp_req.approval_bridge = Some(Arc::new(DelayedApproveBridge {
        delay: Duration::from_millis(350),
    }));
    let (ev_tx, _ev_rx) = mpsc::channel(16);
    let acp_out = acp
        .run_turn(acp_req, ev_tx)
        .await
        .expect("ACP turn must succeed after approval wait suspends turn deadline");
    assert!(
        acp_out
            .final_text
            .as_deref()
            .unwrap_or("")
            .contains("completed after suspended approval")
    );

    // 2. Codex: same test verifying turn deadline is suspended during approval wait.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        while let Some(Ok(Message::Text(txt))) = ws.next().await {
            let v: Value = serde_json::from_str(&txt).unwrap();
            let id = v.get("id").cloned();
            match v.get("method").and_then(Value::as_str).unwrap_or("") {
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
                        json!({ "jsonrpc": "2.0", "id": id, "result": { "thread": { "id": "thr_suspend" } } })
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                }
                "turn/start" => {
                    ws.send(Message::Text(
                        json!({ "jsonrpc": "2.0", "id": id, "result": { "turn": { "id": "turn_suspend" } } })
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": 9201,
                            "method": "item/fileChange/requestApproval",
                            "params": { "changes": [{ "path": "src/lib.rs" }] }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                    if let Some(Ok(Message::Text(reply_txt))) = ws.next().await {
                        let reply: Value = serde_json::from_str(&reply_txt).unwrap();
                        assert_eq!(reply["result"]["decision"], "accept");
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "method": "item/agentMessage/delta",
                            "params": { "delta": "codex resumed after approval" }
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
                            "params": { "turn": { "id": "turn_suspend", "status": "completed" } }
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

    let codex = CodexChatProvider::new(CodexAdapterConfig::new(format!("ws://{addr}")))
        .expect("codex provider");
    let mut codex_req =
        sample_turn_request("t_suspend_codex", 1, ChatAutonomyMode::ApprovalRequired);
    codex_req.timeout = Duration::from_millis(250);
    codex_req.approval_timeout = Some(Duration::from_secs(1));
    let mut codex_comms_bridge = McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("tok_suspend_codex"),
    )
    .with_comms_room_scoped(true);
    codex_comms_bridge.extra_env.insert(
        "DISPATCH_COMMS_ROOM_ID".to_string(),
        "room_suspend_codex".to_string(),
    );
    codex_req.mcp_bridge = Some(codex_comms_bridge);
    codex_req.approval_bridge = Some(Arc::new(DelayedApproveBridge {
        delay: Duration::from_millis(350),
    }));
    let (ev_tx, _ev_rx) = mpsc::channel(16);
    let codex_out = codex
        .run_turn(codex_req, ev_tx)
        .await
        .expect("Codex turn must succeed after approval wait suspends turn deadline");
    server.await.unwrap();
    assert!(
        codex_out
            .final_text
            .as_deref()
            .unwrap_or("")
            .contains("codex resumed after approval")
    );

    // 3. Ordinary `/chat` turns (non-comms-room-scoped) ALSO suspend the turn execution
    // deadline during approval waits, and `approval_timeout: None` waits past `req.timeout`
    // until the owner approves or rejects.
    let chat_acp_transport = Arc::new(ScriptedAcpTransport::new());
    chat_acp_transport.push_connection(move |_wd, mut rx, tx, _alive| async move {
        let init = rx.recv().await.unwrap();
        tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": { "protocolVersion": 1 } }))
            .await
            .unwrap();
        let snew = rx.recv().await.unwrap();
        tx.send(json!({ "jsonrpc": "2.0", "id": snew["id"], "result": { "sessionId": "acp_chat_indef" } }))
            .await
            .unwrap();
        let prompt = rx.recv().await.unwrap();
        tokio::time::sleep(Duration::from_millis(80)).await;
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": 9102,
            "method": "session/request_permission",
            "params": {
                "toolCall": {
                    "kind": "edit",
                    "title": "Edit src/lib.rs",
                    "rawInput": { "path": "src/lib.rs", "content": "fn ok() {}" }
                },
                "options": [
                    { "optionId": "allow", "kind": "allow_once" },
                    { "optionId": "reject", "kind": "reject_once" }
                ]
            }
        }))
        .await
        .unwrap();
        let reply = rx.recv().await.unwrap();
        assert_eq!(
            reply["result"]["outcome"],
            json!({ "outcome": "selected", "optionId": "allow" })
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": prompt["id"],
            "result": { "stopReason": "end_turn", "text": "chat acp completed after indefinite approval" }
        }))
        .await
        .unwrap();
    });
    let chat_acp = AcpChatProvider::cursor_local_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&chat_acp_transport) as Arc<dyn AcpChatTransport>,
    );
    let mut chat_acp_req =
        sample_turn_request("t_chat_indef_acp", 1, ChatAutonomyMode::ApprovalRequired);
    chat_acp_req.timeout = Duration::from_millis(220);
    chat_acp_req.approval_timeout = None;
    chat_acp_req.approval_bridge = Some(Arc::new(DelayedApproveBridge {
        delay: Duration::from_millis(320),
    }));
    let (chat_ev_tx, _chat_ev_rx) = mpsc::channel(16);
    let chat_acp_out = chat_acp
        .run_turn(chat_acp_req, chat_ev_tx)
        .await
        .expect("ordinary /chat ACP turn must suspend turn budget and wait past req.timeout when approval_timeout is None");
    assert!(
        chat_acp_out
            .final_text
            .as_deref()
            .unwrap_or("")
            .contains("chat acp completed after indefinite approval")
    );

    let chat_codex_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let chat_codex_addr = chat_codex_listener.local_addr().unwrap();
    let chat_codex_decisions = Arc::new(StdMutex::new(Vec::<String>::new()));
    let chat_codex_decisions_c = Arc::clone(&chat_codex_decisions);
    let chat_codex_server = tokio::spawn(async move {
        let (stream, _) = chat_codex_listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        while let Some(Ok(Message::Text(txt))) = ws.next().await {
            let v: Value = serde_json::from_str(&txt).unwrap();
            let id = v.get("id").cloned();
            match v.get("method").and_then(Value::as_str).unwrap_or("") {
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
                        json!({ "jsonrpc": "2.0", "id": id, "result": { "thread": { "id": "thr_chat_indef" } } })
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                }
                "turn/start" => {
                    ws.send(Message::Text(
                        json!({ "jsonrpc": "2.0", "id": id, "result": { "turn": { "id": "turn_chat_indef" } } })
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                    tokio::time::sleep(Duration::from_millis(80)).await;
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": 9202,
                            "method": "item/fileChange/requestApproval",
                            "params": { "changes": [{ "path": "src/lib.rs" }] }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                    if let Some(Ok(Message::Text(reply_txt))) = ws.next().await {
                        let reply: Value = serde_json::from_str(&reply_txt).unwrap();
                        if let Some(d) = reply["result"]["decision"].as_str() {
                            chat_codex_decisions_c.lock().unwrap().push(d.to_string());
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "method": "item/agentMessage/delta",
                            "params": { "delta": "chat codex resumed after indefinite approval" }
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
                            "params": { "turn": { "id": "turn_chat_indef", "status": "completed" } }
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
    let chat_codex =
        CodexChatProvider::new(CodexAdapterConfig::new(format!("ws://{chat_codex_addr}")))
            .expect("codex chat provider");
    let mut chat_codex_req =
        sample_turn_request("t_chat_indef_codex", 1, ChatAutonomyMode::ApprovalRequired);
    chat_codex_req.timeout = Duration::from_millis(220);
    chat_codex_req.approval_timeout = None;
    chat_codex_req.approval_bridge = Some(Arc::new(DelayedApproveBridge {
        delay: Duration::from_millis(320),
    }));
    let (chat_codex_ev_tx, _chat_codex_ev_rx) = mpsc::channel(16);
    let chat_codex_out = chat_codex
        .run_turn(chat_codex_req, chat_codex_ev_tx)
        .await
        .expect("ordinary /chat Codex turn must suspend turn budget and wait past req.timeout when approval_timeout is None");
    chat_codex_server.await.unwrap();
    assert_eq!(*chat_codex_decisions.lock().unwrap(), vec!["accept"]);
    assert!(
        chat_codex_out
            .final_text
            .as_deref()
            .unwrap_or("")
            .contains("chat codex resumed after indefinite approval")
    );

    // 4. Indefinite wait (`approval_timeout: None`) still cancels immediately on
    // `interrupt_turn` for both ACP and Codex even after waiting past `req.timeout`.
    struct HoldApprovalBridge {
        requested: Arc<tokio::sync::Notify>,
        cancelled: Arc<AtomicBool>,
        _hold_tx: StdMutex<Option<oneshot::Sender<ChatApprovalDecision>>>,
    }
    #[async_trait]
    impl ChatApprovalBridge for HoldApprovalBridge {
        async fn request_approval(&self, _req: ChatApprovalRequest) -> Option<PendingChatApproval> {
            let card_id = DecisionCardId::new("card_indef_interrupt").unwrap();
            let (tx, rx) = oneshot::channel();
            *self._hold_tx.lock().unwrap() = Some(tx);
            self.requested.notify_one();
            Some(PendingChatApproval::new(card_id, rx, || true))
        }

        async fn cancel_approval(
            &self,
            _decision_card_id: &DecisionCardId,
            _resolution: &str,
            _reason: &str,
        ) -> CancelApprovalOutcome {
            self.cancelled.store(true, Ordering::SeqCst);
            CancelApprovalOutcome::Cancelled
        }
    }

    // 4a. ACP indefinite wait + interrupt_turn
    let int_acp_transport = Arc::new(ScriptedAcpTransport::new());
    int_acp_transport.push_connection(move |_wd, mut rx, tx, _alive| async move {
        let init = rx.recv().await.unwrap();
        tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": { "protocolVersion": 1 } }))
            .await
            .unwrap();
        let snew = rx.recv().await.unwrap();
        tx.send(json!({ "jsonrpc": "2.0", "id": snew["id"], "result": { "sessionId": "acp_indef_int" } }))
            .await
            .unwrap();
        let _prompt = rx.recv().await.unwrap();
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": 9103,
            "method": "session/request_permission",
            "params": {
                "toolCall": {
                    "kind": "edit",
                    "title": "Edit src/lib.rs",
                    "rawInput": { "path": "src/lib.rs", "content": "fn int() {}" }
                },
                "options": [
                    { "optionId": "allow", "kind": "allow_once" },
                    { "optionId": "reject", "kind": "reject_once" }
                ]
            }
        }))
        .await
        .unwrap();
        let _ = rx.recv().await;
        let _ = rx.recv().await;
    });
    let int_acp = Arc::new(AcpChatProvider::cursor_local_with_transport(
        AcpHarnessConfig {
            cancel_grace: Duration::from_millis(100),
            ..AcpHarnessConfig::default()
        },
        Arc::clone(&int_acp_transport) as Arc<dyn AcpChatTransport>,
    ));
    let acp_int_requested = Arc::new(tokio::sync::Notify::new());
    let acp_int_cancelled = Arc::new(AtomicBool::new(false));
    let mut int_acp_req =
        sample_turn_request("t_indef_int_acp", 1, ChatAutonomyMode::ApprovalRequired);
    int_acp_req.timeout = Duration::from_millis(100);
    int_acp_req.approval_timeout = None;
    int_acp_req.approval_bridge = Some(Arc::new(HoldApprovalBridge {
        requested: Arc::clone(&acp_int_requested),
        cancelled: Arc::clone(&acp_int_cancelled),
        _hold_tx: StdMutex::new(None),
    }));
    let acp_sid = int_acp_req.session_id.clone();
    let acp_tid = int_acp_req.turn_id.clone();
    let (int_acp_tx, _int_acp_rx) = mpsc::channel(16);
    let int_acp_run = Arc::clone(&int_acp);
    let acp_task = tokio::spawn(async move { int_acp_run.run_turn(int_acp_req, int_acp_tx).await });
    acp_int_requested.notified().await;
    tokio::time::sleep(Duration::from_millis(160)).await;
    int_acp
        .interrupt_turn(&acp_sid, &acp_tid, "owner stopped turn")
        .await
        .expect("interrupt_turn must succeed while ACP awaits indefinite approval");
    let acp_int_err = acp_task
        .await
        .unwrap()
        .expect_err("ACP turn must terminate with Interrupted");
    assert!(matches!(acp_int_err, ChatProviderError::Interrupted { .. }));
    assert!(acp_int_cancelled.load(Ordering::SeqCst));

    // 4b. Codex indefinite wait + interrupt_turn
    let int_codex_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let int_codex_addr = int_codex_listener.local_addr().unwrap();
    let int_codex_server = tokio::spawn(async move {
        let (stream, _) = int_codex_listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        while let Some(Ok(Message::Text(txt))) = ws.next().await {
            let v: Value = serde_json::from_str(&txt).unwrap();
            let id = v.get("id").cloned();
            match v.get("method").and_then(Value::as_str).unwrap_or("") {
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
                        json!({ "jsonrpc": "2.0", "id": id, "result": { "thread": { "id": "thr_indef_int" } } })
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                }
                "turn/start" => {
                    ws.send(Message::Text(
                        json!({ "jsonrpc": "2.0", "id": id, "result": { "turn": { "id": "turn_indef_int" } } })
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": 9203,
                            "method": "item/fileChange/requestApproval",
                            "params": { "changes": [{ "path": "src/lib.rs" }] }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                }
                "turn/interrupt" => {
                    ws.send(Message::Text(
                        json!({ "jsonrpc": "2.0", "id": id, "result": {} })
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "method": "turn/completed",
                            "params": { "turn": { "id": "turn_indef_int", "status": "interrupted" } }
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
    let int_codex = Arc::new(
        CodexChatProvider::new(CodexAdapterConfig::new(format!("ws://{int_codex_addr}")))
            .expect("codex interrupt provider"),
    );
    let codex_int_requested = Arc::new(tokio::sync::Notify::new());
    let codex_int_cancelled = Arc::new(AtomicBool::new(false));
    let mut int_codex_req =
        sample_turn_request("t_indef_int_codex", 1, ChatAutonomyMode::ApprovalRequired);
    int_codex_req.timeout = Duration::from_millis(100);
    int_codex_req.approval_timeout = None;
    int_codex_req.approval_bridge = Some(Arc::new(HoldApprovalBridge {
        requested: Arc::clone(&codex_int_requested),
        cancelled: Arc::clone(&codex_int_cancelled),
        _hold_tx: StdMutex::new(None),
    }));
    let codex_sid = int_codex_req.session_id.clone();
    let codex_tid = int_codex_req.turn_id.clone();
    let (int_codex_tx, _int_codex_rx) = mpsc::channel(16);
    let int_codex_run = Arc::clone(&int_codex);
    let codex_task =
        tokio::spawn(async move { int_codex_run.run_turn(int_codex_req, int_codex_tx).await });
    codex_int_requested.notified().await;
    tokio::time::sleep(Duration::from_millis(160)).await;
    int_codex
        .interrupt_turn(&codex_sid, &codex_tid, "owner stopped codex turn")
        .await
        .expect("interrupt_turn must succeed while Codex awaits indefinite approval");
    let codex_int_err = codex_task
        .await
        .unwrap()
        .expect_err("Codex turn must terminate with Interrupted");
    int_codex_server.await.unwrap();
    assert!(matches!(
        codex_int_err,
        ChatProviderError::Interrupted { .. }
    ));
    assert!(codex_int_cancelled.load(Ordering::SeqCst));
}

#[tokio::test]
async fn round2_acp_declines_and_aborts_when_approval_wait_finished_reports_lease_lost() {
    struct LeaseLostOnResumeBridge;

    #[async_trait]
    impl ChatApprovalBridge for LeaseLostOnResumeBridge {
        async fn request_approval(&self, _req: ChatApprovalRequest) -> Option<PendingChatApproval> {
            let card_id = DecisionCardId::new("card_lease_lost_acp_1").unwrap();
            let (tx, rx) = oneshot::channel();
            let _ = tx.send(ChatApprovalDecision::Approved {
                decision_card_id: card_id.clone(),
                resolution: "approved".to_string(),
            });
            Some(PendingChatApproval::new(card_id, rx, || false))
        }

        async fn on_approval_wait_finished(&self) -> bool {
            false
        }
    }

    let ws_dir = tempfile::tempdir().expect("acp lease lost ws tempdir");
    let transport = Arc::new(ScriptedAcpTransport::new());
    let recorded_decisions: Arc<StdMutex<Vec<Value>>> = Arc::new(StdMutex::new(Vec::new()));
    let recorded_clone = Arc::clone(&recorded_decisions);
    let saw_cancel = Arc::new(AtomicBool::new(false));
    let saw_cancel_clone = Arc::clone(&saw_cancel);

    transport.push_connection(move |_wd, mut rx, tx, _alive| {
        let recorded = Arc::clone(&recorded_clone);
        let saw_cancel = Arc::clone(&saw_cancel_clone);
        async move {
            let init = rx.recv().await.unwrap();
            tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
                .await
                .unwrap();
            let snew = rx.recv().await.unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": snew["id"],
                "result": { "sessionId": "sess_lease_lost_1" }
            }))
            .await
            .unwrap();
            let mut prompt = None;
            while let Some(frame) = rx.recv().await {
                match frame.get("method").and_then(Value::as_str) {
                    Some("session/prompt") => {
                        prompt = Some(frame);
                        break;
                    }
                    Some(_) => {
                        if let Some(id) = frame.get("id") {
                            tx.send(json!({ "jsonrpc": "2.0", "id": id, "result": {} }))
                                .await
                                .unwrap();
                        }
                    }
                    None => {}
                }
            }
            let prompt = prompt.expect("session/prompt frame");
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": 77,
                "method": "session/request_permission",
                "params": {
                    "sessionId": "sess_lease_lost_1",
                    "toolCall": {
                        "kind": "execute",
                        "rawInput": { "command": "rm -rf /tmp/nonexistent" }
                    },
                    "options": [
                        { "optionId": "allow_once", "kind": "allow_once" },
                        { "optionId": "reject_once", "kind": "reject_once" }
                    ]
                }
            }))
            .await
            .unwrap();
            let perm_reply = rx.recv().await.unwrap();
            recorded.lock().unwrap().push(perm_reply);
            if let Some(cancel_frame) = rx.recv().await
                && cancel_frame.get("method").and_then(Value::as_str) == Some("session/cancel")
            {
                saw_cancel.store(true, Ordering::SeqCst);
                let _ = tx
                    .send(json!({
                        "jsonrpc": "2.0",
                        "id": prompt["id"],
                        "result": { "stopReason": "cancelled" }
                    }))
                    .await;
            }
        }
    });

    let provider = AcpChatProvider::with_transport(
        RuntimeKind::Antigravity,
        AcpHarnessConfig::default(),
        transport,
    );
    let mut req = sample_turn_request("turn_acp_lease_lost", 1, ChatAutonomyMode::ApprovalRequired);
    req.working_directory = Some(ws_dir.path().to_string_lossy().to_string());
    req.approval_bridge = Some(Arc::new(LeaseLostOnResumeBridge));
    let (tx, _rx) = mpsc::channel(16);
    let err = provider
        .run_turn(req, tx)
        .await
        .expect_err("turn must abort when on_approval_wait_finished returns false");
    assert!(matches!(err, ChatProviderError::Interrupted { .. }));
    assert!(
        saw_cancel.load(Ordering::SeqCst),
        "ACP provider must cancel the turn when lease was lost on resume"
    );
    let replies = recorded_decisions.lock().unwrap();
    assert_eq!(replies.len(), 1);
    assert_eq!(
        replies[0]["result"]["outcome"]["optionId"], "reject_once",
        "ACP provider must decline the permission request when lease was lost on resume"
    );
}

#[tokio::test]
async fn codex_and_acp_pre_received_interrupt_declines_without_entering_approval_wait() {
    use std::sync::atomic::AtomicUsize;

    struct PanicOnRequestBridge {
        request_count: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl ChatApprovalBridge for PanicOnRequestBridge {
        async fn request_approval(&self, _req: ChatApprovalRequest) -> Option<PendingChatApproval> {
            self.request_count.fetch_add(1, Ordering::SeqCst);
            let (_tx, rx) = oneshot::channel();
            Some(PendingChatApproval::new(
                DecisionCardId::new("card_should_never_create").unwrap(),
                rx,
                || false,
            ))
        }
    }

    // 1a. Codex race (post-`turn/start`): `interrupt_turn` arrives BEFORE
    //     `item/commandExecution/requestApproval` (with `approval_timeout: None`).
    //     Codex must NOT register an approval card, immediately send `"decline"`, and finish
    //     cleanly as `Interrupted`.
    {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let turn_started_notify = Arc::new(tokio::sync::Notify::new());
        let turn_started_c = Arc::clone(&turn_started_notify);
        let observed_decision = Arc::new(StdMutex::new(None::<String>));
        let observed_decision_c = Arc::clone(&observed_decision);
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            while let Some(Ok(Message::Text(txt))) = ws.next().await {
                let v: Value = serde_json::from_str(&txt).unwrap();
                let id = v.get("id").cloned();
                match v.get("method").and_then(Value::as_str) {
                    Some("initialize") => {
                        ws.send(Message::Text(
                            json!({ "jsonrpc": "2.0", "id": id, "result": { "capabilities": {} } })
                                .to_string()
                                .into(),
                        ))
                        .await
                        .unwrap();
                    }
                    Some("thread/start") => {
                        ws.send(Message::Text(
                            json!({ "jsonrpc": "2.0", "id": id, "result": { "thread": { "id": "thr_pre_int" } } })
                                .to_string()
                                .into(),
                        ))
                        .await
                        .unwrap();
                    }
                    Some("turn/start") => {
                        ws.send(Message::Text(
                            json!({ "jsonrpc": "2.0", "id": id, "result": { "turn": { "id": "turn_pre_int" } } })
                                .to_string()
                                .into(),
                        ))
                        .await
                        .unwrap();
                        turn_started_c.notify_one();
                    }
                    Some("turn/interrupt") => {
                        // Emit approval request AFTER receiving turn/interrupt and BEFORE
                        // completing the interrupted turn (reproducing the exact race!).
                        ws.send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "id": 9401,
                                "method": "item/commandExecution/requestApproval",
                                "params": {
                                    "kind": "command",
                                    "threadId": "thr_pre_int",
                                    "turnId": "turn_pre_int",
                                    "command": "rm -rf ./scratch"
                                }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                        // Wait for client's immediate `"decline"` reply.
                        if let Some(Ok(Message::Text(reply_txt))) = ws.next().await {
                            let reply: Value = serde_json::from_str(&reply_txt).unwrap();
                            *observed_decision_c.lock().unwrap() = reply["result"]["decision"]
                                .as_str()
                                .map(ToString::to_string);
                        }
                        ws.send(Message::Text(
                            json!({ "jsonrpc": "2.0", "id": id, "result": {} })
                                .to_string()
                                .into(),
                        ))
                        .await
                        .unwrap();
                        ws.send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "method": "turn/completed",
                                "params": { "turn": { "id": "turn_pre_int", "status": "interrupted" } }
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

        let codex = Arc::new(
            CodexChatProvider::new(CodexAdapterConfig::new(format!("ws://{addr}")))
                .expect("codex provider"),
        );
        let request_count = Arc::new(AtomicUsize::new(0));
        let mut req = sample_turn_request("t_codex_pre_int", 1, ChatAutonomyMode::ApprovalRequired);
        req.approval_timeout = None;
        req.approval_bridge = Some(Arc::new(PanicOnRequestBridge {
            request_count: Arc::clone(&request_count),
        }));
        let sid = req.session_id.clone();
        let tid = req.turn_id.clone();
        let (ev_tx, _ev_rx) = mpsc::channel(16);
        let codex_run = Arc::clone(&codex);
        let turn_task = tokio::spawn(async move { codex_run.run_turn(req, ev_tx).await });

        turn_started_notify.notified().await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        codex
            .interrupt_turn(&sid, &tid, "owner stopped before approval")
            .await
            .expect("interrupt_turn succeeds");

        let err = tokio::time::timeout(Duration::from_secs(3), turn_task)
            .await
            .expect("Codex must NOT hang in indefinite approval wait after pre-received interrupt")
            .unwrap()
            .expect_err("Codex turn must finish with Interrupted");
        server.await.unwrap();

        assert!(matches!(err, ChatProviderError::Interrupted { .. }));
        assert_eq!(
            request_count.load(Ordering::SeqCst),
            0,
            "must NOT register any approval card once interrupt was already received"
        );
        assert_eq!(
            observed_decision.lock().unwrap().as_deref(),
            Some("decline"),
            "Codex must immediately send decline to requestApproval"
        );
    }

    // 1b. Codex race (pre-`turn/start` response): `Interrupt` is queued in `pending_controls`
    //     before `remote_turn_id` is known, then `item/commandExecution/requestApproval`
    //     arrives before `turn/start` response. Must decline immediately without creating an
    //     approval card, then dispatch `turn/interrupt` once `turn/start` resolves.
    {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let turn_start_seen = Arc::new(tokio::sync::Notify::new());
        let turn_start_seen_c = Arc::clone(&turn_start_seen);
        let proceed_after_int = Arc::new(tokio::sync::Notify::new());
        let proceed_after_int_c = Arc::clone(&proceed_after_int);
        let observed_decision = Arc::new(StdMutex::new(None::<String>));
        let observed_decision_c = Arc::clone(&observed_decision);
        let interrupt_dispatched = Arc::new(AtomicBool::new(false));
        let interrupt_dispatched_c = Arc::clone(&interrupt_dispatched);
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            while let Some(Ok(Message::Text(txt))) = ws.next().await {
                let v: Value = serde_json::from_str(&txt).unwrap();
                let id = v.get("id").cloned();
                match v.get("method").and_then(Value::as_str) {
                    Some("initialize") => {
                        ws.send(Message::Text(
                            json!({ "jsonrpc": "2.0", "id": id, "result": { "capabilities": {} } })
                                .to_string()
                                .into(),
                        ))
                        .await
                        .unwrap();
                    }
                    Some("thread/start") => {
                        ws.send(Message::Text(
                            json!({ "jsonrpc": "2.0", "id": id, "result": { "thread": { "id": "thr_pending_int" } } })
                                .to_string()
                                .into(),
                        ))
                        .await
                        .unwrap();
                    }
                    Some("turn/start") => {
                        let turn_start_id = id;
                        turn_start_seen_c.notify_one();
                        // Wait until the client has queued `Interrupt` into `pending_controls`.
                        proceed_after_int_c.notified().await;
                        // Send approval request BEFORE `turn/start` response!
                        ws.send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "id": 9402,
                                "method": "item/commandExecution/requestApproval",
                                "params": {
                                    "kind": "command",
                                    "threadId": "thr_pending_int",
                                    "command": "rm -rf ./scratch"
                                }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                        // Expect immediate `"decline"` reply.
                        if let Some(Ok(Message::Text(reply_txt))) = ws.next().await {
                            let reply: Value = serde_json::from_str(&reply_txt).unwrap();
                            *observed_decision_c.lock().unwrap() = reply["result"]["decision"]
                                .as_str()
                                .map(ToString::to_string);
                        }
                        // Now send `turn/start` response so queued `Interrupt` is dispatched.
                        ws.send(Message::Text(
                            json!({ "jsonrpc": "2.0", "id": turn_start_id, "result": { "turn": { "id": "turn_pending_int" } } })
                                .to_string()
                                .into(),
                        ))
                        .await
                        .unwrap();
                    }
                    Some("turn/interrupt") => {
                        interrupt_dispatched_c.store(true, Ordering::SeqCst);
                        ws.send(Message::Text(
                            json!({ "jsonrpc": "2.0", "id": id, "result": {} })
                                .to_string()
                                .into(),
                        ))
                        .await
                        .unwrap();
                        ws.send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "method": "turn/completed",
                                "params": { "turn": { "id": "turn_pending_int", "status": "interrupted" } }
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

        let codex = Arc::new(
            CodexChatProvider::new(CodexAdapterConfig::new(format!("ws://{addr}")))
                .expect("codex provider"),
        );
        let request_count = Arc::new(AtomicUsize::new(0));
        let mut req =
            sample_turn_request("t_codex_pending_int", 1, ChatAutonomyMode::ApprovalRequired);
        req.approval_timeout = None;
        req.approval_bridge = Some(Arc::new(PanicOnRequestBridge {
            request_count: Arc::clone(&request_count),
        }));
        let sid = req.session_id.clone();
        let tid = req.turn_id.clone();
        let (ev_tx, _ev_rx) = mpsc::channel(16);
        let codex_run = Arc::clone(&codex);
        let turn_task = tokio::spawn(async move { codex_run.run_turn(req, ev_tx).await });

        turn_start_seen.notified().await;
        let codex_int = Arc::clone(&codex);
        let sid_c = sid.clone();
        let tid_c = tid.clone();
        let int_task = tokio::spawn(async move {
            codex_int
                .interrupt_turn(&sid_c, &tid_c, "owner stopped before turn/start ack")
                .await
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        proceed_after_int.notify_one();

        int_task
            .await
            .unwrap()
            .expect("queued interrupt_turn ack succeeds");
        let err = tokio::time::timeout(Duration::from_secs(3), turn_task)
            .await
            .expect("Codex must NOT hang with pending Interrupt in pending_controls")
            .unwrap()
            .expect_err("Codex turn must finish with Interrupted");
        server.await.unwrap();

        assert!(matches!(err, ChatProviderError::Interrupted { .. }));
        assert_eq!(request_count.load(Ordering::SeqCst), 0);
        assert_eq!(
            observed_decision.lock().unwrap().as_deref(),
            Some("decline")
        );
        assert!(interrupt_dispatched.load(Ordering::SeqCst));
    }

    // 2. ACP race: `cancel_rx` becomes set while a permission request is already in-flight
    //    (buffered behind an earlier approval). ACP must NOT register a second approval card,
    //    immediately reply with `reject_once`, and run `graceful_acp_cancel`.
    {
        struct ApproveFirstThenPanicBridge {
            request_count: Arc<AtomicUsize>,
            first_entered: Arc<tokio::sync::Notify>,
            release_first: Arc<StdMutex<Option<oneshot::Sender<ChatApprovalDecision>>>>,
        }

        #[async_trait]
        impl ChatApprovalBridge for ApproveFirstThenPanicBridge {
            async fn request_approval(
                &self,
                _req: ChatApprovalRequest,
            ) -> Option<PendingChatApproval> {
                let n = self.request_count.fetch_add(1, Ordering::SeqCst);
                let (tx, rx) = oneshot::channel();
                if n == 0 {
                    *self.release_first.lock().unwrap() = Some(tx);
                    self.first_entered.notify_one();
                }
                Some(PendingChatApproval::new(
                    DecisionCardId::new(format!("card_acp_race_{n}")).unwrap(),
                    rx,
                    || false,
                ))
            }
        }

        let transport = Arc::new(ScriptedAcpTransport::new());
        let observed_second_outcome = Arc::new(StdMutex::new(None::<String>));
        let observed_second_c = Arc::clone(&observed_second_outcome);
        let saw_cancel = Arc::new(AtomicBool::new(false));
        let saw_cancel_c = Arc::clone(&saw_cancel);
        let buffered_sent = Arc::new(tokio::sync::Notify::new());
        let buffered_sent_c = Arc::clone(&buffered_sent);
        transport.push_connection(move |_wd, mut rx, tx, _alive| {
            let observed_second_c = Arc::clone(&observed_second_c);
            let saw_cancel_c = Arc::clone(&saw_cancel_c);
            let buffered_sent_c = Arc::clone(&buffered_sent_c);
            async move {
                let init = rx.recv().await.unwrap();
                tx.send(json!({"jsonrpc": "2.0", "id": init["id"], "result": {"protocolVersion": 1}})).await.unwrap();
                let snew = rx.recv().await.unwrap();
                tx.send(json!({"jsonrpc": "2.0", "id": snew["id"], "result": {"sessionId": "acp_pre_int"}})).await.unwrap();
                let _prompt = rx.recv().await.unwrap();
                // Send permission #1 and immediately enqueue permission #2 so #2 gets
                // buffered while #1 is awaiting approval.
                for perm_id in [701, 702] {
                    tx.send(json!({
                        "jsonrpc": "2.0",
                        "id": perm_id,
                        "method": "session/request_permission",
                        "params": {
                            "sessionId": "acp_pre_int",
                            "toolCall": {
                                "name": "run_command",
                                "kind": "execute",
                                "title": "rm -rf ./tmp",
                                "rawInput": { "CommandLine": "rm -rf ./tmp" }
                            },
                            "options": [
                                { "optionId": "allow_once", "kind": "allow_once" },
                                { "optionId": "reject_once", "kind": "reject_once" }
                            ]
                        }
                    })).await.unwrap();
                }
                buffered_sent_c.notify_one();
                while let Some(msg) = rx.recv().await {
                    if msg.get("id").and_then(Value::as_u64) == Some(702) {
                        *observed_second_c.lock().unwrap() = msg["result"]["outcome"]
                            ["optionId"]
                            .as_str()
                            .map(ToString::to_string);
                    }
                    if msg.get("method").and_then(Value::as_str) == Some("session/cancel") {
                        saw_cancel_c.store(true, Ordering::SeqCst);
                        break;
                    }
                }
            }
        });

        let acp = Arc::new(AcpChatProvider::with_transport(
            RuntimeKind::Antigravity,
            AcpHarnessConfig {
                cancel_grace: Duration::from_millis(50),
                ..AcpHarnessConfig::default()
            },
            transport,
        ));
        let request_count = Arc::new(AtomicUsize::new(0));
        let first_entered = Arc::new(tokio::sync::Notify::new());
        let release_first = Arc::new(StdMutex::new(None));
        let mut req = sample_turn_request("t_acp_pre_int", 1, ChatAutonomyMode::ApprovalRequired);
        req.approval_timeout = None;
        req.approval_bridge = Some(Arc::new(ApproveFirstThenPanicBridge {
            request_count: Arc::clone(&request_count),
            first_entered: Arc::clone(&first_entered),
            release_first: Arc::clone(&release_first),
        }));
        let sid = req.session_id.clone();
        let tid = req.turn_id.clone();
        let (ev_tx, _ev_rx) = mpsc::channel(16);
        let acp_run = Arc::clone(&acp);
        let turn_task = tokio::spawn(async move { acp_run.run_turn(req, ev_tx).await });

        first_entered.notified().await;
        buffered_sent.notified().await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        // Trigger interrupt so `cancel_rx` is set before permission #2 can ever register.
        acp.interrupt_turn(&sid, &tid, "owner stopped acp")
            .await
            .expect("acp interrupt succeeds");
        if let Some(tx) = release_first.lock().unwrap().take() {
            let _ = tx.send(ChatApprovalDecision::Approved {
                decision_card_id: DecisionCardId::new("card_acp_race_0").unwrap(),
                resolution: "approved".to_string(),
            });
        }

        let err = tokio::time::timeout(Duration::from_secs(3), turn_task)
            .await
            .expect("ACP must NOT hang on buffered permission after cancel")
            .unwrap()
            .expect_err("ACP turn must terminate with Interrupted");
        assert!(matches!(err, ChatProviderError::Interrupted { .. }));
        assert_eq!(
            request_count.load(Ordering::SeqCst),
            1,
            "permission #2 must NOT register an approval card once cancel_rx is set"
        );
        assert!(saw_cancel.load(Ordering::SeqCst));
        // If #1 completed before cancel was observed, #2 must have received `reject_once`.
        if let Some(opt) = observed_second_outcome.lock().unwrap().as_deref() {
            assert_eq!(opt, "reject_once");
        }
    }
}

#[tokio::test]
async fn zero_remaining_turn_budget_at_approval_registration_fails_closed_for_acp_and_codex() {
    struct SlowRegisterBridge {
        delay: Duration,
        cancelled: Arc<AtomicBool>,
        cancel_resolution: Arc<StdMutex<Option<String>>>,
        _hold_tx: StdMutex<Option<oneshot::Sender<ChatApprovalDecision>>>,
    }

    #[async_trait]
    impl ChatApprovalBridge for SlowRegisterBridge {
        async fn request_approval(&self, _req: ChatApprovalRequest) -> Option<PendingChatApproval> {
            tokio::time::sleep(self.delay).await;
            let (tx, rx) = oneshot::channel();
            *self._hold_tx.lock().unwrap() = Some(tx);
            Some(PendingChatApproval::new(
                DecisionCardId::new("card_zero_budget").unwrap(),
                rx,
                || true,
            ))
        }

        async fn cancel_approval(
            &self,
            _decision_card_id: &DecisionCardId,
            resolution: &str,
            _reason: &str,
        ) -> CancelApprovalOutcome {
            self.cancelled.store(true, Ordering::SeqCst);
            *self.cancel_resolution.lock().unwrap() = Some(resolution.to_string());
            CancelApprovalOutcome::Cancelled
        }
    }

    // 1. ACP: turn timeout expires while `request_approval` is registering, with
    //    `approval_timeout: None`. Must cancel card with `"timed_out"`, send `reject_once`,
    //    emit `ApprovalResolved(timed_out)`, and return timeout error instead of waiting!
    {
        let transport = Arc::new(ScriptedAcpTransport::new());
        let (outcome_tx, outcome_rx) = oneshot::channel::<Option<String>>();
        let outcome_tx = Arc::new(StdMutex::new(Some(outcome_tx)));
        let outcome_tx_c = Arc::clone(&outcome_tx);
        transport.push_connection(move |_wd, mut rx, tx, _alive| {
            let outcome_tx_c = Arc::clone(&outcome_tx_c);
            async move {
                let init = rx.recv().await.unwrap();
                tx.send(json!({"jsonrpc": "2.0", "id": init["id"], "result": {"protocolVersion": 1}})).await.unwrap();
                let snew = rx.recv().await.unwrap();
                tx.send(json!({"jsonrpc": "2.0", "id": snew["id"], "result": {"sessionId": "acp_zero_budget"}})).await.unwrap();
                let _prompt = rx.recv().await.unwrap();
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": 8801,
                    "method": "session/request_permission",
                    "params": {
                        "sessionId": "acp_zero_budget",
                        "toolCall": {
                            "name": "run_command",
                            "kind": "execute",
                            "title": "cargo publish",
                            "rawInput": { "CommandLine": "cargo publish" }
                        },
                        "options": [
                            { "optionId": "allow_once", "kind": "allow_once" },
                            { "optionId": "reject_once", "kind": "reject_once" }
                        ]
                    }
                })).await.unwrap();
                while let Some(msg) = rx.recv().await {
                    if msg.get("id").and_then(Value::as_u64) == Some(8801) {
                        let opt = msg["result"]["outcome"]["optionId"]
                            .as_str()
                            .map(ToString::to_string);
                        if let Some(otx) = outcome_tx_c.lock().unwrap().take() {
                            let _ = otx.send(opt);
                        }
                        break;
                    }
                }
            }
        });

        let acp = AcpChatProvider::with_transport(
            RuntimeKind::Antigravity,
            AcpHarnessConfig::default(),
            transport,
        );
        let cancelled = Arc::new(AtomicBool::new(false));
        let cancel_resolution = Arc::new(StdMutex::new(None));
        let mut req =
            sample_turn_request("t_acp_zero_budget", 1, ChatAutonomyMode::ApprovalRequired);
        req.timeout = Duration::from_millis(250);
        req.approval_timeout = None;
        req.approval_bridge = Some(Arc::new(SlowRegisterBridge {
            delay: Duration::from_millis(320),
            cancelled: Arc::clone(&cancelled),
            cancel_resolution: Arc::clone(&cancel_resolution),
            _hold_tx: StdMutex::new(None),
        }));
        let (ev_tx, mut ev_rx) = mpsc::channel(16);
        let err = tokio::time::timeout(Duration::from_secs(3), acp.run_turn(req, ev_tx))
            .await
            .expect("ACP must fail closed instead of waiting indefinitely with zero budget")
            .expect_err("ACP must return timeout error");

        assert!(
            matches!(err, ChatProviderError::Unavailable { ref reason, .. } if reason.contains("timed out")),
            "expected timeout error, got: {err:?}"
        );
        assert!(cancelled.load(Ordering::SeqCst));
        assert_eq!(
            cancel_resolution.lock().unwrap().as_deref(),
            Some("timed_out")
        );
        let observed_outcome = tokio::time::timeout(Duration::from_secs(1), outcome_rx)
            .await
            .expect("mock ACP transport must observe reject_once reply")
            .expect("outcome channel");
        assert_eq!(observed_outcome.as_deref(), Some("reject_once"));
        let mut saw_timed_out_event = false;
        while let Ok(ev) = ev_rx.try_recv() {
            if matches!(
                ev,
                ChatTurnEvent::ApprovalResolved {
                    approved: false,
                    ref resolution,
                    ..
                } if resolution == "timed_out"
            ) {
                saw_timed_out_event = true;
            }
        }
        assert!(
            saw_timed_out_event,
            "ACP must emit ApprovalResolved(timed_out) when cancelling zero-budget approval"
        );
    }

    // 2. Codex: turn timeout expires while `request_approval` is registering, with
    //    `approval_timeout: None`. Must cancel card with `"timed_out"`, send `"decline"`,
    //    emit `ApprovalResolved(timed_out)`, and terminate with timeout error!
    {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let observed_decision = Arc::new(StdMutex::new(None::<String>));
        let observed_decision_c = Arc::clone(&observed_decision);
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            while let Some(Ok(Message::Text(txt))) = ws.next().await {
                let v: Value = serde_json::from_str(&txt).unwrap();
                let id = v.get("id").cloned();
                match v.get("method").and_then(Value::as_str) {
                    Some("initialize") => {
                        ws.send(Message::Text(
                            json!({ "jsonrpc": "2.0", "id": id, "result": { "capabilities": {} } })
                                .to_string()
                                .into(),
                        ))
                        .await
                        .unwrap();
                    }
                    Some("thread/start") => {
                        ws.send(Message::Text(
                            json!({ "jsonrpc": "2.0", "id": id, "result": { "thread": { "id": "thr_zero_budget" } } })
                                .to_string()
                                .into(),
                        ))
                        .await
                        .unwrap();
                    }
                    Some("turn/start") => {
                        ws.send(Message::Text(
                            json!({ "jsonrpc": "2.0", "id": id, "result": { "turn": { "id": "turn_zero_budget" } } })
                                .to_string()
                                .into(),
                        ))
                        .await
                        .unwrap();
                        ws.send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "id": 8802,
                                "method": "item/commandExecution/requestApproval",
                                "params": {
                                    "kind": "command",
                                    "threadId": "thr_zero_budget",
                                    "turnId": "turn_zero_budget",
                                    "command": "cargo publish"
                                }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                    }
                    None if v.get("id").and_then(Value::as_u64) == Some(8802) => {
                        *observed_decision_c.lock().unwrap() =
                            v["result"]["decision"].as_str().map(ToString::to_string);
                        break;
                    }
                    _ => {}
                }
            }
        });

        let codex = CodexChatProvider::new(CodexAdapterConfig::new(format!("ws://{addr}")))
            .expect("codex provider");
        let cancelled = Arc::new(AtomicBool::new(false));
        let cancel_resolution = Arc::new(StdMutex::new(None));
        let mut req =
            sample_turn_request("t_codex_zero_budget", 1, ChatAutonomyMode::ApprovalRequired);
        req.timeout = Duration::from_millis(250);
        req.approval_timeout = None;
        req.approval_bridge = Some(Arc::new(SlowRegisterBridge {
            delay: Duration::from_millis(320),
            cancelled: Arc::clone(&cancelled),
            cancel_resolution: Arc::clone(&cancel_resolution),
            _hold_tx: StdMutex::new(None),
        }));
        let (ev_tx, mut ev_rx) = mpsc::channel(16);
        let err = tokio::time::timeout(Duration::from_secs(3), codex.run_turn(req, ev_tx))
            .await
            .expect("Codex must fail closed instead of waiting indefinitely with zero budget")
            .expect_err("Codex must return timeout error");
        server.await.unwrap();

        assert!(
            matches!(err, ChatProviderError::Unavailable { ref reason, .. } if reason.contains("timed out")),
            "expected timeout error, got: {err:?}"
        );
        assert!(cancelled.load(Ordering::SeqCst));
        assert_eq!(
            cancel_resolution.lock().unwrap().as_deref(),
            Some("timed_out")
        );
        assert_eq!(
            observed_decision.lock().unwrap().as_deref(),
            Some("decline")
        );
        let mut saw_timed_out_event = false;
        while let Ok(ev) = ev_rx.try_recv() {
            if matches!(
                ev,
                ChatTurnEvent::ApprovalResolved {
                    approved: false,
                    ref resolution,
                    ..
                } if resolution == "timed_out"
            ) {
                saw_timed_out_event = true;
            }
        }
        assert!(
            saw_timed_out_event,
            "Codex must emit ApprovalResolved(timed_out) when cancelling zero-budget approval"
        );
    }
}
