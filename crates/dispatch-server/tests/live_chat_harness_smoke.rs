//! Opt-in live harness smoke tests exercising real `codex app-server`, real `agy acp --stdio`,
//! and real Cursor Cloud `/v0/agents` endpoints end-to-end.
//!
//! All tests in this file are marked `#[ignore]` and gated on explicit environment variables so
//! default CI (`cargo test --workspace --locked`) compiles them without making external network
//! or CLI calls.

use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use dispatch_core::{AgentId, ChatAutonomyMode, ChatSessionId, ChatTurnId, DecisionCardId, OrgId};
use dispatch_server::runtime::{
    AntigravityChatProvider, CancelApprovalOutcome, ChatApprovalBridge, ChatApprovalDecision,
    ChatApprovalRequest, ChatProviderError, ChatProviderTurnRequest, ChatTurnEvent,
    CodexAdapterConfig, CodexChatProvider, CursorCloudAdapterConfig, CursorCloudChatProvider,
    HarnessProvider, PendingChatApproval, RuntimeSecret,
};
use dispatch_server::writing::AcpHarnessConfig;
use tokio::sync::{Notify, mpsc, oneshot};

fn env_flag_enabled(name: &str) -> bool {
    std::env::var(name).ok().is_some_and(|v| {
        matches!(
            v.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        )
    })
}

fn build_smoke_request(
    session_id: &str,
    turn_id: &str,
    turn_seq: i64,
    prompt: &str,
    repository: Option<String>,
    existing_handle: Option<serde_json::Value>,
) -> ChatProviderTurnRequest {
    ChatProviderTurnRequest {
        org_id: OrgId::new("org_live_smoke").unwrap(),
        session_id: ChatSessionId::new(session_id).unwrap(),
        turn_id: ChatTurnId::new(turn_id).unwrap(),
        turn_seq,
        agent_id: AgentId::new("agent_live_smoke").unwrap(),
        agent_name: "Smoke Agent".to_string(),
        agent_role: "Engineer".to_string(),
        model: None,
        profile: None,
        prompt: prompt.to_string(),
        workspace_context: String::new(),
        history: Vec::new(),
        effective_autonomy: ChatAutonomyMode::PlanReadOnly,
        working_directory: None,
        repository,
        base_ref: Some("main".to_string()),
        existing_handle,
        mcp_bridge: None,
        timeout: Duration::from_secs(90),
        approval_bridge: None,
        approval_timeout: Some(Duration::from_secs(30)),
    }
}

async fn run_turn_collecting_events(
    provider: &dyn HarnessProvider,
    req: ChatProviderTurnRequest,
) -> Result<
    (
        dispatch_server::runtime::ChatProviderTurnOutput,
        Vec<ChatTurnEvent>,
    ),
    dispatch_server::runtime::ChatProviderError,
> {
    let (tx, mut rx) = mpsc::channel(64);
    let collector = tokio::spawn(async move {
        let mut events = Vec::new();
        while let Some(ev) = rx.recv().await {
            events.push(ev);
        }
        events
    });
    let out = provider.run_turn(req, tx).await;
    let events = collector.await.expect("event collector task should join");
    out.map(|o| (o, events))
}

/// Opt-in live Codex `app-server` smoke test.
///
/// Enable with:
/// `RUN_LIVE_CODEX_CHAT_SMOKE=1 DISPATCH_CODEX_WS_URL=ws://127.0.0.1:8765 cargo test -p dispatch-server --test live_chat_harness_smoke live_codex_chat_smoke -- --ignored --nocapture`
#[tokio::test]
#[ignore = "opt-in live Codex app-server smoke test; set RUN_LIVE_CODEX_CHAT_SMOKE=1"]
async fn live_codex_chat_smoke() {
    if !env_flag_enabled("RUN_LIVE_CODEX_CHAT_SMOKE") {
        return;
    }
    let ws_url = std::env::var("DISPATCH_CODEX_WS_URL")
        .expect("DISPATCH_CODEX_WS_URL must be set when RUN_LIVE_CODEX_CHAT_SMOKE=1");
    let mut cfg = CodexAdapterConfig::new(ws_url);
    if let Ok(tok) = std::env::var("DISPATCH_CODEX_AUTH_TOKEN")
        && !tok.trim().is_empty()
    {
        cfg = cfg.with_auth_token(RuntimeSecret::new(tok));
    }
    let provider = CodexChatProvider::new(cfg).expect("valid Codex config");

    let req1 = build_smoke_request(
        "chat_smoke_codex",
        "turn_smoke_codex_1",
        1,
        "Reply with the single word PONG.",
        None,
        None,
    );
    let (out1, events1) = run_turn_collecting_events(&provider, req1)
        .await
        .expect("live Codex turn 1 should succeed");
    let reply1 = out1
        .final_text
        .as_deref()
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .expect("live Codex turn 1 must return non-empty reply");
    let handle1 = out1
        .new_handle
        .expect("live Codex turn 1 must persist thread handle");
    let delta_count1 = events1
        .iter()
        .filter(|ev| matches!(ev, ChatTurnEvent::DeltaText { .. }))
        .count();
    let thread_id1 = handle1
        .get("thread_id")
        .and_then(|v| v.as_str())
        .expect("live Codex handle must contain thread_id")
        .to_string();
    println!(
        "[live_codex_chat_smoke] Turn 1 reply={reply1:?} delta_events={delta_count1} thread_id={thread_id1}"
    );
    assert!(
        events1
            .iter()
            .any(|ev| matches!(ev, ChatTurnEvent::TurnStarted { .. })),
        "live Codex turn 1 must emit TurnStarted"
    );
    assert!(
        delta_count1 > 0,
        "live Codex turn 1 must stream real DeltaText events (got 0; events={events1:?})"
    );

    let req2 = build_smoke_request(
        "chat_smoke_codex",
        "turn_smoke_codex_2",
        2,
        "Reply with the single word RESUMED.",
        None,
        Some(handle1),
    );
    let (out2, events2) = run_turn_collecting_events(&provider, req2)
        .await
        .expect("live Codex turn 2 resume should succeed");
    let reply2 = out2
        .final_text
        .as_deref()
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .expect("live Codex turn 2 must return non-empty reply");
    let delta_count2 = events2
        .iter()
        .filter(|ev| matches!(ev, ChatTurnEvent::DeltaText { .. }))
        .count();
    let resumed2 = events2.iter().any(|ev| {
        matches!(
            ev,
            ChatTurnEvent::TurnStarted {
                resumed_session: true,
                ..
            }
        )
    });
    let thread_id2 = out2
        .new_handle
        .as_ref()
        .and_then(|h| h.get("thread_id"))
        .and_then(|v| v.as_str())
        .unwrap_or("");
    println!(
        "[live_codex_chat_smoke] Turn 2 reply={reply2:?} delta_events={delta_count2} resumed={resumed2} thread_id={thread_id2}"
    );
    assert!(
        resumed2,
        "live Codex turn 2 must emit TurnStarted with resumed_session=true"
    );
    assert_eq!(
        thread_id2, thread_id1,
        "live Codex turn 2 must resume the exact same thread_id"
    );
    assert!(
        delta_count2 > 0,
        "live Codex turn 2 must stream real DeltaText events (got 0; events={events2:?})"
    );
}

/// Opt-in live Codex `app-server` mid-turn approval pause/resume + interrupt smoke test.
///
/// Enable with:
/// `RUN_LIVE_CODEX_CHAT_SMOKE=1 DISPATCH_CODEX_WS_URL=ws://127.0.0.1:8765 cargo test -p dispatch-server --test live_chat_harness_smoke live_codex_chat_approval_smoke -- --ignored --nocapture`
#[tokio::test]
#[ignore = "opt-in live Codex app-server approval & interrupt smoke test; set RUN_LIVE_CODEX_CHAT_SMOKE=1"]
async fn live_codex_chat_approval_smoke() {
    if !env_flag_enabled("RUN_LIVE_CODEX_CHAT_SMOKE") {
        return;
    }
    let ws_url = std::env::var("DISPATCH_CODEX_WS_URL")
        .expect("DISPATCH_CODEX_WS_URL must be set when RUN_LIVE_CODEX_CHAT_SMOKE=1");
    let mut cfg = CodexAdapterConfig::new(ws_url);
    if let Ok(tok) = std::env::var("DISPATCH_CODEX_AUTH_TOKEN")
        && !tok.trim().is_empty()
    {
        cfg = cfg.with_auth_token(RuntimeSecret::new(tok));
    }
    let provider = Arc::new(CodexChatProvider::new(cfg).expect("valid Codex config"));
    let scratch_dir = tempfile::tempdir().expect("create scratch working directory");
    let workdir = scratch_dir.path().to_string_lossy().to_string();

    // 1. Live mid-turn approval pause & approve -> Codex executes command and completes turn.
    struct LiveApproveBridge {
        recorded: Arc<StdMutex<Vec<ChatApprovalRequest>>>,
    }
    #[async_trait]
    impl ChatApprovalBridge for LiveApproveBridge {
        async fn request_approval(&self, req: ChatApprovalRequest) -> Option<PendingChatApproval> {
            let idx = {
                let mut guard = self.recorded.lock().unwrap();
                guard.push(req);
                guard.len()
            };
            let card_id = DecisionCardId::new(format!("card_live_codex_{idx}")).unwrap();
            let card_id_for_send = card_id.clone();
            let (tx, rx) = oneshot::channel();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(100)).await;
                let _ = tx.send(ChatApprovalDecision::Approved {
                    decision_card_id: card_id_for_send,
                    resolution: "approve".to_string(),
                });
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

    let recorded = Arc::new(StdMutex::new(Vec::<ChatApprovalRequest>::new()));
    let mut req_approve = build_smoke_request(
        "chat_smoke_codex_approval",
        "turn_smoke_codex_approval_1",
        1,
        "Use your shell tool to run `test -r /etc/hostname && echo CODEX_APPROVAL_OK` and reply with the exact output.",
        None,
        None,
    );
    req_approve.effective_autonomy = ChatAutonomyMode::ApprovalRequired;
    req_approve.working_directory = Some(workdir.clone());
    req_approve.approval_bridge = Some(Arc::new(LiveApproveBridge {
        recorded: Arc::clone(&recorded),
    }));

    let (out_appr, events_appr) = run_turn_collecting_events(provider.as_ref(), req_approve)
        .await
        .expect("live Codex approval turn should succeed");
    let reply_appr = out_appr.final_text.as_deref().map(str::trim).unwrap_or("");
    let captured_approvals = recorded.lock().unwrap().clone();
    println!(
        "[live_codex_chat_approval_smoke] Approved turn reply={reply_appr:?} approvals={captured_approvals:?}"
    );
    assert!(
        !captured_approvals.is_empty(),
        "real codex app-server must route shell execution through ChatApprovalBridge under ApprovalRequired"
    );
    assert!(
        reply_appr.contains("CODEX_APPROVAL_OK"),
        "live Codex approval turn must complete with CODEX_APPROVAL_OK, got: {reply_appr:?}"
    );
    assert!(
        events_appr
            .iter()
            .any(|ev| matches!(ev, ChatTurnEvent::DeltaText { .. })),
        "live Codex approval turn must stream DeltaText events"
    );

    // 2. Live mid-turn interrupt during an active approval pause -> Codex returns Interrupted.
    struct HoldUntilInterruptBridge {
        paused_notify: Arc<Notify>,
        cancelled: Arc<StdMutex<Vec<String>>>,
        _hold_tx: StdMutex<Option<oneshot::Sender<ChatApprovalDecision>>>,
    }
    #[async_trait]
    impl ChatApprovalBridge for HoldUntilInterruptBridge {
        async fn request_approval(&self, _req: ChatApprovalRequest) -> Option<PendingChatApproval> {
            if !self.cancelled.lock().unwrap().is_empty() {
                return None;
            }
            let (tx, rx) = oneshot::channel();
            *self._hold_tx.lock().unwrap() = Some(tx);
            self.paused_notify.notify_one();
            Some(PendingChatApproval::new(
                DecisionCardId::new("card_live_codex_interrupt").unwrap(),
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
            self.cancelled.lock().unwrap().push(resolution.to_string());
            CancelApprovalOutcome::Cancelled
        }
    }

    let paused_notify = Arc::new(Notify::new());
    let cancelled = Arc::new(StdMutex::new(Vec::<String>::new()));
    let mut req_interrupt = build_smoke_request(
        "chat_smoke_codex_interrupt",
        "turn_smoke_codex_interrupt_1",
        1,
        "Use your shell tool to run `test -r /etc/hostname && echo CODEX_INTERRUPT_PROBE`.",
        None,
        None,
    );
    req_interrupt.effective_autonomy = ChatAutonomyMode::ApprovalRequired;
    req_interrupt.working_directory = Some(workdir);
    req_interrupt.approval_bridge = Some(Arc::new(HoldUntilInterruptBridge {
        paused_notify: Arc::clone(&paused_notify),
        cancelled: Arc::clone(&cancelled),
        _hold_tx: StdMutex::new(None),
    }));
    let int_session_id = req_interrupt.session_id.clone();
    let int_turn_id = req_interrupt.turn_id.clone();

    let provider_for_run = Arc::clone(&provider);
    let run_handle = tokio::spawn(async move {
        run_turn_collecting_events(provider_for_run.as_ref(), req_interrupt).await
    });
    tokio::pin!(run_handle);

    tokio::time::timeout(Duration::from_secs(45), async {
        tokio::select! {
            _ = paused_notify.notified() => {}
            res = &mut run_handle => {
                panic!(
                    "live Codex interrupt turn finished before pausing on approval: {res:?}"
                );
            }
        }
    })
    .await
    .expect("real codex app-server must pause on approval before interrupt");

    match provider
        .interrupt_turn(&int_session_id, &int_turn_id, "live smoke owner interrupt")
        .await
    {
        Ok(()) | Err(ChatProviderError::TurnNotRunning) => {}
        Err(err) => panic!("live Codex interrupt_turn returned unexpected error: {err:?}"),
    }

    let int_res = run_handle.await.expect("interrupt task should join");
    println!(
        "[live_codex_chat_approval_smoke] Interrupt result={int_res:?} cancelled={:?}",
        cancelled.lock().unwrap()
    );
    assert!(
        matches!(int_res, Err(ChatProviderError::Interrupted { .. })),
        "live Codex turn interrupted during approval pause must return Interrupted, got: {int_res:?}"
    );
    assert!(
        cancelled.lock().unwrap().iter().any(|r| r == "cancelled"),
        "live Codex interrupt must cancel pending approval card"
    );
}

/// Opt-in live Antigravity `agy acp --stdio` smoke test.
///
/// Enable with:
/// `RUN_LIVE_ANTIGRAVITY_CHAT_SMOKE=1 cargo test -p dispatch-server --test live_chat_harness_smoke live_antigravity_chat_smoke -- --ignored --nocapture`
#[tokio::test]
#[ignore = "opt-in live Antigravity ACP stdio smoke test; set RUN_LIVE_ANTIGRAVITY_CHAT_SMOKE=1"]
async fn live_antigravity_chat_smoke() {
    if !env_flag_enabled("RUN_LIVE_ANTIGRAVITY_CHAT_SMOKE") {
        return;
    }
    let mut cfg = AcpHarnessConfig {
        inherit_user_home: true,
        ..AcpHarnessConfig::default()
    };
    if let Ok(bin) = std::env::var("DISPATCH_ANTIGRAVITY_BINARY")
        && !bin.trim().is_empty()
    {
        cfg.binary = bin;
    }
    if let Ok(raw_args) = std::env::var("DISPATCH_ANTIGRAVITY_ARGS") {
        let parsed: Vec<String> = raw_args
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect();
        if !parsed.is_empty() {
            cfg.args = parsed;
        }
    }
    let provider = AntigravityChatProvider::new(cfg).expect("valid ACP config");

    let req1 = build_smoke_request(
        "chat_smoke_agy",
        "turn_smoke_agy_1",
        1,
        "Reply with the single word PONG.",
        None,
        None,
    );
    let (out1, events1) = run_turn_collecting_events(&provider, req1)
        .await
        .expect("live Antigravity ACP turn 1 should succeed");
    assert!(
        out1.final_text
            .as_deref()
            .is_some_and(|t| !t.trim().is_empty()),
        "live Antigravity ACP turn 1 must return non-empty reply"
    );
    let handle1 = out1
        .new_handle
        .expect("live Antigravity ACP turn 1 must persist session handle");
    assert!(
        events1
            .iter()
            .any(|ev| matches!(ev, ChatTurnEvent::DeltaText { .. })),
        "live Antigravity ACP must stream DeltaText events"
    );

    let req2 = build_smoke_request(
        "chat_smoke_agy",
        "turn_smoke_agy_2",
        2,
        "Reply with the single word RESUMED.",
        None,
        Some(handle1),
    );
    let (out2, _events2) = run_turn_collecting_events(&provider, req2)
        .await
        .expect("live Antigravity ACP turn 2 resume should succeed");
    assert!(
        out2.final_text
            .as_deref()
            .is_some_and(|t| !t.trim().is_empty()),
        "live Antigravity ACP turn 2 must return non-empty reply"
    );
}

/// Opt-in live Cursor Cloud `/v0/agents` + `/followup` + `/conversation` smoke test.
///
/// Enable with:
/// `RUN_LIVE_CURSOR_CLOUD_CHAT_SMOKE=1 DISPATCH_CURSOR_CLOUD_API_KEY=... DISPATCH_CURSOR_CLOUD_SMOKE_REPO=owner/repo cargo test -p dispatch-server --test live_chat_harness_smoke live_cursor_cloud_chat_smoke -- --ignored --nocapture`
#[tokio::test]
#[ignore = "opt-in live Cursor Cloud smoke test; set RUN_LIVE_CURSOR_CLOUD_CHAT_SMOKE=1"]
async fn live_cursor_cloud_chat_smoke() {
    if !env_flag_enabled("RUN_LIVE_CURSOR_CLOUD_CHAT_SMOKE") {
        return;
    }
    let api_key = std::env::var("DISPATCH_CURSOR_CLOUD_API_KEY").expect(
        "DISPATCH_CURSOR_CLOUD_API_KEY must be set when RUN_LIVE_CURSOR_CLOUD_CHAT_SMOKE=1",
    );
    let base_url = std::env::var("DISPATCH_CURSOR_CLOUD_API_URL")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "https://api.cursor.com".to_string());
    let repo = std::env::var("DISPATCH_CURSOR_CLOUD_SMOKE_REPO")
        .ok()
        .filter(|s| !s.trim().is_empty());

    let cfg = CursorCloudAdapterConfig::new(base_url, RuntimeSecret::new(api_key));
    let provider = CursorCloudChatProvider::new(cfg).expect("valid Cursor Cloud config");

    let req1 = build_smoke_request(
        "chat_smoke_cursor",
        "turn_smoke_cursor_1",
        1,
        "Reply briefly with PONG without making repository edits.",
        repo.clone(),
        None,
    );
    let (out1, _events1) = run_turn_collecting_events(&provider, req1)
        .await
        .expect("live Cursor Cloud turn 1 should succeed");
    let reply1 = out1
        .final_text
        .as_deref()
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .expect("live Cursor Cloud turn 1 must return non-empty reply");
    let handle1 = out1
        .new_handle
        .expect("live Cursor Cloud turn 1 must persist agent_id handle");

    let req2 = build_smoke_request(
        "chat_smoke_cursor",
        "turn_smoke_cursor_2",
        2,
        "Reply briefly with FOLLOWUP_OK without making repository edits.",
        repo,
        Some(handle1),
    );
    let (out2, _events2) = run_turn_collecting_events(&provider, req2)
        .await
        .expect("live Cursor Cloud turn 2 followup should succeed");
    let reply2 = out2
        .final_text
        .as_deref()
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .expect("live Cursor Cloud turn 2 must return non-empty reply");
    assert!(
        reply2.contains("FOLLOWUP_OK"),
        "live Cursor Cloud turn 2 must contain FOLLOWUP_OK, got: {reply2}"
    );
    assert_ne!(
        reply2, reply1,
        "live Cursor Cloud turn 2 reply must be distinct from turn 1"
    );
}
