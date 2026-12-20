//! Opt-in live harness smoke tests exercising real `codex app-server`, real `agy acp --stdio`,
//! and real Cursor Cloud `/v0/agents` endpoints end-to-end.
//!
//! All tests in this file are marked `#[ignore]` and gated on explicit environment variables so
//! default CI (`cargo test --workspace --locked`) compiles them without making external network
//! or CLI calls.

use std::time::Duration;

use dispatch_core::{AgentId, ChatAutonomyMode, ChatSessionId, ChatTurnId, OrgId};
use dispatch_server::runtime::{
    AntigravityChatProvider, ChatProviderTurnRequest, ChatTurnEvent, CodexAdapterConfig,
    CodexChatProvider, CursorCloudAdapterConfig, CursorCloudChatProvider, HarnessProvider,
    RuntimeSecret,
};
use dispatch_server::writing::AcpHarnessConfig;
use tokio::sync::mpsc;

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
    assert!(
        out1.final_text
            .as_deref()
            .is_some_and(|t| !t.trim().is_empty()),
        "live Codex turn 1 must return non-empty reply"
    );
    let handle1 = out1
        .new_handle
        .expect("live Codex turn 1 must persist thread handle");
    assert!(
        events1
            .iter()
            .any(|ev| matches!(ev, ChatTurnEvent::TurnStarted { .. })),
        "live Codex turn 1 must emit TurnStarted"
    );

    let req2 = build_smoke_request(
        "chat_smoke_codex",
        "turn_smoke_codex_2",
        2,
        "Reply with the single word RESUMED.",
        None,
        Some(handle1),
    );
    let (out2, _events2) = run_turn_collecting_events(&provider, req2)
        .await
        .expect("live Codex turn 2 resume should succeed");
    assert!(
        out2.final_text
            .as_deref()
            .is_some_and(|t| !t.trim().is_empty()),
        "live Codex turn 2 must return non-empty reply"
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
