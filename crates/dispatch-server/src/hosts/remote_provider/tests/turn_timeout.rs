use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use dispatch_core::{
    ActionType, AgentId, ChatAutonomyMode, ChatSessionId, ChatTurnId, HostId, OrgId, RuntimeKind,
};
use tokio::sync::mpsc;

use crate::hosts::protocol::{
    HostRpcRequest, HostRpcResponse, HostRpcResult, InstalledRuntimesSummary, RemoteTurnOutput,
    TunnelFrame,
};
use crate::hosts::registry::{HostRegistry, LiveHostMetadata};
use crate::runtime::{
    ChatApprovalDecision, ChatProviderError, ChatProviderTurnRequest, HarnessProvider,
};

use super::super::{RemoteHostHarnessProvider, RemoteHostProviderConfig};
use super::fixture::StaticCardBridge;

#[tokio::test]
async fn remote_turn_suspends_rpc_timeout_during_approval_and_still_times_out_on_hang() {
    let registry = HostRegistry::new();
    let org_id = OrgId::new("org_test_remote_pause").unwrap();
    let host_id = HostId::new("host_test_pause").unwrap();
    let now = Utc::now();
    let mut registered = registry.register_connection(
        host_id.clone(),
        LiveHostMetadata {
            org_id: org_id.clone(),
            hostname: Some("worker-pause".to_string()),
            os: Some("linux".to_string()),
            arch: Some("x86_64".to_string()),
            daemon_version: Some("0.1.0".to_string()),
            installed_runtimes: InstalledRuntimesSummary::default(),
            supports_native_compact_rpc: Some(true),
            connected_at: now,
            last_seen_at: now,
        },
    );
    let conn_id = registered.connection_id;

    let provider = RemoteHostHarnessProvider::new(
        RemoteHostProviderConfig {
            host_id: host_id.clone(),
            host_name: "Worker Pause".to_string(),
            agent_id: AgentId::new("agent_worker_pause").unwrap(),
            runtime_kind: RuntimeKind::Codex,
            mode: "managed_local".to_string(),
            binary_path: None,
            ws_url: None,
            api_base_url: None,
            api_secret: None,
        },
        registry.clone(),
    )
    .with_rpc_timeout_grace(Duration::from_millis(60));

    // Part A: Remote turn waiting on approval well past `req.timeout + rpc_timeout_grace`
    // (120ms + 60ms = 180ms vs 350ms wait) must NOT time out the RPC and must succeed once
    // the owner approves.
    let bridge = Arc::new(StaticCardBridge::new("dec_remote_pause_1"));
    let session_id = ChatSessionId::new("cses_remote_pause").unwrap();
    let turn_id = ChatTurnId::new("cturn_remote_pause_1").unwrap();
    let agent_id = AgentId::new("agent_remote_pause").unwrap();
    let (event_tx, _event_rx) = mpsc::channel(16);

    let turn_req = ChatProviderTurnRequest {
        org_id: org_id.clone(),
        session_id: session_id.clone(),
        turn_id: turn_id.clone(),
        turn_seq: 1,
        agent_id: agent_id.clone(),
        agent_name: "Worker Agent".to_string(),
        agent_role: "Engineer".to_string(),
        model: None,
        profile: None,
        prompt: "needs approval".to_string(),
        workspace_context: String::new(),
        history: Vec::new(),
        effective_autonomy: ChatAutonomyMode::ApprovalRequired,
        working_directory: None,
        repository: None,
        base_ref: None,
        existing_handle: None,
        mcp_bridge: None,
        timeout: Duration::from_millis(120),
        approval_bridge: Some(bridge.clone()),
        approval_timeout: None,
    };

    let provider_a = provider.clone();
    let run_handle = tokio::spawn(async move { provider_a.run_turn(turn_req, event_tx).await });

    let rpc_req_id =
        match tokio::time::timeout(Duration::from_secs(2), registered.outbound_rx.recv())
            .await
            .expect("expected TurnStart frame")
            .expect("outbound channel open")
        {
            TunnelFrame::RpcRequest {
                request_id,
                payload: HostRpcRequest::TurnStart { req },
            } => {
                assert!(
                    req.approval_timeout_ms.is_none(),
                    "approval_timeout: None must serialize as approval_timeout_ms: None"
                );
                request_id
            }
            other => panic!("expected TurnStart RpcRequest, got {other:?}"),
        };

    // Remote host requests approval shortly after turn start.
    tokio::time::sleep(Duration::from_millis(30)).await;
    registry
        .handle_inbound_frame(
            &host_id,
            conn_id,
            TunnelFrame::TurnApprovalRequest {
                turn_id: turn_id.clone(),
                approval_id: "happr_pause_1".to_string(),
                action: ActionType::RunTests,
                summary: "Run command".to_string(),
                repository: None,
            },
        )
        .await;

    match tokio::time::timeout(Duration::from_secs(2), registered.outbound_rx.recv())
        .await
        .expect("expected TurnApprovalRegistered")
        .expect("outbound channel open")
    {
        TunnelFrame::TurnApprovalRegistered { approval_id, .. } => {
            assert_eq!(approval_id, "happr_pause_1");
        }
        other => panic!("expected TurnApprovalRegistered, got {other:?}"),
    }

    // Wait well past `req.timeout + rpc_timeout_grace` (180ms) while approval is in flight.
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert!(
        !run_handle.is_finished(),
        "remote turn RPC must stay alive while owner approval is pending"
    );

    // Owner approves -> server sends TurnApprovalResponse -> remote completes turn.
    let tx = bridge.decision_tx.lock().unwrap().take().unwrap();
    let _ = tx.send(ChatApprovalDecision::Approved {
        decision_card_id: bridge.card_id.clone(),
        resolution: "approved".to_string(),
    });

    match tokio::time::timeout(Duration::from_secs(2), registered.outbound_rx.recv())
        .await
        .expect("expected TurnApprovalResponse")
        .expect("outbound channel open")
    {
        TunnelFrame::TurnApprovalResponse {
            approval_id,
            approved,
            ..
        } => {
            assert_eq!(approval_id, "happr_pause_1");
            assert!(approved);
        }
        other => panic!("expected TurnApprovalResponse, got {other:?}"),
    }

    registry
        .handle_inbound_frame(
            &host_id,
            conn_id,
            TunnelFrame::RpcResponse {
                request_id: rpc_req_id,
                result: HostRpcResult::Ok {
                    payload: HostRpcResponse::TurnCompleted {
                        output: RemoteTurnOutput {
                            final_text: Some("remote turn succeeded after approval".to_string()),
                            model: None,
                            new_handle: None,
                            interrupted: false,
                        },
                    },
                },
            },
        )
        .await;

    let out = run_handle
        .await
        .unwrap()
        .expect("remote turn must succeed after paused approval resolves");
    assert_eq!(
        out.final_text.as_deref(),
        Some("remote turn succeeded after approval")
    );

    // Part B: Execution hang with ZERO pending approvals must still time out cleanly at
    // `req.timeout + rpc_timeout_grace`.
    let hang_turn_id = ChatTurnId::new("cturn_remote_hang_2").unwrap();
    let (hang_ev_tx, _hang_ev_rx) = mpsc::channel(16);
    let hang_req = ChatProviderTurnRequest {
        org_id,
        session_id,
        turn_id: hang_turn_id,
        turn_seq: 2,
        agent_id,
        agent_name: "Worker Agent".to_string(),
        agent_role: "Engineer".to_string(),
        model: None,
        profile: None,
        prompt: "hang forever".to_string(),
        workspace_context: String::new(),
        history: Vec::new(),
        effective_autonomy: ChatAutonomyMode::ApprovalRequired,
        working_directory: None,
        repository: None,
        base_ref: None,
        existing_handle: None,
        mcp_bridge: None,
        timeout: Duration::from_millis(120),
        approval_bridge: Some(bridge),
        approval_timeout: None,
    };
    let started = tokio::time::Instant::now();
    let hang_err = provider
        .run_turn(hang_req, hang_ev_tx)
        .await
        .expect_err("remote execution hang with 0 pending approvals must time out");
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "hang timeout must fire promptly around req.timeout + grace"
    );
    assert!(
        matches!(
            hang_err,
            ChatProviderError::Unavailable {
                retryable: true,
                ..
            }
        ),
        "unexpected hang error: {hang_err:?}"
    );
}
