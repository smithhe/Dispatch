use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use dispatch_core::{
    ActionType, AgentId, ChatAutonomyMode, ChatSessionId, ChatTurnId, DecisionCardId, HostId,
    OrgId, RuntimeKind,
};
use tokio::sync::{Notify, mpsc, oneshot};

use crate::hosts::protocol::{
    HostRpcResponse, HostRpcResult, InstalledRuntimesSummary, RemoteCancelApprovalOutcome,
    RemoteTurnOutput, TunnelFrame,
};
use crate::hosts::registry::{HostRegistry, LiveHostMetadata};
use crate::runtime::{
    CancelApprovalOutcome, ChatApprovalBridge, ChatApprovalDecision, ChatApprovalRequest,
    ChatProviderTurnRequest, HarnessProvider, PendingChatApproval,
};

use super::super::{RemoteHostHarnessProvider, RemoteHostProviderConfig};

#[tokio::test]
async fn remote_timed_out_cancel_invokes_on_approval_wait_finished_only_on_timed_out() {
    struct CancelWaitFinishedBridge {
        next_card: AtomicUsize,
        finished_calls: Arc<AtomicUsize>,
        gate_request: Arc<AtomicBool>,
        request_entered: Arc<Notify>,
        request_release: Arc<Notify>,
        live_txs: StdMutex<Vec<oneshot::Sender<ChatApprovalDecision>>>,
    }

    #[async_trait]
    impl ChatApprovalBridge for CancelWaitFinishedBridge {
        async fn request_approval(&self, _req: ChatApprovalRequest) -> Option<PendingChatApproval> {
            let idx = self.next_card.fetch_add(1, Ordering::SeqCst) + 1;
            if self.gate_request.load(Ordering::SeqCst) {
                self.request_entered.notify_one();
                self.request_release.notified().await;
            }
            let (tx, rx) = oneshot::channel();
            self.live_txs.lock().unwrap().push(tx);
            Some(PendingChatApproval::new(
                DecisionCardId::new(format!("dec_cancel_wait_finished_{idx}")).unwrap(),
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
            CancelApprovalOutcome::Cancelled
        }

        async fn on_approval_wait_finished(&self) -> bool {
            self.finished_calls.fetch_add(1, Ordering::SeqCst);
            true
        }
    }

    let registry = HostRegistry::new();
    let org_id = OrgId::new("org_test_timed_out_finished").unwrap();
    let host_id = HostId::new("host_test_timed_out_finished").unwrap();
    let now = Utc::now();
    let mut registered = registry.register_connection(
        host_id.clone(),
        LiveHostMetadata {
            org_id: org_id.clone(),
            hostname: Some("worker-timeout-finished".to_string()),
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
            host_name: "Worker Timeout Finished".to_string(),
            agent_id: AgentId::new("agent_worker_timeout_finished").unwrap(),
            runtime_kind: RuntimeKind::Codex,
            mode: "managed_local".to_string(),
            binary_path: None,
            ws_url: None,
            api_base_url: None,
            api_secret: None,
        },
        registry.clone(),
    );

    let bridge = Arc::new(CancelWaitFinishedBridge {
        next_card: AtomicUsize::new(0),
        finished_calls: Arc::new(AtomicUsize::new(0)),
        gate_request: Arc::new(AtomicBool::new(false)),
        request_entered: Arc::new(Notify::new()),
        request_release: Arc::new(Notify::new()),
        live_txs: StdMutex::new(Vec::new()),
    });
    let session_id = ChatSessionId::new("cses_timed_out_finished").unwrap();
    let turn_id = ChatTurnId::new("cturn_timed_out_finished").unwrap();
    let agent_id = AgentId::new("agent_timed_out_finished").unwrap();
    let (event_tx, _event_rx) = mpsc::channel(16);

    let turn_req = ChatProviderTurnRequest {
        org_id,
        session_id,
        turn_id: turn_id.clone(),
        turn_seq: 1,
        agent_id,
        agent_name: "Worker Agent".to_string(),
        agent_role: "Engineer".to_string(),
        model: None,
        profile: None,
        prompt: "timed out cancel resume check".to_string(),
        workspace_context: String::new(),
        history: Vec::new(),
        effective_autonomy: ChatAutonomyMode::ApprovalRequired,
        working_directory: None,
        repository: None,
        base_ref: None,
        existing_handle: None,
        mcp_bridge: None,
        timeout: Duration::from_secs(10),
        approval_bridge: Some(bridge.clone()),
        approval_timeout: Some(Duration::from_secs(5)),
    };

    let run_handle = tokio::spawn(async move { provider.run_turn(turn_req, event_tx).await });

    let rpc_req_id =
        match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
            .await
            .expect("expected TurnStart")
            .expect("outbound open")
        {
            TunnelFrame::RpcRequest { request_id, .. } => request_id,
            other => panic!("expected RpcRequest, got {other:?}"),
        };

    // 1. `cancel_rx` branch with `resolution == "timed_out"` and `winning_decision == None`
    //    MUST invoke `on_approval_wait_finished()`.
    registry
        .handle_inbound_frame(
            &host_id,
            conn_id,
            TunnelFrame::TurnApprovalRequest {
                turn_id: turn_id.clone(),
                approval_id: "happr_rx_timed_out".to_string(),
                action: ActionType::RunTests,
                summary: "Run tests".to_string(),
                repository: None,
            },
        )
        .await;
    let card1 = match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
        .await
        .expect("expected TurnApprovalRegistered")
        .expect("outbound open")
    {
        TunnelFrame::TurnApprovalRegistered {
            approval_id,
            decision_card_id,
        } => {
            assert_eq!(approval_id, "happr_rx_timed_out");
            decision_card_id.unwrap()
        }
        other => panic!("expected TurnApprovalRegistered, got {other:?}"),
    };
    registry
        .handle_inbound_frame(
            &host_id,
            conn_id,
            TunnelFrame::TurnApprovalCancel {
                approval_id: "happr_rx_timed_out".to_string(),
                decision_card_id: Some(card1),
                resolution: "timed_out".to_string(),
                reason: "approval timed out".to_string(),
            },
        )
        .await;
    match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
        .await
        .expect("expected TurnApprovalCancelAck")
        .expect("outbound open")
    {
        TunnelFrame::TurnApprovalCancelAck {
            approval_id,
            outcome,
        } => {
            assert_eq!(approval_id, "happr_rx_timed_out");
            assert_eq!(outcome, RemoteCancelApprovalOutcome::Cancelled);
        }
        other => panic!("expected TurnApprovalCancelAck, got {other:?}"),
    }
    assert_eq!(
        bridge.finished_calls.load(Ordering::SeqCst),
        1,
        "cancel_rx timed_out with winning_decision == None must invoke on_approval_wait_finished"
    );

    // 2. `cancel_rx` branch with `resolution == "cancelled"` and `winning_decision == None`
    //    MUST NOT invoke `on_approval_wait_finished()`.
    registry
        .handle_inbound_frame(
            &host_id,
            conn_id,
            TunnelFrame::TurnApprovalRequest {
                turn_id: turn_id.clone(),
                approval_id: "happr_rx_cancelled".to_string(),
                action: ActionType::RunTests,
                summary: "Run tests 2".to_string(),
                repository: None,
            },
        )
        .await;
    let card2 = match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
        .await
        .expect("expected TurnApprovalRegistered")
        .expect("outbound open")
    {
        TunnelFrame::TurnApprovalRegistered {
            approval_id,
            decision_card_id,
        } => {
            assert_eq!(approval_id, "happr_rx_cancelled");
            decision_card_id.unwrap()
        }
        other => panic!("expected TurnApprovalRegistered, got {other:?}"),
    };
    registry
        .handle_inbound_frame(
            &host_id,
            conn_id,
            TunnelFrame::TurnApprovalCancel {
                approval_id: "happr_rx_cancelled".to_string(),
                decision_card_id: Some(card2),
                resolution: "cancelled".to_string(),
                reason: "turn interrupted".to_string(),
            },
        )
        .await;
    match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
        .await
        .expect("expected TurnApprovalCancelAck")
        .expect("outbound open")
    {
        TunnelFrame::TurnApprovalCancelAck {
            approval_id,
            outcome,
        } => {
            assert_eq!(approval_id, "happr_rx_cancelled");
            assert_eq!(outcome, RemoteCancelApprovalOutcome::Cancelled);
        }
        other => panic!("expected TurnApprovalCancelAck, got {other:?}"),
    }
    assert_eq!(
        bridge.finished_calls.load(Ordering::SeqCst),
        1,
        "cancel_rx cancelled must NOT invoke on_approval_wait_finished"
    );

    // 3. `early_abort` branch (cancel arrives before `request_approval` finishes) with
    //    `resolution == "timed_out"` MUST invoke `on_approval_wait_finished()`.
    bridge.gate_request.store(true, Ordering::SeqCst);
    registry
        .handle_inbound_frame(
            &host_id,
            conn_id,
            TunnelFrame::TurnApprovalRequest {
                turn_id: turn_id.clone(),
                approval_id: "happr_early_timed_out".to_string(),
                action: ActionType::RunTests,
                summary: "Run tests early timeout".to_string(),
                repository: None,
            },
        )
        .await;
    tokio::time::timeout(Duration::from_secs(3), bridge.request_entered.notified())
        .await
        .expect("request_approval entered");
    registry
        .handle_inbound_frame(
            &host_id,
            conn_id,
            TunnelFrame::TurnApprovalCancel {
                approval_id: "happr_early_timed_out".to_string(),
                decision_card_id: None,
                resolution: "timed_out".to_string(),
                reason: "approval timed out early".to_string(),
            },
        )
        .await;
    // Let the approval coordinator loop process the inbound Cancel and stash it in
    // `cancelled_ids` before releasing `request_approval`.
    tokio::time::sleep(Duration::from_millis(20)).await;
    bridge.request_release.notify_one();

    match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
        .await
        .expect("expected TurnApprovalRegistered")
        .expect("outbound open")
    {
        TunnelFrame::TurnApprovalRegistered { approval_id, .. } => {
            assert_eq!(approval_id, "happr_early_timed_out");
        }
        other => panic!("expected TurnApprovalRegistered, got {other:?}"),
    }
    match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
        .await
        .expect("expected TurnApprovalCancelAck")
        .expect("outbound open")
    {
        TunnelFrame::TurnApprovalCancelAck {
            approval_id,
            outcome,
        } => {
            assert_eq!(approval_id, "happr_early_timed_out");
            assert_eq!(outcome, RemoteCancelApprovalOutcome::Cancelled);
        }
        other => panic!("expected TurnApprovalCancelAck, got {other:?}"),
    }
    assert_eq!(
        bridge.finished_calls.load(Ordering::SeqCst),
        2,
        "early_abort timed_out with winning_decision == None must invoke on_approval_wait_finished"
    );

    // 4. `early_abort` branch with `resolution == "cancelled"` MUST NOT invoke
    //    `on_approval_wait_finished()`.
    registry
        .handle_inbound_frame(
            &host_id,
            conn_id,
            TunnelFrame::TurnApprovalRequest {
                turn_id: turn_id.clone(),
                approval_id: "happr_early_cancelled".to_string(),
                action: ActionType::RunTests,
                summary: "Run tests early cancel".to_string(),
                repository: None,
            },
        )
        .await;
    tokio::time::timeout(Duration::from_secs(3), bridge.request_entered.notified())
        .await
        .expect("request_approval entered");
    registry
        .handle_inbound_frame(
            &host_id,
            conn_id,
            TunnelFrame::TurnApprovalCancel {
                approval_id: "happr_early_cancelled".to_string(),
                decision_card_id: None,
                resolution: "cancelled".to_string(),
                reason: "turn interrupted early".to_string(),
            },
        )
        .await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    bridge.request_release.notify_one();

    match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
        .await
        .expect("expected TurnApprovalRegistered")
        .expect("outbound open")
    {
        TunnelFrame::TurnApprovalRegistered { approval_id, .. } => {
            assert_eq!(approval_id, "happr_early_cancelled");
        }
        other => panic!("expected TurnApprovalRegistered, got {other:?}"),
    }
    match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
        .await
        .expect("expected TurnApprovalCancelAck")
        .expect("outbound open")
    {
        TunnelFrame::TurnApprovalCancelAck {
            approval_id,
            outcome,
        } => {
            assert_eq!(approval_id, "happr_early_cancelled");
            assert_eq!(outcome, RemoteCancelApprovalOutcome::Cancelled);
        }
        other => panic!("expected TurnApprovalCancelAck, got {other:?}"),
    }
    assert_eq!(
        bridge.finished_calls.load(Ordering::SeqCst),
        2,
        "early_abort cancelled must NOT invoke on_approval_wait_finished"
    );

    registry
        .handle_inbound_frame(
            &host_id,
            conn_id,
            TunnelFrame::RpcResponse {
                request_id: rpc_req_id,
                result: HostRpcResult::Ok {
                    payload: HostRpcResponse::TurnCompleted {
                        output: RemoteTurnOutput {
                            new_handle: None,
                            final_text: Some("timed out finished ok".to_string()),
                            model: None,
                            interrupted: false,
                        },
                    },
                },
            },
        )
        .await;
    let out = run_handle.await.unwrap().expect("turn should complete");
    assert_eq!(out.final_text.as_deref(), Some("timed out finished ok"));
}
