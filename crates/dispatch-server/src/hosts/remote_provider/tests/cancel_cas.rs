use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use dispatch_core::{
    ActionType, AgentId, ChatAutonomyMode, ChatSessionId, ChatTurnId, DecisionCardId, HostId,
    OrgId, RuntimeKind,
};
use tokio::sync::{mpsc, oneshot};

use crate::hosts::protocol::{
    HostRpcResponse, HostRpcResult, InstalledRuntimesSummary, RemoteCancelApprovalOutcome,
    RemoteTurnOutput, TunnelFrame,
};
use crate::hosts::registry::{HostRegistry, LiveHostMetadata};
use crate::runtime::{
    CancelApprovalOutcome, ChatApprovalBridge, ChatApprovalDecision, ChatApprovalRequest,
    ChatProviderTurnRequest, HarnessProvider, PendingChatApproval,
};

use super::super::approvals::{
    cancel_pending_approval_with_cas, cancel_pending_approval_with_cas_timeout,
};
use super::super::{RemoteHostHarnessProvider, RemoteHostProviderConfig};
use super::fixture::StaticCardBridge;

#[tokio::test]
async fn cancel_fallback_by_decision_card_id_echoes_incoming_approval_id_in_ack() {
    let registry = HostRegistry::new();
    let org_id = OrgId::new("org_test_remote_cancel").unwrap();
    let host_id = HostId::new("host_test_cancel").unwrap();
    let now = Utc::now();
    let mut registered = registry.register_connection(
        host_id.clone(),
        LiveHostMetadata {
            org_id: org_id.clone(),
            hostname: Some("worker".to_string()),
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
            host_name: "Worker".to_string(),
            agent_id: AgentId::new("agent_worker_test").unwrap(),
            runtime_kind: RuntimeKind::Codex,
            mode: "managed_local".to_string(),
            binary_path: None,
            ws_url: None,
            api_base_url: None,
            api_secret: None,
        },
        registry.clone(),
    );

    let bridge = Arc::new(StaticCardBridge::new("dec_fallback_42"));
    let session_id = ChatSessionId::new("cses_cancel_test").unwrap();
    let turn_id = ChatTurnId::new("cturn_cancel_test").unwrap();
    let agent_id = AgentId::new("agent_cancel_test").unwrap();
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
        prompt: "hello".to_string(),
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

    // Wait for outbound TurnStart RPC request.
    let rpc_req_id =
        match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
            .await
            .expect("expected TurnStart frame")
            .expect("outbound channel open")
        {
            TunnelFrame::RpcRequest { request_id, .. } => request_id,
            other => panic!("expected RpcRequest, got {other:?}"),
        };

    // Duplicate deliveries before registration must share the original
    // waiter. A second registration would displace it and break cancel.
    for _ in 0..2 {
        registry
            .handle_inbound_frame(
                &host_id,
                conn_id,
                TunnelFrame::TurnApprovalRequest {
                    turn_id: turn_id.clone(),
                    approval_id: "happr_orig".to_string(),
                    action: ActionType::RunTests,
                    summary: "Run command".to_string(),
                    repository: None,
                },
            )
            .await;
    }

    // Server registers DecisionCard and sends TurnApprovalRegistered.
    match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
        .await
        .expect("expected TurnApprovalRegistered")
        .expect("outbound channel open")
    {
        TunnelFrame::TurnApprovalRegistered {
            approval_id,
            decision_card_id,
        } => {
            assert_eq!(approval_id, "happr_orig");
            assert_eq!(
                decision_card_id.as_ref().map(|c| c.as_str()),
                Some("dec_fallback_42")
            );
        }
        other => panic!("expected TurnApprovalRegistered, got {other:?}"),
    }

    // Remote host sends Cancel using `decision_card_id` fallback (incoming `approval_id`
    // differs from `"happr_orig"`). Server MUST echo the incoming `approval_id` in the ACK.
    registry
        .handle_inbound_frame(
            &host_id,
            conn_id,
            TunnelFrame::TurnApprovalCancel {
                approval_id: "dec_fallback_42".to_string(),
                decision_card_id: Some(DecisionCardId::new("dec_fallback_42").unwrap()),
                resolution: "timed_out".to_string(),
                reason: "approval timed out".to_string(),
            },
        )
        .await;

    match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
        .await
        .expect("expected TurnApprovalCancelAck")
        .expect("outbound channel open")
    {
        TunnelFrame::TurnApprovalCancelAck {
            approval_id,
            outcome,
        } => {
            assert_eq!(
                approval_id, "dec_fallback_42",
                "TurnApprovalCancelAck must echo incoming Cancel approval_id"
            );
            assert_eq!(outcome, RemoteCancelApprovalOutcome::Cancelled);
        }
        other => panic!("expected TurnApprovalCancelAck, got {other:?}"),
    }
    assert_eq!(bridge.cancel_calls.load(Ordering::SeqCst), 1);

    // Complete the TurnStart RPC cleanly so `run_turn` exits.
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
                            final_text: Some("done".to_string()),
                            model: None,
                            interrupted: false,
                        },
                    },
                },
            },
        )
        .await;

    let out = run_handle.await.unwrap().expect("turn should complete");
    assert_eq!(out.final_text.as_deref(), Some("done"));
    assert_eq!(bridge.cancel_calls.load(Ordering::SeqCst), 1);
    assert!(registered.outbound_rx.try_recv().is_err());
}

#[tokio::test]
async fn cancel_calls_bridge_cas_before_taking_waiter_so_owner_wins_decision_is_preserved() {
    struct OwnerWinsCasBridge {
        card_id: DecisionCardId,
        decision_tx: Arc<StdMutex<Option<oneshot::Sender<ChatApprovalDecision>>>>,
        waiter_taken: Arc<AtomicBool>,
    }

    #[async_trait]
    impl ChatApprovalBridge for OwnerWinsCasBridge {
        async fn request_approval(&self, _req: ChatApprovalRequest) -> Option<PendingChatApproval> {
            let (tx, rx) = oneshot::channel();
            *self.decision_tx.lock().unwrap() = Some(tx);
            let tx_slot = Arc::clone(&self.decision_tx);
            let taken_flag = Arc::clone(&self.waiter_taken);
            Some(PendingChatApproval::new(
                self.card_id.clone(),
                rx,
                move || {
                    taken_flag.store(true, Ordering::SeqCst);
                    // Mirrors `EngineChatApprovalBridge`: taking the waiter removes & drops `tx`.
                    tx_slot.lock().unwrap().take().is_some()
                },
            ))
        }

        async fn cancel_approval(
            &self,
            card_id: &DecisionCardId,
            _resolution: &str,
            _reason: &str,
        ) -> CancelApprovalOutcome {
            // Verify `take_waiter()` has NOT been called yet (which would have dropped `tx`).
            assert!(
                !self.waiter_taken.load(Ordering::SeqCst),
                "bridge.cancel_approval must run BEFORE pending.take_waiter()"
            );
            // Simulate `resolve_inbox_card` winning DB CAS and delivering the owner's decision
            // on the waiter channel immediately after DB commit.
            let tx = self
                .decision_tx
                .lock()
                .unwrap()
                .take()
                .expect("waiter tx must still be live until cancel_approval runs");
            let card = card_id.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(20)).await;
                let _ = tx.send(ChatApprovalDecision::Approved {
                    decision_card_id: card,
                    resolution: "approved by owner".to_string(),
                });
            });
            CancelApprovalOutcome::AlreadyResolved
        }
    }

    let registry = HostRegistry::new();
    let org_id = OrgId::new("org_test_owner_cas").unwrap();
    let host_id = HostId::new("host_test_owner_cas").unwrap();
    let now = Utc::now();
    let mut registered = registry.register_connection(
        host_id.clone(),
        LiveHostMetadata {
            org_id: org_id.clone(),
            hostname: Some("worker".to_string()),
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
            host_name: "Worker".to_string(),
            agent_id: AgentId::new("agent_worker_test").unwrap(),
            runtime_kind: RuntimeKind::Codex,
            mode: "managed_local".to_string(),
            binary_path: None,
            ws_url: None,
            api_base_url: None,
            api_secret: None,
        },
        registry.clone(),
    );

    let bridge = Arc::new(OwnerWinsCasBridge {
        card_id: DecisionCardId::new("dec_owner_wins_99").unwrap(),
        decision_tx: Arc::new(StdMutex::new(None)),
        waiter_taken: Arc::new(AtomicBool::new(false)),
    });
    let session_id = ChatSessionId::new("cses_owner_cas").unwrap();
    let turn_id = ChatTurnId::new("cturn_owner_cas").unwrap();
    let agent_id = AgentId::new("agent_owner_cas").unwrap();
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
        prompt: "hello".to_string(),
        workspace_context: String::new(),
        history: Vec::new(),
        effective_autonomy: ChatAutonomyMode::ApprovalRequired,
        working_directory: None,
        repository: None,
        base_ref: None,
        existing_handle: None,
        mcp_bridge: None,
        timeout: Duration::from_secs(10),
        approval_bridge: Some(bridge),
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

    registry
        .handle_inbound_frame(
            &host_id,
            conn_id,
            TunnelFrame::TurnApprovalRequest {
                turn_id: turn_id.clone(),
                approval_id: "happr_cas".to_string(),
                action: ActionType::RunTests,
                summary: "Run tests".to_string(),
                repository: None,
            },
        )
        .await;

    match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
        .await
        .expect("expected TurnApprovalRegistered")
        .expect("outbound open")
    {
        TunnelFrame::TurnApprovalRegistered { approval_id, .. } => {
            assert_eq!(approval_id, "happr_cas");
        }
        other => panic!("expected TurnApprovalRegistered, got {other:?}"),
    }

    // Send Cancel while owner resolution is committing in DB.
    registry
        .handle_inbound_frame(
            &host_id,
            conn_id,
            TunnelFrame::TurnApprovalCancel {
                approval_id: "happr_cas".to_string(),
                decision_card_id: Some(DecisionCardId::new("dec_owner_wins_99").unwrap()),
                resolution: "timed_out".to_string(),
                reason: "timed out".to_string(),
            },
        )
        .await;

    // Strict FIFO ordering: `TurnApprovalResponse` MUST arrive BEFORE `TurnApprovalCancelAck`!
    match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
        .await
        .expect("expected TurnApprovalResponse first")
        .expect("outbound open")
    {
        TunnelFrame::TurnApprovalResponse {
            approval_id,
            approved,
            resolution,
            ..
        } => {
            assert_eq!(approval_id, "happr_cas");
            assert!(approved);
            assert_eq!(resolution, "approved by owner");
        }
        other => panic!("expected TurnApprovalResponse first, got {other:?}"),
    }
    match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
        .await
        .expect("expected TurnApprovalCancelAck second")
        .expect("outbound open")
    {
        TunnelFrame::TurnApprovalCancelAck {
            approval_id,
            outcome,
        } => {
            assert_eq!(approval_id, "happr_cas");
            assert_eq!(outcome, RemoteCancelApprovalOutcome::AlreadyResolved);
        }
        other => panic!("expected TurnApprovalCancelAck second, got {other:?}"),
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
                            new_handle: None,
                            final_text: Some("cas ok".to_string()),
                            model: None,
                            interrupted: false,
                        },
                    },
                },
            },
        )
        .await;
    let out = run_handle.await.unwrap().expect("turn should complete");
    assert_eq!(out.final_text.as_deref(), Some("cas ok"));
}

#[tokio::test]
async fn remote_cancel_non_timed_out_propagates_already_resolved_only_when_owner_claimed_waiter() {
    struct NonTimedOutCancelBridge {
        card_id: DecisionCardId,
        owner_claimed_waiter: bool,
    }

    #[async_trait]
    impl ChatApprovalBridge for NonTimedOutCancelBridge {
        async fn request_approval(&self, _req: ChatApprovalRequest) -> Option<PendingChatApproval> {
            let (_tx, rx) = oneshot::channel();
            let claimed = self.owner_claimed_waiter;
            Some(PendingChatApproval::new(
                self.card_id.clone(),
                rx,
                move || !claimed,
            ))
        }

        async fn cancel_approval(
            &self,
            _decision_card_id: &DecisionCardId,
            _resolution: &str,
            _reason: &str,
        ) -> CancelApprovalOutcome {
            CancelApprovalOutcome::AlreadyResolved
        }
    }

    // Case A: owner genuinely claimed the waiter (`take_waiter() == false`) ->
    // server reports `AlreadyResolved` so `dispatch-host` suppresses duplicate `cancelled`.
    let bridge_claimed = NonTimedOutCancelBridge {
        card_id: DecisionCardId::new("dec_claimed_1").unwrap(),
        owner_claimed_waiter: true,
    };
    let mut pending_claimed = bridge_claimed
        .request_approval(ChatApprovalRequest {
            action: ActionType::RunTests,
            summary: "claimed".to_string(),
            repository: None,
        })
        .await
        .unwrap();
    let (outcome_a, dec_a) = cancel_pending_approval_with_cas(
        &bridge_claimed,
        &mut pending_claimed,
        &bridge_claimed.card_id,
        "cancelled",
        "turn interrupted",
    )
    .await;
    assert_eq!(outcome_a, CancelApprovalOutcome::AlreadyResolved);
    assert!(dec_a.is_none());

    // Case B: DB CAS returned `AlreadyResolved`, but `take_waiter()` stole the waiter (`true`)
    // before `on_decision_card_resolved` ran -> server reports `Cancelled` so `dispatch-host`
    // emits `ApprovalResolved(cancelled)` instead of leaving an orphaned card.
    let bridge_stole = NonTimedOutCancelBridge {
        card_id: DecisionCardId::new("dec_stole_1").unwrap(),
        owner_claimed_waiter: false,
    };
    let mut pending_stole = bridge_stole
        .request_approval(ChatApprovalRequest {
            action: ActionType::RunTests,
            summary: "stole".to_string(),
            repository: None,
        })
        .await
        .unwrap();
    let (outcome_b, dec_b) = cancel_pending_approval_with_cas(
        &bridge_stole,
        &mut pending_stole,
        &bridge_stole.card_id,
        "cancelled",
        "turn interrupted",
    )
    .await;
    assert_eq!(outcome_b, CancelApprovalOutcome::Cancelled);
    assert!(dec_b.is_none());

    // Case C: `timed_out` when DB CAS returns `AlreadyResolved`, drain expires with no
    // delivered decision, and `take_waiter()` steals the waiter (`true`) -> server
    // authoritatively reports `Cancelled` so `dispatch-host` emits `ApprovalResolved(timed_out)`.
    let bridge_timeout_stole = NonTimedOutCancelBridge {
        card_id: DecisionCardId::new("dec_to_stole_1").unwrap(),
        owner_claimed_waiter: false,
    };
    let mut pending_timeout_stole = bridge_timeout_stole
        .request_approval(ChatApprovalRequest {
            action: ActionType::RunTests,
            summary: "timeout stole".to_string(),
            repository: None,
        })
        .await
        .unwrap();
    let (outcome_c, dec_c) = cancel_pending_approval_with_cas_timeout(
        &bridge_timeout_stole,
        &mut pending_timeout_stole,
        &bridge_timeout_stole.card_id,
        "timed_out",
        "approval timed out",
        Duration::from_millis(20),
    )
    .await;
    assert_eq!(outcome_c, CancelApprovalOutcome::Cancelled);
    assert!(dec_c.is_none());

    // Case D: `timed_out` when decision is buffered right as drain finishes (`!stole_waiter`):
    // `try_recv()` rescues the buffered decision and reports `AlreadyResolved` + `Some(dec)`.
    struct LastMomentRescueBridge {
        card_id: DecisionCardId,
    }
    #[async_trait]
    impl ChatApprovalBridge for LastMomentRescueBridge {
        async fn request_approval(&self, _req: ChatApprovalRequest) -> Option<PendingChatApproval> {
            let (tx, rx) = oneshot::channel();
            let card_id = self.card_id.clone();
            let tx_cell = Arc::new(StdMutex::new(Some(tx)));
            let tx_on_take = Arc::clone(&tx_cell);
            Some(PendingChatApproval::new(
                self.card_id.clone(),
                rx,
                move || {
                    // Simulate owner claiming and sending right as timeout expires.
                    if let Some(tx) = tx_on_take.lock().unwrap().take() {
                        let _ = tx.send(ChatApprovalDecision::Approved {
                            decision_card_id: card_id.clone(),
                            resolution: "approved".to_string(),
                        });
                    }
                    false
                },
            ))
        }
        async fn cancel_approval(
            &self,
            _decision_card_id: &DecisionCardId,
            _resolution: &str,
            _reason: &str,
        ) -> CancelApprovalOutcome {
            CancelApprovalOutcome::AlreadyResolved
        }
    }
    let bridge_rescue = LastMomentRescueBridge {
        card_id: DecisionCardId::new("dec_rescue_1").unwrap(),
    };
    let mut pending_rescue = bridge_rescue
        .request_approval(ChatApprovalRequest {
            action: ActionType::RunTests,
            summary: "rescue".to_string(),
            repository: None,
        })
        .await
        .unwrap();
    let (outcome_d, dec_d) = cancel_pending_approval_with_cas_timeout(
        &bridge_rescue,
        &mut pending_rescue,
        &bridge_rescue.card_id,
        "timed_out",
        "approval timed out",
        Duration::from_millis(15),
    )
    .await;
    assert_eq!(outcome_d, CancelApprovalOutcome::AlreadyResolved);
    assert!(
        dec_d
            .as_ref()
            .is_some_and(ChatApprovalDecision::is_approved),
        "try_recv() must rescue last-moment buffered owner decision"
    );
}
