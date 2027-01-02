use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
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

use super::super::{RemoteHostHarnessProvider, RemoteHostProviderConfig};

#[tokio::test]
async fn remote_approval_calls_on_approval_wait_finished_and_downgrades_on_lease_loss() {
    struct ResumeCheckBridge {
        card_id: DecisionCardId,
        decision_tx: Arc<StdMutex<Option<oneshot::Sender<ChatApprovalDecision>>>>,
        can_resume: Arc<AtomicBool>,
        finished_calls: Arc<AtomicUsize>,
    }

    impl ResumeCheckBridge {
        fn new(card: &str, can_resume: bool) -> Self {
            Self {
                card_id: DecisionCardId::new(card).unwrap(),
                decision_tx: Arc::new(StdMutex::new(None)),
                can_resume: Arc::new(AtomicBool::new(can_resume)),
                finished_calls: Arc::new(AtomicUsize::new(0)),
            }
        }
    }

    #[async_trait]
    impl ChatApprovalBridge for ResumeCheckBridge {
        async fn request_approval(&self, _req: ChatApprovalRequest) -> Option<PendingChatApproval> {
            let (tx, rx) = oneshot::channel();
            *self.decision_tx.lock().unwrap() = Some(tx);
            Some(PendingChatApproval::new(self.card_id.clone(), rx, || true))
        }

        async fn on_approval_wait_finished(&self) -> bool {
            self.finished_calls.fetch_add(1, Ordering::SeqCst);
            self.can_resume.load(Ordering::SeqCst)
        }
    }

    let registry = HostRegistry::new();
    let org_id = OrgId::new("org_test_resume_check").unwrap();
    let host_id = HostId::new("host_test_resume_check").unwrap();
    let now = Utc::now();
    let mut registered = registry.register_connection(
        host_id.clone(),
        LiveHostMetadata {
            org_id: org_id.clone(),
            hostname: Some("worker-resume".to_string()),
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
            host_name: "Worker Resume".to_string(),
            agent_id: AgentId::new("agent_worker_resume").unwrap(),
            runtime_kind: RuntimeKind::Codex,
            mode: "managed_local".to_string(),
            binary_path: None,
            ws_url: None,
            api_base_url: None,
            api_secret: None,
        },
        registry.clone(),
    );

    let bridge = Arc::new(ResumeCheckBridge::new("dec_remote_resume_1", true));
    let session_id = ChatSessionId::new("cses_remote_resume").unwrap();
    let turn_id = ChatTurnId::new("cturn_remote_resume_1").unwrap();
    let agent_id = AgentId::new("agent_remote_resume").unwrap();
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
        prompt: "approval resume checks".to_string(),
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

    // Case 1: Approved decision with `on_approval_wait_finished() == true` forwards approval
    // AFTER invoking `on_approval_wait_finished()`.
    registry
        .handle_inbound_frame(
            &host_id,
            conn_id,
            TunnelFrame::TurnApprovalRequest {
                turn_id: turn_id.clone(),
                approval_id: "happr_resume_ok".to_string(),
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
            assert_eq!(approval_id, "happr_resume_ok");
        }
        other => panic!("expected TurnApprovalRegistered, got {other:?}"),
    }
    assert_eq!(bridge.finished_calls.load(Ordering::SeqCst), 0);

    let tx = bridge.decision_tx.lock().unwrap().take().unwrap();
    let _ = tx.send(ChatApprovalDecision::Approved {
        decision_card_id: bridge.card_id.clone(),
        resolution: "approved".to_string(),
    });
    match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
        .await
        .expect("expected TurnApprovalResponse")
        .expect("outbound open")
    {
        TunnelFrame::TurnApprovalResponse {
            approval_id,
            approved,
            decision_card_id,
            resolution,
            reason,
        } => {
            assert_eq!(approval_id, "happr_resume_ok");
            assert!(approved);
            assert_eq!(decision_card_id, Some(bridge.card_id.clone()));
            assert_eq!(resolution, "approved");
            assert!(reason.is_none());
        }
        other => panic!("expected TurnApprovalResponse, got {other:?}"),
    }
    assert_eq!(
        bridge.finished_calls.load(Ordering::SeqCst),
        1,
        "on_approval_wait_finished must run before forwarding Approved decision"
    );

    // Case 2: Rejected decision STILL calls `on_approval_wait_finished()` so worker tokens
    // are renewed before resuming.
    registry
        .handle_inbound_frame(
            &host_id,
            conn_id,
            TunnelFrame::TurnApprovalRequest {
                turn_id: turn_id.clone(),
                approval_id: "happr_resume_reject".to_string(),
                action: ActionType::RunTests,
                summary: "Run tests again".to_string(),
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
            assert_eq!(approval_id, "happr_resume_reject");
        }
        other => panic!("expected TurnApprovalRegistered, got {other:?}"),
    }
    let tx = bridge.decision_tx.lock().unwrap().take().unwrap();
    let _ = tx.send(ChatApprovalDecision::Rejected {
        decision_card_id: Some(bridge.card_id.clone()),
        resolution: "rejected".to_string(),
        reason: Some("owner declined".to_string()),
    });
    match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
        .await
        .expect("expected TurnApprovalResponse")
        .expect("outbound open")
    {
        TunnelFrame::TurnApprovalResponse {
            approval_id,
            approved,
            decision_card_id,
            resolution,
            reason,
        } => {
            assert_eq!(approval_id, "happr_resume_reject");
            assert!(!approved);
            assert_eq!(decision_card_id, Some(bridge.card_id.clone()));
            assert_eq!(resolution, "rejected");
            assert_eq!(reason.as_deref(), Some("owner declined"));
        }
        other => panic!("expected TurnApprovalResponse, got {other:?}"),
    }
    assert_eq!(
        bridge.finished_calls.load(Ordering::SeqCst),
        2,
        "on_approval_wait_finished must also run before forwarding Rejected decision"
    );

    // Case 3: Approved decision when `on_approval_wait_finished() == false` MUST downgrade
    // the outgoing `TurnApprovalResponse` to `approved: false, resolution: "cancelled"`.
    bridge.can_resume.store(false, Ordering::SeqCst);
    registry
        .handle_inbound_frame(
            &host_id,
            conn_id,
            TunnelFrame::TurnApprovalRequest {
                turn_id: turn_id.clone(),
                approval_id: "happr_resume_lease_lost".to_string(),
                action: ActionType::RunTests,
                summary: "Run command after lease loss".to_string(),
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
            assert_eq!(approval_id, "happr_resume_lease_lost");
        }
        other => panic!("expected TurnApprovalRegistered, got {other:?}"),
    }
    let tx = bridge.decision_tx.lock().unwrap().take().unwrap();
    let _ = tx.send(ChatApprovalDecision::Approved {
        decision_card_id: bridge.card_id.clone(),
        resolution: "approved".to_string(),
    });
    match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
        .await
        .expect("expected downgraded TurnApprovalResponse")
        .expect("outbound open")
    {
        TunnelFrame::TurnApprovalResponse {
            approval_id,
            approved,
            decision_card_id,
            resolution,
            reason,
        } => {
            assert_eq!(approval_id, "happr_resume_lease_lost");
            assert!(
                !approved,
                "Approved decision must be downgraded when on_approval_wait_finished returns false"
            );
            assert_eq!(decision_card_id, Some(bridge.card_id.clone()));
            assert_eq!(resolution, "cancelled");
            assert_eq!(
                reason.as_deref(),
                Some("Turn lease lost when resuming after approval")
            );
        }
        other => panic!("expected downgraded TurnApprovalResponse, got {other:?}"),
    }
    assert_eq!(bridge.finished_calls.load(Ordering::SeqCst), 3);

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
}

#[tokio::test]
async fn remote_post_cancel_winning_approval_downgrades_when_lease_lost() {
    struct PostCancelLeaseLostBridge {
        card_id: DecisionCardId,
        decision_tx: Arc<StdMutex<Option<oneshot::Sender<ChatApprovalDecision>>>>,
        finished_calls: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl ChatApprovalBridge for PostCancelLeaseLostBridge {
        async fn request_approval(&self, _req: ChatApprovalRequest) -> Option<PendingChatApproval> {
            let (tx, rx) = oneshot::channel();
            *self.decision_tx.lock().unwrap() = Some(tx);
            let tx_slot = Arc::clone(&self.decision_tx);
            Some(PendingChatApproval::new(
                self.card_id.clone(),
                rx,
                move || tx_slot.lock().unwrap().take().is_some(),
            ))
        }

        async fn cancel_approval(
            &self,
            card_id: &DecisionCardId,
            _resolution: &str,
            _reason: &str,
        ) -> CancelApprovalOutcome {
            let tx = self.decision_tx.lock().unwrap().take().unwrap();
            let card = card_id.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(10)).await;
                let _ = tx.send(ChatApprovalDecision::Approved {
                    decision_card_id: card,
                    resolution: "approved by owner".to_string(),
                });
            });
            CancelApprovalOutcome::AlreadyResolved
        }

        async fn on_approval_wait_finished(&self) -> bool {
            self.finished_calls.fetch_add(1, Ordering::SeqCst);
            false
        }
    }

    let registry = HostRegistry::new();
    let org_id = OrgId::new("org_test_cas_lease_lost").unwrap();
    let host_id = HostId::new("host_test_cas_lease_lost").unwrap();
    let now = Utc::now();
    let mut registered = registry.register_connection(
        host_id.clone(),
        LiveHostMetadata {
            org_id: org_id.clone(),
            hostname: Some("worker-cas-lost".to_string()),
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
            host_name: "Worker CAS Lost".to_string(),
            agent_id: AgentId::new("agent_worker_cas_lost").unwrap(),
            runtime_kind: RuntimeKind::Codex,
            mode: "managed_local".to_string(),
            binary_path: None,
            ws_url: None,
            api_base_url: None,
            api_secret: None,
        },
        registry.clone(),
    );

    let bridge = Arc::new(PostCancelLeaseLostBridge {
        card_id: DecisionCardId::new("dec_cas_lease_lost_1").unwrap(),
        decision_tx: Arc::new(StdMutex::new(None)),
        finished_calls: Arc::new(AtomicUsize::new(0)),
    });
    let session_id = ChatSessionId::new("cses_cas_lease_lost").unwrap();
    let turn_id = ChatTurnId::new("cturn_cas_lease_lost").unwrap();
    let agent_id = AgentId::new("agent_cas_lease_lost").unwrap();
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
        prompt: "cas lease lost".to_string(),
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

    registry
        .handle_inbound_frame(
            &host_id,
            conn_id,
            TunnelFrame::TurnApprovalRequest {
                turn_id: turn_id.clone(),
                approval_id: "happr_cas_lost".to_string(),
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
            assert_eq!(approval_id, "happr_cas_lost");
        }
        other => panic!("expected TurnApprovalRegistered, got {other:?}"),
    }

    registry
        .handle_inbound_frame(
            &host_id,
            conn_id,
            TunnelFrame::TurnApprovalCancel {
                approval_id: "happr_cas_lost".to_string(),
                decision_card_id: Some(bridge.card_id.clone()),
                resolution: "timed_out".to_string(),
                reason: "timed out".to_string(),
            },
        )
        .await;

    match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
        .await
        .expect("expected downgraded TurnApprovalResponse first")
        .expect("outbound open")
    {
        TunnelFrame::TurnApprovalResponse {
            approval_id,
            approved,
            decision_card_id,
            resolution,
            reason,
        } => {
            assert_eq!(approval_id, "happr_cas_lost");
            assert!(!approved);
            assert_eq!(decision_card_id, Some(bridge.card_id.clone()));
            assert_eq!(resolution, "cancelled");
            assert_eq!(
                reason.as_deref(),
                Some("Turn lease lost when resuming after approval")
            );
        }
        other => panic!("expected TurnApprovalResponse first, got {other:?}"),
    }
    assert_eq!(bridge.finished_calls.load(Ordering::SeqCst), 1);

    match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
        .await
        .expect("expected TurnApprovalCancelAck second")
        .expect("outbound open")
    {
        TunnelFrame::TurnApprovalCancelAck {
            approval_id,
            outcome,
        } => {
            assert_eq!(approval_id, "happr_cas_lost");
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
                            final_text: Some("cas lost done".to_string()),
                            model: None,
                            interrupted: false,
                        },
                    },
                },
            },
        )
        .await;
    let out = run_handle.await.unwrap().expect("turn should complete");
    assert_eq!(out.final_text.as_deref(), Some("cas lost done"));
}
