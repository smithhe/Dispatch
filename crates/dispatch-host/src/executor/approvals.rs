//! Tunnel approval requests, responses, registration, and cancellation.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use dispatch_core::{ChatTurnId, DecisionCardId};
use dispatch_server::auth::crypto::generate_public_id;
use dispatch_server::hosts::TunnelFrame;
use dispatch_server::runtime::{
    CancelApprovalOutcome, ChatApprovalBridge, ChatApprovalDecision, ChatApprovalRequest,
    PendingChatApproval,
};
use tokio::sync::{mpsc, oneshot};

use super::state::{
    CardServerClaimedMap, CardToApprovalMap, HostRuntimeExecutor, PendingApprovalMap,
    PendingCancelAckMap, PendingRegistrationMap,
};

const APPROVAL_REGISTER_TIMEOUT: Duration = Duration::from_secs(15);
const APPROVAL_CANCEL_ACK_TIMEOUT: Duration = Duration::from_secs(10);

impl HostRuntimeExecutor {
    /// Delivers a `TurnApprovalResponse` frame received from `dispatch-server` to the waiting turn.
    pub fn deliver_approval_response(
        &self,
        approval_id: &str,
        approved: bool,
        decision_card_id: Option<DecisionCardId>,
        resolution: String,
        reason: Option<String>,
    ) {
        let tx = {
            let mut map = self
                .pending_approvals
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.remove(approval_id)
        };
        if let Some(tx) = tx {
            let decision = if approved {
                if let Some(card_id) = decision_card_id {
                    ChatApprovalDecision::Approved {
                        decision_card_id: card_id,
                        resolution,
                    }
                } else {
                    ChatApprovalDecision::Rejected {
                        decision_card_id: None,
                        resolution: "declined".to_string(),
                        reason: Some("missing decision card id on approval response".to_string()),
                    }
                }
            } else {
                ChatApprovalDecision::Rejected {
                    decision_card_id,
                    resolution,
                    reason,
                }
            };
            let _ = tx.send(decision);
        }
    }

    /// Delivers the real server [`DecisionCardId`] registration acknowledgement to a waiting
    /// [`TunnelChatApprovalBridge::request_approval`] call.
    pub fn deliver_approval_registered(
        &self,
        approval_id: &str,
        decision_card_id: Option<DecisionCardId>,
    ) {
        let tx = {
            let mut map = self
                .pending_registrations
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.remove(approval_id)
        };
        if let Some(tx) = tx {
            let _ = tx.send(decision_card_id);
        }
    }

    /// Delivers the authoritative server [`CancelApprovalOutcome`] acknowledgement to a waiting
    /// [`TunnelChatApprovalBridge::cancel_approval`] call.
    pub fn deliver_approval_cancel_ack(&self, approval_id: &str, outcome: CancelApprovalOutcome) {
        let tx = {
            let mut map = self
                .pending_cancel_acks
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.remove(approval_id)
        };
        if let Some(tx) = tx {
            let _ = tx.send(outcome);
        }
    }

    /// Rejects all pending approval waiters when the WebSocket tunnel drops so turns fail fast.
    pub fn fail_pending_approvals_on_disconnect(&self) {
        let regs: Vec<oneshot::Sender<Option<DecisionCardId>>> = {
            let mut map = self
                .pending_registrations
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.drain().map(|(_, tx)| tx).collect()
        };
        for tx in regs {
            let _ = tx.send(None);
        }
        let waiters: Vec<oneshot::Sender<ChatApprovalDecision>> = {
            let mut map = self
                .pending_approvals
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.drain().map(|(_, tx)| tx).collect()
        };
        for tx in waiters {
            let _ = tx.send(ChatApprovalDecision::Rejected {
                decision_card_id: None,
                resolution: "disconnected".to_string(),
                reason: Some("Tunnel connection to dispatch-server was lost".to_string()),
            });
        }
        let cancels: Vec<oneshot::Sender<CancelApprovalOutcome>> = {
            let mut map = self
                .pending_cancel_acks
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.drain().map(|(_, tx)| tx).collect()
        };
        for tx in cancels {
            let _ = tx.send(CancelApprovalOutcome::Failed);
        }
        self.card_to_approval
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        self.card_server_claimed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }
}

pub(super) struct TunnelChatApprovalBridge {
    pub(super) turn_id: ChatTurnId,
    pub(super) outbound_tx: mpsc::Sender<TunnelFrame>,
    pub(super) pending_registrations: PendingRegistrationMap,
    pub(super) pending_approvals: PendingApprovalMap,
    pub(super) pending_cancel_acks: PendingCancelAckMap,
    pub(super) card_to_approval: CardToApprovalMap,
    pub(super) card_server_claimed: CardServerClaimedMap,
    pub(super) turn_cards: Arc<StdMutex<Vec<DecisionCardId>>>,
}

#[async_trait]
impl ChatApprovalBridge for TunnelChatApprovalBridge {
    async fn request_approval(&self, req: ChatApprovalRequest) -> Option<PendingChatApproval> {
        let approval_id = generate_public_id("happr_", 12).ok()?;
        let (reg_tx, reg_rx) = oneshot::channel::<Option<DecisionCardId>>();
        let (dec_tx, dec_rx) = oneshot::channel::<ChatApprovalDecision>();

        {
            self.pending_registrations
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(approval_id.clone(), reg_tx);
            self.pending_approvals
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(approval_id.clone(), dec_tx);
        }

        if self
            .outbound_tx
            .send(TunnelFrame::TurnApprovalRequest {
                approval_id: approval_id.clone(),
                turn_id: self.turn_id.clone(),
                action: req.action,
                summary: req.summary,
                repository: req.repository,
            })
            .await
            .is_err()
        {
            self.pending_registrations
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&approval_id);
            self.pending_approvals
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&approval_id);
            return None;
        }

        // Wait for `dispatch-server` to return the real persisted `DecisionCardId` so synthetic
        // IDs never leak into persisted chat events.
        let real_card_id = match tokio::time::timeout(APPROVAL_REGISTER_TIMEOUT, reg_rx).await {
            Ok(Ok(Some(card_id))) => card_id,
            _ => {
                self.pending_registrations
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&approval_id);
                self.pending_approvals
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&approval_id);
                return None;
            }
        };

        let server_claimed_waiter = Arc::new(AtomicBool::new(false));
        self.card_to_approval
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(real_card_id.clone(), approval_id.clone());
        self.card_server_claimed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(real_card_id.clone(), Arc::clone(&server_claimed_waiter));
        self.turn_cards
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(real_card_id.clone());

        // Do NOT remove `card_to_approval` inside `on_drop`: providers like `AcpChatProvider`
        // and `CodexChatProvider` may drop `PendingChatApproval` around `cancel_approval`.
        // `cancel_approval` removes the entry on cancel, and `ActiveTurnGuard::drop` prunes any
        // remaining per-turn mappings once the turn completes.
        // Return `false` when `dispatch-server` already claimed/resolved the waiter
        // (`AlreadyResolved`), preventing duplicate contradictory `ApprovalResolved(cancelled)`.
        let waiters_for_drop = Arc::clone(&self.pending_approvals);
        let key_for_drop = approval_id;
        let server_claimed_for_drop = server_claimed_waiter;
        let pending = PendingChatApproval::new(real_card_id, dec_rx, move || {
            let removed = waiters_for_drop
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&key_for_drop)
                .is_some();
            removed && !server_claimed_for_drop.load(Ordering::SeqCst)
        });

        Some(pending)
    }

    async fn cancel_approval(
        &self,
        decision_card_id: &DecisionCardId,
        resolution: &str,
        reason: &str,
    ) -> CancelApprovalOutcome {
        let approval_id = self
            .card_to_approval
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(decision_card_id)
            .unwrap_or_else(|| decision_card_id.as_str().to_string());
        let server_claimed_flag = self
            .card_server_claimed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(decision_card_id);

        let (ack_tx, ack_rx) = oneshot::channel::<CancelApprovalOutcome>();
        self.pending_cancel_acks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(approval_id.clone(), ack_tx);

        if self
            .outbound_tx
            .send(TunnelFrame::TurnApprovalCancel {
                approval_id: approval_id.clone(),
                decision_card_id: Some(decision_card_id.clone()),
                resolution: resolution.to_string(),
                reason: reason.to_string(),
            })
            .await
            .is_err()
        {
            self.pending_cancel_acks
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&approval_id);
            return CancelApprovalOutcome::Failed;
        }

        match tokio::time::timeout(APPROVAL_CANCEL_ACK_TIMEOUT, ack_rx).await {
            Ok(Ok(outcome)) => {
                if outcome == CancelApprovalOutcome::AlreadyResolved
                    && let Some(flag) = server_claimed_flag
                {
                    flag.store(true, Ordering::SeqCst);
                }
                outcome
            }
            _ => {
                self.pending_cancel_acks
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&approval_id);
                CancelApprovalOutcome::Failed
            }
        }
    }
}
