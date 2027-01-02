//! Approval CAS cancellation, in-flight approval tracking, and response frame helpers.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use dispatch_core::DecisionCardId;
use tokio::sync::Notify;

use crate::hosts::protocol::TunnelFrame;
use crate::runtime::{
    CancelApprovalOutcome, ChatApprovalBridge, ChatApprovalDecision, PendingChatApproval,
};

const APPROVAL_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

pub(super) struct InFlightApprovalGuard {
    counter: Arc<AtomicUsize>,
    notify: Arc<Notify>,
}

impl InFlightApprovalGuard {
    pub(super) fn acquire(counter: Arc<AtomicUsize>, notify: Arc<Notify>) -> Self {
        counter.fetch_add(1, Ordering::SeqCst);
        notify.notify_waiters();
        Self { counter, notify }
    }
}

impl Drop for InFlightApprovalGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::SeqCst);
        self.notify.notify_waiters();
    }
}

pub(super) async fn cancel_pending_approval_with_cas(
    bridge: &dyn ChatApprovalBridge,
    pending: &mut PendingChatApproval,
    card_id: &DecisionCardId,
    resolution: &str,
    reason: &str,
) -> (CancelApprovalOutcome, Option<ChatApprovalDecision>) {
    cancel_pending_approval_with_cas_timeout(
        bridge,
        pending,
        card_id,
        resolution,
        reason,
        APPROVAL_DRAIN_TIMEOUT,
    )
    .await
}

pub(super) async fn cancel_pending_approval_with_cas_timeout(
    bridge: &dyn ChatApprovalBridge,
    pending: &mut PendingChatApproval,
    card_id: &DecisionCardId,
    resolution: &str,
    reason: &str,
    drain_timeout: Duration,
) -> (CancelApprovalOutcome, Option<ChatApprovalDecision>) {
    // Use DB CAS (`bridge.cancel_approval`) as the single source of truth BEFORE calling
    // `pending.take_waiter()` so we never drop the waiter channel while `resolve_inbox_card`
    // or `resolve_chat_approval` has already committed a winning owner decision.
    let cancel_outcome = bridge.cancel_approval(card_id, resolution, reason).await;
    match cancel_outcome {
        CancelApprovalOutcome::AlreadyResolved => {
            if resolution != "timed_out" {
                let stole_waiter = pending.take_waiter();
                let effective_outcome = if stole_waiter {
                    // Server-side `on_decision_card_resolved` had NOT yet claimed the waiter and
                    // will bail out on the dead turn; report `Cancelled` so `dispatch-host` emits
                    // `ApprovalResolved(cancelled)` instead of leaving an orphaned card.
                    CancelApprovalOutcome::Cancelled
                } else {
                    // Server-side owner resolution genuinely claimed the waiter and will emit
                    // `ApprovalResolved`; report `AlreadyResolved` so `dispatch-host` suppresses
                    // duplicate `ApprovalResolved(cancelled)`.
                    CancelApprovalOutcome::AlreadyResolved
                };
                return (effective_outcome, None);
            }
            // Wait for any in-flight owner decision BEFORE sending `TurnApprovalCancelAck` so the
            // server arbitrates `AlreadyResolved` vs `Cancelled` authoritatively and always sends
            // `TurnApprovalResponse` before `TurnApprovalCancelAck` on the FIFO WebSocket stream.
            let mut decision = tokio::time::timeout(drain_timeout, pending.receiver_mut())
                .await
                .ok()
                .and_then(Result::ok);
            let stole_waiter = pending.take_waiter();
            if decision.is_none() && !stole_waiter {
                decision = pending.receiver_mut().try_recv().ok();
            }
            let effective_outcome = if decision.is_none() && stole_waiter {
                CancelApprovalOutcome::Cancelled
            } else {
                CancelApprovalOutcome::AlreadyResolved
            };
            (effective_outcome, decision)
        }
        CancelApprovalOutcome::Cancelled => {
            let _ = pending.take_waiter();
            (CancelApprovalOutcome::Cancelled, None)
        }
        CancelApprovalOutcome::Failed => {
            let removed = pending.take_waiter();
            if !removed {
                let mut decision = tokio::time::timeout(drain_timeout, pending.receiver_mut())
                    .await
                    .ok()
                    .and_then(Result::ok);
                if decision.is_none() {
                    decision = pending.receiver_mut().try_recv().ok();
                }
                if decision.is_some() {
                    return (CancelApprovalOutcome::AlreadyResolved, decision);
                }
            }
            (CancelApprovalOutcome::Failed, None)
        }
    }
}

fn build_approval_response_frame(approval_id: String, dec: ChatApprovalDecision) -> TunnelFrame {
    match dec {
        ChatApprovalDecision::Approved {
            decision_card_id,
            resolution,
        } => TunnelFrame::TurnApprovalResponse {
            approval_id,
            approved: true,
            decision_card_id: Some(decision_card_id),
            resolution,
            reason: None,
        },
        ChatApprovalDecision::Rejected {
            decision_card_id,
            resolution,
            reason,
        } => TunnelFrame::TurnApprovalResponse {
            approval_id,
            approved: false,
            decision_card_id,
            resolution,
            reason,
        },
    }
}

pub(super) async fn finalize_approval_response_frame(
    bridge: &dyn ChatApprovalBridge,
    approval_id: String,
    dec: ChatApprovalDecision,
) -> TunnelFrame {
    let can_resume = bridge.on_approval_wait_finished().await;
    if !can_resume
        && let ChatApprovalDecision::Approved {
            decision_card_id, ..
        } = dec
    {
        return TunnelFrame::TurnApprovalResponse {
            approval_id,
            approved: false,
            decision_card_id: Some(decision_card_id),
            resolution: "cancelled".to_string(),
            reason: Some("Turn lease lost when resuming after approval".to_string()),
        };
    }
    build_approval_response_frame(approval_id, dec)
}
