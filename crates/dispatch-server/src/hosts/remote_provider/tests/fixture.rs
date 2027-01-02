use std::sync::Mutex as StdMutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use dispatch_core::DecisionCardId;
use tokio::sync::oneshot;

use crate::runtime::{
    CancelApprovalOutcome, ChatApprovalBridge, ChatApprovalDecision, ChatApprovalRequest,
    PendingChatApproval,
};

pub(super) struct StaticCardBridge {
    pub(super) card_id: DecisionCardId,
    pub(super) decision_tx: StdMutex<Option<oneshot::Sender<ChatApprovalDecision>>>,
    pub(super) cancel_calls: AtomicUsize,
}

impl StaticCardBridge {
    pub(super) fn new(card_id: &str) -> Self {
        Self {
            card_id: DecisionCardId::new(card_id).unwrap(),
            decision_tx: StdMutex::new(None),
            cancel_calls: AtomicUsize::new(0),
        }
    }
}

#[async_trait]
impl ChatApprovalBridge for StaticCardBridge {
    async fn request_approval(&self, _req: ChatApprovalRequest) -> Option<PendingChatApproval> {
        let (tx, rx) = oneshot::channel();
        *self.decision_tx.lock().unwrap() = Some(tx);
        Some(PendingChatApproval::new(self.card_id.clone(), rx, || true))
    }

    async fn cancel_approval(
        &self,
        _card_id: &DecisionCardId,
        _resolution: &str,
        _reason: &str,
    ) -> CancelApprovalOutcome {
        self.cancel_calls.fetch_add(1, Ordering::SeqCst);
        CancelApprovalOutcome::Cancelled
    }
}
