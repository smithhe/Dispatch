use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use dispatch_core::{ChatSessionId, ChatTurnId, RuntimeKind};
use dispatch_server::hosts::{HostRpcRequest, RemoteTurnStartPayload};
use dispatch_server::owner::providers::MODE_MANAGED_LOCAL;
use dispatch_server::runtime::{
    ChatProviderError, ChatProviderTurnRequest, ChatTurnEvent, HarnessProvider,
};
use tokio::sync::{Notify, mpsc};

pub(super) fn turn_request() -> RemoteTurnStartPayload {
    serde_json::from_value(serde_json::json!({
        "org_id": "org_turn",
        "session_id": "cses_turn",
        "turn_id": "cturn_turn",
        "turn_seq": 1,
        "agent_id": "agent_turn",
        "agent_name": "Test",
        "agent_role": "Engineer",
        "runtime_kind": RuntimeKind::Codex,
        "mode": MODE_MANAGED_LOCAL,
        "prompt": "test",
        "workspace_context": "",
        "history": [],
        "effective_autonomy": dispatch_core::ChatAutonomyMode::PlanReadOnly,
        "timeout_ms": 30_000,
    }))
    .unwrap()
}

pub(super) fn start_rpc() -> HostRpcRequest {
    HostRpcRequest::TurnStart {
        req: Box::new(turn_request()),
    }
}

pub(super) struct SpyCachedProvider {
    pub(super) evict_all_calls: Arc<AtomicUsize>,
    pub(super) eviction_gate: Option<Arc<Notify>>,
    pub(super) on_evict_all: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl SpyCachedProvider {
    pub(super) fn new(evict_all_calls: Arc<AtomicUsize>) -> Self {
        Self {
            evict_all_calls,
            eviction_gate: None,
            on_evict_all: None,
        }
    }
}

#[async_trait]
impl HarnessProvider for SpyCachedProvider {
    fn runtime_kind(&self) -> RuntimeKind {
        RuntimeKind::Antigravity
    }

    fn descriptor(&self) -> dispatch_server::runtime::HarnessProviderDescriptor {
        dispatch_server::runtime::HarnessProviderDescriptor {
            runtime_kind: RuntimeKind::Antigravity,
            provider_id: "spy-host-acp".to_string(),
            display_name: "Spy Host ACP".to_string(),
            configured: true,
            models: vec![],
            capabilities: dispatch_server::runtime::HarnessCapabilities::default(),
        }
    }

    async fn run_turn(
        &self,
        _req: ChatProviderTurnRequest,
        _event_tx: mpsc::Sender<ChatTurnEvent>,
    ) -> Result<dispatch_server::runtime::ChatProviderTurnOutput, ChatProviderError> {
        Err(ChatProviderError::Unconfigured)
    }

    async fn steer_turn(
        &self,
        _session_id: &ChatSessionId,
        _turn_id: &ChatTurnId,
        _guidance: &str,
    ) -> Result<(), ChatProviderError> {
        Err(ChatProviderError::TurnNotRunning)
    }

    async fn interrupt_turn(
        &self,
        _session_id: &ChatSessionId,
        _turn_id: &ChatTurnId,
        _reason: &str,
    ) -> Result<(), ChatProviderError> {
        Err(ChatProviderError::TurnNotRunning)
    }

    async fn evict_all_sessions(&self) {
        if let Some(gate) = &self.eviction_gate {
            gate.notified().await;
        }
        self.evict_all_calls.fetch_add(1, Ordering::SeqCst);
        if let Some(ref hook) = self.on_evict_all {
            hook();
        }
    }
}
