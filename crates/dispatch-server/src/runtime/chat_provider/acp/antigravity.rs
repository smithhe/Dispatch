//! Antigravity ACP v1 stdio [`HarnessProvider`] wrapper over [`AcpChatProvider`].

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use dispatch_core::{ChatSessionId, ChatTurnId, OrgId, RuntimeKind};
use tokio::sync::mpsc;

use crate::writing::config::AcpHarnessConfig;

use super::super::contract::HarnessProvider;
use super::super::types::{
    ChatProviderError, ChatProviderTurnOutput, ChatProviderTurnRequest, ChatTurnEvent,
    HarnessCapabilities, HarnessProviderDescriptor,
};
use super::provider::AcpChatProvider;
use super::transport::AcpChatTransport;

/// First-class persistent streaming Antigravity ACP v1 stdio chat harness provider (`agy acp --stdio`),
/// backed by the shared generic [`AcpChatProvider`].
#[derive(Debug)]
pub struct AntigravityChatProvider(pub(in crate::runtime::chat_provider) AcpChatProvider);

impl AntigravityChatProvider {
    pub const CAPABILITIES: HarnessCapabilities = AcpChatProvider::CAPABILITIES;

    pub fn unconfigured() -> Self {
        Self(AcpChatProvider::antigravity_unconfigured())
    }

    pub fn new(config: AcpHarnessConfig) -> Result<Self, ChatProviderError> {
        Ok(Self(AcpChatProvider::antigravity(config)?))
    }

    /// Constructs a configured [`AntigravityChatProvider`] backed by a custom [`AcpChatTransport`]
    /// (for deterministic in-process mock testing without spawning an external `agy` binary).
    pub fn with_transport(config: AcpHarnessConfig, transport: Arc<dyn AcpChatTransport>) -> Self {
        Self(AcpChatProvider::antigravity_with_transport(
            config, transport,
        ))
    }

    /// Overrides the `dispatch-mcp` binary name/path injected into ACP `mcpServers` entries.
    pub fn with_mcp_bin(self, bin: impl Into<String>) -> Self {
        Self(self.0.with_mcp_bin(bin))
    }

    /// Overrides the maximum number of pooled idle non-MCP ACP sessions (for bounded memory/FD
    /// hygiene and deterministic LRU eviction tests).
    pub fn with_pool_limits(self, max_sessions: usize, idle_ttl: Duration) -> Self {
        Self(self.0.with_pool_limits(max_sessions, idle_ttl))
    }
}

#[async_trait]
impl HarnessProvider for AntigravityChatProvider {
    fn runtime_kind(&self) -> RuntimeKind {
        self.0.runtime_kind()
    }

    fn descriptor(&self) -> HarnessProviderDescriptor {
        self.0.descriptor()
    }

    async fn run_turn(
        &self,
        req: ChatProviderTurnRequest,
        event_tx: mpsc::Sender<ChatTurnEvent>,
    ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
        self.0.run_turn(req, event_tx).await
    }

    async fn steer_turn(
        &self,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        guidance: &str,
    ) -> Result<(), ChatProviderError> {
        self.0.steer_turn(session_id, turn_id, guidance).await
    }

    async fn interrupt_turn(
        &self,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        reason: &str,
    ) -> Result<(), ChatProviderError> {
        self.0.interrupt_turn(session_id, turn_id, reason).await
    }

    async fn evict_session(&self, org_id: &OrgId, session_id: &ChatSessionId) {
        self.0.evict_session(org_id, session_id).await;
    }

    async fn evict_all_sessions(&self) {
        self.0.evict_all_sessions().await;
    }
}
