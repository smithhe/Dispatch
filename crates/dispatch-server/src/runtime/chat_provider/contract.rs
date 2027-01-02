//! Core [`HarnessProvider`] trait contract and shared active-turn control primitives.

use std::collections::HashMap;
use std::sync::{Arc, Mutex as StdMutex};

use async_trait::async_trait;
use dispatch_core::{ChatSessionId, ChatTurnId, OrgId, RuntimeKind};
use tokio::sync::{mpsc, watch};

use super::types::{
    ChatProviderError, ChatProviderTurnOutput, ChatProviderTurnRequest, ChatSessionCompactOutput,
    ChatSessionCompactRequest, ChatTurnEvent, HarnessCapabilities, HarnessProviderDescriptor,
};

/// Pluggable multi-harness chat execution provider scoped per runtime instance.
#[async_trait]
pub trait HarnessProvider: Send + Sync {
    /// Returns the [`RuntimeKind`] implemented by this provider.
    fn runtime_kind(&self) -> RuntimeKind;

    /// Returns secret-free metadata, model catalog, configuration status, and capability flags.
    fn descriptor(&self) -> HarnessProviderDescriptor;

    /// Returns the declared [`HarnessCapabilities`] of this provider instance.
    fn capabilities(&self) -> HarnessCapabilities {
        self.descriptor().capabilities
    }

    /// Starts or resumes a chat turn, streaming normalized [`ChatTurnEvent`] values over `event_tx`.
    async fn run_turn(
        &self,
        req: ChatProviderTurnRequest,
        event_tx: mpsc::Sender<ChatTurnEvent>,
    ) -> Result<ChatProviderTurnOutput, ChatProviderError>;

    /// Delivers mid-turn steering guidance to a running turn when `supports_steer` is `true`.
    async fn steer_turn(
        &self,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        guidance: &str,
    ) -> Result<(), ChatProviderError>;

    /// Requests graceful cancellation of an actively running turn.
    async fn interrupt_turn(
        &self,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        reason: &str,
    ) -> Result<(), ChatProviderError>;

    /// Triggers harness-native context compaction on an existing persisted runtime session when
    /// `supports_native_compact` is `true`.
    async fn compact_session(
        &self,
        _req: ChatSessionCompactRequest,
    ) -> Result<ChatSessionCompactOutput, ChatProviderError> {
        Err(ChatProviderError::UnsupportedCapability("compact_session"))
    }

    /// Terminates and evicts any pooled live process/connection associated with
    /// `(org_id, session_id)` (e.g., on session archive or checkpoint rollback).
    async fn evict_session(&self, _org_id: &OrgId, _session_id: &ChatSessionId) {}

    /// Terminates and evicts all pooled live processes/connections owned by this provider
    /// (e.g., on shutdown, provider replacement, auth mutation, or logout).
    async fn evict_all_sessions(&self) {}
}

pub(super) type ActiveTurnKey = (ChatSessionId, ChatTurnId);

pub(super) type ActiveWatchCancels = Arc<StdMutex<HashMap<ActiveTurnKey, watch::Sender<bool>>>>;
pub(super) type ActiveReasonCancels =
    Arc<StdMutex<HashMap<ActiveTurnKey, watch::Sender<Option<String>>>>>;

pub(super) struct MapEntryGuard<V> {
    pub(super) map: Arc<StdMutex<HashMap<ActiveTurnKey, V>>>,
    pub(super) key: ActiveTurnKey,
}

impl<V> Drop for MapEntryGuard<V> {
    fn drop(&mut self) {
        let mut guard = self.map.lock().unwrap_or_else(|e| e.into_inner());
        guard.remove(&self.key);
    }
}

pub(super) const MAX_PAUSED_BUFFERED_FRAMES: usize = 512;
pub(super) const MAX_PAUSED_BUFFERED_BYTES: usize = 2 * 1024 * 1024;
