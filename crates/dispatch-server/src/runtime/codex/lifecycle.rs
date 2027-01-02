//! [`RuntimeAdapter`] trait implementation for [`CodexAdapter`].

use async_trait::async_trait;
use dispatch_core::{AgentId, ExecutionId, HostId, RuntimeKind};
use serde_json::json;

use super::super::types::{
    CheckpointAck, RuntimeError, RuntimeLaunchReceipt, RuntimeLaunchRequest, RuntimeSessionHandle,
    RuntimeSessionStatus, RuntimeStopVerification,
};
use super::super::{RuntimeAdapter, ensure_runtime_kind, validate_session_id};
use super::adapter::CodexAdapter;
use super::protocol::parse_thread_envelope;
use super::transport::RpcCallError;

#[async_trait]
impl RuntimeAdapter for CodexAdapter {
    fn kind(&self) -> RuntimeKind {
        RuntimeKind::Codex
    }

    async fn launch(
        &self,
        req: RuntimeLaunchRequest,
    ) -> Result<RuntimeLaunchReceipt, RuntimeError> {
        self.launch_session(req).await
    }

    async fn poll_status(
        &self,
        handle: &RuntimeSessionHandle,
    ) -> Result<RuntimeSessionStatus, RuntimeError> {
        ensure_runtime_kind(RuntimeKind::Codex, handle.runtime_kind)?;
        validate_session_id(RuntimeKind::Codex, &handle.session_id)?;
        let owned_extra = self.session_extra_secrets(&handle.session_id);
        let extra_refs: Vec<&str> = owned_extra.iter().map(|s| s.as_str()).collect();

        match self.read_thread_wire(&handle.session_id, &extra_refs).await {
            Ok(thread) => {
                Ok(self.update_turn_cache_and_map_status(handle, &thread, true, &extra_refs))
            }
            Err(RuntimeError::Transport { message, .. }) => {
                Ok(RuntimeSessionStatus::Disconnected { reason: message })
            }
            Err(RuntimeError::Timeout { operation, .. }) => {
                Ok(RuntimeSessionStatus::Disconnected {
                    reason: format!("codex `{operation}` timed out"),
                })
            }
            Err(err) => Err(err),
        }
    }

    async fn request_checkpoint(
        &self,
        handle: &RuntimeSessionHandle,
        _reason: &str,
    ) -> Result<CheckpointAck, RuntimeError> {
        ensure_runtime_kind(RuntimeKind::Codex, handle.runtime_kind)?;
        validate_session_id(RuntimeKind::Codex, &handle.session_id)?;
        // `codex app-server` v2 does not define a checkpoint RPC; honestly report `Unsupported`
        // so `ExecutionSupervisor` still runs active-time accounting and budget/stop checks
        // without resetting the stall timer.
        Ok(CheckpointAck::Unsupported)
    }

    async fn cancel(
        &self,
        handle: &RuntimeSessionHandle,
        reason: &str,
    ) -> Result<RuntimeStopVerification, RuntimeError> {
        self.cancel_session(handle, reason).await
    }

    async fn reattach(
        &self,
        handle: &RuntimeSessionHandle,
    ) -> Result<RuntimeSessionStatus, RuntimeError> {
        ensure_runtime_kind(RuntimeKind::Codex, handle.runtime_kind)?;
        validate_session_id(RuntimeKind::Codex, &handle.session_id)?;
        let owned_extra = self.session_extra_secrets(&handle.session_id);
        let extra_refs: Vec<&str> = owned_extra.iter().map(|s| s.as_str()).collect();
        let secrets = self.collect_secrets(&extra_refs);

        match self
            .rpc_call(
                "thread/resume",
                json!({ "threadId": handle.session_id }),
                true,
                &extra_refs,
            )
            .await
            .map_err(RpcCallError::into_runtime_error)
        {
            Ok(val) => {
                let mut thread = parse_thread_envelope(val, &secrets)?;
                // `thread/resume` does not take `includeTurns: true` and may omit turns on an
                // idle/finished thread; always follow up with `thread/read` (`includeTurns: true`)
                // whenever turns are absent and the thread is not actively running so terminal
                // outcomes are never misclassified.
                let status_type = thread.status.as_ref().map(|s| s.kind.as_str());
                if thread.turns.is_empty() && !matches!(status_type, Some("active" | "systemError"))
                {
                    match self.read_thread_wire(&handle.session_id, &extra_refs).await {
                        Ok(full_thread) => thread = full_thread,
                        Err(RuntimeError::Transport { message, .. }) => {
                            return Ok(RuntimeSessionStatus::Disconnected { reason: message });
                        }
                        Err(RuntimeError::Timeout { operation, .. }) => {
                            return Ok(RuntimeSessionStatus::Disconnected {
                                reason: format!("codex `{operation}` timed out during reattach"),
                            });
                        }
                        Err(err) => return Err(err),
                    }
                }
                Ok(self.update_turn_cache_and_map_status(handle, &thread, false, &extra_refs))
            }
            Err(RuntimeError::Transport { message, .. }) => {
                Ok(RuntimeSessionStatus::Disconnected { reason: message })
            }
            Err(RuntimeError::Timeout { operation, .. }) => {
                Ok(RuntimeSessionStatus::Disconnected {
                    reason: format!("codex `{operation}` timed out during reattach"),
                })
            }
            Err(err) => Err(err),
        }
    }

    async fn release_reconciled_slot(
        &self,
        execution_id: &ExecutionId,
        _agent_id: &AgentId,
        _host_id: Option<&HostId>,
    ) {
        self.cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .release_reconciled_slot(execution_id);
    }

    async fn on_session_rehydrated(&self, handle: &RuntimeSessionHandle) {
        let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        cache.ambiguous_launches.remove(&handle.idempotency_key);
        cache
            .idempotency
            .insert(handle.idempotency_key.clone(), handle.clone());
    }
}
