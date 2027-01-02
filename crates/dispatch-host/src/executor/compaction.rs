//! Session eviction and native compaction with cancellation and shutdown tracking.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use dispatch_core::{AgentId, ChatSessionId, ChatTurnId, OrgId, RuntimeKind};
use dispatch_kernels::runtime::epoch_fence::ProviderEpochs;
use dispatch_server::hosts::{
    HostRpcErrorCode, HostRpcResponse, HostRpcResult, RemoteTurnStartPayload, TunnelFrame,
};
use dispatch_server::runtime::{
    ChatSessionCompactRequest, HarnessProvider, ensure_persistent_restricted_dir_under,
};
use tokio::sync::{Notify, mpsc, watch};

use super::cache::Checkout;
use super::errors::{ResolveProviderError, disconnected_result, map_chat_err_to_rpc};
use super::paths::agent_session_workspace_dir;
use super::providers::provider_mode;
use super::state::HostRuntimeExecutor;

impl HostRuntimeExecutor {
    pub(super) async fn handle_session_compact(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
    ) -> HostRpcResult {
        let providers: Vec<Arc<dyn HarnessProvider>> = {
            let cache = self
                .cached_providers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            cache
                .entries
                .values()
                .map(|entry| Arc::clone(&entry.provider))
                .collect()
        };
        for provider in providers {
            provider.evict_session(org_id, session_id).await;
        }
        HostRpcResult::Ok {
            payload: HostRpcResponse::Ack,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn handle_session_native_compact(
        &self,
        org_id: OrgId,
        session_id: ChatSessionId,
        agent_id: AgentId,
        runtime_kind: RuntimeKind,
        mode: String,
        binary_path: Option<String>,
        ws_url: Option<String>,
        api_base_url: Option<String>,
        api_secret: Option<String>,
        existing_handle: serde_json::Value,
        timeout_ms: u64,
        outbound_tx: &mpsc::Sender<TunnelFrame>,
        conn_closed_rx: watch::Receiver<bool>,
        conn_id: u64,
    ) -> HostRpcResult {
        // Register in-flight compaction BEFORE checking `shutting_down` / epochs so a concurrent
        // `shutdown()` can never miss this compaction while draining supervisors.
        self.active_compaction_count.fetch_add(1, Ordering::SeqCst);
        let _active_compaction_guard = ActiveCompactionGuard {
            active_compaction_count: Arc::clone(&self.active_compaction_count),
            compactions_drained_notify: Arc::clone(&self.compactions_drained_notify),
        };

        // Arm both signals before the epoch checks and retain them through resolution
        // and execution. The reader may exit while the writer is still open.
        let shutdown_notified = self.shutdown_notify.notified();
        tokio::pin!(shutdown_notified);
        shutdown_notified.as_mut().enable();
        let shutting_down = || {
            ResolveProviderError::retryable(
                HostRpcErrorCode::Unavailable,
                "dispatch-host is shutting down",
            )
            .into_rpc_result()
        };
        let disconnected = self.wait_for_disconnect(conn_id, outbound_tx, conn_closed_rx.clone());
        tokio::pin!(disconnected);
        let mut checkout = match self.snapshot_provider_epochs(&agent_id) {
            Ok(ticket) => Checkout {
                snapshot: ProviderEpochs {
                    connection: conn_id,
                    ..ticket.snapshot
                },
                tunnel: Some((&conn_closed_rx, outbound_tx)),
            },
            Err(err) => return err.into_rpc_result(),
        };

        let Ok(synthetic_turn_id) = ChatTurnId::new("cturn_native_compact") else {
            return HostRpcResult::Err {
                code: HostRpcErrorCode::Internal,
                message: "failed constructing internal compaction turn id".to_string(),
                partial_text: None,
                retryable: false,
            };
        };
        let resolve_req = RemoteTurnStartPayload {
            org_id: org_id.clone(),
            session_id: session_id.clone(),
            turn_id: synthetic_turn_id,
            turn_seq: 0,
            agent_id: agent_id.clone(),
            agent_name: String::new(),
            agent_role: String::new(),
            runtime_kind,
            mode,
            binary_path,
            ws_url,
            api_base_url,
            api_secret,
            model: None,
            profile: None,
            prompt: String::new(),
            workspace_context: String::new(),
            history: Vec::new(),
            effective_autonomy: dispatch_core::ChatAutonomyMode::PlanReadOnly,
            working_directory: None,
            repository: None,
            base_ref: None,
            existing_handle: Some(existing_handle.clone()),
            mcp_bridge: None,
            timeout_ms,
            approval_timeout_ms: None,
        };
        let provider = tokio::select! {
            biased;
            () = &mut shutdown_notified => return shutting_down(),
            () = &mut disconnected => return disconnected_result(),
            result = self.resolve_provider(&resolve_req, &mut checkout) => match result {
                Ok(provider) => provider,
                Err(err) => return err.into_rpc_result(),
            },
        };
        if let Err(err) = checkout.check_tunnel(self.disconnect_epoch.load(Ordering::SeqCst)) {
            return err.into_rpc_result();
        }
        if !provider.capabilities().supports_native_compact {
            return HostRpcResult::Err {
                code: HostRpcErrorCode::UnsupportedCapability,
                message: "compact_session".to_string(),
                partial_text: None,
                retryable: false,
            };
        }

        // Always provision a host-local isolated workspace directory under `<data_dir>` and never
        // accept a control-plane filesystem path over the tunnel.
        let workspace_dir =
            match agent_session_workspace_dir(&self.data_dir, &agent_id, &session_id) {
                Ok(dir) => {
                    if let Err(err) = ensure_persistent_restricted_dir_under(&self.data_dir, &dir) {
                        return HostRpcResult::Err {
                            code: HostRpcErrorCode::Internal,
                            message: format!("failed securing isolated session workspace: {err}"),
                            partial_text: None,
                            retryable: false,
                        };
                    }
                    dir.to_string_lossy().to_string()
                }
                Err(msg) => {
                    return HostRpcResult::Err {
                        code: HostRpcErrorCode::BadRequest,
                        message: msg.to_string(),
                        partial_text: None,
                        retryable: false,
                    };
                }
            };

        if let Err(err) =
            self.ensure_provider_epochs_current(&agent_id, checkout, provider_mode(&resolve_req))
        {
            return err.into_rpc_result();
        }
        let compact_req = ChatSessionCompactRequest {
            org_id,
            session_id,
            existing_handle,
            working_directory: Some(workspace_dir),
            timeout: Duration::from_millis(timeout_ms.max(100)),
        };
        let compact_res = tokio::select! {
            biased;
            () = &mut shutdown_notified => return shutting_down(),
            () = &mut disconnected => return disconnected_result(),
            res = provider.compact_session(compact_req) => res,
        };
        match compact_res {
            Ok(out) => HostRpcResult::Ok {
                payload: HostRpcResponse::SessionNativeCompacted {
                    updated_handle: out.updated_handle,
                    used_tokens: out.used_tokens,
                    max_tokens: out.max_tokens,
                },
            },
            Err(err) => map_chat_err_to_rpc(err),
        }
    }
}

struct ActiveCompactionGuard {
    active_compaction_count: Arc<AtomicUsize>,
    compactions_drained_notify: Arc<Notify>,
}

impl Drop for ActiveCompactionGuard {
    fn drop(&mut self) {
        if self.active_compaction_count.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.compactions_drained_notify.notify_waiters();
        }
    }
}
