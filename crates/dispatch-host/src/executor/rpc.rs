//! Ordered RPC admission and dispatch to executor handlers.

use std::sync::atomic::Ordering;

use dispatch_kernels::runtime::epoch_fence::can_start;
use dispatch_server::auth::SecretToken;
use dispatch_server::hosts::{HostRpcRequest, HostRpcResult, TunnelFrame};
use tokio::sync::{mpsc, watch};

use super::errors::{ResolveProviderError, disconnected_result};
use super::state::HostRuntimeExecutor;
use super::turns::ActiveTurnGuard;

impl HostRuntimeExecutor {
    /// Dispatches one typed [`HostRpcRequest`] and produces a [`HostRpcResult`].
    pub async fn handle_rpc(
        &self,
        request: HostRpcRequest,
        outbound_tx: mpsc::Sender<TunnelFrame>,
    ) -> HostRpcResult {
        let (_conn_closed_tx, conn_closed_rx) = watch::channel(false);
        self.clone()
            .prepare_rpc(request, outbound_tx, conn_closed_rx)
            .await
    }

    // Called synchronously by the reader, in wire order. A following interrupt can see
    // the reservation even if its task is scheduled before the TurnStart task.
    pub(crate) fn prepare_rpc(
        self,
        request: HostRpcRequest,
        outbound_tx: mpsc::Sender<TunnelFrame>,
        conn_closed_rx: watch::Receiver<bool>,
    ) -> impl Future<Output = HostRpcResult> + Send + 'static {
        // The tunnel loop advances the epoch between connections, before reconnecting.
        let conn_id = self.disconnect_epoch.load(Ordering::SeqCst);
        let reservation = match &request {
            HostRpcRequest::TurnStart { req }
                if can_start(
                    conn_id,
                    conn_id,
                    *conn_closed_rx.borrow(),
                    outbound_tx.is_closed(),
                ) =>
            {
                Some(self.reserve_turn(req, conn_id))
            }
            _ => None,
        };
        async move {
            if !can_start(
                self.disconnect_epoch.load(Ordering::SeqCst),
                conn_id,
                *conn_closed_rx.borrow(),
                outbound_tx.is_closed(),
            ) {
                return disconnected_result();
            }
            self.execute_rpc(request, outbound_tx, conn_closed_rx, conn_id, reservation)
                .await
        }
    }

    async fn execute_rpc(
        &self,
        request: HostRpcRequest,
        outbound_tx: mpsc::Sender<TunnelFrame>,
        conn_closed_rx: watch::Receiver<bool>,
        conn_id: u64,
        reservation: Option<Result<ActiveTurnGuard, ResolveProviderError>>,
    ) -> HostRpcResult {
        match request {
            HostRpcRequest::AuthProbe {
                agent_id,
                runtime_kind,
                binary_path,
            } => {
                self.handle_auth_probe(&agent_id, runtime_kind, binary_path)
                    .await
            }
            HostRpcRequest::AuthStart {
                agent_id,
                runtime_kind,
                binary_path,
            } => {
                self.handle_auth_start(&agent_id, runtime_kind, binary_path)
                    .await
            }
            HostRpcRequest::AuthStatus {
                agent_id,
                runtime_kind,
                binary_path,
            } => {
                self.handle_auth_status(&agent_id, runtime_kind, binary_path)
                    .await
            }
            HostRpcRequest::AuthSubmitCode {
                agent_id,
                runtime_kind,
                code,
            } => self.handle_auth_submit_code(&agent_id, runtime_kind, SecretToken::new(code)),
            HostRpcRequest::AuthCancel {
                agent_id,
                runtime_kind,
                session_id,
            } => {
                self.handle_auth_cancel(&agent_id, runtime_kind, session_id.as_deref())
                    .await
            }
            HostRpcRequest::AuthLogout {
                agent_id,
                runtime_kind,
                binary_path,
            } => {
                self.handle_auth_logout(&agent_id, runtime_kind, binary_path)
                    .await
            }
            HostRpcRequest::TurnStart { req } => {
                let guard = match reservation {
                    Some(Ok(guard)) => guard,
                    Some(Err(err)) => return err.into_rpc_result(),
                    None => return disconnected_result(),
                };
                self.handle_turn_start(*req, outbound_tx, conn_closed_rx, conn_id, guard)
                    .await
            }
            HostRpcRequest::TurnInterrupt {
                session_id,
                turn_id,
                reason,
            } => {
                self.handle_turn_interrupt(conn_id, &session_id, &turn_id, &reason)
                    .await
            }
            HostRpcRequest::TurnSteer {
                session_id,
                turn_id,
                guidance,
            } => {
                self.handle_turn_steer(conn_id, &session_id, &turn_id, &guidance)
                    .await
            }
            HostRpcRequest::SessionCompact { org_id, session_id } => {
                self.handle_session_compact(&org_id, &session_id).await
            }
            HostRpcRequest::SessionNativeCompact {
                org_id,
                session_id,
                agent_id,
                runtime_kind,
                mode,
                binary_path,
                ws_url,
                api_base_url,
                api_secret,
                existing_handle,
                timeout_ms,
            } => {
                self.handle_session_native_compact(
                    org_id,
                    session_id,
                    agent_id,
                    runtime_kind,
                    mode,
                    binary_path,
                    ws_url,
                    api_base_url,
                    api_secret,
                    existing_handle,
                    timeout_ms,
                    &outbound_tx,
                    conn_closed_rx,
                    conn_id,
                )
                .await
            }
            HostRpcRequest::SkillsList { agent_id } => self.handle_skills_list(&agent_id).await,
            HostRpcRequest::ModelsList {
                agent_id,
                runtime_kind,
                mode,
                binary_path,
                ws_url,
                api_base_url,
                api_secret,
            } => {
                self.handle_models_list(
                    &agent_id,
                    runtime_kind,
                    mode,
                    binary_path,
                    ws_url,
                    api_base_url,
                    api_secret,
                )
                .await
            }
        }
    }
}
