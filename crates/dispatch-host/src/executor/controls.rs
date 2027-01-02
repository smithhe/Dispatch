//! Turn interruption, startup retries, and steering.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use dispatch_core::{ChatSessionId, ChatTurnId};
use dispatch_server::hosts::{HostRpcResponse, HostRpcResult};
use dispatch_server::runtime::{ChatProviderError, HarnessProvider};
use tokio::sync::watch;

use super::errors::map_chat_err_to_rpc;
use super::state::{HostRuntimeExecutor, TurnState};

const INTERRUPT_RETRY_INTERVAL: Duration = Duration::from_millis(50);

impl HostRuntimeExecutor {
    pub(super) async fn handle_turn_interrupt(
        &self,
        conn_id: u64,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        reason: &str,
    ) -> HostRpcResult {
        let (provider, provider_finished, interrupt_requested) = {
            let map = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            let Some(turn) = map.get(turn_id).filter(|t| {
                t.registration.can_control(
                    self.disconnect_epoch.load(Ordering::SeqCst),
                    conn_id,
                    &t.session_id == session_id,
                )
            }) else {
                return map_chat_err_to_rpc(ChatProviderError::TurnNotRunning);
            };
            match &turn.state {
                TurnState::Starting => {
                    turn.interrupt_requested
                        .send_replace(Some(reason.to_owned()));
                    return HostRpcResult::Ok {
                        payload: HostRpcResponse::Ack,
                    };
                }
                TurnState::Running {
                    provider,
                    provider_finished,
                } => (
                    Arc::clone(provider),
                    Arc::clone(provider_finished),
                    turn.interrupt_requested.clone(),
                ),
                TurnState::Draining => {
                    return map_chat_err_to_rpc(ChatProviderError::TurnNotRunning);
                }
            }
        };
        match provider.interrupt_turn(session_id, turn_id, reason).await {
            Ok(()) => HostRpcResult::Ok {
                payload: HostRpcResponse::Ack,
            },
            Err(ChatProviderError::TurnNotRunning)
                if !provider_finished.load(Ordering::Acquire) =>
            {
                // Only retry while the provider may still be registering controls.
                interrupt_requested.send_replace(Some(reason.to_owned()));
                HostRpcResult::Ok {
                    payload: HostRpcResponse::Ack,
                }
            }
            Err(err) => map_chat_err_to_rpc(err),
        }
    }

    pub(super) async fn handle_turn_steer(
        &self,
        conn_id: u64,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        guidance: &str,
    ) -> HostRpcResult {
        let provider = {
            let map = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            let Some(TurnState::Running { provider, .. }) = map
                .get(turn_id)
                .filter(|t| {
                    t.registration.can_control(
                        self.disconnect_epoch.load(Ordering::SeqCst),
                        conn_id,
                        &t.session_id == session_id,
                    )
                })
                .map(|t| &t.state)
            else {
                return map_chat_err_to_rpc(ChatProviderError::TurnNotRunning);
            };
            Arc::clone(provider)
        };
        match provider.steer_turn(session_id, turn_id, guidance).await {
            Ok(()) => HostRpcResult::Ok {
                payload: HostRpcResponse::Ack,
            },
            Err(err) => map_chat_err_to_rpc(err),
        }
    }
}

pub(super) async fn retry_startup_interrupt(
    requested: &mut watch::Receiver<Option<String>>,
    provider: &dyn HarnessProvider,
    session_id: &ChatSessionId,
    turn_id: &ChatTurnId,
) {
    let reason = match requested.wait_for(Option::is_some).await {
        Ok(value) => value.clone().expect("interrupt reason present"),
        Err(_) => return,
    };
    loop {
        tokio::time::sleep(INTERRUPT_RETRY_INTERVAL).await;
        match provider.interrupt_turn(session_id, turn_id, &reason).await {
            Err(ChatProviderError::TurnNotRunning) => continue,
            Err(err) => tracing::warn!(%turn_id, error = %err, "provider interrupt failed"),
            Ok(()) => {}
        }
        return;
    }
}
