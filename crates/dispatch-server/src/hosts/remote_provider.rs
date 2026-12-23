//! Remote [`HarnessProvider`] forwarding live chat turns, streaming events, bidirectional tool
//! approvals, steer, interrupt, and session compaction over a linked `dispatch-host` tunnel.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use dispatch_core::{ChatSessionId, ChatTurnId, DecisionCardId, HostId, OrgId, RuntimeKind};
use tokio::sync::{mpsc, oneshot};

use crate::owner::providers::{capabilities_for_mode, display_name_for};
use crate::runtime::{
    ChatApprovalDecision, ChatApprovalRequest, ChatProviderError, ChatProviderTurnOutput,
    ChatProviderTurnRequest, ChatTurnEvent, HarnessCapabilities, HarnessProvider,
    HarnessProviderDescriptor,
};

use super::protocol::{
    HostRpcErrorCode, HostRpcRequest, HostRpcResponse, RemoteMcpBridgePayload,
    RemoteTurnStartPayload, TunnelFrame,
};
use super::registry::{HostRegistry, HostRegistryError, InboundTurnApprovalMessage};

const CONTROL_RPC_TIMEOUT: Duration = Duration::from_secs(15);

/// Configuration for executing an agent's single harness on a linked remote host.
#[derive(Clone)]
pub struct RemoteHostProviderConfig {
    pub host_id: HostId,
    pub host_name: String,
    pub runtime_kind: RuntimeKind,
    pub mode: String,
    pub binary_path: Option<String>,
    pub ws_url: Option<String>,
    pub api_base_url: Option<String>,
    /// Optional explicit API key / external WS token (NEVER a CLI OAuth token).
    pub api_secret: Option<String>,
}

impl fmt::Debug for RemoteHostProviderConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteHostProviderConfig")
            .field("host_id", &self.host_id)
            .field("host_name", &self.host_name)
            .field("runtime_kind", &self.runtime_kind)
            .field("mode", &self.mode)
            .field("has_api_secret", &self.api_secret.is_some())
            .finish()
    }
}

/// [`HarnessProvider`] delegating turn execution over a live `dispatch-host` WebSocket tunnel.
#[derive(Clone)]
pub struct RemoteHostHarnessProvider {
    config: RemoteHostProviderConfig,
    registry: HostRegistry,
}

impl fmt::Debug for RemoteHostHarnessProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteHostHarnessProvider")
            .field("config", &self.config)
            .finish()
    }
}

impl RemoteHostHarnessProvider {
    pub fn new(config: RemoteHostProviderConfig, registry: HostRegistry) -> Self {
        Self { config, registry }
    }
}

#[async_trait]
impl HarnessProvider for RemoteHostHarnessProvider {
    fn runtime_kind(&self) -> RuntimeKind {
        self.config.runtime_kind
    }

    fn descriptor(&self) -> HarnessProviderDescriptor {
        let mode_caps = capabilities_for_mode(self.config.runtime_kind, &self.config.mode);
        HarnessProviderDescriptor {
            runtime_kind: self.config.runtime_kind,
            provider_id: format!(
                "remote:{}:{}",
                self.config.host_id.as_str(),
                self.config.mode
            ),
            display_name: format!(
                "{} ({})",
                display_name_for(self.config.runtime_kind),
                self.config.host_name
            ),
            configured: true,
            models: Vec::new(),
            capabilities: HarnessCapabilities {
                supports_streaming: mode_caps.supports_streaming,
                supports_session_resume: mode_caps.supports_session_resume,
                supports_mcp: mode_caps.supports_mcp,
                supports_steer: mode_caps.supports_steer,
                supports_interrupt: mode_caps.supports_interrupt,
                supports_worktree_edits: mode_caps.supports_worktree_edits,
            },
        }
    }

    async fn run_turn(
        &self,
        req: ChatProviderTurnRequest,
        event_tx: mpsc::Sender<ChatTurnEvent>,
    ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
        if !self.registry.is_online(&self.config.host_id) {
            return Err(ChatProviderError::Unavailable {
                reason: format!(
                    "Assigned host `{}` is currently offline. Check Settings → Hosts to reconnect it.",
                    self.config.host_name
                ),
                retryable: true,
            });
        }

        let (approval_tx, mut approval_rx) = mpsc::channel::<InboundTurnApprovalMessage>(32);
        let (_conn_id, _turn_guard) = self
            .registry
            .register_turn_channels(
                &self.config.host_id,
                req.turn_id.clone(),
                event_tx,
                approval_tx,
            )
            .map_err(|_| ChatProviderError::Unavailable {
                reason: format!(
                    "Assigned host `{}` disconnected before starting the turn.",
                    self.config.host_name
                ),
                retryable: true,
            })?;

        let approval_bridge = req.approval_bridge.clone();
        let registry_for_approvals = self.registry.clone();
        let host_id_for_approvals = self.config.host_id.clone();

        // Spawn bidirectional approval bridge forwarding remote `TurnApprovalRequest` frames
        // to `ChatRuntimeEngine`'s `ChatApprovalBridge` (creating real DecisionCards + SSE)
        // and sending `TurnApprovalResponse` back over the tunnel.
        let (stop_approvals_tx, mut stop_approvals_rx) = oneshot::channel::<()>();
        let active_waiters: Arc<
            StdMutex<HashMap<String, (DecisionCardId, oneshot::Sender<(String, String)>)>>,
        > = Arc::new(StdMutex::new(HashMap::new()));
        let active_waiters_for_task = Arc::clone(&active_waiters);

        let approval_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut stop_approvals_rx => {
                        break;
                    }
                    msg = approval_rx.recv() => {
                        let Some(msg) = msg else {
                            break;
                        };
                        match msg {
                            InboundTurnApprovalMessage::Request {
                                approval_id,
                                action,
                                summary,
                                repository,
                            } => {
                                let Some(ref bridge) = approval_bridge else {
                                    let _ = registry_for_approvals
                                        .send_frame(
                                            &host_id_for_approvals,
                                            TunnelFrame::TurnApprovalResponse {
                                                approval_id,
                                                approved: false,
                                                decision_card_id: None,
                                                resolution: "declined".to_string(),
                                                reason: Some("live approval bridge unavailable".to_string()),
                                            },
                                        )
                                        .await;
                                    continue;
                                };
                                let bridge = Arc::clone(bridge);
                                let registry = registry_for_approvals.clone();
                                let host_id = host_id_for_approvals.clone();
                                let waiters_map = Arc::clone(&active_waiters_for_task);
                                tokio::spawn(async move {
                                    let pending = bridge
                                        .request_approval(ChatApprovalRequest {
                                            action,
                                            summary,
                                            repository,
                                        })
                                        .await;
                                    let Some(mut pending) = pending else {
                                        let _ = registry
                                            .send_frame(
                                                &host_id,
                                                TunnelFrame::TurnApprovalResponse {
                                                    approval_id,
                                                    approved: false,
                                                    decision_card_id: None,
                                                    resolution: "declined".to_string(),
                                                    reason: Some(
                                                        "approval blocked: missing product or policy context"
                                                            .to_string(),
                                                    ),
                                                },
                                            )
                                            .await;
                                        return;
                                    };
                                    let card_id = pending.decision_card_id().clone();
                                    let (cancel_tx, mut cancel_rx) = oneshot::channel::<(String, String)>();
                                    {
                                        let mut map = waiters_map.lock().unwrap_or_else(|e| e.into_inner());
                                        map.insert(approval_id.clone(), (card_id.clone(), cancel_tx));
                                    }

                                    let decision = tokio::select! {
                                        res = pending.receiver_mut() => {
                                            waiters_map.lock().unwrap_or_else(|e| e.into_inner()).remove(&approval_id);
                                            res.ok()
                                        }
                                        cancel = &mut cancel_rx => {
                                            waiters_map.lock().unwrap_or_else(|e| e.into_inner()).remove(&approval_id);
                                            if pending.take_waiter() {
                                                let (resolution, reason) = cancel.unwrap_or_else(|_| (
                                                    "cancelled".to_string(),
                                                    "Remote turn ended before approval resolution".to_string(),
                                                ));
                                                let _ = bridge.cancel_approval(&card_id, &resolution, &reason).await;
                                            }
                                            None
                                        }
                                    };

                                    if let Some(dec) = decision {
                                        let frame = match dec {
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
                                        };
                                        let _ = registry.send_frame(&host_id, frame).await;
                                    }
                                });
                            }
                            InboundTurnApprovalMessage::Cancel {
                                approval_id,
                                resolution,
                                reason,
                                ..
                            } => {
                                let removed = active_waiters_for_task
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .remove(&approval_id);
                                if let Some((_, cancel_tx)) = removed {
                                    let _ = cancel_tx.send((resolution, reason));
                                }
                            }
                        }
                    }
                }
            }
            // Cancel any remaining open approval waiters when the turn ends or disconnects.
            let remaining: Vec<oneshot::Sender<(String, String)>> = {
                let mut map = active_waiters_for_task
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                map.drain().map(|(_, (_, tx))| tx).collect()
            };
            for cancel_tx in remaining {
                let _ = cancel_tx.send((
                    "cancelled".to_string(),
                    "Remote host turn terminated before approval was resolved".to_string(),
                ));
            }
        });

        let payload = RemoteTurnStartPayload {
            org_id: req.org_id,
            session_id: req.session_id,
            turn_id: req.turn_id,
            turn_seq: req.turn_seq,
            agent_id: req.agent_id,
            agent_name: req.agent_name,
            agent_role: req.agent_role,
            runtime_kind: self.config.runtime_kind,
            mode: self.config.mode.clone(),
            binary_path: self.config.binary_path.clone(),
            ws_url: self.config.ws_url.clone(),
            api_base_url: self.config.api_base_url.clone(),
            api_secret: self.config.api_secret.clone(),
            model: req.model,
            profile: req.profile,
            prompt: req.prompt,
            workspace_context: req.workspace_context,
            history: req.history,
            effective_autonomy: req.effective_autonomy,
            working_directory: req.working_directory,
            repository: req.repository,
            base_ref: req.base_ref,
            existing_handle: req.existing_handle,
            mcp_bridge: req.mcp_bridge.map(|b| RemoteMcpBridgePayload {
                server_url: b.endpoint_url,
                worker_token: b.worker_token.expose().to_string(),
                extra_env: b.extra_env,
            }),
            timeout_ms: req.timeout.as_millis().min(u64::MAX as u128) as u64,
            approval_timeout_ms: req
                .approval_timeout
                .map(|d| d.as_millis().min(u64::MAX as u128) as u64),
        };

        let rpc_timeout = req.timeout.saturating_add(Duration::from_secs(15));
        let rpc_res = self
            .registry
            .call_rpc(
                &self.config.host_id,
                HostRpcRequest::TurnStart {
                    req: Box::new(payload),
                },
                rpc_timeout,
            )
            .await;

        let _ = stop_approvals_tx.send(());
        let _ = approval_task.await;

        match rpc_res {
            Ok(HostRpcResponse::TurnCompleted { output }) => Ok(output.into()),
            Ok(_) => Err(ChatProviderError::Unavailable {
                reason: "Remote host returned an unexpected response for turn/start".to_string(),
                retryable: true,
            }),
            Err(err) => Err(map_registry_err_to_chat_err(&self.config.host_name, err)),
        }
    }

    async fn steer_turn(
        &self,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        guidance: &str,
    ) -> Result<(), ChatProviderError> {
        let res = self
            .registry
            .call_rpc(
                &self.config.host_id,
                HostRpcRequest::TurnSteer {
                    session_id: session_id.clone(),
                    turn_id: turn_id.clone(),
                    guidance: guidance.to_string(),
                },
                CONTROL_RPC_TIMEOUT,
            )
            .await;
        match res {
            Ok(_) => Ok(()),
            Err(err) => Err(map_registry_err_to_chat_err(&self.config.host_name, err)),
        }
    }

    async fn interrupt_turn(
        &self,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        reason: &str,
    ) -> Result<(), ChatProviderError> {
        let res = self
            .registry
            .call_rpc(
                &self.config.host_id,
                HostRpcRequest::TurnInterrupt {
                    session_id: session_id.clone(),
                    turn_id: turn_id.clone(),
                    reason: reason.to_string(),
                },
                CONTROL_RPC_TIMEOUT,
            )
            .await;
        match res {
            Ok(_) => Ok(()),
            Err(err) => Err(map_registry_err_to_chat_err(&self.config.host_name, err)),
        }
    }

    async fn evict_session(&self, org_id: &OrgId, session_id: &ChatSessionId) {
        let _ = self
            .registry
            .call_rpc(
                &self.config.host_id,
                HostRpcRequest::SessionCompact {
                    org_id: org_id.clone(),
                    session_id: session_id.clone(),
                },
                CONTROL_RPC_TIMEOUT,
            )
            .await;
    }
}

fn map_registry_err_to_chat_err(host_name: &str, err: HostRegistryError) -> ChatProviderError {
    match err {
        HostRegistryError::HostOffline => ChatProviderError::Unavailable {
            reason: format!(
                "Assigned host `{host_name}` is offline or disconnected mid-turn. Check Settings → Hosts."
            ),
            retryable: true,
        },
        HostRegistryError::Timeout => ChatProviderError::Unavailable {
            reason: format!("Timed out waiting for remote host `{host_name}`."),
            retryable: true,
        },
        HostRegistryError::Transport(reason) => ChatProviderError::Unavailable {
            reason,
            retryable: true,
        },
        HostRegistryError::Remote {
            code,
            message,
            partial_text,
            retryable,
        } => match code {
            HostRpcErrorCode::Unconfigured | HostRpcErrorCode::BinaryMissing => {
                ChatProviderError::Unavailable {
                    reason: message,
                    retryable: false,
                }
            }
            HostRpcErrorCode::UnsupportedCapability => ChatProviderError::UnsupportedCapability(
                "operation not supported by remote harness",
            ),
            HostRpcErrorCode::HandleExpired => ChatProviderError::HandleExpired { reason: message },
            HostRpcErrorCode::TurnNotRunning => ChatProviderError::TurnNotRunning,
            HostRpcErrorCode::Interrupted => ChatProviderError::Interrupted {
                partial_text,
                reason: message,
            },
            _ => ChatProviderError::Unavailable {
                reason: message,
                retryable,
            },
        },
    }
}
