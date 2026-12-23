//! Remote [`HarnessProvider`] forwarding live chat turns, streaming events, bidirectional tool
//! approvals, steer, interrupt, and session compaction over a linked `dispatch-host` tunnel.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use dispatch_core::{ChatSessionId, ChatTurnId, DecisionCardId, HostId, OrgId, RuntimeKind};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;

use crate::owner::providers::{capabilities_for_mode, display_name_for};
use crate::runtime::{
    CancelApprovalOutcome, ChatApprovalDecision, ChatApprovalRequest, ChatProviderError,
    ChatProviderTurnOutput, ChatProviderTurnRequest, ChatTurnEvent, HarnessCapabilities,
    HarnessProvider, HarnessProviderDescriptor,
};

use super::protocol::{
    HostRpcErrorCode, HostRpcRequest, HostRpcResponse, RemoteCancelApprovalOutcome,
    RemoteMcpBridgePayload, RemoteTurnStartPayload, TunnelFrame,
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

        let (approval_tx, mut approval_rx) = mpsc::channel::<InboundTurnApprovalMessage>(64);
        let (conn_id, _turn_guard) = self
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
        // to `ChatRuntimeEngine`'s `ChatApprovalBridge` (creating real DecisionCards + SSE),
        // returning the real `DecisionCardId` via `TurnApprovalRegistered`, forwarding owner
        // resolutions via `TurnApprovalResponse`, and returning real CAS `CancelApprovalOutcome`
        // via `TurnApprovalCancelAck`. All approval state is consolidated under a single mutex
        // (`ApprovalCoordinatorState`) so Cancel vs registration and removal vs resolution are
        // strictly atomic, and all spawned tasks are joined in a `JoinSet` before `run_turn` exits.
        let (stop_approvals_tx, mut stop_approvals_rx) = oneshot::channel::<()>();
        type WaiterEntry = (DecisionCardId, oneshot::Sender<(String, String, bool)>);
        #[derive(Default)]
        struct ApprovalCoordinatorState {
            active_waiters: HashMap<String, WaiterEntry>,
            cancelled_ids: HashMap<String, (String, String)>,
            resolved_ids: HashSet<String>,
            resolved_cards: HashSet<DecisionCardId>,
            shutting_down: bool,
        }
        let coordinator = Arc::new(StdMutex::new(ApprovalCoordinatorState::default()));
        let coordinator_for_task = Arc::clone(&coordinator);

        let approval_task = tokio::spawn(async move {
            let mut join_set: JoinSet<()> = JoinSet::new();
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
                                let (is_shutting_down, pre_cancelled) = {
                                    let mut st = coordinator_for_task
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner());
                                    (st.shutting_down, st.cancelled_ids.remove(&approval_id))
                                };
                                if is_shutting_down || pre_cancelled.is_some() {
                                    let _ = registry_for_approvals
                                        .send_frame_on_connection(
                                            &host_id_for_approvals,
                                            conn_id,
                                            TunnelFrame::TurnApprovalRegistered {
                                                approval_id: approval_id.clone(),
                                                decision_card_id: None,
                                            },
                                        )
                                        .await;
                                    if pre_cancelled.is_some() {
                                        let _ = registry_for_approvals
                                            .send_frame_on_connection(
                                                &host_id_for_approvals,
                                                conn_id,
                                                TunnelFrame::TurnApprovalCancelAck {
                                                    approval_id,
                                                    outcome: RemoteCancelApprovalOutcome::Cancelled,
                                                },
                                            )
                                            .await;
                                    }
                                    continue;
                                }

                                let Some(ref bridge) = approval_bridge else {
                                    let _ = registry_for_approvals
                                        .send_frame_on_connection(
                                            &host_id_for_approvals,
                                            conn_id,
                                            TunnelFrame::TurnApprovalRegistered {
                                                approval_id: approval_id.clone(),
                                                decision_card_id: None,
                                            },
                                        )
                                        .await;
                                    let _ = registry_for_approvals
                                        .send_frame_on_connection(
                                            &host_id_for_approvals,
                                            conn_id,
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
                                let coord = Arc::clone(&coordinator_for_task);

                                join_set.spawn(async move {
                                    if coord.lock().unwrap_or_else(|e| e.into_inner()).shutting_down {
                                        return;
                                    }
                                    let pending = bridge
                                        .request_approval(ChatApprovalRequest {
                                            action,
                                            summary,
                                            repository,
                                        })
                                        .await;
                                    let Some(mut pending) = pending else {
                                        let _ = registry
                                            .send_frame_on_connection(
                                                &host_id,
                                                conn_id,
                                                TunnelFrame::TurnApprovalRegistered {
                                                    approval_id: approval_id.clone(),
                                                    decision_card_id: None,
                                                },
                                            )
                                            .await;
                                        let _ = registry
                                            .send_frame_on_connection(
                                                &host_id,
                                                conn_id,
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

                                    // Atomically check shutdown / early-cancel AND register waiter
                                    // under the single coordinator mutex so zero TOCTOU windows exist.
                                    let (cancel_tx, mut cancel_rx) =
                                        oneshot::channel::<(String, String, bool)>();
                                    let early_abort = {
                                        let mut st = coord.lock().unwrap_or_else(|e| e.into_inner());
                                        let early_cancel = st.cancelled_ids.remove(&approval_id);
                                        if st.shutting_down || early_cancel.is_some() {
                                            Some(early_cancel)
                                        } else {
                                            st.active_waiters
                                                .insert(approval_id.clone(), (card_id.clone(), cancel_tx));
                                            None
                                        }
                                    };

                                    if let Some(early_cancel) = early_abort {
                                        let (resolution, reason) = early_cancel
                                            .clone()
                                            .unwrap_or_else(|| (
                                                "cancelled".to_string(),
                                                "Remote turn ended before approval registration".to_string(),
                                            ));
                                        let outcome = if pending.take_waiter() {
                                            bridge.cancel_approval(&card_id, &resolution, &reason).await
                                        } else {
                                            CancelApprovalOutcome::AlreadyResolved
                                        };
                                        let _ = registry
                                            .send_frame_on_connection(
                                                &host_id,
                                                conn_id,
                                                TunnelFrame::TurnApprovalRegistered {
                                                    approval_id: approval_id.clone(),
                                                    decision_card_id: Some(card_id),
                                                },
                                            )
                                            .await;
                                        if early_cancel.is_some() {
                                            let _ = registry
                                                .send_frame_on_connection(
                                                    &host_id,
                                                    conn_id,
                                                    TunnelFrame::TurnApprovalCancelAck {
                                                        approval_id,
                                                        outcome: outcome.into(),
                                                    },
                                                )
                                                .await;
                                        }
                                        return;
                                    }

                                    let _ = registry
                                        .send_frame_on_connection(
                                            &host_id,
                                            conn_id,
                                            TunnelFrame::TurnApprovalRegistered {
                                                approval_id: approval_id.clone(),
                                                decision_card_id: Some(card_id.clone()),
                                            },
                                        )
                                        .await;

                                    let decision = tokio::select! {
                                        res = pending.receiver_mut() => {
                                            {
                                                let mut st = coord.lock().unwrap_or_else(|e| e.into_inner());
                                                st.active_waiters.remove(&approval_id);
                                                st.resolved_ids.insert(approval_id.clone());
                                                st.resolved_cards.insert(card_id.clone());
                                            }
                                            res.ok()
                                        }
                                        cancel = &mut cancel_rx => {
                                            {
                                                let mut st = coord.lock().unwrap_or_else(|e| e.into_inner());
                                                st.active_waiters.remove(&approval_id);
                                            }
                                            let (resolution, reason, send_ack) = cancel.unwrap_or_else(|_| (
                                                "cancelled".to_string(),
                                                "Remote turn ended before approval resolution".to_string(),
                                                false,
                                            ));
                                            let outcome = if pending.take_waiter() {
                                                bridge.cancel_approval(&card_id, &resolution, &reason).await
                                            } else {
                                                CancelApprovalOutcome::AlreadyResolved
                                            };
                                            let mut winning_decision = None;
                                            if outcome == CancelApprovalOutcome::AlreadyResolved {
                                                {
                                                    let mut st = coord.lock().unwrap_or_else(|e| e.into_inner());
                                                    st.resolved_ids.insert(approval_id.clone());
                                                    st.resolved_cards.insert(card_id.clone());
                                                }
                                                // Owner won storage CAS concurrently: forward the
                                                // winning decision if already ready.
                                                if let Ok(Ok(dec)) = tokio::time::timeout(
                                                    Duration::from_millis(250),
                                                    pending.receiver_mut(),
                                                )
                                                .await
                                                {
                                                    winning_decision = Some(dec);
                                                }
                                            }
                                            if send_ack {
                                                let _ = registry
                                                    .send_frame_on_connection(
                                                        &host_id,
                                                        conn_id,
                                                        TunnelFrame::TurnApprovalCancelAck {
                                                            approval_id: approval_id.clone(),
                                                            outcome: outcome.into(),
                                                        },
                                                    )
                                                    .await;
                                            }
                                            winning_decision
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
                                        let _ = registry
                                            .send_frame_on_connection(&host_id, conn_id, frame)
                                            .await;
                                    }
                                });
                            }
                            InboundTurnApprovalMessage::Cancel {
                                approval_id,
                                decision_card_id,
                                resolution,
                                reason,
                            } => {
                                enum CancelAction {
                                    SignalWaiter(oneshot::Sender<(String, String, bool)>),
                                    AlreadyResolved,
                                    Stashed,
                                }
                                let action = {
                                    let mut st = coordinator_for_task
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner());
                                    if let Some((_, cancel_tx)) = st.active_waiters.remove(&approval_id) {
                                        CancelAction::SignalWaiter(cancel_tx)
                                    } else if let Some(ref cid) = decision_card_id
                                        && let Some(matched_key) = st
                                            .active_waiters
                                            .iter()
                                            .find_map(|(k, (c, _))| (c == cid).then(|| k.clone()))
                                        && let Some((_, cancel_tx)) = st.active_waiters.remove(&matched_key)
                                    {
                                        // Defense-in-depth fallback matching by `decision_card_id`.
                                        CancelAction::SignalWaiter(cancel_tx)
                                    } else if st.resolved_ids.contains(&approval_id)
                                        || decision_card_id
                                            .as_ref()
                                            .is_some_and(|cid| st.resolved_cards.contains(cid))
                                    {
                                        CancelAction::AlreadyResolved
                                    } else {
                                        st.cancelled_ids.insert(approval_id.clone(), (resolution.clone(), reason.clone()));
                                        CancelAction::Stashed
                                    }
                                };
                                match action {
                                    CancelAction::SignalWaiter(cancel_tx) => {
                                        let _ = cancel_tx.send((resolution, reason, true));
                                    }
                                    CancelAction::AlreadyResolved => {
                                        let _ = registry_for_approvals
                                            .send_frame_on_connection(
                                                &host_id_for_approvals,
                                                conn_id,
                                                TunnelFrame::TurnApprovalCancelAck {
                                                    approval_id,
                                                    outcome: RemoteCancelApprovalOutcome::AlreadyResolved,
                                                },
                                            )
                                            .await;
                                    }
                                    CancelAction::Stashed => {}
                                }
                            }
                        }
                    }
                }
            }
            // Atomically mark `shutting_down` and drain all active waiters under the single
            // coordinator mutex, then join all spawned approval tasks before returning.
            let remaining: Vec<oneshot::Sender<(String, String, bool)>> = {
                let mut st = coordinator_for_task
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                st.shutting_down = true;
                st.active_waiters.drain().map(|(_, (_, tx))| tx).collect()
            };
            for cancel_tx in remaining {
                let _ = cancel_tx.send((
                    "cancelled".to_string(),
                    "Remote host turn terminated before approval was resolved".to_string(),
                    false,
                ));
            }
            while join_set.join_next().await.is_some() {}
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
            // NEVER forward control-plane filesystem paths to a linked remote host;
            // `dispatch-host` creates its own isolated per-agent workspace directory.
            working_directory: None,
            repository: None,
            base_ref: None,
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
            .call_rpc_on_connection(
                &self.config.host_id,
                conn_id,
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
