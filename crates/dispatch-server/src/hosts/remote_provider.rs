//! Remote [`HarnessProvider`] forwarding live chat turns, streaming events, bidirectional tool
//! approvals, steer, interrupt, and session compaction over a linked `dispatch-host` tunnel.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use dispatch_core::{
    AgentId, ChatSessionId, ChatTurnId, DecisionCardId, HostId, OrgId, RuntimeKind,
};
use dispatch_kernels::runtime::epoch_fence::{ApprovalAdmission, admit_approval, current};
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::task::JoinSet;

use crate::owner::providers::{capabilities_for_mode, display_name_for};
use crate::runtime::{
    CancelApprovalOutcome, ChatApprovalBridge, ChatApprovalDecision, ChatApprovalRequest,
    ChatProviderError, ChatProviderTurnOutput, ChatProviderTurnRequest, ChatSessionCompactOutput,
    ChatSessionCompactRequest, ChatTurnEvent, HarnessCapabilities, HarnessProvider,
    HarnessProviderDescriptor, PendingChatApproval,
};

use super::protocol::{
    HostRpcErrorCode, HostRpcRequest, HostRpcResponse, RemoteCancelApprovalOutcome,
    RemoteMcpBridgePayload, RemoteTurnStartPayload, TunnelFrame,
};
use super::registry::{HostRegistry, HostRegistryError, InboundTurnApprovalMessage};

const CONTROL_RPC_TIMEOUT: Duration = Duration::from_secs(15);
const DEFAULT_TURN_RPC_TIMEOUT_GRACE: Duration = Duration::from_secs(15);
const APPROVAL_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

struct InFlightApprovalGuard {
    counter: Arc<AtomicUsize>,
    notify: Arc<Notify>,
}

impl InFlightApprovalGuard {
    fn acquire(counter: Arc<AtomicUsize>, notify: Arc<Notify>) -> Self {
        counter.fetch_add(1, Ordering::SeqCst);
        notify.notify_waiters();
        Self { counter, notify }
    }
}

impl Drop for InFlightApprovalGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::SeqCst);
        self.notify.notify_waiters();
    }
}

async fn cancel_pending_approval_with_cas(
    bridge: &dyn ChatApprovalBridge,
    pending: &mut PendingChatApproval,
    card_id: &DecisionCardId,
    resolution: &str,
    reason: &str,
) -> (CancelApprovalOutcome, Option<ChatApprovalDecision>) {
    cancel_pending_approval_with_cas_timeout(
        bridge,
        pending,
        card_id,
        resolution,
        reason,
        APPROVAL_DRAIN_TIMEOUT,
    )
    .await
}

async fn cancel_pending_approval_with_cas_timeout(
    bridge: &dyn ChatApprovalBridge,
    pending: &mut PendingChatApproval,
    card_id: &DecisionCardId,
    resolution: &str,
    reason: &str,
    drain_timeout: Duration,
) -> (CancelApprovalOutcome, Option<ChatApprovalDecision>) {
    // Use DB CAS (`bridge.cancel_approval`) as the single source of truth BEFORE calling
    // `pending.take_waiter()` so we never drop the waiter channel while `resolve_inbox_card`
    // or `resolve_chat_approval` has already committed a winning owner decision.
    let cancel_outcome = bridge.cancel_approval(card_id, resolution, reason).await;
    match cancel_outcome {
        CancelApprovalOutcome::AlreadyResolved => {
            if resolution != "timed_out" {
                let stole_waiter = pending.take_waiter();
                let effective_outcome = if stole_waiter {
                    // Server-side `on_decision_card_resolved` had NOT yet claimed the waiter and
                    // will bail out on the dead turn; report `Cancelled` so `dispatch-host` emits
                    // `ApprovalResolved(cancelled)` instead of leaving an orphaned card.
                    CancelApprovalOutcome::Cancelled
                } else {
                    // Server-side owner resolution genuinely claimed the waiter and will emit
                    // `ApprovalResolved`; report `AlreadyResolved` so `dispatch-host` suppresses
                    // duplicate `ApprovalResolved(cancelled)`.
                    CancelApprovalOutcome::AlreadyResolved
                };
                return (effective_outcome, None);
            }
            // Wait for any in-flight owner decision BEFORE sending `TurnApprovalCancelAck` so the
            // server arbitrates `AlreadyResolved` vs `Cancelled` authoritatively and always sends
            // `TurnApprovalResponse` before `TurnApprovalCancelAck` on the FIFO WebSocket stream.
            let mut decision = tokio::time::timeout(drain_timeout, pending.receiver_mut())
                .await
                .ok()
                .and_then(Result::ok);
            let stole_waiter = pending.take_waiter();
            if decision.is_none() && !stole_waiter {
                decision = pending.receiver_mut().try_recv().ok();
            }
            let effective_outcome = if decision.is_none() && stole_waiter {
                CancelApprovalOutcome::Cancelled
            } else {
                CancelApprovalOutcome::AlreadyResolved
            };
            (effective_outcome, decision)
        }
        CancelApprovalOutcome::Cancelled => {
            let _ = pending.take_waiter();
            (CancelApprovalOutcome::Cancelled, None)
        }
        CancelApprovalOutcome::Failed => {
            let removed = pending.take_waiter();
            if !removed {
                let mut decision = tokio::time::timeout(drain_timeout, pending.receiver_mut())
                    .await
                    .ok()
                    .and_then(Result::ok);
                if decision.is_none() {
                    decision = pending.receiver_mut().try_recv().ok();
                }
                if decision.is_some() {
                    return (CancelApprovalOutcome::AlreadyResolved, decision);
                }
            }
            (CancelApprovalOutcome::Failed, None)
        }
    }
}

fn build_approval_response_frame(approval_id: String, dec: ChatApprovalDecision) -> TunnelFrame {
    match dec {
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
    }
}

async fn finalize_approval_response_frame(
    bridge: &dyn ChatApprovalBridge,
    approval_id: String,
    dec: ChatApprovalDecision,
) -> TunnelFrame {
    let can_resume = bridge.on_approval_wait_finished().await;
    if !can_resume
        && let ChatApprovalDecision::Approved {
            decision_card_id, ..
        } = dec
    {
        return TunnelFrame::TurnApprovalResponse {
            approval_id,
            approved: false,
            decision_card_id: Some(decision_card_id),
            resolution: "cancelled".to_string(),
            reason: Some("Turn lease lost when resuming after approval".to_string()),
        };
    }
    build_approval_response_frame(approval_id, dec)
}

/// Configuration for executing an agent's single harness on a linked remote host.
#[derive(Clone)]
pub struct RemoteHostProviderConfig {
    pub host_id: HostId,
    pub host_name: String,
    pub agent_id: AgentId,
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
            .field("agent_id", &self.agent_id)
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
    rpc_timeout_grace: Duration,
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
        Self {
            config,
            registry,
            rpc_timeout_grace: DEFAULT_TURN_RPC_TIMEOUT_GRACE,
        }
    }

    #[cfg(test)]
    pub fn with_rpc_timeout_grace(mut self, grace: Duration) -> Self {
        self.rpc_timeout_grace = grace;
        self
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
                supports_native_compact: mode_caps.supports_native_compact,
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
            .map_err(|err| map_registry_err_to_chat_err(&self.config.host_name, err))?;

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
        type CancelSignal = (String, String, Option<String>);
        type WaiterEntry = (DecisionCardId, oneshot::Sender<CancelSignal>);
        #[derive(Default)]
        struct ApprovalCoordinatorState {
            active_waiters: HashMap<String, WaiterEntry>,
            cancelled_ids: HashMap<String, (String, String)>,
            resolved_ids: HashMap<String, RemoteCancelApprovalOutcome>,
            resolved_cards: HashMap<DecisionCardId, RemoteCancelApprovalOutcome>,
            shutting_down: bool,
        }
        let coordinator = Arc::new(StdMutex::new(ApprovalCoordinatorState::default()));
        let coordinator_for_task = Arc::clone(&coordinator);
        let in_flight_approvals = Arc::new(AtomicUsize::new(0));
        let in_flight_notify = Arc::new(Notify::new());
        let in_flight_approvals_for_task = Arc::clone(&in_flight_approvals);
        let in_flight_notify_for_task = Arc::clone(&in_flight_notify);

        let approval_task = tokio::spawn(async move {
            let mut join_set: JoinSet<()> = JoinSet::new();
            // A request owns its ID from receipt through resolution, including
            // the gap before the async bridge returns a decision card.
            let mut claimed_ids = HashSet::new();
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
                                let Some(actual) = registry_for_approvals.connection_id(&host_id_for_approvals) else {
                                    break;
                                };
                                let (admission, pre_cancelled) = {
                                    let mut st = coordinator_for_task
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner());
                                    let admission = admit_approval(
                                        actual, conn_id, claimed_ids.contains(&approval_id),
                                        st.shutting_down, st.cancelled_ids.contains_key(&approval_id),
                                    );
                                    if admission == ApprovalAdmission::Ignore {
                                        continue;
                                    }
                                    claimed_ids.insert(approval_id.clone());
                                    (admission, st.cancelled_ids.remove(&approval_id))
                                };
                                if admission == ApprovalAdmission::Reject {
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
                                let in_flight_guard = InFlightApprovalGuard::acquire(
                                    Arc::clone(&in_flight_approvals_for_task),
                                    Arc::clone(&in_flight_notify_for_task),
                                );

                                join_set.spawn(async move {
                                    let _in_flight_guard = in_flight_guard;
                                    let connected = || registry.connection_id(&host_id).is_some_and(|actual| current(actual, conn_id));
                                    if !connected() || coord.lock().unwrap_or_else(|e| e.into_inner()).shutting_down {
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
                                        oneshot::channel::<CancelSignal>();
                                    let early_abort = {
                                        let mut st = coord.lock().unwrap_or_else(|e| e.into_inner());
                                        let early_cancel = st.cancelled_ids.remove(&approval_id);
                                        if !connected() || st.shutting_down || early_cancel.is_some() {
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
                                        let (outcome, winning_decision) =
                                            cancel_pending_approval_with_cas(
                                                bridge.as_ref(),
                                                &mut pending,
                                                &card_id,
                                                &resolution,
                                                &reason,
                                            )
                                            .await;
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
                                        // Strict FIFO ordering: enqueue `TurnApprovalResponse`
                                        // BEFORE recording `resolved_ids` and BEFORE sending
                                        // `TurnApprovalCancelAck`.
                                        drop(pending);
                                        if let Some(dec) = winning_decision {
                                            let frame = finalize_approval_response_frame(
                                                bridge.as_ref(),
                                                approval_id.clone(),
                                                dec,
                                            )
                                            .await;
                                            let _ = registry
                                                .send_frame_on_connection(&host_id, conn_id, frame)
                                                .await;
                                        } else if early_cancel.is_some()
                                            && resolution == "timed_out"
                                        {
                                            // Remote bounded-timeout cancel declines only this tool
                                            // call and resumes executing the turn, so perform the
                                            // final lease check and MCP worker-token renewal before
                                            // acknowledging.
                                            let _ = bridge.on_approval_wait_finished().await;
                                        }
                                        {
                                            let mut st =
                                                coord.lock().unwrap_or_else(|e| e.into_inner());
                                            let remote_outcome: RemoteCancelApprovalOutcome =
                                                outcome.into();
                                            st.resolved_ids
                                                .insert(approval_id.clone(), remote_outcome);
                                            st.resolved_cards
                                                .insert(card_id.clone(), remote_outcome);
                                        }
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

                                    tokio::select! {
                                        res = pending.receiver_mut() => {
                                            let removed_self = {
                                                let mut st = coord.lock().unwrap_or_else(|e| e.into_inner());
                                                st.active_waiters.remove(&approval_id).is_some()
                                            };
                                            match res {
                                                Ok(dec) => {
                                                    // Drop `pending` first so any approval wait
                                                    // heartbeat stops before resuming.
                                                    drop(pending);
                                                    // Strict FIFO ordering: enqueue `TurnApprovalResponse`
                                                    // BEFORE recording `resolved_ids` and BEFORE any
                                                    // `TurnApprovalCancelAck`.
                                                    let frame = finalize_approval_response_frame(
                                                        bridge.as_ref(),
                                                        approval_id.clone(),
                                                        dec,
                                                    )
                                                    .await;
                                                    let _ = registry
                                                        .send_frame_on_connection(
                                                            &host_id, conn_id, frame,
                                                        )
                                                        .await;
                                                    let late_cancel_ack_id = {
                                                        let mut st = coord
                                                            .lock()
                                                            .unwrap_or_else(|e| e.into_inner());
                                                        st.resolved_ids.insert(
                                                            approval_id.clone(),
                                                            RemoteCancelApprovalOutcome::AlreadyResolved,
                                                        );
                                                        st.resolved_cards.insert(
                                                            card_id.clone(),
                                                            RemoteCancelApprovalOutcome::AlreadyResolved,
                                                        );
                                                        if removed_self {
                                                            if st.cancelled_ids.remove(&approval_id).is_some() {
                                                                Some(approval_id.clone())
                                                            } else if st.cancelled_ids.remove(card_id.as_str()).is_some() {
                                                                Some(card_id.as_str().to_string())
                                                            } else {
                                                                None
                                                            }
                                                        } else {
                                                            None
                                                        }
                                                    };
                                                    if !removed_self {
                                                        let (_, _, ack_approval_id) =
                                                            cancel_rx.await.unwrap_or_else(|_| (
                                                                "cancelled".to_string(),
                                                                "Remote turn ended before approval resolution".to_string(),
                                                                None,
                                                            ));
                                                        if let Some(ack_id) = ack_approval_id {
                                                            let _ = registry
                                                                .send_frame_on_connection(
                                                                    &host_id,
                                                                    conn_id,
                                                                    TunnelFrame::TurnApprovalCancelAck {
                                                                        approval_id: ack_id,
                                                                        outcome: RemoteCancelApprovalOutcome::AlreadyResolved,
                                                                    },
                                                                )
                                                                .await;
                                                        }
                                                    } else if let Some(ack_id) = late_cancel_ack_id {
                                                        let _ = registry
                                                            .send_frame_on_connection(
                                                                &host_id,
                                                                conn_id,
                                                                TunnelFrame::TurnApprovalCancelAck {
                                                                    approval_id: ack_id,
                                                                    outcome: RemoteCancelApprovalOutcome::AlreadyResolved,
                                                                },
                                                            )
                                                            .await;
                                                    }
                                                }
                                                Err(_) => {
                                                    if !removed_self {
                                                        let (resolution, reason, ack_approval_id) =
                                                            cancel_rx.await.unwrap_or_else(|_| (
                                                                "cancelled".to_string(),
                                                                "Remote turn ended before approval resolution".to_string(),
                                                                None,
                                                            ));
                                                        let o = bridge
                                                            .cancel_approval(&card_id, &resolution, &reason)
                                                            .await;
                                                        let stole_waiter = pending.take_waiter();
                                                        let outcome = if o
                                                            == CancelApprovalOutcome::AlreadyResolved
                                                            && stole_waiter
                                                        {
                                                            CancelApprovalOutcome::Cancelled
                                                        } else {
                                                            o
                                                        };
                                                        {
                                                            let mut st = coord.lock().unwrap_or_else(|e| e.into_inner());
                                                            let remote_outcome: RemoteCancelApprovalOutcome = outcome.into();
                                                            st.resolved_ids.insert(approval_id.clone(), remote_outcome);
                                                            st.resolved_cards.insert(card_id.clone(), remote_outcome);
                                                        }
                                                        if let Some(ack_id) = ack_approval_id {
                                                            let _ = registry
                                                                .send_frame_on_connection(
                                                                    &host_id,
                                                                    conn_id,
                                                                    TunnelFrame::TurnApprovalCancelAck {
                                                                        approval_id: ack_id,
                                                                        outcome: outcome.into(),
                                                                    },
                                                                )
                                                                .await;
                                                        }
                                                    } else {
                                                        let outcome = bridge
                                                            .cancel_approval(
                                                                &card_id,
                                                                "cancelled",
                                                                "approval waiter closed before resolution",
                                                            )
                                                            .await;
                                                        let stole_waiter = pending.take_waiter();
                                                        let outcome = if outcome
                                                            == CancelApprovalOutcome::AlreadyResolved
                                                            && stole_waiter
                                                        {
                                                            CancelApprovalOutcome::Cancelled
                                                        } else {
                                                            outcome
                                                        };
                                                        let remote_outcome: RemoteCancelApprovalOutcome = outcome.into();
                                                        let late_cancel_ack_id = {
                                                            let mut st = coord.lock().unwrap_or_else(|e| e.into_inner());
                                                            st.resolved_ids.insert(approval_id.clone(), remote_outcome);
                                                            st.resolved_cards.insert(card_id.clone(), remote_outcome);
                                                            if st.cancelled_ids.remove(&approval_id).is_some() {
                                                                Some(approval_id.clone())
                                                            } else if st.cancelled_ids.remove(card_id.as_str()).is_some() {
                                                                Some(card_id.as_str().to_string())
                                                            } else {
                                                                None
                                                            }
                                                        };
                                                        if let Some(ack_id) = late_cancel_ack_id {
                                                            let _ = registry
                                                                .send_frame_on_connection(
                                                                    &host_id,
                                                                    conn_id,
                                                                    TunnelFrame::TurnApprovalCancelAck {
                                                                        approval_id: ack_id,
                                                                        outcome: remote_outcome,
                                                                    },
                                                                )
                                                                .await;
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                        cancel = &mut cancel_rx => {
                                            {
                                                let mut st = coord.lock().unwrap_or_else(|e| e.into_inner());
                                                st.active_waiters.remove(&approval_id);
                                            }
                                            let (resolution, reason, ack_approval_id) = cancel.unwrap_or_else(|_| (
                                                "cancelled".to_string(),
                                                "Remote turn ended before approval resolution".to_string(),
                                                None,
                                            ));
                                            let (outcome, winning_decision) =
                                                cancel_pending_approval_with_cas(
                                                    bridge.as_ref(),
                                                    &mut pending,
                                                    &card_id,
                                                    &resolution,
                                                    &reason,
                                                )
                                                .await;
                                            // Strict FIFO ordering: enqueue `TurnApprovalResponse`
                                            // BEFORE recording `resolved_ids` and BEFORE sending
                                            // `TurnApprovalCancelAck`.
                                            drop(pending);
                                            if let Some(dec) = winning_decision {
                                                let frame = finalize_approval_response_frame(
                                                    bridge.as_ref(),
                                                    approval_id.clone(),
                                                    dec,
                                                )
                                                .await;
                                                let _ = registry
                                                    .send_frame_on_connection(
                                                        &host_id, conn_id, frame,
                                                    )
                                                    .await;
                                            } else if ack_approval_id.is_some()
                                                && resolution == "timed_out"
                                            {
                                                // Remote bounded-timeout cancel declines only this
                                                // tool call and resumes executing the turn, so
                                                // perform the final lease check and MCP worker-token
                                                // renewal before acknowledging.
                                                let _ = bridge.on_approval_wait_finished().await;
                                            }
                                            {
                                                let mut st = coord.lock().unwrap_or_else(|e| e.into_inner());
                                                let remote_outcome: RemoteCancelApprovalOutcome = outcome.into();
                                                st.resolved_ids.insert(approval_id.clone(), remote_outcome);
                                                st.resolved_cards.insert(card_id.clone(), remote_outcome);
                                            }
                                            if let Some(ack_id) = ack_approval_id {
                                                let _ = registry
                                                    .send_frame_on_connection(
                                                        &host_id,
                                                        conn_id,
                                                        TunnelFrame::TurnApprovalCancelAck {
                                                            approval_id: ack_id,
                                                            outcome: outcome.into(),
                                                        },
                                                    )
                                                    .await;
                                            }
                                        }
                                    };
                                });
                            }
                            InboundTurnApprovalMessage::Cancel {
                                approval_id,
                                decision_card_id,
                                resolution,
                                reason,
                            } => {
                                enum CancelAction {
                                    SignalWaiter(oneshot::Sender<CancelSignal>),
                                    Resolved(RemoteCancelApprovalOutcome),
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
                                    } else if let Some(outcome) = st
                                        .resolved_ids
                                        .get(&approval_id)
                                        .copied()
                                        .or_else(|| {
                                            decision_card_id
                                                .as_ref()
                                                .and_then(|cid| st.resolved_cards.get(cid).copied())
                                        })
                                    {
                                        CancelAction::Resolved(outcome)
                                    } else {
                                        st.cancelled_ids.insert(approval_id.clone(), (resolution.clone(), reason.clone()));
                                        CancelAction::Stashed
                                    }
                                };
                                match action {
                                    CancelAction::SignalWaiter(cancel_tx) => {
                                        let _ = cancel_tx.send((resolution, reason, Some(approval_id)));
                                    }
                                    CancelAction::Resolved(outcome) => {
                                        let _ = registry_for_approvals
                                            .send_frame_on_connection(
                                                &host_id_for_approvals,
                                                conn_id,
                                                TunnelFrame::TurnApprovalCancelAck {
                                                    approval_id,
                                                    outcome,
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
            let remaining: Vec<oneshot::Sender<CancelSignal>> = {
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
                    None,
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
                comms_room_scoped: b.comms_room_scoped,
            }),
            timeout_ms: req.timeout.as_millis().min(u64::MAX as u128) as u64,
            approval_timeout_ms: req
                .approval_timeout
                .map(|d| d.as_millis().min(u64::MAX as u128) as u64),
        };

        let rpc_timeout = req.timeout.saturating_add(self.rpc_timeout_grace);
        let rpc_res = self
            .registry
            .call_rpc_on_connection_pausable(
                &self.config.host_id,
                conn_id,
                HostRpcRequest::TurnStart {
                    req: Box::new(payload),
                },
                rpc_timeout,
                in_flight_approvals,
                in_flight_notify,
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

    async fn compact_session(
        &self,
        req: ChatSessionCompactRequest,
    ) -> Result<ChatSessionCompactOutput, ChatProviderError> {
        if !self.capabilities().supports_native_compact {
            return Err(ChatProviderError::UnsupportedCapability("compact_session"));
        }
        let connection_id = match self
            .registry
            .native_compact_connection(&self.config.host_id)
        {
            Some((id, Some(true))) => id,
            Some((_, Some(false))) => {
                return Err(ChatProviderError::UnsupportedCapability(
                    "session_native_compact_rpc",
                ));
            }
            Some((_, None)) => {
                return Err(ChatProviderError::Unavailable {
                    reason: format!(
                        "Assigned host `{}` is still completing its tunnel handshake; retry context compaction momentarily.",
                        self.config.host_name
                    ),
                    retryable: true,
                });
            }
            None => {
                return Err(ChatProviderError::Unavailable {
                    reason: format!(
                        "Assigned host `{}` is currently offline. Check Settings → Hosts to reconnect it.",
                        self.config.host_name
                    ),
                    retryable: true,
                });
            }
        };
        let rpc_timeout = req
            .timeout
            .saturating_add(self.rpc_timeout_grace)
            .max(CONTROL_RPC_TIMEOUT);
        let res = self
            .registry
            .call_rpc_on_connection(
                &self.config.host_id,
                connection_id,
                HostRpcRequest::SessionNativeCompact {
                    org_id: req.org_id,
                    session_id: req.session_id,
                    agent_id: self.config.agent_id.clone(),
                    runtime_kind: self.config.runtime_kind,
                    mode: self.config.mode.clone(),
                    binary_path: self.config.binary_path.clone(),
                    ws_url: self.config.ws_url.clone(),
                    api_base_url: self.config.api_base_url.clone(),
                    api_secret: self.config.api_secret.clone(),
                    existing_handle: req.existing_handle,
                    timeout_ms: req.timeout.as_millis().min(u64::MAX as u128) as u64,
                },
                rpc_timeout,
            )
            .await;
        match res {
            Ok(HostRpcResponse::SessionNativeCompacted {
                updated_handle,
                used_tokens,
                max_tokens,
            }) => Ok(ChatSessionCompactOutput {
                updated_handle,
                used_tokens,
                max_tokens,
            }),
            Ok(_) => Err(ChatProviderError::Unavailable {
                reason: "Remote host returned an unexpected response for native session compaction"
                    .to_string(),
                retryable: true,
            }),
            Err(HostRegistryError::Remote {
                code: HostRpcErrorCode::UnsupportedCapability,
                ..
            }) => Err(ChatProviderError::UnsupportedCapability("compact_session")),
            Err(HostRegistryError::Remote {
                code: HostRpcErrorCode::BadRequest,
                message,
                ..
            }) if {
                let lower = message.to_ascii_lowercase();
                lower.contains("unknown variant")
                    && (lower.contains("session_native_compact")
                        || lower.contains("sessionnativecompact"))
            } =>
            {
                Err(ChatProviderError::UnsupportedCapability("compact_session"))
            }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hosts::protocol::{
        HostRpcResult, InstalledRuntimesSummary, RemoteTurnOutput, TunnelFrame,
    };
    use crate::hosts::registry::{HostNativeCompactSupport, LiveHostMetadata};
    use chrono::Utc;
    use dispatch_core::{ActionType, AgentId, ChatAutonomyMode, ChatSessionId, ChatTurnId, HostId};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    struct StaticCardBridge {
        card_id: DecisionCardId,
        decision_tx: StdMutex<Option<oneshot::Sender<ChatApprovalDecision>>>,
        cancel_calls: AtomicUsize,
    }

    impl StaticCardBridge {
        fn new(card_id: &str) -> Self {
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

    #[tokio::test]
    async fn cancel_fallback_by_decision_card_id_echoes_incoming_approval_id_in_ack() {
        let registry = HostRegistry::new();
        let org_id = OrgId::new("org_test_remote_cancel").unwrap();
        let host_id = HostId::new("host_test_cancel").unwrap();
        let now = Utc::now();
        let mut registered = registry.register_connection(
            host_id.clone(),
            LiveHostMetadata {
                org_id: org_id.clone(),
                hostname: Some("worker".to_string()),
                os: Some("linux".to_string()),
                arch: Some("x86_64".to_string()),
                daemon_version: Some("0.1.0".to_string()),
                installed_runtimes: InstalledRuntimesSummary::default(),
                supports_native_compact_rpc: Some(true),
                connected_at: now,
                last_seen_at: now,
            },
        );
        let conn_id = registered.connection_id;

        let provider = RemoteHostHarnessProvider::new(
            RemoteHostProviderConfig {
                host_id: host_id.clone(),
                host_name: "Worker".to_string(),
                agent_id: AgentId::new("agent_worker_test").unwrap(),
                runtime_kind: RuntimeKind::Codex,
                mode: "managed_local".to_string(),
                binary_path: None,
                ws_url: None,
                api_base_url: None,
                api_secret: None,
            },
            registry.clone(),
        );

        let bridge = Arc::new(StaticCardBridge::new("dec_fallback_42"));
        let session_id = ChatSessionId::new("cses_cancel_test").unwrap();
        let turn_id = ChatTurnId::new("cturn_cancel_test").unwrap();
        let agent_id = AgentId::new("agent_cancel_test").unwrap();
        let (event_tx, _event_rx) = mpsc::channel(16);

        let turn_req = ChatProviderTurnRequest {
            org_id,
            session_id,
            turn_id: turn_id.clone(),
            turn_seq: 1,
            agent_id,
            agent_name: "Worker Agent".to_string(),
            agent_role: "Engineer".to_string(),
            model: None,
            profile: None,
            prompt: "hello".to_string(),
            workspace_context: String::new(),
            history: Vec::new(),
            effective_autonomy: ChatAutonomyMode::ApprovalRequired,
            working_directory: None,
            repository: None,
            base_ref: None,
            existing_handle: None,
            mcp_bridge: None,
            timeout: Duration::from_secs(10),
            approval_bridge: Some(bridge.clone()),
            approval_timeout: Some(Duration::from_secs(5)),
        };

        let run_handle = tokio::spawn(async move { provider.run_turn(turn_req, event_tx).await });

        // Wait for outbound TurnStart RPC request.
        let rpc_req_id =
            match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
                .await
                .expect("expected TurnStart frame")
                .expect("outbound channel open")
            {
                TunnelFrame::RpcRequest { request_id, .. } => request_id,
                other => panic!("expected RpcRequest, got {other:?}"),
            };

        // Duplicate deliveries before registration must share the original
        // waiter. A second registration would displace it and break cancel.
        for _ in 0..2 {
            registry
                .handle_inbound_frame(
                    &host_id,
                    conn_id,
                    TunnelFrame::TurnApprovalRequest {
                        turn_id: turn_id.clone(),
                        approval_id: "happr_orig".to_string(),
                        action: ActionType::RunTests,
                        summary: "Run command".to_string(),
                        repository: None,
                    },
                )
                .await;
        }

        // Server registers DecisionCard and sends TurnApprovalRegistered.
        match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
            .await
            .expect("expected TurnApprovalRegistered")
            .expect("outbound channel open")
        {
            TunnelFrame::TurnApprovalRegistered {
                approval_id,
                decision_card_id,
            } => {
                assert_eq!(approval_id, "happr_orig");
                assert_eq!(
                    decision_card_id.as_ref().map(|c| c.as_str()),
                    Some("dec_fallback_42")
                );
            }
            other => panic!("expected TurnApprovalRegistered, got {other:?}"),
        }

        // Remote host sends Cancel using `decision_card_id` fallback (incoming `approval_id`
        // differs from `"happr_orig"`). Server MUST echo the incoming `approval_id` in the ACK.
        registry
            .handle_inbound_frame(
                &host_id,
                conn_id,
                TunnelFrame::TurnApprovalCancel {
                    approval_id: "dec_fallback_42".to_string(),
                    decision_card_id: Some(DecisionCardId::new("dec_fallback_42").unwrap()),
                    resolution: "timed_out".to_string(),
                    reason: "approval timed out".to_string(),
                },
            )
            .await;

        match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
            .await
            .expect("expected TurnApprovalCancelAck")
            .expect("outbound channel open")
        {
            TunnelFrame::TurnApprovalCancelAck {
                approval_id,
                outcome,
            } => {
                assert_eq!(
                    approval_id, "dec_fallback_42",
                    "TurnApprovalCancelAck must echo incoming Cancel approval_id"
                );
                assert_eq!(outcome, RemoteCancelApprovalOutcome::Cancelled);
            }
            other => panic!("expected TurnApprovalCancelAck, got {other:?}"),
        }
        assert_eq!(bridge.cancel_calls.load(Ordering::SeqCst), 1);

        // Complete the TurnStart RPC cleanly so `run_turn` exits.
        registry
            .handle_inbound_frame(
                &host_id,
                conn_id,
                TunnelFrame::RpcResponse {
                    request_id: rpc_req_id,
                    result: HostRpcResult::Ok {
                        payload: HostRpcResponse::TurnCompleted {
                            output: RemoteTurnOutput {
                                new_handle: None,
                                final_text: Some("done".to_string()),
                                model: None,
                                interrupted: false,
                            },
                        },
                    },
                },
            )
            .await;

        let out = run_handle.await.unwrap().expect("turn should complete");
        assert_eq!(out.final_text.as_deref(), Some("done"));
        assert_eq!(bridge.cancel_calls.load(Ordering::SeqCst), 1);
        assert!(registered.outbound_rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn cancel_calls_bridge_cas_before_taking_waiter_so_owner_wins_decision_is_preserved() {
        struct OwnerWinsCasBridge {
            card_id: DecisionCardId,
            decision_tx: Arc<StdMutex<Option<oneshot::Sender<ChatApprovalDecision>>>>,
            waiter_taken: Arc<AtomicBool>,
        }

        #[async_trait]
        impl ChatApprovalBridge for OwnerWinsCasBridge {
            async fn request_approval(
                &self,
                _req: ChatApprovalRequest,
            ) -> Option<PendingChatApproval> {
                let (tx, rx) = oneshot::channel();
                *self.decision_tx.lock().unwrap() = Some(tx);
                let tx_slot = Arc::clone(&self.decision_tx);
                let taken_flag = Arc::clone(&self.waiter_taken);
                Some(PendingChatApproval::new(
                    self.card_id.clone(),
                    rx,
                    move || {
                        taken_flag.store(true, Ordering::SeqCst);
                        // Mirrors `EngineChatApprovalBridge`: taking the waiter removes & drops `tx`.
                        tx_slot.lock().unwrap().take().is_some()
                    },
                ))
            }

            async fn cancel_approval(
                &self,
                card_id: &DecisionCardId,
                _resolution: &str,
                _reason: &str,
            ) -> CancelApprovalOutcome {
                // Verify `take_waiter()` has NOT been called yet (which would have dropped `tx`).
                assert!(
                    !self.waiter_taken.load(Ordering::SeqCst),
                    "bridge.cancel_approval must run BEFORE pending.take_waiter()"
                );
                // Simulate `resolve_inbox_card` winning DB CAS and delivering the owner's decision
                // on the waiter channel immediately after DB commit.
                let tx = self
                    .decision_tx
                    .lock()
                    .unwrap()
                    .take()
                    .expect("waiter tx must still be live until cancel_approval runs");
                let card = card_id.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    let _ = tx.send(ChatApprovalDecision::Approved {
                        decision_card_id: card,
                        resolution: "approved by owner".to_string(),
                    });
                });
                CancelApprovalOutcome::AlreadyResolved
            }
        }

        let registry = HostRegistry::new();
        let org_id = OrgId::new("org_test_owner_cas").unwrap();
        let host_id = HostId::new("host_test_owner_cas").unwrap();
        let now = Utc::now();
        let mut registered = registry.register_connection(
            host_id.clone(),
            LiveHostMetadata {
                org_id: org_id.clone(),
                hostname: Some("worker".to_string()),
                os: Some("linux".to_string()),
                arch: Some("x86_64".to_string()),
                daemon_version: Some("0.1.0".to_string()),
                installed_runtimes: InstalledRuntimesSummary::default(),
                supports_native_compact_rpc: Some(true),
                connected_at: now,
                last_seen_at: now,
            },
        );
        let conn_id = registered.connection_id;

        let provider = RemoteHostHarnessProvider::new(
            RemoteHostProviderConfig {
                host_id: host_id.clone(),
                host_name: "Worker".to_string(),
                agent_id: AgentId::new("agent_worker_test").unwrap(),
                runtime_kind: RuntimeKind::Codex,
                mode: "managed_local".to_string(),
                binary_path: None,
                ws_url: None,
                api_base_url: None,
                api_secret: None,
            },
            registry.clone(),
        );

        let bridge = Arc::new(OwnerWinsCasBridge {
            card_id: DecisionCardId::new("dec_owner_wins_99").unwrap(),
            decision_tx: Arc::new(StdMutex::new(None)),
            waiter_taken: Arc::new(AtomicBool::new(false)),
        });
        let session_id = ChatSessionId::new("cses_owner_cas").unwrap();
        let turn_id = ChatTurnId::new("cturn_owner_cas").unwrap();
        let agent_id = AgentId::new("agent_owner_cas").unwrap();
        let (event_tx, _event_rx) = mpsc::channel(16);

        let turn_req = ChatProviderTurnRequest {
            org_id,
            session_id,
            turn_id: turn_id.clone(),
            turn_seq: 1,
            agent_id,
            agent_name: "Worker Agent".to_string(),
            agent_role: "Engineer".to_string(),
            model: None,
            profile: None,
            prompt: "hello".to_string(),
            workspace_context: String::new(),
            history: Vec::new(),
            effective_autonomy: ChatAutonomyMode::ApprovalRequired,
            working_directory: None,
            repository: None,
            base_ref: None,
            existing_handle: None,
            mcp_bridge: None,
            timeout: Duration::from_secs(10),
            approval_bridge: Some(bridge),
            approval_timeout: Some(Duration::from_secs(5)),
        };

        let run_handle = tokio::spawn(async move { provider.run_turn(turn_req, event_tx).await });

        let rpc_req_id =
            match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
                .await
                .expect("expected TurnStart")
                .expect("outbound open")
            {
                TunnelFrame::RpcRequest { request_id, .. } => request_id,
                other => panic!("expected RpcRequest, got {other:?}"),
            };

        registry
            .handle_inbound_frame(
                &host_id,
                conn_id,
                TunnelFrame::TurnApprovalRequest {
                    turn_id: turn_id.clone(),
                    approval_id: "happr_cas".to_string(),
                    action: ActionType::RunTests,
                    summary: "Run tests".to_string(),
                    repository: None,
                },
            )
            .await;

        match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
            .await
            .expect("expected TurnApprovalRegistered")
            .expect("outbound open")
        {
            TunnelFrame::TurnApprovalRegistered { approval_id, .. } => {
                assert_eq!(approval_id, "happr_cas");
            }
            other => panic!("expected TurnApprovalRegistered, got {other:?}"),
        }

        // Send Cancel while owner resolution is committing in DB.
        registry
            .handle_inbound_frame(
                &host_id,
                conn_id,
                TunnelFrame::TurnApprovalCancel {
                    approval_id: "happr_cas".to_string(),
                    decision_card_id: Some(DecisionCardId::new("dec_owner_wins_99").unwrap()),
                    resolution: "timed_out".to_string(),
                    reason: "timed out".to_string(),
                },
            )
            .await;

        // Strict FIFO ordering: `TurnApprovalResponse` MUST arrive BEFORE `TurnApprovalCancelAck`!
        match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
            .await
            .expect("expected TurnApprovalResponse first")
            .expect("outbound open")
        {
            TunnelFrame::TurnApprovalResponse {
                approval_id,
                approved,
                resolution,
                ..
            } => {
                assert_eq!(approval_id, "happr_cas");
                assert!(approved);
                assert_eq!(resolution, "approved by owner");
            }
            other => panic!("expected TurnApprovalResponse first, got {other:?}"),
        }
        match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
            .await
            .expect("expected TurnApprovalCancelAck second")
            .expect("outbound open")
        {
            TunnelFrame::TurnApprovalCancelAck {
                approval_id,
                outcome,
            } => {
                assert_eq!(approval_id, "happr_cas");
                assert_eq!(outcome, RemoteCancelApprovalOutcome::AlreadyResolved);
            }
            other => panic!("expected TurnApprovalCancelAck second, got {other:?}"),
        }

        registry
            .handle_inbound_frame(
                &host_id,
                conn_id,
                TunnelFrame::RpcResponse {
                    request_id: rpc_req_id,
                    result: HostRpcResult::Ok {
                        payload: HostRpcResponse::TurnCompleted {
                            output: RemoteTurnOutput {
                                new_handle: None,
                                final_text: Some("cas ok".to_string()),
                                model: None,
                                interrupted: false,
                            },
                        },
                    },
                },
            )
            .await;
        let out = run_handle.await.unwrap().expect("turn should complete");
        assert_eq!(out.final_text.as_deref(), Some("cas ok"));
    }

    #[tokio::test]
    async fn remote_cancel_non_timed_out_propagates_already_resolved_only_when_owner_claimed_waiter()
     {
        struct NonTimedOutCancelBridge {
            card_id: DecisionCardId,
            owner_claimed_waiter: bool,
        }

        #[async_trait]
        impl ChatApprovalBridge for NonTimedOutCancelBridge {
            async fn request_approval(
                &self,
                _req: ChatApprovalRequest,
            ) -> Option<PendingChatApproval> {
                let (_tx, rx) = oneshot::channel();
                let claimed = self.owner_claimed_waiter;
                Some(PendingChatApproval::new(
                    self.card_id.clone(),
                    rx,
                    move || !claimed,
                ))
            }

            async fn cancel_approval(
                &self,
                _decision_card_id: &DecisionCardId,
                _resolution: &str,
                _reason: &str,
            ) -> CancelApprovalOutcome {
                CancelApprovalOutcome::AlreadyResolved
            }
        }

        // Case A: owner genuinely claimed the waiter (`take_waiter() == false`) ->
        // server reports `AlreadyResolved` so `dispatch-host` suppresses duplicate `cancelled`.
        let bridge_claimed = NonTimedOutCancelBridge {
            card_id: DecisionCardId::new("dec_claimed_1").unwrap(),
            owner_claimed_waiter: true,
        };
        let mut pending_claimed = bridge_claimed
            .request_approval(ChatApprovalRequest {
                action: ActionType::RunTests,
                summary: "claimed".to_string(),
                repository: None,
            })
            .await
            .unwrap();
        let (outcome_a, dec_a) = cancel_pending_approval_with_cas(
            &bridge_claimed,
            &mut pending_claimed,
            &bridge_claimed.card_id,
            "cancelled",
            "turn interrupted",
        )
        .await;
        assert_eq!(outcome_a, CancelApprovalOutcome::AlreadyResolved);
        assert!(dec_a.is_none());

        // Case B: DB CAS returned `AlreadyResolved`, but `take_waiter()` stole the waiter (`true`)
        // before `on_decision_card_resolved` ran -> server reports `Cancelled` so `dispatch-host`
        // emits `ApprovalResolved(cancelled)` instead of leaving an orphaned card.
        let bridge_stole = NonTimedOutCancelBridge {
            card_id: DecisionCardId::new("dec_stole_1").unwrap(),
            owner_claimed_waiter: false,
        };
        let mut pending_stole = bridge_stole
            .request_approval(ChatApprovalRequest {
                action: ActionType::RunTests,
                summary: "stole".to_string(),
                repository: None,
            })
            .await
            .unwrap();
        let (outcome_b, dec_b) = cancel_pending_approval_with_cas(
            &bridge_stole,
            &mut pending_stole,
            &bridge_stole.card_id,
            "cancelled",
            "turn interrupted",
        )
        .await;
        assert_eq!(outcome_b, CancelApprovalOutcome::Cancelled);
        assert!(dec_b.is_none());

        // Case C: `timed_out` when DB CAS returns `AlreadyResolved`, drain expires with no
        // delivered decision, and `take_waiter()` steals the waiter (`true`) -> server
        // authoritatively reports `Cancelled` so `dispatch-host` emits `ApprovalResolved(timed_out)`.
        let bridge_timeout_stole = NonTimedOutCancelBridge {
            card_id: DecisionCardId::new("dec_to_stole_1").unwrap(),
            owner_claimed_waiter: false,
        };
        let mut pending_timeout_stole = bridge_timeout_stole
            .request_approval(ChatApprovalRequest {
                action: ActionType::RunTests,
                summary: "timeout stole".to_string(),
                repository: None,
            })
            .await
            .unwrap();
        let (outcome_c, dec_c) = cancel_pending_approval_with_cas_timeout(
            &bridge_timeout_stole,
            &mut pending_timeout_stole,
            &bridge_timeout_stole.card_id,
            "timed_out",
            "approval timed out",
            Duration::from_millis(20),
        )
        .await;
        assert_eq!(outcome_c, CancelApprovalOutcome::Cancelled);
        assert!(dec_c.is_none());

        // Case D: `timed_out` when decision is buffered right as drain finishes (`!stole_waiter`):
        // `try_recv()` rescues the buffered decision and reports `AlreadyResolved` + `Some(dec)`.
        struct LastMomentRescueBridge {
            card_id: DecisionCardId,
        }
        #[async_trait]
        impl ChatApprovalBridge for LastMomentRescueBridge {
            async fn request_approval(
                &self,
                _req: ChatApprovalRequest,
            ) -> Option<PendingChatApproval> {
                let (tx, rx) = oneshot::channel();
                let card_id = self.card_id.clone();
                let tx_cell = Arc::new(StdMutex::new(Some(tx)));
                let tx_on_take = Arc::clone(&tx_cell);
                Some(PendingChatApproval::new(
                    self.card_id.clone(),
                    rx,
                    move || {
                        // Simulate owner claiming and sending right as timeout expires.
                        if let Some(tx) = tx_on_take.lock().unwrap().take() {
                            let _ = tx.send(ChatApprovalDecision::Approved {
                                decision_card_id: card_id.clone(),
                                resolution: "approved".to_string(),
                            });
                        }
                        false
                    },
                ))
            }
            async fn cancel_approval(
                &self,
                _decision_card_id: &DecisionCardId,
                _resolution: &str,
                _reason: &str,
            ) -> CancelApprovalOutcome {
                CancelApprovalOutcome::AlreadyResolved
            }
        }
        let bridge_rescue = LastMomentRescueBridge {
            card_id: DecisionCardId::new("dec_rescue_1").unwrap(),
        };
        let mut pending_rescue = bridge_rescue
            .request_approval(ChatApprovalRequest {
                action: ActionType::RunTests,
                summary: "rescue".to_string(),
                repository: None,
            })
            .await
            .unwrap();
        let (outcome_d, dec_d) = cancel_pending_approval_with_cas_timeout(
            &bridge_rescue,
            &mut pending_rescue,
            &bridge_rescue.card_id,
            "timed_out",
            "approval timed out",
            Duration::from_millis(15),
        )
        .await;
        assert_eq!(outcome_d, CancelApprovalOutcome::AlreadyResolved);
        assert!(
            dec_d
                .as_ref()
                .is_some_and(ChatApprovalDecision::is_approved),
            "try_recv() must rescue last-moment buffered owner decision"
        );
    }

    #[tokio::test]
    async fn remote_turn_suspends_rpc_timeout_during_approval_and_still_times_out_on_hang() {
        let registry = HostRegistry::new();
        let org_id = OrgId::new("org_test_remote_pause").unwrap();
        let host_id = HostId::new("host_test_pause").unwrap();
        let now = Utc::now();
        let mut registered = registry.register_connection(
            host_id.clone(),
            LiveHostMetadata {
                org_id: org_id.clone(),
                hostname: Some("worker-pause".to_string()),
                os: Some("linux".to_string()),
                arch: Some("x86_64".to_string()),
                daemon_version: Some("0.1.0".to_string()),
                installed_runtimes: InstalledRuntimesSummary::default(),
                supports_native_compact_rpc: Some(true),
                connected_at: now,
                last_seen_at: now,
            },
        );
        let conn_id = registered.connection_id;

        let provider = RemoteHostHarnessProvider::new(
            RemoteHostProviderConfig {
                host_id: host_id.clone(),
                host_name: "Worker Pause".to_string(),
                agent_id: AgentId::new("agent_worker_pause").unwrap(),
                runtime_kind: RuntimeKind::Codex,
                mode: "managed_local".to_string(),
                binary_path: None,
                ws_url: None,
                api_base_url: None,
                api_secret: None,
            },
            registry.clone(),
        )
        .with_rpc_timeout_grace(Duration::from_millis(60));

        // Part A: Remote turn waiting on approval well past `req.timeout + rpc_timeout_grace`
        // (120ms + 60ms = 180ms vs 350ms wait) must NOT time out the RPC and must succeed once
        // the owner approves.
        let bridge = Arc::new(StaticCardBridge::new("dec_remote_pause_1"));
        let session_id = ChatSessionId::new("cses_remote_pause").unwrap();
        let turn_id = ChatTurnId::new("cturn_remote_pause_1").unwrap();
        let agent_id = AgentId::new("agent_remote_pause").unwrap();
        let (event_tx, _event_rx) = mpsc::channel(16);

        let turn_req = ChatProviderTurnRequest {
            org_id: org_id.clone(),
            session_id: session_id.clone(),
            turn_id: turn_id.clone(),
            turn_seq: 1,
            agent_id: agent_id.clone(),
            agent_name: "Worker Agent".to_string(),
            agent_role: "Engineer".to_string(),
            model: None,
            profile: None,
            prompt: "needs approval".to_string(),
            workspace_context: String::new(),
            history: Vec::new(),
            effective_autonomy: ChatAutonomyMode::ApprovalRequired,
            working_directory: None,
            repository: None,
            base_ref: None,
            existing_handle: None,
            mcp_bridge: None,
            timeout: Duration::from_millis(120),
            approval_bridge: Some(bridge.clone()),
            approval_timeout: None,
        };

        let provider_a = provider.clone();
        let run_handle = tokio::spawn(async move { provider_a.run_turn(turn_req, event_tx).await });

        let rpc_req_id =
            match tokio::time::timeout(Duration::from_secs(2), registered.outbound_rx.recv())
                .await
                .expect("expected TurnStart frame")
                .expect("outbound channel open")
            {
                TunnelFrame::RpcRequest {
                    request_id,
                    payload: HostRpcRequest::TurnStart { req },
                } => {
                    assert!(
                        req.approval_timeout_ms.is_none(),
                        "approval_timeout: None must serialize as approval_timeout_ms: None"
                    );
                    request_id
                }
                other => panic!("expected TurnStart RpcRequest, got {other:?}"),
            };

        // Remote host requests approval shortly after turn start.
        tokio::time::sleep(Duration::from_millis(30)).await;
        registry
            .handle_inbound_frame(
                &host_id,
                conn_id,
                TunnelFrame::TurnApprovalRequest {
                    turn_id: turn_id.clone(),
                    approval_id: "happr_pause_1".to_string(),
                    action: ActionType::RunTests,
                    summary: "Run command".to_string(),
                    repository: None,
                },
            )
            .await;

        match tokio::time::timeout(Duration::from_secs(2), registered.outbound_rx.recv())
            .await
            .expect("expected TurnApprovalRegistered")
            .expect("outbound channel open")
        {
            TunnelFrame::TurnApprovalRegistered { approval_id, .. } => {
                assert_eq!(approval_id, "happr_pause_1");
            }
            other => panic!("expected TurnApprovalRegistered, got {other:?}"),
        }

        // Wait well past `req.timeout + rpc_timeout_grace` (180ms) while approval is in flight.
        tokio::time::sleep(Duration::from_millis(350)).await;
        assert!(
            !run_handle.is_finished(),
            "remote turn RPC must stay alive while owner approval is pending"
        );

        // Owner approves -> server sends TurnApprovalResponse -> remote completes turn.
        let tx = bridge.decision_tx.lock().unwrap().take().unwrap();
        let _ = tx.send(ChatApprovalDecision::Approved {
            decision_card_id: bridge.card_id.clone(),
            resolution: "approved".to_string(),
        });

        match tokio::time::timeout(Duration::from_secs(2), registered.outbound_rx.recv())
            .await
            .expect("expected TurnApprovalResponse")
            .expect("outbound channel open")
        {
            TunnelFrame::TurnApprovalResponse {
                approval_id,
                approved,
                ..
            } => {
                assert_eq!(approval_id, "happr_pause_1");
                assert!(approved);
            }
            other => panic!("expected TurnApprovalResponse, got {other:?}"),
        }

        registry
            .handle_inbound_frame(
                &host_id,
                conn_id,
                TunnelFrame::RpcResponse {
                    request_id: rpc_req_id,
                    result: HostRpcResult::Ok {
                        payload: HostRpcResponse::TurnCompleted {
                            output: RemoteTurnOutput {
                                final_text: Some(
                                    "remote turn succeeded after approval".to_string(),
                                ),
                                model: None,
                                new_handle: None,
                                interrupted: false,
                            },
                        },
                    },
                },
            )
            .await;

        let out = run_handle
            .await
            .unwrap()
            .expect("remote turn must succeed after paused approval resolves");
        assert_eq!(
            out.final_text.as_deref(),
            Some("remote turn succeeded after approval")
        );

        // Part B: Execution hang with ZERO pending approvals must still time out cleanly at
        // `req.timeout + rpc_timeout_grace`.
        let hang_turn_id = ChatTurnId::new("cturn_remote_hang_2").unwrap();
        let (hang_ev_tx, _hang_ev_rx) = mpsc::channel(16);
        let hang_req = ChatProviderTurnRequest {
            org_id,
            session_id,
            turn_id: hang_turn_id,
            turn_seq: 2,
            agent_id,
            agent_name: "Worker Agent".to_string(),
            agent_role: "Engineer".to_string(),
            model: None,
            profile: None,
            prompt: "hang forever".to_string(),
            workspace_context: String::new(),
            history: Vec::new(),
            effective_autonomy: ChatAutonomyMode::ApprovalRequired,
            working_directory: None,
            repository: None,
            base_ref: None,
            existing_handle: None,
            mcp_bridge: None,
            timeout: Duration::from_millis(120),
            approval_bridge: Some(bridge),
            approval_timeout: None,
        };
        let started = tokio::time::Instant::now();
        let hang_err = provider
            .run_turn(hang_req, hang_ev_tx)
            .await
            .expect_err("remote execution hang with 0 pending approvals must time out");
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "hang timeout must fire promptly around req.timeout + grace"
        );
        assert!(
            matches!(
                hang_err,
                ChatProviderError::Unavailable {
                    retryable: true,
                    ..
                }
            ),
            "unexpected hang error: {hang_err:?}"
        );
    }

    #[tokio::test]
    async fn remote_approval_calls_on_approval_wait_finished_and_downgrades_on_lease_loss() {
        struct ResumeCheckBridge {
            card_id: DecisionCardId,
            decision_tx: Arc<StdMutex<Option<oneshot::Sender<ChatApprovalDecision>>>>,
            can_resume: Arc<AtomicBool>,
            finished_calls: Arc<AtomicUsize>,
        }

        impl ResumeCheckBridge {
            fn new(card: &str, can_resume: bool) -> Self {
                Self {
                    card_id: DecisionCardId::new(card).unwrap(),
                    decision_tx: Arc::new(StdMutex::new(None)),
                    can_resume: Arc::new(AtomicBool::new(can_resume)),
                    finished_calls: Arc::new(AtomicUsize::new(0)),
                }
            }
        }

        #[async_trait]
        impl ChatApprovalBridge for ResumeCheckBridge {
            async fn request_approval(
                &self,
                _req: ChatApprovalRequest,
            ) -> Option<PendingChatApproval> {
                let (tx, rx) = oneshot::channel();
                *self.decision_tx.lock().unwrap() = Some(tx);
                Some(PendingChatApproval::new(self.card_id.clone(), rx, || true))
            }

            async fn on_approval_wait_finished(&self) -> bool {
                self.finished_calls.fetch_add(1, Ordering::SeqCst);
                self.can_resume.load(Ordering::SeqCst)
            }
        }

        let registry = HostRegistry::new();
        let org_id = OrgId::new("org_test_resume_check").unwrap();
        let host_id = HostId::new("host_test_resume_check").unwrap();
        let now = Utc::now();
        let mut registered = registry.register_connection(
            host_id.clone(),
            LiveHostMetadata {
                org_id: org_id.clone(),
                hostname: Some("worker-resume".to_string()),
                os: Some("linux".to_string()),
                arch: Some("x86_64".to_string()),
                daemon_version: Some("0.1.0".to_string()),
                installed_runtimes: InstalledRuntimesSummary::default(),
                supports_native_compact_rpc: Some(true),
                connected_at: now,
                last_seen_at: now,
            },
        );
        let conn_id = registered.connection_id;

        let provider = RemoteHostHarnessProvider::new(
            RemoteHostProviderConfig {
                host_id: host_id.clone(),
                host_name: "Worker Resume".to_string(),
                agent_id: AgentId::new("agent_worker_resume").unwrap(),
                runtime_kind: RuntimeKind::Codex,
                mode: "managed_local".to_string(),
                binary_path: None,
                ws_url: None,
                api_base_url: None,
                api_secret: None,
            },
            registry.clone(),
        );

        let bridge = Arc::new(ResumeCheckBridge::new("dec_remote_resume_1", true));
        let session_id = ChatSessionId::new("cses_remote_resume").unwrap();
        let turn_id = ChatTurnId::new("cturn_remote_resume_1").unwrap();
        let agent_id = AgentId::new("agent_remote_resume").unwrap();
        let (event_tx, _event_rx) = mpsc::channel(16);

        let turn_req = ChatProviderTurnRequest {
            org_id: org_id.clone(),
            session_id: session_id.clone(),
            turn_id: turn_id.clone(),
            turn_seq: 1,
            agent_id: agent_id.clone(),
            agent_name: "Worker Agent".to_string(),
            agent_role: "Engineer".to_string(),
            model: None,
            profile: None,
            prompt: "approval resume checks".to_string(),
            workspace_context: String::new(),
            history: Vec::new(),
            effective_autonomy: ChatAutonomyMode::ApprovalRequired,
            working_directory: None,
            repository: None,
            base_ref: None,
            existing_handle: None,
            mcp_bridge: None,
            timeout: Duration::from_secs(10),
            approval_bridge: Some(bridge.clone()),
            approval_timeout: Some(Duration::from_secs(5)),
        };

        let run_handle = tokio::spawn(async move { provider.run_turn(turn_req, event_tx).await });

        let rpc_req_id =
            match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
                .await
                .expect("expected TurnStart")
                .expect("outbound open")
            {
                TunnelFrame::RpcRequest { request_id, .. } => request_id,
                other => panic!("expected RpcRequest, got {other:?}"),
            };

        // Case 1: Approved decision with `on_approval_wait_finished() == true` forwards approval
        // AFTER invoking `on_approval_wait_finished()`.
        registry
            .handle_inbound_frame(
                &host_id,
                conn_id,
                TunnelFrame::TurnApprovalRequest {
                    turn_id: turn_id.clone(),
                    approval_id: "happr_resume_ok".to_string(),
                    action: ActionType::RunTests,
                    summary: "Run tests".to_string(),
                    repository: None,
                },
            )
            .await;
        match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
            .await
            .expect("expected TurnApprovalRegistered")
            .expect("outbound open")
        {
            TunnelFrame::TurnApprovalRegistered { approval_id, .. } => {
                assert_eq!(approval_id, "happr_resume_ok");
            }
            other => panic!("expected TurnApprovalRegistered, got {other:?}"),
        }
        assert_eq!(bridge.finished_calls.load(Ordering::SeqCst), 0);

        let tx = bridge.decision_tx.lock().unwrap().take().unwrap();
        let _ = tx.send(ChatApprovalDecision::Approved {
            decision_card_id: bridge.card_id.clone(),
            resolution: "approved".to_string(),
        });
        match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
            .await
            .expect("expected TurnApprovalResponse")
            .expect("outbound open")
        {
            TunnelFrame::TurnApprovalResponse {
                approval_id,
                approved,
                decision_card_id,
                resolution,
                reason,
            } => {
                assert_eq!(approval_id, "happr_resume_ok");
                assert!(approved);
                assert_eq!(decision_card_id, Some(bridge.card_id.clone()));
                assert_eq!(resolution, "approved");
                assert!(reason.is_none());
            }
            other => panic!("expected TurnApprovalResponse, got {other:?}"),
        }
        assert_eq!(
            bridge.finished_calls.load(Ordering::SeqCst),
            1,
            "on_approval_wait_finished must run before forwarding Approved decision"
        );

        // Case 2: Rejected decision STILL calls `on_approval_wait_finished()` so worker tokens
        // are renewed before resuming.
        registry
            .handle_inbound_frame(
                &host_id,
                conn_id,
                TunnelFrame::TurnApprovalRequest {
                    turn_id: turn_id.clone(),
                    approval_id: "happr_resume_reject".to_string(),
                    action: ActionType::RunTests,
                    summary: "Run tests again".to_string(),
                    repository: None,
                },
            )
            .await;
        match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
            .await
            .expect("expected TurnApprovalRegistered")
            .expect("outbound open")
        {
            TunnelFrame::TurnApprovalRegistered { approval_id, .. } => {
                assert_eq!(approval_id, "happr_resume_reject");
            }
            other => panic!("expected TurnApprovalRegistered, got {other:?}"),
        }
        let tx = bridge.decision_tx.lock().unwrap().take().unwrap();
        let _ = tx.send(ChatApprovalDecision::Rejected {
            decision_card_id: Some(bridge.card_id.clone()),
            resolution: "rejected".to_string(),
            reason: Some("owner declined".to_string()),
        });
        match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
            .await
            .expect("expected TurnApprovalResponse")
            .expect("outbound open")
        {
            TunnelFrame::TurnApprovalResponse {
                approval_id,
                approved,
                decision_card_id,
                resolution,
                reason,
            } => {
                assert_eq!(approval_id, "happr_resume_reject");
                assert!(!approved);
                assert_eq!(decision_card_id, Some(bridge.card_id.clone()));
                assert_eq!(resolution, "rejected");
                assert_eq!(reason.as_deref(), Some("owner declined"));
            }
            other => panic!("expected TurnApprovalResponse, got {other:?}"),
        }
        assert_eq!(
            bridge.finished_calls.load(Ordering::SeqCst),
            2,
            "on_approval_wait_finished must also run before forwarding Rejected decision"
        );

        // Case 3: Approved decision when `on_approval_wait_finished() == false` MUST downgrade
        // the outgoing `TurnApprovalResponse` to `approved: false, resolution: "cancelled"`.
        bridge.can_resume.store(false, Ordering::SeqCst);
        registry
            .handle_inbound_frame(
                &host_id,
                conn_id,
                TunnelFrame::TurnApprovalRequest {
                    turn_id: turn_id.clone(),
                    approval_id: "happr_resume_lease_lost".to_string(),
                    action: ActionType::RunTests,
                    summary: "Run command after lease loss".to_string(),
                    repository: None,
                },
            )
            .await;
        match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
            .await
            .expect("expected TurnApprovalRegistered")
            .expect("outbound open")
        {
            TunnelFrame::TurnApprovalRegistered { approval_id, .. } => {
                assert_eq!(approval_id, "happr_resume_lease_lost");
            }
            other => panic!("expected TurnApprovalRegistered, got {other:?}"),
        }
        let tx = bridge.decision_tx.lock().unwrap().take().unwrap();
        let _ = tx.send(ChatApprovalDecision::Approved {
            decision_card_id: bridge.card_id.clone(),
            resolution: "approved".to_string(),
        });
        match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
            .await
            .expect("expected downgraded TurnApprovalResponse")
            .expect("outbound open")
        {
            TunnelFrame::TurnApprovalResponse {
                approval_id,
                approved,
                decision_card_id,
                resolution,
                reason,
            } => {
                assert_eq!(approval_id, "happr_resume_lease_lost");
                assert!(
                    !approved,
                    "Approved decision must be downgraded when on_approval_wait_finished returns false"
                );
                assert_eq!(decision_card_id, Some(bridge.card_id.clone()));
                assert_eq!(resolution, "cancelled");
                assert_eq!(
                    reason.as_deref(),
                    Some("Turn lease lost when resuming after approval")
                );
            }
            other => panic!("expected downgraded TurnApprovalResponse, got {other:?}"),
        }
        assert_eq!(bridge.finished_calls.load(Ordering::SeqCst), 3);

        registry
            .handle_inbound_frame(
                &host_id,
                conn_id,
                TunnelFrame::RpcResponse {
                    request_id: rpc_req_id,
                    result: HostRpcResult::Ok {
                        payload: HostRpcResponse::TurnCompleted {
                            output: RemoteTurnOutput {
                                new_handle: None,
                                final_text: Some("done".to_string()),
                                model: None,
                                interrupted: false,
                            },
                        },
                    },
                },
            )
            .await;
        let out = run_handle.await.unwrap().expect("turn should complete");
        assert_eq!(out.final_text.as_deref(), Some("done"));
    }

    #[tokio::test]
    async fn remote_post_cancel_winning_approval_downgrades_when_lease_lost() {
        struct PostCancelLeaseLostBridge {
            card_id: DecisionCardId,
            decision_tx: Arc<StdMutex<Option<oneshot::Sender<ChatApprovalDecision>>>>,
            finished_calls: Arc<AtomicUsize>,
        }

        #[async_trait]
        impl ChatApprovalBridge for PostCancelLeaseLostBridge {
            async fn request_approval(
                &self,
                _req: ChatApprovalRequest,
            ) -> Option<PendingChatApproval> {
                let (tx, rx) = oneshot::channel();
                *self.decision_tx.lock().unwrap() = Some(tx);
                let tx_slot = Arc::clone(&self.decision_tx);
                Some(PendingChatApproval::new(
                    self.card_id.clone(),
                    rx,
                    move || tx_slot.lock().unwrap().take().is_some(),
                ))
            }

            async fn cancel_approval(
                &self,
                card_id: &DecisionCardId,
                _resolution: &str,
                _reason: &str,
            ) -> CancelApprovalOutcome {
                let tx = self.decision_tx.lock().unwrap().take().unwrap();
                let card = card_id.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    let _ = tx.send(ChatApprovalDecision::Approved {
                        decision_card_id: card,
                        resolution: "approved by owner".to_string(),
                    });
                });
                CancelApprovalOutcome::AlreadyResolved
            }

            async fn on_approval_wait_finished(&self) -> bool {
                self.finished_calls.fetch_add(1, Ordering::SeqCst);
                false
            }
        }

        let registry = HostRegistry::new();
        let org_id = OrgId::new("org_test_cas_lease_lost").unwrap();
        let host_id = HostId::new("host_test_cas_lease_lost").unwrap();
        let now = Utc::now();
        let mut registered = registry.register_connection(
            host_id.clone(),
            LiveHostMetadata {
                org_id: org_id.clone(),
                hostname: Some("worker-cas-lost".to_string()),
                os: Some("linux".to_string()),
                arch: Some("x86_64".to_string()),
                daemon_version: Some("0.1.0".to_string()),
                installed_runtimes: InstalledRuntimesSummary::default(),
                supports_native_compact_rpc: Some(true),
                connected_at: now,
                last_seen_at: now,
            },
        );
        let conn_id = registered.connection_id;

        let provider = RemoteHostHarnessProvider::new(
            RemoteHostProviderConfig {
                host_id: host_id.clone(),
                host_name: "Worker CAS Lost".to_string(),
                agent_id: AgentId::new("agent_worker_cas_lost").unwrap(),
                runtime_kind: RuntimeKind::Codex,
                mode: "managed_local".to_string(),
                binary_path: None,
                ws_url: None,
                api_base_url: None,
                api_secret: None,
            },
            registry.clone(),
        );

        let bridge = Arc::new(PostCancelLeaseLostBridge {
            card_id: DecisionCardId::new("dec_cas_lease_lost_1").unwrap(),
            decision_tx: Arc::new(StdMutex::new(None)),
            finished_calls: Arc::new(AtomicUsize::new(0)),
        });
        let session_id = ChatSessionId::new("cses_cas_lease_lost").unwrap();
        let turn_id = ChatTurnId::new("cturn_cas_lease_lost").unwrap();
        let agent_id = AgentId::new("agent_cas_lease_lost").unwrap();
        let (event_tx, _event_rx) = mpsc::channel(16);

        let turn_req = ChatProviderTurnRequest {
            org_id,
            session_id,
            turn_id: turn_id.clone(),
            turn_seq: 1,
            agent_id,
            agent_name: "Worker Agent".to_string(),
            agent_role: "Engineer".to_string(),
            model: None,
            profile: None,
            prompt: "cas lease lost".to_string(),
            workspace_context: String::new(),
            history: Vec::new(),
            effective_autonomy: ChatAutonomyMode::ApprovalRequired,
            working_directory: None,
            repository: None,
            base_ref: None,
            existing_handle: None,
            mcp_bridge: None,
            timeout: Duration::from_secs(10),
            approval_bridge: Some(bridge.clone()),
            approval_timeout: Some(Duration::from_secs(5)),
        };

        let run_handle = tokio::spawn(async move { provider.run_turn(turn_req, event_tx).await });

        let rpc_req_id =
            match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
                .await
                .expect("expected TurnStart")
                .expect("outbound open")
            {
                TunnelFrame::RpcRequest { request_id, .. } => request_id,
                other => panic!("expected RpcRequest, got {other:?}"),
            };

        registry
            .handle_inbound_frame(
                &host_id,
                conn_id,
                TunnelFrame::TurnApprovalRequest {
                    turn_id: turn_id.clone(),
                    approval_id: "happr_cas_lost".to_string(),
                    action: ActionType::RunTests,
                    summary: "Run tests".to_string(),
                    repository: None,
                },
            )
            .await;

        match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
            .await
            .expect("expected TurnApprovalRegistered")
            .expect("outbound open")
        {
            TunnelFrame::TurnApprovalRegistered { approval_id, .. } => {
                assert_eq!(approval_id, "happr_cas_lost");
            }
            other => panic!("expected TurnApprovalRegistered, got {other:?}"),
        }

        registry
            .handle_inbound_frame(
                &host_id,
                conn_id,
                TunnelFrame::TurnApprovalCancel {
                    approval_id: "happr_cas_lost".to_string(),
                    decision_card_id: Some(bridge.card_id.clone()),
                    resolution: "timed_out".to_string(),
                    reason: "timed out".to_string(),
                },
            )
            .await;

        match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
            .await
            .expect("expected downgraded TurnApprovalResponse first")
            .expect("outbound open")
        {
            TunnelFrame::TurnApprovalResponse {
                approval_id,
                approved,
                decision_card_id,
                resolution,
                reason,
            } => {
                assert_eq!(approval_id, "happr_cas_lost");
                assert!(!approved);
                assert_eq!(decision_card_id, Some(bridge.card_id.clone()));
                assert_eq!(resolution, "cancelled");
                assert_eq!(
                    reason.as_deref(),
                    Some("Turn lease lost when resuming after approval")
                );
            }
            other => panic!("expected TurnApprovalResponse first, got {other:?}"),
        }
        assert_eq!(bridge.finished_calls.load(Ordering::SeqCst), 1);

        match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
            .await
            .expect("expected TurnApprovalCancelAck second")
            .expect("outbound open")
        {
            TunnelFrame::TurnApprovalCancelAck {
                approval_id,
                outcome,
            } => {
                assert_eq!(approval_id, "happr_cas_lost");
                assert_eq!(outcome, RemoteCancelApprovalOutcome::AlreadyResolved);
            }
            other => panic!("expected TurnApprovalCancelAck second, got {other:?}"),
        }

        registry
            .handle_inbound_frame(
                &host_id,
                conn_id,
                TunnelFrame::RpcResponse {
                    request_id: rpc_req_id,
                    result: HostRpcResult::Ok {
                        payload: HostRpcResponse::TurnCompleted {
                            output: RemoteTurnOutput {
                                new_handle: None,
                                final_text: Some("cas lost done".to_string()),
                                model: None,
                                interrupted: false,
                            },
                        },
                    },
                },
            )
            .await;
        let out = run_handle.await.unwrap().expect("turn should complete");
        assert_eq!(out.final_text.as_deref(), Some("cas lost done"));
    }

    #[tokio::test]
    async fn remote_timed_out_cancel_invokes_on_approval_wait_finished_only_on_timed_out() {
        struct CancelWaitFinishedBridge {
            next_card: AtomicUsize,
            finished_calls: Arc<AtomicUsize>,
            gate_request: Arc<AtomicBool>,
            request_entered: Arc<Notify>,
            request_release: Arc<Notify>,
            live_txs: StdMutex<Vec<oneshot::Sender<ChatApprovalDecision>>>,
        }

        #[async_trait]
        impl ChatApprovalBridge for CancelWaitFinishedBridge {
            async fn request_approval(
                &self,
                _req: ChatApprovalRequest,
            ) -> Option<PendingChatApproval> {
                let idx = self.next_card.fetch_add(1, Ordering::SeqCst) + 1;
                if self.gate_request.load(Ordering::SeqCst) {
                    self.request_entered.notify_one();
                    self.request_release.notified().await;
                }
                let (tx, rx) = oneshot::channel();
                self.live_txs.lock().unwrap().push(tx);
                Some(PendingChatApproval::new(
                    DecisionCardId::new(format!("dec_cancel_wait_finished_{idx}")).unwrap(),
                    rx,
                    || true,
                ))
            }

            async fn cancel_approval(
                &self,
                _decision_card_id: &DecisionCardId,
                _resolution: &str,
                _reason: &str,
            ) -> CancelApprovalOutcome {
                CancelApprovalOutcome::Cancelled
            }

            async fn on_approval_wait_finished(&self) -> bool {
                self.finished_calls.fetch_add(1, Ordering::SeqCst);
                true
            }
        }

        let registry = HostRegistry::new();
        let org_id = OrgId::new("org_test_timed_out_finished").unwrap();
        let host_id = HostId::new("host_test_timed_out_finished").unwrap();
        let now = Utc::now();
        let mut registered = registry.register_connection(
            host_id.clone(),
            LiveHostMetadata {
                org_id: org_id.clone(),
                hostname: Some("worker-timeout-finished".to_string()),
                os: Some("linux".to_string()),
                arch: Some("x86_64".to_string()),
                daemon_version: Some("0.1.0".to_string()),
                installed_runtimes: InstalledRuntimesSummary::default(),
                supports_native_compact_rpc: Some(true),
                connected_at: now,
                last_seen_at: now,
            },
        );
        let conn_id = registered.connection_id;

        let provider = RemoteHostHarnessProvider::new(
            RemoteHostProviderConfig {
                host_id: host_id.clone(),
                host_name: "Worker Timeout Finished".to_string(),
                agent_id: AgentId::new("agent_worker_timeout_finished").unwrap(),
                runtime_kind: RuntimeKind::Codex,
                mode: "managed_local".to_string(),
                binary_path: None,
                ws_url: None,
                api_base_url: None,
                api_secret: None,
            },
            registry.clone(),
        );

        let bridge = Arc::new(CancelWaitFinishedBridge {
            next_card: AtomicUsize::new(0),
            finished_calls: Arc::new(AtomicUsize::new(0)),
            gate_request: Arc::new(AtomicBool::new(false)),
            request_entered: Arc::new(Notify::new()),
            request_release: Arc::new(Notify::new()),
            live_txs: StdMutex::new(Vec::new()),
        });
        let session_id = ChatSessionId::new("cses_timed_out_finished").unwrap();
        let turn_id = ChatTurnId::new("cturn_timed_out_finished").unwrap();
        let agent_id = AgentId::new("agent_timed_out_finished").unwrap();
        let (event_tx, _event_rx) = mpsc::channel(16);

        let turn_req = ChatProviderTurnRequest {
            org_id,
            session_id,
            turn_id: turn_id.clone(),
            turn_seq: 1,
            agent_id,
            agent_name: "Worker Agent".to_string(),
            agent_role: "Engineer".to_string(),
            model: None,
            profile: None,
            prompt: "timed out cancel resume check".to_string(),
            workspace_context: String::new(),
            history: Vec::new(),
            effective_autonomy: ChatAutonomyMode::ApprovalRequired,
            working_directory: None,
            repository: None,
            base_ref: None,
            existing_handle: None,
            mcp_bridge: None,
            timeout: Duration::from_secs(10),
            approval_bridge: Some(bridge.clone()),
            approval_timeout: Some(Duration::from_secs(5)),
        };

        let run_handle = tokio::spawn(async move { provider.run_turn(turn_req, event_tx).await });

        let rpc_req_id =
            match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
                .await
                .expect("expected TurnStart")
                .expect("outbound open")
            {
                TunnelFrame::RpcRequest { request_id, .. } => request_id,
                other => panic!("expected RpcRequest, got {other:?}"),
            };

        // 1. `cancel_rx` branch with `resolution == "timed_out"` and `winning_decision == None`
        //    MUST invoke `on_approval_wait_finished()`.
        registry
            .handle_inbound_frame(
                &host_id,
                conn_id,
                TunnelFrame::TurnApprovalRequest {
                    turn_id: turn_id.clone(),
                    approval_id: "happr_rx_timed_out".to_string(),
                    action: ActionType::RunTests,
                    summary: "Run tests".to_string(),
                    repository: None,
                },
            )
            .await;
        let card1 =
            match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
                .await
                .expect("expected TurnApprovalRegistered")
                .expect("outbound open")
            {
                TunnelFrame::TurnApprovalRegistered {
                    approval_id,
                    decision_card_id,
                } => {
                    assert_eq!(approval_id, "happr_rx_timed_out");
                    decision_card_id.unwrap()
                }
                other => panic!("expected TurnApprovalRegistered, got {other:?}"),
            };
        registry
            .handle_inbound_frame(
                &host_id,
                conn_id,
                TunnelFrame::TurnApprovalCancel {
                    approval_id: "happr_rx_timed_out".to_string(),
                    decision_card_id: Some(card1),
                    resolution: "timed_out".to_string(),
                    reason: "approval timed out".to_string(),
                },
            )
            .await;
        match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
            .await
            .expect("expected TurnApprovalCancelAck")
            .expect("outbound open")
        {
            TunnelFrame::TurnApprovalCancelAck {
                approval_id,
                outcome,
            } => {
                assert_eq!(approval_id, "happr_rx_timed_out");
                assert_eq!(outcome, RemoteCancelApprovalOutcome::Cancelled);
            }
            other => panic!("expected TurnApprovalCancelAck, got {other:?}"),
        }
        assert_eq!(
            bridge.finished_calls.load(Ordering::SeqCst),
            1,
            "cancel_rx timed_out with winning_decision == None must invoke on_approval_wait_finished"
        );

        // 2. `cancel_rx` branch with `resolution == "cancelled"` and `winning_decision == None`
        //    MUST NOT invoke `on_approval_wait_finished()`.
        registry
            .handle_inbound_frame(
                &host_id,
                conn_id,
                TunnelFrame::TurnApprovalRequest {
                    turn_id: turn_id.clone(),
                    approval_id: "happr_rx_cancelled".to_string(),
                    action: ActionType::RunTests,
                    summary: "Run tests 2".to_string(),
                    repository: None,
                },
            )
            .await;
        let card2 =
            match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
                .await
                .expect("expected TurnApprovalRegistered")
                .expect("outbound open")
            {
                TunnelFrame::TurnApprovalRegistered {
                    approval_id,
                    decision_card_id,
                } => {
                    assert_eq!(approval_id, "happr_rx_cancelled");
                    decision_card_id.unwrap()
                }
                other => panic!("expected TurnApprovalRegistered, got {other:?}"),
            };
        registry
            .handle_inbound_frame(
                &host_id,
                conn_id,
                TunnelFrame::TurnApprovalCancel {
                    approval_id: "happr_rx_cancelled".to_string(),
                    decision_card_id: Some(card2),
                    resolution: "cancelled".to_string(),
                    reason: "turn interrupted".to_string(),
                },
            )
            .await;
        match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
            .await
            .expect("expected TurnApprovalCancelAck")
            .expect("outbound open")
        {
            TunnelFrame::TurnApprovalCancelAck {
                approval_id,
                outcome,
            } => {
                assert_eq!(approval_id, "happr_rx_cancelled");
                assert_eq!(outcome, RemoteCancelApprovalOutcome::Cancelled);
            }
            other => panic!("expected TurnApprovalCancelAck, got {other:?}"),
        }
        assert_eq!(
            bridge.finished_calls.load(Ordering::SeqCst),
            1,
            "cancel_rx cancelled must NOT invoke on_approval_wait_finished"
        );

        // 3. `early_abort` branch (cancel arrives before `request_approval` finishes) with
        //    `resolution == "timed_out"` MUST invoke `on_approval_wait_finished()`.
        bridge.gate_request.store(true, Ordering::SeqCst);
        registry
            .handle_inbound_frame(
                &host_id,
                conn_id,
                TunnelFrame::TurnApprovalRequest {
                    turn_id: turn_id.clone(),
                    approval_id: "happr_early_timed_out".to_string(),
                    action: ActionType::RunTests,
                    summary: "Run tests early timeout".to_string(),
                    repository: None,
                },
            )
            .await;
        tokio::time::timeout(Duration::from_secs(3), bridge.request_entered.notified())
            .await
            .expect("request_approval entered");
        registry
            .handle_inbound_frame(
                &host_id,
                conn_id,
                TunnelFrame::TurnApprovalCancel {
                    approval_id: "happr_early_timed_out".to_string(),
                    decision_card_id: None,
                    resolution: "timed_out".to_string(),
                    reason: "approval timed out early".to_string(),
                },
            )
            .await;
        // Let the approval coordinator loop process the inbound Cancel and stash it in
        // `cancelled_ids` before releasing `request_approval`.
        tokio::time::sleep(Duration::from_millis(20)).await;
        bridge.request_release.notify_one();

        match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
            .await
            .expect("expected TurnApprovalRegistered")
            .expect("outbound open")
        {
            TunnelFrame::TurnApprovalRegistered { approval_id, .. } => {
                assert_eq!(approval_id, "happr_early_timed_out");
            }
            other => panic!("expected TurnApprovalRegistered, got {other:?}"),
        }
        match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
            .await
            .expect("expected TurnApprovalCancelAck")
            .expect("outbound open")
        {
            TunnelFrame::TurnApprovalCancelAck {
                approval_id,
                outcome,
            } => {
                assert_eq!(approval_id, "happr_early_timed_out");
                assert_eq!(outcome, RemoteCancelApprovalOutcome::Cancelled);
            }
            other => panic!("expected TurnApprovalCancelAck, got {other:?}"),
        }
        assert_eq!(
            bridge.finished_calls.load(Ordering::SeqCst),
            2,
            "early_abort timed_out with winning_decision == None must invoke on_approval_wait_finished"
        );

        // 4. `early_abort` branch with `resolution == "cancelled"` MUST NOT invoke
        //    `on_approval_wait_finished()`.
        registry
            .handle_inbound_frame(
                &host_id,
                conn_id,
                TunnelFrame::TurnApprovalRequest {
                    turn_id: turn_id.clone(),
                    approval_id: "happr_early_cancelled".to_string(),
                    action: ActionType::RunTests,
                    summary: "Run tests early cancel".to_string(),
                    repository: None,
                },
            )
            .await;
        tokio::time::timeout(Duration::from_secs(3), bridge.request_entered.notified())
            .await
            .expect("request_approval entered");
        registry
            .handle_inbound_frame(
                &host_id,
                conn_id,
                TunnelFrame::TurnApprovalCancel {
                    approval_id: "happr_early_cancelled".to_string(),
                    decision_card_id: None,
                    resolution: "cancelled".to_string(),
                    reason: "turn interrupted early".to_string(),
                },
            )
            .await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        bridge.request_release.notify_one();

        match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
            .await
            .expect("expected TurnApprovalRegistered")
            .expect("outbound open")
        {
            TunnelFrame::TurnApprovalRegistered { approval_id, .. } => {
                assert_eq!(approval_id, "happr_early_cancelled");
            }
            other => panic!("expected TurnApprovalRegistered, got {other:?}"),
        }
        match tokio::time::timeout(Duration::from_secs(3), registered.outbound_rx.recv())
            .await
            .expect("expected TurnApprovalCancelAck")
            .expect("outbound open")
        {
            TunnelFrame::TurnApprovalCancelAck {
                approval_id,
                outcome,
            } => {
                assert_eq!(approval_id, "happr_early_cancelled");
                assert_eq!(outcome, RemoteCancelApprovalOutcome::Cancelled);
            }
            other => panic!("expected TurnApprovalCancelAck, got {other:?}"),
        }
        assert_eq!(
            bridge.finished_calls.load(Ordering::SeqCst),
            2,
            "early_abort cancelled must NOT invoke on_approval_wait_finished"
        );

        registry
            .handle_inbound_frame(
                &host_id,
                conn_id,
                TunnelFrame::RpcResponse {
                    request_id: rpc_req_id,
                    result: HostRpcResult::Ok {
                        payload: HostRpcResponse::TurnCompleted {
                            output: RemoteTurnOutput {
                                new_handle: None,
                                final_text: Some("timed out finished ok".to_string()),
                                model: None,
                                interrupted: false,
                            },
                        },
                    },
                },
            )
            .await;
        let out = run_handle.await.unwrap().expect("turn should complete");
        assert_eq!(out.final_text.as_deref(), Some("timed out finished ok"));
    }

    #[tokio::test]
    async fn remote_host_compact_session_short_circuits_acp_and_maps_mixed_version_errors() {
        let registry = HostRegistry::new();
        let org_id = OrgId::new("org_test_remote_cmp").unwrap();
        let host_id = HostId::new("host_test_remote_cmp").unwrap();
        let now = Utc::now();
        let mut registered = registry.register_connection(
            host_id.clone(),
            LiveHostMetadata {
                org_id: org_id.clone(),
                hostname: Some("worker".to_string()),
                os: Some("linux".to_string()),
                arch: Some("x86_64".to_string()),
                daemon_version: Some("0.1.0".to_string()),
                installed_runtimes: InstalledRuntimesSummary::default(),
                supports_native_compact_rpc: Some(true),
                connected_at: now,
                last_seen_at: now,
            },
        );
        let conn_id = registered.connection_id;

        // 1. Remote Antigravity ACP agent short-circuits without sending ANY tunnel RPC frame.
        let acp_provider = RemoteHostHarnessProvider::new(
            RemoteHostProviderConfig {
                host_id: host_id.clone(),
                host_name: "Worker".to_string(),
                agent_id: AgentId::new("agent_remote_acp").unwrap(),
                runtime_kind: RuntimeKind::Antigravity,
                mode: "local_acp".to_string(),
                binary_path: None,
                ws_url: None,
                api_base_url: None,
                api_secret: None,
            },
            registry.clone(),
        );
        assert!(!acp_provider.capabilities().supports_native_compact);
        let acp_err = acp_provider
            .compact_session(ChatSessionCompactRequest {
                org_id: org_id.clone(),
                session_id: ChatSessionId::new("cses_acp_sc").unwrap(),
                existing_handle: serde_json::json!({ "session_id": "acp_1" }),
                working_directory: None,
                timeout: Duration::from_secs(5),
            })
            .await
            .expect_err("remote ACP must short-circuit with UnsupportedCapability");
        assert_eq!(
            acp_err,
            ChatProviderError::UnsupportedCapability("compact_session")
        );
        assert!(
            registered.outbound_rx.try_recv().is_err(),
            "remote ACP short-circuit must not send any tunnel frame"
        );

        // 2. Remote Codex agent maps mixed-version BadRequest ("unknown variant `session_native_compact`")
        //    to UnsupportedCapability and HandleExpired to HandleExpired.
        let codex_provider = RemoteHostHarnessProvider::new(
            RemoteHostProviderConfig {
                host_id: host_id.clone(),
                host_name: "Worker".to_string(),
                agent_id: AgentId::new("agent_remote_codex").unwrap(),
                runtime_kind: RuntimeKind::Codex,
                mode: "managed_local".to_string(),
                binary_path: None,
                ws_url: None,
                api_base_url: None,
                api_secret: None,
            },
            registry.clone(),
        );
        assert!(codex_provider.capabilities().supports_native_compact);

        let cp1 = codex_provider.clone();
        let org1 = org_id.clone();
        let h1 = tokio::spawn(async move {
            cp1.compact_session(ChatSessionCompactRequest {
                org_id: org1,
                session_id: ChatSessionId::new("cses_codex_mv").unwrap(),
                existing_handle: serde_json::json!({ "thread_id": "thr_1" }),
                working_directory: None,
                timeout: Duration::from_secs(5),
            })
            .await
        });
        let req1_id =
            match tokio::time::timeout(Duration::from_secs(2), registered.outbound_rx.recv())
                .await
                .unwrap()
                .unwrap()
            {
                TunnelFrame::RpcRequest {
                    request_id,
                    payload,
                } => {
                    assert!(matches!(
                        payload,
                        HostRpcRequest::SessionNativeCompact { .. }
                    ));
                    request_id
                }
                other => panic!("expected RpcRequest::SessionNativeCompact, got {other:?}"),
            };
        registry
            .handle_inbound_frame(
                &host_id,
                conn_id,
                TunnelFrame::RpcResponse {
                    request_id: req1_id,
                    result: HostRpcResult::Err {
                        code: HostRpcErrorCode::BadRequest,
                        message: "unknown variant `session_native_compact`, expected one of ..."
                            .to_string(),
                        partial_text: None,
                        retryable: false,
                    },
                },
            )
            .await;
        assert_eq!(
            h1.await.unwrap().unwrap_err(),
            ChatProviderError::UnsupportedCapability("compact_session")
        );

        let cp2 = codex_provider.clone();
        let h2 = tokio::spawn(async move {
            cp2.compact_session(ChatSessionCompactRequest {
                org_id,
                session_id: ChatSessionId::new("cses_codex_exp").unwrap(),
                existing_handle: serde_json::json!({ "thread_id": "thr_2" }),
                working_directory: None,
                timeout: Duration::from_secs(5),
            })
            .await
        });
        let req2_id =
            match tokio::time::timeout(Duration::from_secs(2), registered.outbound_rx.recv())
                .await
                .unwrap()
                .unwrap()
            {
                TunnelFrame::RpcRequest { request_id, .. } => request_id,
                other => panic!("expected RpcRequest, got {other:?}"),
            };
        registry
            .handle_inbound_frame(
                &host_id,
                conn_id,
                TunnelFrame::RpcResponse {
                    request_id: req2_id,
                    result: HostRpcResult::Err {
                        code: HostRpcErrorCode::HandleExpired,
                        message: "thread not found".to_string(),
                        partial_text: None,
                        retryable: true,
                    },
                },
            )
            .await;
        assert!(matches!(
            h2.await.unwrap().unwrap_err(),
            ChatProviderError::HandleExpired { .. }
        ));

        // 3. An unrelated BadRequest mentioning `unknown variant` WITHOUT `session_native_compact`
        //    must stay fail-closed (`Unavailable`), NEVER mapping to `UnsupportedCapability`.
        let cp3 = codex_provider.clone();
        let org3 = OrgId::new("org_test_remote_cmp").unwrap();
        let h3 = tokio::spawn(async move {
            cp3.compact_session(ChatSessionCompactRequest {
                org_id: org3,
                session_id: ChatSessionId::new("cses_codex_other_badreq").unwrap(),
                existing_handle: serde_json::json!({ "thread_id": "thr_3" }),
                working_directory: None,
                timeout: Duration::from_secs(5),
            })
            .await
        });
        let req3_id =
            match tokio::time::timeout(Duration::from_secs(2), registered.outbound_rx.recv())
                .await
                .unwrap()
                .unwrap()
            {
                TunnelFrame::RpcRequest { request_id, .. } => request_id,
                other => panic!("expected RpcRequest, got {other:?}"),
            };
        registry
            .handle_inbound_frame(
                &host_id,
                conn_id,
                TunnelFrame::RpcResponse {
                    request_id: req3_id,
                    result: HostRpcResult::Err {
                        code: HostRpcErrorCode::BadRequest,
                        message: "unknown variant `other_field`, expected one of ...".to_string(),
                        partial_text: None,
                        retryable: false,
                    },
                },
            )
            .await;
        let other_err = h3.await.unwrap().unwrap_err();
        assert!(
            matches!(
                other_err,
                ChatProviderError::Unavailable { ref reason, .. }
                    if reason.contains("other_field")
            ),
            "unrelated BadRequest unknown variant must stay fail-closed as Unavailable, got {other_err:?}"
        );
    }

    #[tokio::test]
    async fn remote_host_compact_session_negotiates_hello_capability_and_falls_back_in_zero_ms() {
        use crate::hosts::protocol::decode_tunnel_frame;
        use crate::hosts::registry::HostPresenceUpdate;

        let registry = HostRegistry::new();
        let org_id = OrgId::new("org_test_hello_cap").unwrap();
        let host_id = HostId::new("host_test_old_daemon").unwrap();
        let now = Utc::now();

        let provider = RemoteHostHarnessProvider::new(
            RemoteHostProviderConfig {
                host_id: host_id.clone(),
                host_name: "Legacy Worker".to_string(),
                agent_id: AgentId::new("agent_legacy_codex").unwrap(),
                runtime_kind: RuntimeKind::Codex,
                mode: "managed_local".to_string(),
                binary_path: None,
                ws_url: None,
                api_base_url: None,
                api_secret: None,
            },
            registry.clone(),
        );

        // 1. Offline host returns retryable Unavailable without hanging.
        assert_eq!(
            registry.host_supports_native_compact_rpc(&host_id),
            HostNativeCompactSupport::Offline
        );
        let offline_err = provider
            .compact_session(ChatSessionCompactRequest {
                org_id: org_id.clone(),
                session_id: ChatSessionId::new("cses_old_offline").unwrap(),
                existing_handle: serde_json::json!({ "thread_id": "thr_offline" }),
                working_directory: None,
                timeout: Duration::from_secs(60),
            })
            .await
            .expect_err("offline host must return Unavailable");
        assert!(matches!(
            offline_err,
            ChatProviderError::Unavailable {
                retryable: true,
                ..
            }
        ));

        // 2. Newly registered host awaiting `Hello` (`supports_native_compact_rpc: None`) MUST
        //    report `Handshaking` and return retryable `Unavailable` (NOT `UnsupportedCapability`),
        //    preserving the live Codex handle until capability negotiation completes.
        let mut registered = registry.register_connection(
            host_id.clone(),
            LiveHostMetadata {
                org_id: org_id.clone(),
                hostname: None,
                os: None,
                arch: None,
                daemon_version: None,
                installed_runtimes: InstalledRuntimesSummary::default(),
                supports_native_compact_rpc: None,
                connected_at: now,
                last_seen_at: now,
            },
        );
        assert_eq!(
            registry.host_supports_native_compact_rpc(&host_id),
            HostNativeCompactSupport::Handshaking
        );
        let handshaking_err = provider
            .compact_session(ChatSessionCompactRequest {
                org_id: org_id.clone(),
                session_id: ChatSessionId::new("cses_handshaking").unwrap(),
                existing_handle: serde_json::json!({ "thread_id": "thr_hs_1" }),
                working_directory: None,
                timeout: Duration::from_secs(60),
            })
            .await
            .expect_err("handshaking host awaiting Hello must return retryable Unavailable");
        assert!(
            matches!(
                handshaking_err,
                ChatProviderError::Unavailable {
                    retryable: true,
                    ..
                }
            ),
            "handshaking host must NOT fall back via UnsupportedCapability, got {handshaking_err:?}"
        );
        assert!(
            registered.outbound_rx.try_recv().is_err(),
            "must not send SessionNativeCompact frame while awaiting Hello"
        );

        // 3. Simulated older `dispatch-host` sends a `Hello` JSON frame omitting
        //    `supports_native_compact_rpc` -> defaults to `false`.
        let legacy_hello_json = serde_json::json!({
            "type": "hello",
            "host_id": host_id.as_str(),
            "hostname": "legacy-worker",
            "os": "linux",
            "arch": "x86_64",
            "daemon_version": "0.1.0",
            "installed_runtimes": { "codex": true, "antigravity": false, "cursor_cloud": false }
        })
        .to_string();
        let decoded = decode_tunnel_frame(&legacy_hello_json).expect("legacy Hello must decode");
        let (hostname, os, arch, daemon_version, installed_runtimes, supports_native_compact_rpc) =
            match decoded {
                TunnelFrame::Hello {
                    hostname,
                    os,
                    arch,
                    daemon_version,
                    installed_runtimes,
                    supports_native_compact_rpc,
                    ..
                } => (
                    hostname,
                    os,
                    arch,
                    daemon_version,
                    installed_runtimes,
                    supports_native_compact_rpc,
                ),
                other => panic!("expected TunnelFrame::Hello, got {other:?}"),
            };
        assert!(
            !supports_native_compact_rpc,
            "legacy Hello omitting supports_native_compact_rpc must default to false"
        );

        registry.update_metadata(
            &host_id,
            registered.connection_id,
            HostPresenceUpdate {
                hostname,
                os,
                arch,
                daemon_version,
                installed_runtimes,
                supports_native_compact_rpc,
            },
        );
        assert_eq!(
            registry.host_supports_native_compact_rpc(&host_id),
            HostNativeCompactSupport::Unsupported
        );

        // 0ms immediate fallback: MUST return UnsupportedCapability("session_native_compact_rpc")
        // without sending ANY frame or waiting for the 60s timeout!
        let started = std::time::Instant::now();
        let err = provider
            .compact_session(ChatSessionCompactRequest {
                org_id,
                session_id: ChatSessionId::new("cses_old_daemon").unwrap(),
                existing_handle: serde_json::json!({ "thread_id": "thr_old_1" }),
                working_directory: None,
                timeout: Duration::from_secs(60),
            })
            .await
            .expect_err("legacy daemon must immediately fail with UnsupportedCapability");
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "legacy daemon fallback must be immediate, took {:?}",
            started.elapsed()
        );
        assert_eq!(
            err,
            ChatProviderError::UnsupportedCapability("session_native_compact_rpc")
        );
        assert!(
            registered.outbound_rx.try_recv().is_err(),
            "must not send SessionNativeCompact frame to older daemon"
        );
    }
}
