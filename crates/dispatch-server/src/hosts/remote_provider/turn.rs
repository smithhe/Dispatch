//! Live remote turn execution and bidirectional approval coordination over the host tunnel.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex as StdMutex};

use dispatch_core::DecisionCardId;
use dispatch_kernels::runtime::epoch_fence::{ApprovalAdmission, admit_approval, current};
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::task::JoinSet;

use crate::hosts::protocol::{
    HostRpcRequest, HostRpcResponse, RemoteCancelApprovalOutcome, RemoteMcpBridgePayload,
    RemoteTurnStartPayload, TunnelFrame,
};
use crate::hosts::registry::InboundTurnApprovalMessage;
use crate::runtime::{
    CancelApprovalOutcome, ChatApprovalRequest, ChatProviderError, ChatProviderTurnOutput,
    ChatProviderTurnRequest, ChatTurnEvent,
};

use super::approvals::{
    InFlightApprovalGuard, cancel_pending_approval_with_cas, finalize_approval_response_frame,
};
use super::errors::map_registry_err_to_chat_err;
use super::provider::RemoteHostHarnessProvider;

impl RemoteHostHarnessProvider {
    pub(super) async fn run_turn_inner(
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
}
