//! Turn reservation, provider handoff, disconnect handling, and registration cleanup.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use dispatch_core::{ChatSessionId, ChatTurnId, DecisionCardId};
use dispatch_kernels::runtime::epoch_fence::{ProviderEpochs, Registration, TurnLease, current};
use dispatch_server::hosts::{
    HostRpcErrorCode, HostRpcResponse, HostRpcResult, RemoteTurnOutput, RemoteTurnStartPayload,
    TunnelFrame,
};
use dispatch_server::runtime::{
    ChatApprovalBridge, ChatProviderError, ChatProviderTurnRequest, ChatTurnEvent, HarnessProvider,
    McpBridgeConfig, RuntimeSecret, ensure_persistent_restricted_dir_under,
};
use tokio::sync::{Notify, mpsc, oneshot, watch};
use tokio::time::Instant;

use super::approvals::TunnelChatApprovalBridge;
use super::cache::Checkout;
use super::controls::retry_startup_interrupt;
use super::errors::{DISCONNECTED, ResolveProviderError, disconnected_result, map_chat_err_to_rpc};
use super::lifecycle::{INTERRUPT_DELIVERY_TIMEOUT, SHUTDOWN_TURN_GRACE_WINDOW};
use super::paths::agent_session_workspace_dir;
use super::providers::provider_mode;
use super::state::{
    ActiveRemoteTurn, CardServerClaimedMap, CardToApprovalMap, HostRuntimeExecutor, TurnState,
};

// Allow one full tunnel of turns per grace window while older deliveries complete.
pub(super) const MAX_INTERRUPT_TASKS: usize = 4 * crate::MAX_CONCURRENT_HOST_TURNS;

impl HostRuntimeExecutor {
    pub(super) fn reserve_turn(
        &self,
        req: &RemoteTurnStartPayload,
        conn_id: u64,
    ) -> Result<ActiveTurnGuard, ResolveProviderError> {
        let turn_id = &req.turn_id;
        let cache = self
            .cached_providers
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let snapshot = self.provider_epochs(&cache, &req.agent_id);
        if !current(snapshot.connection, conn_id) {
            return Err(ResolveProviderError::retryable(
                HostRpcErrorCode::Unavailable,
                DISCONNECTED,
            ));
        }
        if !snapshot.allows(snapshot, provider_mode(req), cache.shutting_down) {
            return Err(cache.turn_rejection());
        }
        let mut map = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
        let occupied = map.contains_key(turn_id);
        let registration = Registration::reserve(
            snapshot.connection,
            conn_id,
            occupied,
            self.next_registration_id.load(Ordering::Relaxed),
        )
        .ok_or_else(|| {
            ResolveProviderError::retryable(
                HostRpcErrorCode::Unavailable,
                if occupied {
                    "turn is already registered"
                } else {
                    "turn registration unavailable"
                },
            )
        })?;
        let mut active = self.active_turn_count.load(Ordering::SeqCst);
        let lease = TurnLease::acquire(registration, &mut active).ok_or_else(|| {
            ResolveProviderError::retryable(
                HostRpcErrorCode::Unavailable,
                "active turn count exhausted",
            )
        })?;
        self.next_registration_id
            .store(registration.id, Ordering::Relaxed);
        let (interrupt_requested, interrupt_rx) = watch::channel(None);
        map.insert(
            turn_id.clone(),
            ActiveRemoteTurn {
                registration,
                session_id: req.session_id.clone(),
                interrupt_requested,
                state: TurnState::Starting,
            },
        );
        self.active_turn_count.store(active, Ordering::SeqCst);
        Ok(ActiveTurnGuard {
            interrupt_rx,
            active_turns: Arc::clone(&self.active_turns),
            active_turn_count: Arc::clone(&self.active_turn_count),
            turns_drained_notify: Arc::clone(&self.turns_drained_notify),
            card_to_approval: Arc::clone(&self.card_to_approval),
            card_server_claimed: Arc::clone(&self.card_server_claimed),
            turn_cards: Arc::new(StdMutex::new(Vec::new())),
            turn_id: turn_id.clone(),
            lease,
            snapshot,
        })
    }

    pub(super) async fn handle_turn_start(
        &self,
        req: RemoteTurnStartPayload,
        outbound_tx: mpsc::Sender<TunnelFrame>,
        conn_closed_rx: watch::Receiver<bool>,
        conn_id: u64,
        mut guard: ActiveTurnGuard,
    ) -> HostRpcResult {
        let mode = provider_mode(&req);
        let mut checkout = Checkout {
            snapshot: guard.snapshot,
            tunnel: Some((&conn_closed_rx, &outbound_tx)),
        };
        let disconnected = self.wait_for_disconnect(conn_id, &outbound_tx, conn_closed_rx.clone());
        tokio::pin!(disconnected);
        let interrupted = |reason: &str| ChatProviderError::Interrupted {
            partial_text: None,
            reason: if reason.trim().is_empty() {
                "Turn interrupted before starting".into()
            } else {
                reason.to_owned()
            },
        };
        let provider = tokio::select! {
            biased;
            () = &mut disconnected => return disconnected_result(),
            reason = guard.interrupt_rx.wait_for(Option::is_some) => match reason {
                Ok(reason) => {
                    let reason = reason.as_deref().expect("interrupt reason present");
                    return map_chat_err_to_rpc(interrupted(reason));
                }
                Err(_) => return disconnected_result(),
            },
            result = self.resolve_provider(&req, &mut checkout) => match result {
                Ok(provider) => provider,
                Err(err) => return err.into_rpc_result(),
            },
        };
        if let Err(err) = checkout.check_tunnel(self.disconnect_epoch.load(Ordering::SeqCst)) {
            return err.into_rpc_result();
        }

        let turn_id = req.turn_id.clone();
        let session_id = req.session_id.clone();

        // Always provision a host-local isolated workspace directory under `<data_dir>` and
        // ignore any incoming control-plane `working_directory` path.
        let workspace_dir =
            match agent_session_workspace_dir(&self.data_dir, &req.agent_id, &session_id) {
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

        let (event_tx, mut event_rx) = mpsc::channel::<ChatTurnEvent>(64);
        let fwd_tx = outbound_tx.clone();
        let fwd_turn_id = turn_id.clone();
        let forward_events = async move {
            while let Some(event) = event_rx.recv().await {
                if fwd_tx
                    .send(TunnelFrame::TurnEvent {
                        turn_id: fwd_turn_id.clone(),
                        event,
                    })
                    .await
                    .is_err()
                {
                    break;
                }
            }
        };

        let approval_bridge: Arc<dyn ChatApprovalBridge> = Arc::new(TunnelChatApprovalBridge {
            turn_id: turn_id.clone(),
            outbound_tx: outbound_tx.clone(),
            pending_registrations: Arc::clone(&self.pending_registrations),
            pending_approvals: Arc::clone(&self.pending_approvals),
            pending_cancel_acks: Arc::clone(&self.pending_cancel_acks),
            card_to_approval: Arc::clone(&self.card_to_approval),
            card_server_claimed: Arc::clone(&self.card_server_claimed),
            turn_cards: Arc::clone(&guard.turn_cards),
        });

        let mcp_bridge = req.mcp_bridge.map(|m| {
            let mut cfg = McpBridgeConfig::new(m.server_url, RuntimeSecret::new(m.worker_token));
            cfg.extra_env = m.extra_env;
            cfg.comms_room_scoped = m.comms_room_scoped;
            cfg
        });

        let provider_req = ChatProviderTurnRequest {
            org_id: req.org_id,
            session_id: session_id.clone(),
            turn_id: turn_id.clone(),
            turn_seq: req.turn_seq,
            agent_id: req.agent_id,
            agent_name: req.agent_name,
            agent_role: req.agent_role,
            model: req.model,
            profile: req.profile,
            prompt: req.prompt,
            workspace_context: req.workspace_context,
            history: req.history,
            effective_autonomy: req.effective_autonomy,
            working_directory: Some(workspace_dir),
            repository: None,
            base_ref: None,
            existing_handle: req.existing_handle,
            mcp_bridge,
            timeout: Duration::from_millis(req.timeout_ms.max(100)),
            approval_bridge: Some(approval_bridge),
            approval_timeout: req
                .approval_timeout_ms
                .map(|ms| Duration::from_millis(ms.max(50))),
        };

        let provider_finished = Arc::new(AtomicBool::new(false));
        // Publish the provider only at the handoff to run_turn. A setup interrupt and
        // promotion share the map lock, so neither can miss the other.
        {
            let cache = self
                .cached_providers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let actual = self.provider_epochs(&cache, &provider_req.agent_id);
            if let Err(err) = checkout.check_tunnel(actual.connection) {
                return err.into_rpc_result();
            }
            if !actual.allows(checkout.snapshot, mode, cache.shutting_down) {
                return cache.turn_rejection().into_rpc_result();
            }
            let mut map = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            let Some(entry) = map
                .get_mut(&turn_id)
                .filter(|t| guard.lease.registration.owns(t.registration))
            else {
                return disconnected_result();
            };
            if let Some(reason) = guard.interrupt_rx.borrow().as_deref() {
                return map_chat_err_to_rpc(interrupted(reason));
            }
            entry.state = TurnState::Running {
                provider: Arc::clone(&provider),
                provider_finished: Arc::clone(&provider_finished),
            };
        }
        let agent_id = provider_req.agent_id.clone();
        let run_provider = Arc::clone(&provider);
        let run_turn = async move {
            let result = run_provider.run_turn(provider_req, event_tx).await;
            // The host can still be forwarding events after the provider exits.
            provider_finished.store(true, Ordering::Release);
            result
        };
        let mut run = Box::pin(async move { tokio::join!(run_turn, forward_events).0 });
        let mut started = false;
        let result = tokio::select! {
            biased;
            () = &mut disconnected => {
                if started {
                    self.interrupt_disconnected_turn(provider, session_id, guard, run).await;
                }
                return disconnected_result();
            }
            result = async {
                self.ensure_provider_epochs_current(&agent_id, checkout, mode)?;
                // An interrupt may have been acknowledged after publishing Running
                // but before the provider registered its controls.
                if let Some(reason) = guard.interrupt_rx.borrow().as_deref() {
                    return Ok(Err(interrupted(reason)));
                }
                started = true;
                // Registration in the provider can lag behind Running. Keep polling
                // run_turn during retries and while it processes the interrupt ack.
                Ok::<_, ResolveProviderError>(tokio::select! {
                    result = &mut run => result,
                    () = retry_startup_interrupt(
                        &mut guard.interrupt_rx, provider.as_ref(), &session_id, &turn_id
                    ) => run.as_mut().await,
                })
            } => match result {
                Ok(result) => result,
                Err(err) => return err.into_rpc_result(),
            },
        };

        match result {
            Ok(output) => HostRpcResult::Ok {
                payload: HostRpcResponse::TurnCompleted {
                    output: RemoteTurnOutput::from(output),
                },
            },
            Err(err) => map_chat_err_to_rpc(err),
        }
    }

    // Codex can only acknowledge an interrupt if run_turn keeps polling the socket.
    // Register delivery before waiting for the reconnect deadline so even a simultaneous
    // shutdown owns the task. The guard keeps the ID reserved until delivery ends.
    pub(super) async fn interrupt_disconnected_turn(
        &self,
        provider: Arc<dyn HarnessProvider>,
        session_id: ChatSessionId,
        guard: ActiveTurnGuard,
        mut run: impl Future<Output: Send> + Unpin + Send + 'static,
    ) {
        // Both budgets start with the interrupt. Reconnecting or shutting down
        // partway through delivery must not restart either clock.
        let started = Instant::now();
        let grace = started + SHUTDOWN_TURN_GRACE_WINDOW;
        let turn_id = guard.turn_id.clone();
        let registration = guard.lease.registration;
        let delivery = async move {
            tokio::select! {
                biased;
                result = provider.interrupt_turn(&session_id, &guard.turn_id, DISCONNECTED) => {
                    match result {
                        Ok(()) => { let _ = tokio::time::timeout_at(grace, run).await; }
                        Err(ChatProviderError::TurnNotRunning) => {}
                        Err(err) => tracing::warn!(turn_id = %guard.turn_id, error = %err, "provider interrupt failed"),
                    }
                }
                _ = &mut run => {}
                _ = tokio::time::sleep_until(started + INTERRUPT_DELIVERY_TIMEOUT) => {
                    tracing::warn!(turn_id = %guard.turn_id, "provider interrupt delivery timed out");
                }
            }
            drop(guard);
        };
        let (finished, done) = oneshot::channel();
        let overflow = {
            let mut tasks = self
                .interrupt_tasks
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(tasks) = tasks.as_mut() {
                while tasks.try_join_next().is_some() {}
            }
            if let Some(tasks) = tasks.as_mut()
                && tasks.len() < MAX_INTERRUPT_TASKS
            {
                let mut turns = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
                let Some(turn) = turns
                    .get_mut(&turn_id)
                    .filter(|t| registration.owns(t.registration))
                else {
                    return;
                };
                tasks.spawn(async move {
                    delivery.await;
                    let _ = finished.send(());
                });
                turn.state = TurnState::Draining;
                self.turns_drained_notify.notify_waiters();
                None
            } else {
                Some(delivery)
            }
        };
        if let Some(delivery) = overflow {
            // At capacity or after shutdown took the set, the admitted RPC owns delivery.
            delivery.await;
        } else {
            let _ = tokio::time::timeout_at(grace, done).await;
        }
    }
}

pub(super) struct ActiveTurnGuard {
    interrupt_rx: watch::Receiver<Option<String>>,
    active_turns: Arc<StdMutex<HashMap<ChatTurnId, ActiveRemoteTurn>>>,
    active_turn_count: Arc<AtomicUsize>,
    turns_drained_notify: Arc<Notify>,
    card_to_approval: CardToApprovalMap,
    card_server_claimed: CardServerClaimedMap,
    turn_cards: Arc<StdMutex<Vec<DecisionCardId>>>,
    turn_id: ChatTurnId,
    pub(super) lease: TurnLease,
    snapshot: ProviderEpochs,
}

impl Drop for ActiveTurnGuard {
    fn drop(&mut self) {
        let cards: Vec<DecisionCardId> = self
            .turn_cards
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain(..)
            .collect();
        if !cards.is_empty() {
            let mut map = self
                .card_to_approval
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let mut claimed = self
                .card_server_claimed
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            for cid in cards {
                map.remove(&cid);
                claimed.remove(&cid);
            }
        }
        {
            let mut map = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            let mut active = self.active_turn_count.load(Ordering::SeqCst);
            let live = map.get(&self.turn_id).map(|turn| turn.registration);
            if self.lease.release(&mut active, live) {
                map.remove(&self.turn_id);
            }
            self.active_turn_count.store(active, Ordering::SeqCst);
        }
        self.turns_drained_notify.notify_waiters();
    }
}
