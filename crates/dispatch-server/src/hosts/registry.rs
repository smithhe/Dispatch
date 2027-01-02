//! Live WebSocket tunnel connection registry for linked remote hosts (`dispatch-host`).
//!
//! Guarantees:
//! - Safe connection replacement via monotonic `connection_id`: an old connection's teardown can
//!   NEVER evict a newer replacement connection for the same `host_id`.
//! - Fast-fail cleanup on disconnect: all in-flight RPC waiters and active turn streams fail
//!   immediately when a host disconnects or is forcibly revoked.

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use dispatch_core::{ActionType, ChatTurnId, DecisionCardId, HostId, OrgId};
use thiserror::Error;
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::time::timeout;

use crate::auth::crypto::generate_public_id;
use crate::runtime::ChatTurnEvent;

use super::protocol::{
    HostRpcErrorCode, HostRpcRequest, HostRpcResponse, HostRpcResult, InstalledRuntimesSummary,
    TunnelFrame, encode_tunnel_frame,
};

const HOST_OUTBOUND_CHANNEL_CAPACITY: usize = 256;
const TURN_EVENT_DELIVERY_TIMEOUT: Duration = Duration::from_millis(250);
const TURN_APPROVAL_DELIVERY_TIMEOUT: Duration = Duration::from_secs(2);

/// Negotiated `SessionNativeCompact` RPC support state for a remote host tunnel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostNativeCompactSupport {
    /// Host currently has no active tunnel connection.
    Offline,
    /// Host tunnel is connected, awaiting its initial `Hello` capability handshake.
    Handshaking,
    /// Host advertised `supports_native_compact_rpc: true` in `Hello`.
    Supported,
    /// Host completed `Hello` without `SessionNativeCompact` RPC support.
    Unsupported,
}

/// Live metadata tracked for an active remote host tunnel connection.
#[derive(Debug, Clone)]
pub struct LiveHostMetadata {
    pub org_id: OrgId,
    pub hostname: Option<String>,
    pub os: Option<String>,
    pub arch: Option<String>,
    pub daemon_version: Option<String>,
    pub installed_runtimes: InstalledRuntimesSummary,
    /// `None` until the daemon's initial `Hello` frame is processed, then `Some(flag)`.
    pub supports_native_compact_rpc: Option<bool>,
    pub connected_at: DateTime<Utc>,
    pub last_seen_at: DateTime<Utc>,
}

/// Inbound approval message delivered from a remote host turn to [`super::RemoteHostHarnessProvider`].
#[derive(Debug, Clone)]
pub enum InboundTurnApprovalMessage {
    Request {
        approval_id: String,
        action: ActionType,
        summary: String,
        repository: Option<String>,
    },
    Cancel {
        approval_id: String,
        decision_card_id: Option<DecisionCardId>,
        resolution: String,
        reason: String,
    },
}

/// Errors produced when dispatching RPCs or frames through [`HostRegistry`].
#[derive(Debug, Error)]
pub enum HostRegistryError {
    #[error("assigned remote host is currently offline")]
    HostOffline,
    #[error("remote host request timed out")]
    Timeout,
    #[error("remote host RPC failed ({code:?}): {message}")]
    Remote {
        code: HostRpcErrorCode,
        message: String,
        partial_text: Option<String>,
        retryable: bool,
    },
    #[error("failed to communicate with remote host: {0}")]
    Transport(String),
}

struct TurnStreamChannels {
    registration_id: u64,
    event_tx: mpsc::Sender<ChatTurnEvent>,
    approval_tx: mpsc::Sender<InboundTurnApprovalMessage>,
}

struct ActiveHostConnection {
    connection_id: u64,
    metadata: LiveHostMetadata,
    outbound_tx: mpsc::Sender<TunnelFrame>,
    shutdown_tx: Option<oneshot::Sender<()>>,
    pending_rpcs: HashMap<String, oneshot::Sender<Result<HostRpcResponse, HostRegistryError>>>,
    active_turns: HashMap<ChatTurnId, TurnStreamChannels>,
}

/// Returned to the WebSocket handler upon registering a newly authenticated remote host tunnel.
pub struct RegisteredHostConnection {
    pub connection_id: u64,
    pub outbound_rx: mpsc::Receiver<TunnelFrame>,
    pub shutdown_rx: oneshot::Receiver<()>,
}

/// RAII cleanup guard removing turn stream/approval routes from [`HostRegistry`] on drop.
pub struct TurnChannelGuard {
    registry: HostRegistry,
    host_id: HostId,
    connection_id: u64,
    registration_id: u64,
    turn_id: ChatTurnId,
}

impl Drop for TurnChannelGuard {
    fn drop(&mut self) {
        let mut map = self
            .registry
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(conn) = map.get_mut(&self.host_id)
            && conn.connection_id == self.connection_id
            && conn
                .active_turns
                .get(&self.turn_id)
                .is_some_and(|turn| turn.registration_id == self.registration_id)
        {
            conn.active_turns.remove(&self.turn_id);
        }
    }
}

/// Shared live registry of connected `dispatch-host` WebSocket tunnels.
#[derive(Clone, Default)]
pub struct HostRegistry {
    inner: Arc<StdMutex<HashMap<HostId, ActiveHostConnection>>>,
    next_conn_id: Arc<AtomicU64>,
    next_registration_id: Arc<AtomicU64>,
}

impl fmt::Debug for HostRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let count = self.inner.lock().unwrap_or_else(|e| e.into_inner()).len();
        f.debug_struct("HostRegistry")
            .field("connected_hosts", &count)
            .finish()
    }
}

/// Presence metadata reported by a connected `dispatch-host` daemon on `Hello`.
#[derive(Debug, Clone)]
pub struct HostPresenceUpdate {
    pub hostname: Option<String>,
    pub os: Option<String>,
    pub arch: Option<String>,
    pub daemon_version: Option<String>,
    pub installed_runtimes: InstalledRuntimesSummary,
    pub supports_native_compact_rpc: bool,
}

impl HostRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a live WebSocket tunnel for `host_id`, cleanly superseding any previous
    /// connection for the same host without allowing the old connection to drop the new one.
    pub fn register_connection(
        &self,
        host_id: HostId,
        metadata: LiveHostMetadata,
    ) -> RegisteredHostConnection {
        let connection_id = self.next_conn_id.fetch_add(1, Ordering::SeqCst) + 1;
        let (outbound_tx, outbound_rx) = mpsc::channel(HOST_OUTBOUND_CHANNEL_CAPACITY);
        let (shutdown_tx, shutdown_rx) = oneshot::channel();

        let previous = {
            let mut map = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            map.insert(
                host_id,
                ActiveHostConnection {
                    connection_id,
                    metadata,
                    outbound_tx,
                    shutdown_tx: Some(shutdown_tx),
                    pending_rpcs: HashMap::new(),
                    active_turns: HashMap::new(),
                },
            )
        };

        if let Some(old) = previous {
            fail_connection(old);
        }

        RegisteredHostConnection {
            connection_id,
            outbound_rx,
            shutdown_rx,
        }
    }

    /// Unregisters a connection ONLY if `connection_id` still matches the currently active slot.
    pub fn unregister_connection(&self, host_id: &HostId, connection_id: u64) {
        let removed = {
            let mut map = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let should_remove = map
                .get(host_id)
                .is_some_and(|conn| conn.connection_id == connection_id);
            if should_remove {
                map.remove(host_id)
            } else {
                None
            }
        };
        if let Some(conn) = removed {
            fail_connection(conn);
        }
    }

    /// Forcibly disconnects a host tunnel (used when revoking/unlinking a host).
    pub fn disconnect_host(&self, host_id: &HostId) -> bool {
        let removed = {
            let mut map = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            map.remove(host_id)
        };
        if let Some(conn) = removed {
            fail_connection(conn);
            true
        } else {
            false
        }
    }

    /// Forcibly disconnects all connected host tunnels during graceful server shutdown.
    pub fn disconnect_all(&self) {
        let all: Vec<ActiveHostConnection> = {
            let mut map = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            map.drain().map(|(_, v)| v).collect()
        };
        for conn in all {
            fail_connection(conn);
        }
    }

    /// Returns whether `host_id` currently has a live connected tunnel.
    pub fn is_online(&self, host_id: &HostId) -> bool {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(host_id)
    }

    /// Returns live metadata for `host_id` if currently connected.
    pub fn live_metadata(&self, host_id: &HostId) -> Option<LiveHostMetadata> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(host_id)
            .map(|c| c.metadata.clone())
    }

    /// Returns the negotiated `SessionNativeCompact` RPC support state for `host_id`:
    /// `Offline` if disconnected, `Handshaking` if connected before `Hello`, or
    /// `Supported`/`Unsupported` once `Hello` has been processed.
    pub fn host_supports_native_compact_rpc(&self, host_id: &HostId) -> HostNativeCompactSupport {
        match self
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(host_id)
            .map(|c| c.metadata.supports_native_compact_rpc)
        {
            None => HostNativeCompactSupport::Offline,
            Some(None) => HostNativeCompactSupport::Handshaking,
            Some(Some(true)) => HostNativeCompactSupport::Supported,
            Some(Some(false)) => HostNativeCompactSupport::Unsupported,
        }
    }

    /// Updates live metadata & heartbeat timestamp upon receiving a `Hello` or `Ping`/`Pong`.
    pub fn update_metadata(
        &self,
        host_id: &HostId,
        connection_id: u64,
        presence: HostPresenceUpdate,
    ) {
        let mut map = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(conn) = map.get_mut(host_id)
            && conn.connection_id == connection_id
        {
            if presence.hostname.is_some() {
                conn.metadata.hostname = presence.hostname;
            }
            if presence.os.is_some() {
                conn.metadata.os = presence.os;
            }
            if presence.arch.is_some() {
                conn.metadata.arch = presence.arch;
            }
            if presence.daemon_version.is_some() {
                conn.metadata.daemon_version = presence.daemon_version;
            }
            conn.metadata.installed_runtimes = presence.installed_runtimes;
            conn.metadata.supports_native_compact_rpc = Some(presence.supports_native_compact_rpc);
            conn.metadata.last_seen_at = Utc::now();
        }
    }

    /// Touches `last_seen_at` for an active connection.
    pub fn touch_heartbeat(&self, host_id: &HostId, connection_id: u64) {
        let mut map = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(conn) = map.get_mut(host_id)
            && conn.connection_id == connection_id
        {
            conn.metadata.last_seen_at = Utc::now();
        }
    }

    /// Registers streaming event & approval receivers for an in-flight remote turn on `host_id`.
    pub fn register_turn_channels(
        &self,
        host_id: &HostId,
        turn_id: ChatTurnId,
        event_tx: mpsc::Sender<ChatTurnEvent>,
        approval_tx: mpsc::Sender<InboundTurnApprovalMessage>,
    ) -> Result<(u64, TurnChannelGuard), HostRegistryError> {
        let mut map = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(conn) = map.get_mut(host_id) else {
            return Err(HostRegistryError::HostOffline);
        };
        let connection_id = conn.connection_id;
        if conn.active_turns.contains_key(&turn_id) {
            return Err(HostRegistryError::Transport(
                "turn is already registered".into(),
            ));
        }
        let registration_id = self.next_registration_id.fetch_add(1, Ordering::Relaxed);
        conn.active_turns.insert(
            turn_id.clone(),
            TurnStreamChannels {
                registration_id,
                event_tx,
                approval_tx,
            },
        );
        Ok((
            connection_id,
            TurnChannelGuard {
                registry: self.clone(),
                host_id: host_id.clone(),
                connection_id,
                registration_id,
                turn_id,
            },
        ))
    }

    /// Sends a one-way frame (e.g., `TurnApprovalResponse` or `Pong`) to a connected host.
    pub async fn send_frame(
        &self,
        host_id: &HostId,
        frame: TunnelFrame,
    ) -> Result<(), HostRegistryError> {
        let tx = {
            let map = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            map.get(host_id).map(|c| c.outbound_tx.clone())
        }
        .ok_or(HostRegistryError::HostOffline)?;

        tx.send(frame)
            .await
            .map_err(|_| HostRegistryError::HostOffline)
    }

    /// Sends a one-way frame scoped strictly to `expected_connection_id`.
    pub async fn send_frame_on_connection(
        &self,
        host_id: &HostId,
        expected_connection_id: u64,
        frame: TunnelFrame,
    ) -> Result<(), HostRegistryError> {
        let tx = {
            let map = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            map.get(host_id)
                .filter(|c| c.connection_id == expected_connection_id)
                .map(|c| c.outbound_tx.clone())
        }
        .ok_or(HostRegistryError::HostOffline)?;

        tx.send(frame)
            .await
            .map_err(|_| HostRegistryError::HostOffline)
    }

    /// Non-blocking enqueue of a one-way frame scoped to `expected_connection_id` (safe to call
    /// from the WebSocket reader path without risk of outbound backpressure deadlock).
    pub fn try_send_frame_on_connection(
        &self,
        host_id: &HostId,
        expected_connection_id: u64,
        frame: TunnelFrame,
    ) -> Result<(), HostRegistryError> {
        let tx = {
            let map = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            map.get(host_id)
                .filter(|c| c.connection_id == expected_connection_id)
                .map(|c| c.outbound_tx.clone())
        }
        .ok_or(HostRegistryError::HostOffline)?;

        tx.try_send(frame).map_err(|err| match err {
            mpsc::error::TrySendError::Full(_) => {
                HostRegistryError::Transport("host outbound tunnel queue full".to_string())
            }
            mpsc::error::TrySendError::Closed(_) => HostRegistryError::HostOffline,
        })
    }

    /// Dispatches a typed RPC request to `host_id` and awaits the bounded response.
    pub async fn call_rpc(
        &self,
        host_id: &HostId,
        payload: HostRpcRequest,
        rpc_timeout: Duration,
    ) -> Result<HostRpcResponse, HostRegistryError> {
        self.call_rpc_inner(host_id, None, payload, rpc_timeout, None)
            .await
    }

    /// Dispatches a typed RPC request pinned strictly to `expected_connection_id` so a
    /// reconnection race between registering turn channels and sending `TurnStart` fails fast.
    pub async fn call_rpc_on_connection(
        &self,
        host_id: &HostId,
        expected_connection_id: u64,
        payload: HostRpcRequest,
        rpc_timeout: Duration,
    ) -> Result<HostRpcResponse, HostRegistryError> {
        self.call_rpc_inner(
            host_id,
            Some(expected_connection_id),
            payload,
            rpc_timeout,
            None,
        )
        .await
    }

    /// Dispatches a typed RPC request pinned to `expected_connection_id` whose `rpc_timeout`
    /// countdown suspends whenever `paused_count > 0` (for example while mid-turn owner approvals
    /// are awaiting human action), while still waking immediately on RPC completion or disconnect.
    pub async fn call_rpc_on_connection_pausable(
        &self,
        host_id: &HostId,
        expected_connection_id: u64,
        payload: HostRpcRequest,
        rpc_timeout: Duration,
        paused_count: Arc<AtomicUsize>,
        pause_notify: Arc<Notify>,
    ) -> Result<HostRpcResponse, HostRegistryError> {
        self.call_rpc_inner(
            host_id,
            Some(expected_connection_id),
            payload,
            rpc_timeout,
            Some((paused_count, pause_notify)),
        )
        .await
    }

    async fn call_rpc_inner(
        &self,
        host_id: &HostId,
        expected_connection_id: Option<u64>,
        payload: HostRpcRequest,
        rpc_timeout: Duration,
        pause_state: Option<(Arc<AtomicUsize>, Arc<Notify>)>,
    ) -> Result<HostRpcResponse, HostRegistryError> {
        let request_id = generate_public_id("hrpc_", 12)
            .map_err(|_| HostRegistryError::Transport("CSPRNG unavailable".to_string()))?;
        let frame = TunnelFrame::RpcRequest {
            request_id: request_id.clone(),
            payload,
        };
        // Pre-validate serialized size against `MAX_TUNNEL_MESSAGE_BYTES` before registering a
        // waiter so oversized requests fail fast instead of waiting for `rpc_timeout`.
        if let Err(err) = encode_tunnel_frame(&frame) {
            return Err(HostRegistryError::Transport(format!(
                "outbound RPC frame rejected: {err}"
            )));
        }

        let (resp_tx, mut resp_rx) = oneshot::channel();
        let (connection_id, outbound_tx) = {
            let mut map = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let Some(conn) = map.get_mut(host_id) else {
                return Err(HostRegistryError::HostOffline);
            };
            if let Some(expected) = expected_connection_id
                && conn.connection_id != expected
            {
                return Err(HostRegistryError::HostOffline);
            }
            conn.pending_rpcs.insert(request_id.clone(), resp_tx);
            (conn.connection_id, conn.outbound_tx.clone())
        };

        // RAII guard ensures cancelled `call_rpc` futures never leak `pending_rpcs` entries.
        let _rpc_guard = PendingRpcGuard {
            registry: self.clone(),
            host_id: host_id.clone(),
            connection_id,
            request_id: request_id.clone(),
        };

        if outbound_tx.send(frame).await.is_err() {
            return Err(HostRegistryError::HostOffline);
        }

        let Some((paused_count, pause_notify)) = pause_state else {
            return match timeout(rpc_timeout, resp_rx).await {
                Ok(Ok(result)) => result,
                Ok(Err(_)) => Err(HostRegistryError::HostOffline),
                Err(_) => Err(HostRegistryError::Timeout),
            };
        };

        let mut remaining = rpc_timeout;
        loop {
            // Enable `notified` BEFORE inspecting `paused_count` so concurrent transitions can
            // never slip past between the atomic load and the `select!`.
            let notified = pause_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            if paused_count.load(Ordering::SeqCst) > 0 {
                tokio::select! {
                    biased;
                    res = &mut resp_rx => {
                        return match res {
                            Ok(result) => result,
                            Err(_) => Err(HostRegistryError::HostOffline),
                        };
                    }
                    _ = &mut notified => {
                        continue;
                    }
                }
            }

            if remaining.is_zero() {
                return Err(HostRegistryError::Timeout);
            }

            let started = tokio::time::Instant::now();
            let sleep = tokio::time::sleep(remaining);
            tokio::pin!(sleep);
            tokio::select! {
                biased;
                res = &mut resp_rx => {
                    return match res {
                        Ok(result) => result,
                        Err(_) => Err(HostRegistryError::HostOffline),
                    };
                }
                _ = &mut notified => {
                    remaining = remaining.saturating_sub(started.elapsed());
                    continue;
                }
                _ = &mut sleep => {
                    if paused_count.load(Ordering::SeqCst) > 0 {
                        remaining = Duration::ZERO;
                        continue;
                    }
                    return Err(HostRegistryError::Timeout);
                }
            }
        }
    }

    fn remove_pending_rpc(&self, host_id: &HostId, connection_id: u64, request_id: &str) {
        let mut map = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(conn) = map.get_mut(host_id)
            && conn.connection_id == connection_id
        {
            conn.pending_rpcs.remove(request_id);
        }
    }

    /// Routes an inbound tunnel frame received from `host_id` on `connection_id`.
    ///
    /// Guarantees the WebSocket reader path never self-deadlocks on outbound backpressure
    /// or blocks indefinitely on slow per-turn consumers.
    pub async fn handle_inbound_frame(
        &self,
        host_id: &HostId,
        connection_id: u64,
        frame: TunnelFrame,
    ) {
        match frame {
            TunnelFrame::RpcResponse { request_id, result } => {
                let waiter = {
                    let mut map = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                    map.get_mut(host_id)
                        .filter(|c| c.connection_id == connection_id)
                        .and_then(|c| c.pending_rpcs.remove(&request_id))
                };
                if let Some(tx) = waiter {
                    let mapped = match result {
                        HostRpcResult::Ok { payload } => Ok(payload),
                        HostRpcResult::Err {
                            code,
                            message,
                            partial_text,
                            retryable,
                        } => Err(HostRegistryError::Remote {
                            code,
                            message,
                            partial_text,
                            retryable,
                        }),
                    };
                    let _ = tx.send(mapped);
                }
            }
            TunnelFrame::TurnEvent { turn_id, event } => {
                let tx = {
                    let map = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                    map.get(host_id)
                        .filter(|c| c.connection_id == connection_id)
                        .and_then(|c| c.active_turns.get(&turn_id))
                        .map(|ch| ch.event_tx.clone())
                };
                if let Some(event_tx) = tx {
                    match event_tx.try_send(event) {
                        Ok(()) => {}
                        Err(mpsc::error::TrySendError::Full(ev)) => {
                            if timeout(TURN_EVENT_DELIVERY_TIMEOUT, event_tx.send(ev))
                                .await
                                .is_err()
                            {
                                tracing::warn!(
                                    host_id = %host_id,
                                    turn_id = %turn_id,
                                    "dropped remote TurnEvent due to slow turn consumer"
                                );
                            }
                        }
                        Err(mpsc::error::TrySendError::Closed(_)) => {}
                    }
                }
            }
            TunnelFrame::TurnApprovalRequest {
                approval_id,
                turn_id,
                action,
                summary,
                repository,
            } => {
                let tx = {
                    let map = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                    map.get(host_id)
                        .filter(|c| c.connection_id == connection_id)
                        .and_then(|c| c.active_turns.get(&turn_id))
                        .map(|ch| ch.approval_tx.clone())
                };
                if let Some(approval_tx) = tx {
                    let _ = timeout(
                        TURN_APPROVAL_DELIVERY_TIMEOUT,
                        approval_tx.send(InboundTurnApprovalMessage::Request {
                            approval_id,
                            action,
                            summary,
                            repository,
                        }),
                    )
                    .await;
                }
            }
            TunnelFrame::TurnApprovalCancel {
                approval_id,
                decision_card_id,
                resolution,
                reason,
            } => {
                // Deliver cancel to all active turns on this connection (typically 1 matching).
                let senders: Vec<mpsc::Sender<InboundTurnApprovalMessage>> = {
                    let map = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                    map.get(host_id)
                        .filter(|c| c.connection_id == connection_id)
                        .map(|c| {
                            c.active_turns
                                .values()
                                .map(|ch| ch.approval_tx.clone())
                                .collect()
                        })
                        .unwrap_or_default()
                };
                for tx in senders {
                    let _ = timeout(
                        TURN_APPROVAL_DELIVERY_TIMEOUT,
                        tx.send(InboundTurnApprovalMessage::Cancel {
                            approval_id: approval_id.clone(),
                            decision_card_id: decision_card_id.clone(),
                            resolution: resolution.clone(),
                            reason: reason.clone(),
                        }),
                    )
                    .await;
                }
            }
            TunnelFrame::Ping { ts_ms } => {
                self.touch_heartbeat(host_id, connection_id);
                let _ = self.try_send_frame_on_connection(
                    host_id,
                    connection_id,
                    TunnelFrame::Pong { ts_ms },
                );
            }
            TunnelFrame::Pong { .. } => {
                self.touch_heartbeat(host_id, connection_id);
            }
            TunnelFrame::Hello { .. }
            | TunnelFrame::HelloAck { .. }
            | TunnelFrame::RpcRequest { .. }
            | TunnelFrame::TurnApprovalRegistered { .. }
            | TunnelFrame::TurnApprovalResponse { .. }
            | TunnelFrame::TurnApprovalCancelAck { .. } => {}
        }
    }
}

struct PendingRpcGuard {
    registry: HostRegistry,
    host_id: HostId,
    connection_id: u64,
    request_id: String,
}

impl Drop for PendingRpcGuard {
    fn drop(&mut self) {
        self.registry
            .remove_pending_rpc(&self.host_id, self.connection_id, &self.request_id);
    }
}

fn fail_connection(mut conn: ActiveHostConnection) {
    if let Some(shutdown_tx) = conn.shutdown_tx.take() {
        let _ = shutdown_tx.send(());
    }
    for (_, tx) in conn.pending_rpcs.drain() {
        let _ = tx.send(Err(HostRegistryError::HostOffline));
    }
    conn.active_turns.clear();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stale_turn_guard_preserves_replacement_on_same_connection() {
        let registry = HostRegistry::new();
        let host_id = HostId::new("host_test").unwrap();
        let turn_id = ChatTurnId::new("cturn_test").unwrap();
        let _connection = registry.register_connection(
            host_id.clone(),
            LiveHostMetadata {
                org_id: OrgId::new("org_test").unwrap(),
                hostname: None,
                os: None,
                arch: None,
                daemon_version: None,
                installed_runtimes: Default::default(),
                supports_native_compact_rpc: None,
                connected_at: Utc::now(),
                last_seen_at: Utc::now(),
            },
        );
        let register = || {
            registry.register_turn_channels(
                &host_id,
                turn_id.clone(),
                mpsc::channel(1).0,
                mpsc::channel(1).0,
            )
        };
        let (_, old) = register().unwrap();
        assert!(register().is_err());
        // Retire the route before its owner drops the old guard.
        registry
            .inner
            .lock()
            .unwrap()
            .get_mut(&host_id)
            .unwrap()
            .active_turns
            .remove(&turn_id);
        let (_, new) = register().unwrap();
        assert!(new.registration_id > old.registration_id);
        drop(old);
        assert!(register().is_err());
        drop(new);
        assert!(register().is_ok());
    }
}
