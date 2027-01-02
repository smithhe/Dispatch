//! Core [`CodexAdapter`] struct, secret collection, and cached thread state helpers.

use std::fmt;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex as StdMutex};

use chrono::Utc;
use serde_json::Value;
use tokio::net::TcpStream;
use tokio::sync::Mutex;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};
use zeroize::Zeroizing;

use super::super::types::{RuntimeError, RuntimeSessionHandle, RuntimeSessionStatus};
use super::cache::{CodexCacheState, CodexProgressWatermark};
use super::config::CodexAdapterConfig;
use super::protocol::{CodexThreadWire, latest_in_progress_turn_id, map_codex_thread_status};

pub(super) type CodexWsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// Codex `app-server` runtime adapter communicating over JSON-RPC WebSocket frames.
pub struct CodexAdapter {
    pub(super) config: CodexAdapterConfig,
    pub(super) connection: Mutex<Option<CodexWsStream>>,
    pub(super) cache: Arc<StdMutex<CodexCacheState>>,
    pub(super) next_rpc_id: AtomicU64,
}

impl fmt::Debug for CodexAdapter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CodexAdapter")
            .field("config", &self.config)
            .finish()
    }
}

impl CodexAdapter {
    /// Validates `config` and constructs a new [`CodexAdapter`].
    pub fn new(config: CodexAdapterConfig) -> Result<Self, RuntimeError> {
        config.validate()?;
        Ok(Self {
            config,
            connection: Mutex::new(None),
            cache: Arc::new(StdMutex::new(CodexCacheState::default())),
            next_rpc_id: AtomicU64::new(1),
        })
    }

    pub(super) fn session_extra_secrets(&self, session_id: &str) -> Vec<Zeroizing<String>> {
        self.cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .session_secrets
            .get(session_id)
    }

    pub(super) fn collect_secrets<'a>(&'a self, extra: &'a [&'a str]) -> Vec<&'a str> {
        let mut secrets = Vec::with_capacity(extra.len() + 1);
        if let Some(ref token) = self.config.auth_token
            && !token.is_empty()
        {
            secrets.push(token.expose());
        }
        secrets.extend_from_slice(extra);
        secrets
    }

    pub(super) async fn record_server_notification(&self, parsed: &Value) {
        // Only treat server-pushed notifications (not server-initiated requests with an `id`)
        // that explicitly target a tracked thread as thread activity hints. Unscoped or unknown
        // thread notifications are ignored so unrelated traffic can never mask a stalled thread or
        // grow `notified_threads` unboundedly.
        if parsed.get("id").is_some_and(|v| !v.is_null()) {
            return;
        }
        let Some(tid) = parsed
            .pointer("/params/threadId")
            .or_else(|| parsed.pointer("/params/thread/id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return;
        };
        let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        let is_tracked = cache.active_turns.contains_key(tid)
            || cache.progress_watermarks.contains_key(tid)
            || cache.is_session_actively_tracked(tid);
        if is_tracked {
            cache.notified_threads.insert(tid.to_string());
        }
    }

    #[cfg(test)]
    pub(super) fn in_flight_waiter_count(&self, idempotency_key: &str) -> usize {
        self.cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .in_flight_launches
            .get(idempotency_key)
            .map(|entry| entry.tx.receiver_count())
            .unwrap_or(0)
    }

    pub(super) fn clear_thread_caches(&self, handle: &RuntimeSessionHandle) {
        self.cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear_thread_caches(handle);
    }

    pub(super) fn update_turn_cache_and_map_status(
        &self,
        handle: &RuntimeSessionHandle,
        thread: &CodexThreadWire,
        detect_heartbeat: bool,
        extra_secrets: &[&str],
    ) -> RuntimeSessionStatus {
        let secrets = self.collect_secrets(extra_secrets);
        let mut status = map_codex_thread_status(thread, &secrets);
        let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(in_progress) = latest_in_progress_turn_id(&thread.turns) {
            cache
                .active_turns
                .insert(handle.session_id.clone(), in_progress);
        }
        if status.is_terminal() {
            cache.clear_thread_caches(handle);
            return status;
        }

        if detect_heartbeat && matches!(status, RuntimeSessionStatus::Running) {
            let new_wm = CodexProgressWatermark::from_thread(thread);
            let wm_advanced = cache
                .progress_watermarks
                .get(&handle.session_id)
                .is_some_and(|prev| prev != &new_wm);
            cache
                .progress_watermarks
                .insert(handle.session_id.clone(), new_wm.clone());
            let saw_notif = cache.notified_threads.remove(&handle.session_id);

            if wm_advanced || saw_notif {
                status = RuntimeSessionStatus::Heartbeat {
                    at: Utc::now(),
                    detail: Some(format!(
                        "codex turn progress (turns={}, items={})",
                        new_wm.turn_count, new_wm.latest_turn_items
                    )),
                };
            }
        }

        status
    }

    /// Forces the cached WebSocket stream closed (useful for testing disconnect/reconnect flows).
    pub async fn drop_connection(&self) {
        let mut guard = self.connection.lock().await;
        *guard = None;
    }
}
