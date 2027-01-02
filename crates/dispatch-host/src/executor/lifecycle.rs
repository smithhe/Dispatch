//! Tunnel disconnect handling and graceful shutdown of active work and providers.

use std::sync::atomic::Ordering;
use std::time::Duration;

use dispatch_kernels::runtime::epoch_fence::{advance, current};
use dispatch_server::hosts::TunnelFrame;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;

use super::state::{HostRuntimeExecutor, TurnState};

pub(super) const SHUTDOWN_TURN_GRACE_WINDOW: Duration = Duration::from_secs(5);
pub(super) const INTERRUPT_DELIVERY_TIMEOUT: Duration = Duration::from_secs(15);

impl HostRuntimeExecutor {
    /// Fails pending approvals, cancels in-flight compactions, AND interrupts all running turns
    /// when the WebSocket tunnel drops so zombie work never continues unattended on the remote
    /// host.
    pub async fn handle_tunnel_disconnect(&self) {
        self.begin_disconnect();
        let _ = tokio::time::timeout(SHUTDOWN_TURN_GRACE_WINDOW, self.wait_for_turns(false)).await;
    }

    pub(super) fn begin_disconnect(&self) {
        {
            // Serialize disconnect with cache commits and reservation/promotion.
            let _cache = self
                .cached_providers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let _turns = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            let generation = self.disconnect_epoch.load(Ordering::SeqCst);
            self.disconnect_epoch
                .store(advance(generation), Ordering::SeqCst);
        }
        self.disconnect_notify.notify_waiters();
        self.fail_pending_approvals_on_disconnect();
    }

    async fn wait_for_turns(&self, foreground_only: bool) {
        loop {
            let notified = self.turns_drained_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.active_turn_count.load(Ordering::SeqCst) == 0
                || (foreground_only
                    && self
                        .active_turns
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .values()
                        .all(|turn| matches!(turn.state, TurnState::Draining)))
            {
                return;
            }
            notified.await;
        }
    }

    /// Cleanly cancels active auth sessions, interrupts active turns (awaiting a bounded grace
    /// window), drains pooled ACP providers, and shuts down managed Codex supervisors during
    /// graceful daemon shutdown.
    pub async fn shutdown(&self) {
        // Latch sticky `shutting_down` and bump `shutdown_epoch` up front so no new `TurnStart`
        // or `SessionNativeCompact` can pass `snapshot_provider_epochs` during draining.
        {
            let mut cache = self
                .cached_providers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            cache.shutting_down = true;
            cache.shutdown_epoch = advance(cache.shutdown_epoch);
        }
        self.shutdown_notify.notify_waiters();
        self.begin_disconnect();
        // The tunnel may have spent its entire grace window already. Wait only
        // for foreground work to finish or hand off to the tracked deliveries.
        let now = Instant::now();
        let grace = now + SHUTDOWN_TURN_GRACE_WINDOW;
        let _ = tokio::time::timeout_at(grace, self.wait_for_turns(true)).await;
        if self.active_compaction_count.load(Ordering::SeqCst) > 0 {
            let _ = tokio::time::timeout_at(grace, async {
                loop {
                    let notified = self.compactions_drained_notify.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    if self.active_compaction_count.load(Ordering::SeqCst) == 0 {
                        break;
                    }
                    notified.await;
                }
            })
            .await;
        }
        let deadline = now + INTERRUPT_DELIVERY_TIMEOUT;
        let deliveries = self
            .interrupt_tasks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(mut deliveries) = deliveries {
            let drain = async {
                while let Some(result) = deliveries.join_next().await {
                    if let Err(err) = result {
                        tracing::warn!(error = %err, "provider interrupt task failed");
                    }
                }
            };
            if tokio::time::timeout_at(deadline, drain).await.is_err() {
                tracing::warn!("timed out draining provider interrupts");
                deliveries.shutdown().await;
            }
        }
        // RPCs that could not hand off their delivery still hold an active turn guard.
        if tokio::time::timeout_at(deadline, self.wait_for_turns(false))
            .await
            .is_err()
        {
            tracing::warn!("timed out draining active turns");
        }
        self.active_turns
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        // Atomically drain cached ACP providers and managed Codex supervisors under the strict
        // `cached_providers` -> `managed_codex_agents` lock order, then await async teardown
        // outside the locks.
        let (providers, supervisors, mut teardowns) = {
            let mut cache = self
                .cached_providers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let providers = cache
                .entries
                .drain()
                .map(|(_, entry)| entry.provider)
                .collect::<Vec<_>>();
            let supervisors = self
                .managed_codex_agents
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .drain()
                .map(|(_, s)| s)
                .collect::<Vec<_>>();
            (
                providers,
                supervisors,
                std::mem::take(&mut cache.teardown_tasks),
            )
        };
        while let Some(result) = teardowns.join_next().await {
            if let Err(err) = result {
                tracing::warn!(error = %err, "provider teardown task failed");
            }
        }
        for provider in providers {
            provider.evict_all_sessions().await;
        }
        for sup in supervisors {
            sup.shutdown().await;
        }
        self.auth_manager.shutdown_all().await;
    }

    pub(super) async fn wait_for_disconnect(
        &self,
        conn_id: u64,
        outbound_tx: &mpsc::Sender<TunnelFrame>,
        mut closed: watch::Receiver<bool>,
    ) {
        let notified = self.disconnect_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if current(self.disconnect_epoch.load(Ordering::SeqCst), conn_id) {
            tokio::select! {
                () = &mut notified => {}
                () = outbound_tx.closed() => {}
                _ = closed.wait_for(|stop| *stop) => {}
            }
        }
    }
}
