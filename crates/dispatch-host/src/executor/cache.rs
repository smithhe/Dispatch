//! Provider epoch checks, cache updates, and teardown of displaced runtimes.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use dispatch_core::AgentId;
use dispatch_kernels::runtime::epoch_fence::{
    CacheChange, ProviderEpochs, ProviderMode, can_start,
};
use dispatch_server::hosts::{HostRpcErrorCode, TunnelFrame};
use dispatch_server::runtime::{HarnessProvider, ManagedCodexSupervisor};
use tokio::sync::{mpsc, oneshot, watch};

use super::errors::{DISCONNECTED, ResolveProviderError};
use super::state::{
    AgentAcpProviderFingerprint, CachedAgentAcpProvider, CachedProviderState, HostRuntimeExecutor,
};

impl CachedProviderState {
    pub(super) fn turn_rejection(&self) -> ResolveProviderError {
        if self.shutting_down {
            ResolveProviderError::retryable(
                HostRpcErrorCode::Unavailable,
                "dispatch-host is shutting down",
            )
        } else {
            ResolveProviderError::stale()
        }
    }

    // Transfer ownership under the cache lock so shutdown cannot miss a removed runtime.
    // A cancelled resolution drops only its waiter. The task still owns both resources.
    fn track_teardown(
        &mut self,
        provider: Option<CachedAgentAcpProvider>,
        supervisor: Option<Arc<ManagedCodexSupervisor>>,
    ) -> Option<impl Future<Output = Result<(), ResolveProviderError>> + use<>> {
        if provider.is_none() && supervisor.is_none() {
            return None;
        }
        while let Some(result) = self.teardown_tasks.try_join_next() {
            if let Err(err) = result {
                tracing::warn!(error = %err, "provider teardown task failed");
            }
        }
        let (finished, done) = oneshot::channel();
        self.teardown_tasks.spawn(async move {
            let acp_teardown = async move {
                if let Some(entry) = provider {
                    entry.provider.evict_all_sessions().await;
                }
            };
            let codex_teardown = async move {
                if let Some(sup) = supervisor {
                    sup.shutdown().await;
                }
            };
            tokio::join!(acp_teardown, codex_teardown);
            let _ = finished.send(());
        });
        Some(async move {
            done.await.map_err(|_| {
                ResolveProviderError::retryable(
                    HostRpcErrorCode::Unavailable,
                    "provider teardown failed",
                )
            })
        })
    }
}

#[derive(Clone, Copy)]
pub(super) struct Checkout<'a> {
    pub(super) snapshot: ProviderEpochs,
    pub(super) tunnel: Option<(&'a watch::Receiver<bool>, &'a mpsc::Sender<TunnelFrame>)>,
}

impl Checkout<'_> {
    pub(super) fn check_tunnel(self, actual: u64) -> Result<(), ResolveProviderError> {
        let (reader, writer) = self
            .tunnel
            .map_or((false, false), |(rx, tx)| (*rx.borrow(), tx.is_closed()));
        if !can_start(actual, self.snapshot.connection, reader, writer) {
            return Err(ResolveProviderError::retryable(
                HostRpcErrorCode::Unavailable,
                DISCONNECTED,
            ));
        }
        Ok(())
    }
}

impl HostRuntimeExecutor {
    pub(super) fn provider_epochs(
        &self,
        cache: &CachedProviderState,
        agent_id: &AgentId,
    ) -> ProviderEpochs {
        ProviderEpochs {
            connection: self.disconnect_epoch.load(Ordering::SeqCst),
            shutdown: cache.shutdown_epoch,
            epochs: cache.epochs.get(agent_id).copied().unwrap_or_default(),
        }
    }

    pub(super) fn snapshot_provider_epochs(
        &self,
        agent_id: &AgentId,
    ) -> Result<Checkout<'static>, ResolveProviderError> {
        let cache = self
            .cached_providers
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if cache.shutting_down {
            return Err(ResolveProviderError::retryable(
                HostRpcErrorCode::Unavailable,
                "dispatch-host is shutting down",
            ));
        }
        Ok(Checkout {
            snapshot: self.provider_epochs(&cache, agent_id),
            tunnel: None,
        })
    }

    pub(super) fn ensure_provider_epochs_current(
        &self,
        agent_id: &AgentId,
        checkout: Checkout<'_>,
        mode: ProviderMode,
    ) -> Result<(), ResolveProviderError> {
        let cache = self
            .cached_providers
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let actual = self.provider_epochs(&cache, agent_id);
        checkout.check_tunnel(actual.connection)?;
        if !actual.allows(checkout.snapshot, mode, cache.shutting_down) {
            return Err(cache.turn_rejection());
        }
        Ok(())
    }

    // Apply the entire plan under the cache -> supervisor lock order. The JoinSet
    // owns displaced resources even if the caller is cancelled during teardown.
    pub(super) fn apply_cache_change(
        cache: &mut CachedProviderState,
        supervisors: &mut HashMap<AgentId, Arc<ManagedCodexSupervisor>>,
        agent_id: &AgentId,
        change: CacheChange,
    ) -> Option<impl Future<Output = Result<(), ResolveProviderError>> + use<>> {
        cache.epochs.insert(agent_id.clone(), change.next);
        let acp = if change.remove_acp {
            cache.entries.remove(agent_id)
        } else {
            None
        };
        let codex = if change.remove_codex {
            supervisors.remove(agent_id)
        } else {
            None
        };
        cache.track_teardown(acp, codex)
    }

    pub(super) async fn evict_agent_runtime_caches(&self, agent_id: &AgentId) {
        let teardown = {
            let mut cache = self
                .cached_providers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let mut supervisors = self
                .managed_codex_agents
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let change = self.provider_epochs(&cache, agent_id).epochs.evict();
            Self::apply_cache_change(&mut cache, &mut supervisors, agent_id, change)
        };
        if let Some(teardown) = teardown {
            let _ = teardown.await;
        }
    }

    pub(super) fn select_mode(
        &self,
        cache: &CachedProviderState,
        agent_id: &AgentId,
        checkout: &mut Checkout<'_>,
        mode: ProviderMode,
        replacing: bool,
    ) -> Result<CacheChange, ResolveProviderError> {
        let actual = self.provider_epochs(cache, agent_id);
        checkout.check_tunnel(actual.connection)?;
        let change = actual
            .select(checkout.snapshot, mode, cache.shutting_down, replacing)
            .ok_or_else(|| cache.turn_rejection())?;
        checkout.snapshot.epochs = change.next;
        Ok(change)
    }

    pub(super) async fn remove_cached_provider_for_agent(
        &self,
        agent_id: &AgentId,
        checkout: &mut Checkout<'_>,
        mode: ProviderMode,
    ) -> Result<(), ResolveProviderError> {
        let teardown = {
            let mut cache = self
                .cached_providers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let mut supervisors = self
                .managed_codex_agents
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let change = self.select_mode(&cache, agent_id, checkout, mode, false)?;
            Self::apply_cache_change(&mut cache, &mut supervisors, agent_id, change)
        };
        if let Some(teardown) = teardown {
            teardown.await?;
        }
        self.ensure_provider_epochs_current(agent_id, *checkout, mode)
    }

    pub(super) async fn lookup_cached_agent_acp_provider(
        &self,
        agent_id: &AgentId,
        checkout: &mut Checkout<'_>,
        fingerprint: &AgentAcpProviderFingerprint,
    ) -> Result<Option<Arc<dyn HarnessProvider>>, ResolveProviderError> {
        self.remove_cached_provider_for_agent(agent_id, checkout, ProviderMode::Acp)
            .await?;
        let cache = self
            .cached_providers
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let actual = self.provider_epochs(&cache, agent_id);
        checkout.check_tunnel(actual.connection)?;
        if !actual.allows(checkout.snapshot, ProviderMode::Acp, cache.shutting_down) {
            return Err(cache.turn_rejection());
        }
        Ok(cache
            .entries
            .get(agent_id)
            .filter(|entry| &entry.fingerprint == fingerprint)
            .map(|entry| Arc::clone(&entry.provider)))
    }

    pub(super) async fn cache_agent_acp_provider(
        &self,
        agent_id: &AgentId,
        checkout: &mut Checkout<'_>,
        fingerprint: AgentAcpProviderFingerprint,
        candidate: Arc<dyn HarnessProvider>,
    ) -> Result<Arc<dyn HarnessProvider>, ResolveProviderError> {
        let (resolved, teardown) = {
            let mut cache = self
                .cached_providers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let mut supervisors = self
                .managed_codex_agents
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let replacing = cache
                .entries
                .get(agent_id)
                .is_some_and(|e| e.fingerprint != fingerprint);
            let change =
                self.select_mode(&cache, agent_id, checkout, ProviderMode::Acp, replacing)?;
            let teardown = Self::apply_cache_change(&mut cache, &mut supervisors, agent_id, change);
            let entry = cache
                .entries
                .entry(agent_id.clone())
                .or_insert(CachedAgentAcpProvider {
                    fingerprint,
                    provider: candidate,
                });
            (Arc::clone(&entry.provider), teardown)
        };
        if let Some(teardown) = teardown {
            teardown.await?;
            self.ensure_provider_epochs_current(agent_id, *checkout, ProviderMode::Acp)?;
        }
        Ok(resolved)
    }
}
