use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use dispatch_core::{AgentId, RuntimeKind};
use dispatch_kernels::runtime::epoch_fence::ProviderMode;
use dispatch_server::hosts::{HostRpcErrorCode, HostRpcRequest, HostRpcResult};
use dispatch_server::owner::providers::{MODE_EXTERNAL_WS, MODE_LOCAL_ACP};
use dispatch_server::runtime::{
    ChatProviderError, ManagedCodexConfig, ManagedCodexTransport, MockHarnessProvider,
};
use tokio::sync::{Notify, mpsc, watch};

use super::super::state::{
    AgentAcpProviderFingerprint, CachedAgentAcpProvider, HostRuntimeExecutor,
};
use super::fixtures::{SpyCachedProvider, turn_request};

fn cache_gated_acp_provider(
    executor: &HostRuntimeExecutor,
    agent_id: &AgentId,
) -> (Arc<Notify>, Arc<AtomicUsize>) {
    let gate = Arc::new(Notify::new());
    let evictions = Arc::new(AtomicUsize::new(0));
    executor.cached_providers.lock().unwrap().entries.insert(
        agent_id.clone(),
        CachedAgentAcpProvider {
            fingerprint: AgentAcpProviderFingerprint {
                runtime_kind: RuntimeKind::Antigravity,
                mode: MODE_LOCAL_ACP.into(),
                binary: "agy".into(),
            },
            provider: Arc::new(SpyCachedProvider {
                eviction_gate: Some(gate.clone()),
                ..SpyCachedProvider::new(evictions.clone())
            }),
        },
    );
    (gate, evictions)
}

#[tokio::test]
async fn superseded_fingerprint_cannot_finish_checkout_or_evict_new_pool() {
    use futures_util::FutureExt;
    let tmp = tempfile::tempdir().unwrap();
    let executor = HostRuntimeExecutor::new(tmp.path().into());
    let agent = turn_request().agent_id;
    let (gate, _) = cache_gated_acp_provider(&executor, &agent);
    let mut stale = executor.snapshot_provider_epochs(&agent).unwrap();
    let mut first = stale;
    let fingerprint = |binary: &str| AgentAcpProviderFingerprint {
        runtime_kind: RuntimeKind::Antigravity,
        mode: MODE_LOCAL_ACP.into(),
        binary: binary.into(),
    };
    let provider = || Arc::new(SpyCachedProvider::new(Arc::new(AtomicUsize::new(0))));
    let mut pending = std::pin::pin!(executor.cache_agent_acp_provider(
        &agent,
        &mut first,
        fingerprint("first"),
        provider()
    ));
    assert!(pending.as_mut().now_or_never().is_none());
    let mut latest = executor.snapshot_provider_epochs(&agent).unwrap();
    executor
        .cache_agent_acp_provider(&agent, &mut latest, fingerprint("latest"), provider())
        .await
        .unwrap();
    gate.notify_one();
    assert!(pending.await.is_err());
    assert!(
        executor
            .remove_cached_provider_for_agent(&agent, &mut stale, ProviderMode::Uncached)
            .await
            .is_err()
    );
    assert_eq!(
        executor.cached_providers.lock().unwrap().entries[&agent].fingerprint,
        fingerprint("latest")
    );
}

#[tokio::test]
async fn shutdown_waits_for_agent_runtime_cache_eviction() {
    use futures_util::FutureExt;

    let tmp = tempfile::tempdir().unwrap();
    let executor = HostRuntimeExecutor::new(tmp.path().into());
    let agent_id = turn_request().agent_id;
    let (gate, evictions) = cache_gated_acp_provider(&executor, &agent_id);

    let mut eviction = std::pin::pin!(executor.evict_agent_runtime_caches(&agent_id));
    assert!(eviction.as_mut().now_or_never().is_none());
    {
        let cache = executor.cached_providers.lock().unwrap();
        assert!(cache.entries.is_empty());
        assert_eq!(cache.teardown_tasks.len(), 1);
    }

    let mut shutdown = std::pin::pin!(executor.shutdown());
    assert!(shutdown.as_mut().now_or_never().is_none());
    gate.notify_one();
    tokio::time::timeout(Duration::from_secs(2), shutdown)
        .await
        .unwrap();
    assert_eq!(evictions.load(Ordering::SeqCst), 1);
    assert!(eviction.now_or_never().is_some());
}

#[tokio::test]
async fn cancelled_resolution_leaves_displaced_runtimes_for_shutdown_to_drain() {
    use dispatch_server::runtime::ManagedCodexProcess;
    use futures_util::FutureExt;

    struct TestCodex;
    impl ManagedCodexProcess for TestCodex {
        fn ws_url(&self) -> &str {
            "ws://127.0.0.1:43210"
        }
        fn is_alive(&self) -> bool {
            true
        }
        fn terminate(&self) {}
    }
    #[async_trait]
    impl ManagedCodexTransport for TestCodex {
        async fn spawn(
            &self,
            _: &ManagedCodexConfig,
        ) -> Result<Box<dyn ManagedCodexProcess>, ChatProviderError> {
            Ok(Box::new(TestCodex))
        }
    }

    for compact in [false, true] {
        let tmp = tempfile::tempdir().unwrap();
        let mut req = turn_request();
        let executor =
            HostRuntimeExecutor::new(tmp.path().into()).with_codex_transport(Arc::new(TestCodex));
        executor.resolve_provider_for_turn(&req).await.unwrap();
        let supervisor = executor.managed_codex_agents.lock().unwrap()[&req.agent_id].clone();
        supervisor.ensure_provider().await.unwrap();
        assert_eq!(supervisor.current_port(), Some(43210));

        // Displace both entries and hold ACP eviction open across cancellation.
        let (gate, evictions) = cache_gated_acp_provider(&executor, &req.agent_id);
        let mock = Arc::new(MockHarnessProvider::new(
            RuntimeKind::Codex,
            Default::default(),
        ));
        let executor = executor.with_custom_harness_factory(Arc::new(move |_| Some(mock.clone())));
        req.mode = MODE_EXTERNAL_WS.into();
        let request = if compact {
            HostRpcRequest::SessionNativeCompact {
                org_id: req.org_id,
                session_id: req.session_id,
                agent_id: req.agent_id,
                runtime_kind: req.runtime_kind,
                mode: req.mode,
                binary_path: None,
                ws_url: None,
                api_base_url: None,
                api_secret: None,
                existing_handle: serde_json::json!({}),
                timeout_ms: req.timeout_ms,
            }
        } else {
            HostRpcRequest::TurnStart { req: Box::new(req) }
        };
        let (tx, _rx) = mpsc::channel(1);
        let (closed, closed_rx) = watch::channel(false);
        let mut rpc = std::pin::pin!(executor.clone().prepare_rpc(request, tx, closed_rx));
        assert!(rpc.as_mut().now_or_never().is_none());
        assert!(executor.managed_codex_agents.lock().unwrap().is_empty());
        closed.send_replace(true);
        assert!(matches!(
            rpc.now_or_never(),
            Some(HostRpcResult::Err {
                code: HostRpcErrorCode::Unavailable,
                ..
            })
        ));

        let mut shutdown = std::pin::pin!(executor.shutdown());
        assert!(shutdown.as_mut().now_or_never().is_none());
        tokio::time::timeout(Duration::from_secs(2), async {
            while !executor.active_managed_ports.lock().unwrap().is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("managed port must be released while ACP eviction is blocked");
        gate.notify_one();
        tokio::time::timeout(Duration::from_secs(2), shutdown)
            .await
            .unwrap();
        assert_eq!(evictions.load(Ordering::SeqCst), 1);
        assert!(supervisor.current_port().is_none());
        assert!(executor.active_managed_ports.lock().unwrap().is_empty());
    }
}
