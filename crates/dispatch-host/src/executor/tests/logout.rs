use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use dispatch_core::{AgentId, ChatSessionId, ChatTurnId, OrgId, RuntimeKind};
use dispatch_kernels::runtime::epoch_fence::{ProviderMode, advance};
use dispatch_server::hosts::{
    HostRpcErrorCode, HostRpcResponse, HostRpcResult, RemoteTurnStartPayload,
};
use dispatch_server::owner::providers::{MODE_CLOUD_API, MODE_LOCAL_ACP, MODE_MANAGED_LOCAL};
use dispatch_server::runtime::{
    HarnessProvider, ManagedCodexConfig, ManagedCodexSupervisor, ProviderAuthError,
    ProviderAuthManager, ProviderCliTransport,
};

use super::super::state::{
    AgentAcpProviderFingerprint, CachedAgentAcpProvider, CachedProviderMap, HostRuntimeExecutor,
};
use super::fixtures::SpyCachedProvider;

struct LogoutHookCliTransport {
    on_logout: Arc<dyn Fn() + Send + Sync>,
}

#[async_trait]
impl ProviderCliTransport for LogoutHookCliTransport {
    fn binary_exists(&self, _binary: &str) -> bool {
        true
    }

    async fn run_command(
        &self,
        _spec: dispatch_server::runtime::CliCommandSpec,
    ) -> Result<dispatch_server::runtime::CliCommandOutput, ProviderAuthError> {
        (self.on_logout)();
        Ok(dispatch_server::runtime::CliCommandOutput {
            exit_code: Some(0),
            stdout: "logged out".to_string(),
            stderr: String::new(),
        })
    }

    async fn spawn_login(
        &self,
        _spec: dispatch_server::runtime::CliLoginSpec,
    ) -> Result<Box<dyn dispatch_server::runtime::ProviderAuthProcess>, ProviderAuthError> {
        Err(ProviderAuthError::CommandFailed(
            "not used in test".to_string(),
        ))
    }
}

#[tokio::test]
async fn provider_cache_generation_fence_and_post_logout_re_eviction() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let agent_id = AgentId::new("agt_fence_1").unwrap();
    let fp_a = AgentAcpProviderFingerprint {
        runtime_kind: RuntimeKind::Antigravity,
        mode: MODE_LOCAL_ACP.to_string(),
        binary: "agy".to_string(),
    };
    let fp_b = AgentAcpProviderFingerprint {
        runtime_kind: RuntimeKind::Antigravity,
        mode: MODE_LOCAL_ACP.to_string(),
        binary: "/custom/agy".to_string(),
    };

    let mid_logout_evictions = Arc::new(AtomicUsize::new(0));
    let mid_logout_provider: Arc<dyn HarnessProvider> =
        Arc::new(SpyCachedProvider::new(Arc::clone(&mid_logout_evictions)));
    let mid_logout_slot: Arc<StdMutex<Option<CachedProviderMap>>> = Arc::new(StdMutex::new(None));
    type ManagedCodexMap = Arc<StdMutex<HashMap<AgentId, Arc<ManagedCodexSupervisor>>>>;
    let codex_slot: Arc<StdMutex<Option<ManagedCodexMap>>> = Arc::new(StdMutex::new(None));
    let slot_for_hook = Arc::clone(&mid_logout_slot);
    let codex_for_hook = Arc::clone(&codex_slot);
    let aid_for_hook = agent_id.clone();
    let fp_for_hook = fp_a.clone();
    let provider_for_hook = Arc::clone(&mid_logout_provider);

    let transport = Arc::new(LogoutHookCliTransport {
        on_logout: Arc::new(move || {
            // Simulate concurrent turns populating `cached_providers` & `managed_codex_agents`
            // while CLI logout runs.
            if let Some(map) = slot_for_hook.lock().unwrap().as_ref() {
                map.lock().unwrap().entries.insert(
                    aid_for_hook.clone(),
                    CachedAgentAcpProvider {
                        fingerprint: fp_for_hook.clone(),
                        provider: Arc::clone(&provider_for_hook),
                    },
                );
            }
            if let Some(codex_map) = codex_for_hook.lock().unwrap().as_ref() {
                let sup = Arc::new(ManagedCodexSupervisor::new(ManagedCodexConfig::default()));
                codex_map.lock().unwrap().insert(aid_for_hook.clone(), sup);
            }
        }),
    });
    let auth_mgr = Arc::new(ProviderAuthManager::with_transport(
        transport,
        Duration::from_secs(5),
    ));
    let executor = HostRuntimeExecutor::new(tmp.path().to_path_buf()).with_auth_manager(auth_mgr);
    *mid_logout_slot.lock().unwrap() = Some(Arc::clone(&executor.cached_providers));
    *codex_slot.lock().unwrap() = Some(Arc::clone(&executor.managed_codex_agents));

    // 1. Concurrent insert with the same fingerprint reuses the existing entry without
    //    overwriting it.
    let mut initial = executor
        .snapshot_provider_epochs(&agent_id)
        .expect("not shutting down");
    let pre_logout_evictions = Arc::new(AtomicUsize::new(0));
    let pre_provider: Arc<dyn HarnessProvider> =
        Arc::new(SpyCachedProvider::new(Arc::clone(&pre_logout_evictions)));
    let inserted = executor
        .cache_agent_acp_provider(
            &agent_id,
            &mut initial,
            fp_a.clone(),
            Arc::clone(&pre_provider),
        )
        .await
        .expect("initial insert succeeds");
    assert!(Arc::ptr_eq(&inserted, &pre_provider));

    let racing_provider: Arc<dyn HarnessProvider> =
        Arc::new(SpyCachedProvider::new(Arc::new(AtomicUsize::new(0))));
    let reused = executor
        .cache_agent_acp_provider(
            &agent_id,
            &mut initial,
            fp_a.clone(),
            Arc::clone(&racing_provider),
        )
        .await
        .expect("same-fingerprint concurrent insert reuses existing");
    assert!(
        Arc::ptr_eq(&reused, &pre_provider),
        "concurrent insert must return Arc::clone(&existing) instead of overwriting"
    );

    // 2. `handle_auth_logout` bumps the agent epoch and evicts BEFORE logout AND re-evicts +
    //    bumps a second time AFTER logout completes (catching both ACP and managed Codex
    //    entries inserted mid-logout).
    let res = executor
        .handle_auth_logout(&agent_id, RuntimeKind::Antigravity, None)
        .await;
    assert!(matches!(
        res,
        HostRpcResult::Ok {
            payload: HostRpcResponse::AuthLogout {
                signed_out: true,
                ..
            }
        }
    ));
    assert_eq!(
        pre_logout_evictions.load(Ordering::SeqCst),
        1,
        "pre-logout provider must be evicted before CLI logout"
    );
    assert_eq!(
        mid_logout_evictions.load(Ordering::SeqCst),
        1,
        "provider inserted during logout must be evicted by post-logout pass"
    );
    assert!(
        executor.managed_codex_agents.lock().unwrap().is_empty(),
        "post-logout pass must re-remove and shut down managed Codex supervisors inserted mid-logout"
    );
    let post_logout = executor
        .snapshot_provider_epochs(&agent_id)
        .expect("not shutting down");
    assert_eq!(
        post_logout.snapshot.epochs.agent,
        initial.snapshot.epochs.agent + 2,
        "handle_auth_logout must bump agent epoch both before and after logout"
    );
    assert!(executor.cached_providers.lock().unwrap().entries.is_empty());

    // 3. Stale snapshot taken before logout fails closed with retryable `Unavailable` and
    //    does NOT insert into `entries`.
    let stale_err = executor
        .cache_agent_acp_provider(
            &agent_id,
            &mut initial,
            fp_a.clone(),
            Arc::clone(&racing_provider),
        )
        .await
        .err()
        .expect("stale agent epoch must fail closed");
    assert_eq!(stale_err.code, HostRpcErrorCode::Unavailable);
    assert!(
        stale_err.retryable,
        "epoch mismatch error must be retryable"
    );
    assert!(executor.cached_providers.lock().unwrap().entries.is_empty());

    // 4. Fingerprint displacement awaits `old.evict_all_sessions()` and fails closed if an epoch
    //    change happens during displacement teardown.
    let mut displacement = executor
        .snapshot_provider_epochs(&agent_id)
        .expect("not shutting down");
    let displaced_evictions = Arc::new(AtomicUsize::new(0));
    let cache_for_race = Arc::clone(&executor.cached_providers);
    let aid_for_race = agent_id.clone();
    let displaced_provider: Arc<dyn HarnessProvider> = Arc::new(SpyCachedProvider {
        evict_all_calls: Arc::clone(&displaced_evictions),
        eviction_gate: None,
        on_evict_all: Some(Arc::new(move || {
            let mut cache = cache_for_race.lock().unwrap();
            let epochs = cache.epochs.entry(aid_for_race.clone()).or_default();
            epochs.agent = advance(epochs.agent);
        })),
    });
    executor
        .cache_agent_acp_provider(
            &agent_id,
            &mut displacement,
            fp_a.clone(),
            displaced_provider,
        )
        .await
        .expect("seed before displacement race");
    let race_err = executor
        .cache_agent_acp_provider(
            &agent_id,
            &mut displacement,
            fp_b,
            Arc::clone(&racing_provider),
        )
        .await
        .err()
        .expect("epoch change during displacement teardown must fail closed");
    assert_eq!(race_err.code, HostRpcErrorCode::Unavailable);
    assert!(race_err.retryable);
    assert_eq!(displaced_evictions.load(Ordering::SeqCst), 1);

    // 5. Invalid/unconfigured non-ACP requests do NOT evict an existing cached ACP entry,
    //    while a valid uncached mode (`CursorCloud` `MODE_CLOUD_API`) evicts any cached ACP
    //    entry, bumps the ACP epoch so a racing ACP resolve cannot repopulate it, and
    //    does NOT insert into `cached_providers`.
    let mut switch = executor
        .snapshot_provider_epochs(&agent_id)
        .expect("not shutting down");
    let mode_switch_evictions = Arc::new(AtomicUsize::new(0));
    let mode_switch_provider: Arc<dyn HarnessProvider> =
        Arc::new(SpyCachedProvider::new(Arc::clone(&mode_switch_evictions)));
    executor
        .cache_agent_acp_provider(&agent_id, &mut switch, fp_a.clone(), mode_switch_provider)
        .await
        .expect("seed before mode switch");
    let base_req = |runtime_kind: RuntimeKind, mode: &str, api_secret: Option<String>| {
        RemoteTurnStartPayload {
            org_id: OrgId::new("org_switch").unwrap(),
            session_id: ChatSessionId::new("chat_switch").unwrap(),
            turn_id: ChatTurnId::new("cturn_switch").unwrap(),
            turn_seq: 1,
            agent_id: agent_id.clone(),
            agent_name: "Switcher".to_string(),
            agent_role: "Engineer".to_string(),
            runtime_kind,
            mode: mode.to_string(),
            binary_path: None,
            ws_url: None,
            api_base_url: None,
            api_secret,
            model: None,
            profile: None,
            prompt: "hi".to_string(),
            workspace_context: String::new(),
            history: vec![],
            effective_autonomy: dispatch_core::ChatAutonomyMode::PlanReadOnly,
            working_directory: None,
            repository: None,
            base_ref: None,
            existing_handle: None,
            mcp_bridge: None,
            timeout_ms: 5_000,
            approval_timeout_ms: None,
        }
    };
    assert!(
        executor
            .resolve_provider_for_turn(&base_req(RuntimeKind::CursorCloud, MODE_CLOUD_API, None))
            .await
            .is_err()
    );
    assert!(
        executor
            .resolve_provider_for_turn(&base_req(
                RuntimeKind::CursorCloud,
                "unsupported_mode",
                None
            ))
            .await
            .is_err()
    );
    assert_eq!(
        mode_switch_evictions.load(Ordering::SeqCst),
        0,
        "invalid/unconfigured non-ACP requests must not evict cached ACP entry"
    );
    assert!(
        executor
            .cached_providers
            .lock()
            .unwrap()
            .entries
            .contains_key(&agent_id)
    );
    let _ = executor
        .resolve_provider_for_turn(&base_req(
            RuntimeKind::CursorCloud,
            MODE_CLOUD_API,
            Some("sk_test_dummy".to_string()),
        ))
        .await
        .expect("cloud_api resolves without caching");
    assert_eq!(mode_switch_evictions.load(Ordering::SeqCst), 1);
    assert!(executor.cached_providers.lock().unwrap().entries.is_empty());
    let stale_acp_err = executor
        .cache_agent_acp_provider(
            &agent_id,
            &mut switch,
            fp_a.clone(),
            Arc::clone(&racing_provider),
        )
        .await
        .err()
        .expect("in-flight ACP turn must not repopulate cache after non-ACP mode switch");
    assert_eq!(stale_acp_err.code, HostRpcErrorCode::Unavailable);
    assert!(stale_acp_err.retryable);
    assert!(executor.cached_providers.lock().unwrap().entries.is_empty());

    // Stale epochs passed to `remove_cached_provider_for_agent` fail closed without bumping
    // the ACP epoch or evicting a newer cached entry.
    let mut fresh = executor
        .snapshot_provider_epochs(&agent_id)
        .expect("not shutting down");
    let fresh_evictions = Arc::new(AtomicUsize::new(0));
    let fresh_provider: Arc<dyn HarnessProvider> =
        Arc::new(SpyCachedProvider::new(Arc::clone(&fresh_evictions)));
    executor
        .cache_agent_acp_provider(&agent_id, &mut fresh, fp_a.clone(), fresh_provider)
        .await
        .expect("seed before stale remove check");
    let mut stale = fresh;
    stale.snapshot.epochs.agent -= 1;
    let stale_remove_err = executor
        .remove_cached_provider_for_agent(&agent_id, &mut stale, ProviderMode::Uncached)
        .await
        .expect_err("stale remove_cached_provider_for_agent must fail closed");
    assert_eq!(stale_remove_err.code, HostRpcErrorCode::Unavailable);
    assert!(stale_remove_err.retryable);
    assert_eq!(fresh_evictions.load(Ordering::SeqCst), 0);
    assert!(
        executor
            .cached_providers
            .lock()
            .unwrap()
            .entries
            .contains_key(&agent_id)
    );
    assert_eq!(
        executor.cached_providers.lock().unwrap().epochs[&agent_id].acp,
        fresh.snapshot.epochs.acp,
        "stale remove_cached_provider_for_agent must not bump the ACP epoch"
    );
    executor.evict_agent_runtime_caches(&agent_id).await;
    assert_eq!(fresh_evictions.load(Ordering::SeqCst), 1);

    // 5b. `MODE_MANAGED_LOCAL` preserves its pooled Codex supervisor without bumping
    //     the Codex epoch, while switching to `MODE_CLOUD_API` or `MODE_LOCAL_ACP`
    //     (insert, cache hit, and lookup hit) evicts any stale `managed_codex_agents` entry
    //     and bumps the Codex epoch to fence racing `MODE_MANAGED_LOCAL` resolutions.
    let pre_codex = executor
        .snapshot_provider_epochs(&agent_id)
        .expect("not shutting down");
    let _ = executor
        .resolve_provider_for_turn(&base_req(RuntimeKind::Codex, MODE_MANAGED_LOCAL, None))
        .await
        .expect("first MODE_MANAGED_LOCAL resolve succeeds");
    let first_sup = Arc::clone(
        executor
            .managed_codex_agents
            .lock()
            .unwrap()
            .get(&agent_id)
            .expect("managed Codex supervisor pooled"),
    );
    let _ = executor
        .resolve_provider_for_turn(&base_req(RuntimeKind::Codex, MODE_MANAGED_LOCAL, None))
        .await
        .expect("second MODE_MANAGED_LOCAL resolve reuses pooled supervisor");
    let second_sup = Arc::clone(
        executor
            .managed_codex_agents
            .lock()
            .unwrap()
            .get(&agent_id)
            .expect("managed Codex supervisor still pooled"),
    );
    assert!(
        Arc::ptr_eq(&first_sup, &second_sup),
        "MODE_MANAGED_LOCAL must keep its pooled Codex supervisor intact"
    );
    let mut codex = executor
        .snapshot_provider_epochs(&agent_id)
        .expect("not shutting down");
    assert_eq!(
        codex.snapshot.epochs.codex, pre_codex.snapshot.epochs.codex,
        "same-mode MODE_MANAGED_LOCAL turns must not bump the Codex epoch"
    );
    let _ = executor
        .resolve_provider_for_turn(&base_req(
            RuntimeKind::CursorCloud,
            MODE_CLOUD_API,
            Some("sk_test_dummy".to_string()),
        ))
        .await
        .expect("MODE_CLOUD_API switch succeeds");
    assert!(
        executor.managed_codex_agents.lock().unwrap().is_empty(),
        "switching to MODE_CLOUD_API must evict stale managed_codex_agents entry"
    );
    let after_cloud = executor
        .snapshot_provider_epochs(&agent_id)
        .expect("not shutting down");
    assert_eq!(
        after_cloud.snapshot.epochs.codex,
        codex.snapshot.epochs.codex + 1,
        "switching to MODE_CLOUD_API must bump the Codex epoch"
    );
    assert!(
        executor
            .remove_cached_provider_for_agent(&agent_id, &mut codex, ProviderMode::ManagedCodex,)
            .await
            .is_err(),
        "stale MODE_MANAGED_LOCAL codex_mode_epoch must fail closed"
    );
    assert_eq!(
        executor
            .snapshot_provider_epochs(&agent_id)
            .expect("not shutting down")
            .snapshot
            .epochs
            .acp,
        after_cloud.snapshot.epochs.acp,
        "stale MODE_MANAGED_LOCAL check must not bump the ACP epoch"
    );
    executor
        .managed_codex_agents
        .lock()
        .unwrap()
        .insert(agent_id.clone(), Arc::clone(&first_sup));
    let mut acp = executor
        .snapshot_provider_epochs(&agent_id)
        .expect("not shutting down");
    let ep_c4 = acp.snapshot.epochs.codex;
    executor
        .cache_agent_acp_provider(
            &agent_id,
            &mut acp,
            fp_a.clone(),
            Arc::clone(&racing_provider),
        )
        .await
        .expect("ACP insert evicts stale managed Codex supervisor");
    assert!(
        executor.managed_codex_agents.lock().unwrap().is_empty(),
        "cache_agent_acp_provider insert must evict stale managed_codex_agents entry"
    );
    assert_eq!(
        executor
            .snapshot_provider_epochs(&agent_id)
            .unwrap()
            .snapshot
            .epochs
            .codex,
        ep_c4 + 1,
        "cache_agent_acp_provider insert must bump the Codex epoch"
    );
    executor
        .managed_codex_agents
        .lock()
        .unwrap()
        .insert(agent_id.clone(), Arc::clone(&first_sup));
    executor
        .cache_agent_acp_provider(
            &agent_id,
            &mut acp,
            fp_a.clone(),
            Arc::clone(&racing_provider),
        )
        .await
        .expect("ACP cache hit evicts stale managed Codex supervisor");
    assert!(
        executor.managed_codex_agents.lock().unwrap().is_empty(),
        "cache_agent_acp_provider cache hit must evict stale managed_codex_agents entry"
    );
    assert_eq!(
        executor
            .snapshot_provider_epochs(&agent_id)
            .unwrap()
            .snapshot
            .epochs
            .codex,
        ep_c4 + 2,
        "cache_agent_acp_provider hit must bump the Codex epoch"
    );
    executor
        .managed_codex_agents
        .lock()
        .unwrap()
        .insert(agent_id.clone(), Arc::clone(&first_sup));
    assert!(
        executor
            .lookup_cached_agent_acp_provider(&agent_id, &mut acp, &fp_a)
            .await
            .expect("ACP lookup hit succeeds")
            .is_some()
    );
    assert!(
        executor.managed_codex_agents.lock().unwrap().is_empty(),
        "lookup_cached_agent_acp_provider hit must evict stale managed_codex_agents entry"
    );
    assert_eq!(
        executor
            .snapshot_provider_epochs(&agent_id)
            .unwrap()
            .snapshot
            .epochs
            .codex,
        ep_c4 + 3,
        "lookup_cached_agent_acp_provider hit must bump the Codex epoch"
    );
    executor.evict_agent_runtime_caches(&agent_id).await;

    // 6. `shutdown()` sets sticky `shutting_down`, bumps `shutdown_epoch`, drains all entries,
    //    awaits `evict_all_sessions`, and fails closed for both pre-shutdown AND post-shutdown
    //    calls.
    let mut shutdown = executor
        .snapshot_provider_epochs(&agent_id)
        .expect("not shutting down");
    let shutdown_evictions = Arc::new(AtomicUsize::new(0));
    let shutdown_provider: Arc<dyn HarnessProvider> =
        Arc::new(SpyCachedProvider::new(Arc::clone(&shutdown_evictions)));
    executor
        .cache_agent_acp_provider(&agent_id, &mut shutdown, fp_a.clone(), shutdown_provider)
        .await
        .expect("fresh epoch insert succeeds");

    executor.shutdown().await;
    assert_eq!(shutdown_evictions.load(Ordering::SeqCst), 1);
    assert!(executor.cached_providers.lock().unwrap().entries.is_empty());
    assert!(executor.snapshot_provider_epochs(&agent_id).is_err());

    shutdown.snapshot =
        executor.provider_epochs(&executor.cached_providers.lock().unwrap(), &agent_id);
    let post_shutdown_err = executor
        .cache_agent_acp_provider(&agent_id, &mut shutdown, fp_a, racing_provider)
        .await
        .err()
        .expect("sticky shutting_down must fail closed even with fresh shutdown_epoch");
    assert_eq!(post_shutdown_err.code, HostRpcErrorCode::Unavailable);
    assert_eq!(post_shutdown_err.message, "dispatch-host is shutting down");
    assert!(post_shutdown_err.retryable);
    assert!(executor.cached_providers.lock().unwrap().entries.is_empty());

    let codex_after_shutdown = executor
        .resolve_provider_for_turn(&base_req(RuntimeKind::Codex, MODE_MANAGED_LOCAL, None))
        .await
        .err()
        .expect("Codex MODE_MANAGED_LOCAL must fail closed after shutdown");
    assert_eq!(codex_after_shutdown.code, HostRpcErrorCode::Unavailable);
    assert!(codex_after_shutdown.retryable);
    assert!(executor.managed_codex_agents.lock().unwrap().is_empty());
}
