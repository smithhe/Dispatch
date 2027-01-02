//! Tests for provider paths, capabilities, and concurrent credential deletion.

use std::collections::HashMap;
use std::os::unix::fs::PermissionsExt as _;
use std::path::PathBuf;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use dispatch_core::{OrgId, RuntimeKind};

use crate::auth::crypto::generate_public_id;
use crate::runtime::{
    ManagedCodexConfig, ManagedCodexTransport, ProviderAuthError, ProviderAuthManager,
    ProviderCliTransport,
};

use super::super::OwnerError;
use super::super::chat_engine::ChatRuntimeEngine;
use super::super::service::OwnerService;
use super::service::ProviderSetupService;
use super::types::{
    MODE_CLOUD_API, MODE_EXTERNAL_WS, MODE_LOCAL_ACP, MODE_MANAGED_LOCAL, RuntimeProviderStatus,
    StoredProviderConfigJson, UpdateRuntimeProviderRequest, capabilities_for_mode,
};
use super::validation::{resolve_bare_binary_in_path_list, validate_confined_app_data_dir};

#[test]
fn validate_confined_app_data_dir_rejects_org_dir_symlink_under_data_dir() {
    let root = std::env::temp_dir().join(format!(
        "dispatch-r4-confined-{}",
        generate_public_id("", 8).unwrap()
    ));
    let real_mount = root.join("real_mount");
    let link_mount = root.join("link_mount");
    let outside = root.join("outside_org");
    std::fs::create_dir_all(&real_mount).unwrap();
    std::fs::create_dir_all(outside.join("antigravity")).unwrap();
    std::os::unix::fs::symlink(&real_mount, &link_mount).unwrap();

    let data_dir = link_mount.join("data");
    std::fs::create_dir_all(data_dir.join("providers")).unwrap();
    // Place a symlink at `<data_dir>/providers/<org_id>` pointing outside.
    let evil_org = data_dir.join("providers").join("org_evil");
    std::os::unix::fs::symlink(&outside, &evil_org).unwrap();

    let evil_base = evil_org.join("antigravity");
    let evil_candidate = evil_base.join("profile");
    assert!(
        validate_confined_app_data_dir(
            &data_dir,
            &evil_base,
            &evil_candidate.display().to_string(),
        )
        .is_err(),
        "symlink at <data_dir>/providers/<org_id> must be rejected"
    );

    // Legitimate org under the same symlinked mount strictly above `data_dir` must pass.
    let ok_base = data_dir
        .join("providers")
        .join("org_safe")
        .join("antigravity");
    let ok_candidate = ok_base.join("profile");
    assert!(
        validate_confined_app_data_dir(&data_dir, &ok_base, &ok_candidate.display().to_string())
            .is_ok(),
        "live symlink strictly above data_dir must still be allowed"
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn resolve_bare_binary_skips_empty_relative_and_non_executable_path_entries() {
    let root = std::env::temp_dir().join(format!(
        "dispatch-r4-path-{}",
        generate_public_id("", 8).unwrap()
    ));
    let non_exec_dir = root.join("non_exec");
    let exec_dir = root.join("exec_bin");
    std::fs::create_dir_all(&non_exec_dir).unwrap();
    std::fs::create_dir_all(&exec_dir).unwrap();

    let non_exec_file = non_exec_dir.join("codex");
    std::fs::write(&non_exec_file, "#!/bin/sh\necho nope\n").unwrap();
    std::fs::set_permissions(&non_exec_file, std::fs::Permissions::from_mode(0o644)).unwrap();

    let exec_file = exec_dir.join("codex");
    std::fs::write(&exec_file, "#!/bin/sh\necho ok\n").unwrap();
    std::fs::set_permissions(&exec_file, std::fs::Permissions::from_mode(0o755)).unwrap();

    let path_list = std::env::join_paths([
        PathBuf::from(""),
        PathBuf::from("."),
        PathBuf::from("relative/bin"),
        non_exec_dir.clone(),
        exec_dir.clone(),
    ])
    .unwrap();

    let resolved = resolve_bare_binary_in_path_list("codex", &path_list);
    assert_eq!(
        resolved.as_deref(),
        Some(exec_file.as_path()),
        "must skip empty, relative, and non-executable PATH entries"
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn capabilities_for_mode_reports_steer_for_acp_and_false_for_legacy_cursor_cloud_api() {
    assert!(capabilities_for_mode(RuntimeKind::Codex, MODE_MANAGED_LOCAL).supports_steer);
    assert!(capabilities_for_mode(RuntimeKind::Codex, MODE_EXTERNAL_WS).supports_steer);
    assert!(capabilities_for_mode(RuntimeKind::Antigravity, MODE_LOCAL_ACP).supports_steer);
    assert!(capabilities_for_mode(RuntimeKind::CursorCloud, MODE_LOCAL_ACP).supports_steer);
    assert!(!capabilities_for_mode(RuntimeKind::CursorCloud, MODE_CLOUD_API).supports_steer);

    assert!(capabilities_for_mode(RuntimeKind::Codex, MODE_MANAGED_LOCAL).supports_native_compact);
    assert!(capabilities_for_mode(RuntimeKind::Codex, MODE_EXTERNAL_WS).supports_native_compact);
    assert!(
        !capabilities_for_mode(RuntimeKind::Antigravity, MODE_LOCAL_ACP).supports_native_compact
    );
    assert!(
        !capabilities_for_mode(RuntimeKind::CursorCloud, MODE_LOCAL_ACP).supports_native_compact
    );
    assert!(
        !capabilities_for_mode(RuntimeKind::CursorCloud, MODE_CLOUD_API).supports_native_compact
    );
}

#[tokio::test]
async fn delete_credentials_rejects_stale_concurrent_update_and_surfaces_hot_reload_errors() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use async_trait::async_trait;
    use tokio::sync::Notify;

    use crate::runtime::{
        ChatProviderError, CliCommandOutput, CliCommandSpec, CliLoginSpec, ManagedCodexProcess,
        ProviderAuthProcess,
    };

    struct GatedLogoutCliTransport {
        gate_next_logout: Arc<AtomicBool>,
        logout_entered: Arc<Notify>,
        logout_release: Arc<Notify>,
    }

    #[async_trait]
    impl ProviderCliTransport for GatedLogoutCliTransport {
        fn binary_exists(&self, _binary: &str) -> bool {
            true
        }

        async fn run_command(
            &self,
            spec: CliCommandSpec,
        ) -> Result<CliCommandOutput, ProviderAuthError> {
            if spec.args.first().map(String::as_str) == Some("logout") {
                if self.gate_next_logout.swap(false, Ordering::SeqCst) {
                    self.logout_entered.notify_one();
                    self.logout_release.notified().await;
                }
                return Ok(CliCommandOutput {
                    exit_code: Some(0),
                    stdout: "Logged out".to_string(),
                    stderr: String::new(),
                });
            }
            Ok(CliCommandOutput {
                exit_code: Some(0),
                stdout: "Logged in as dev@example.com".to_string(),
                stderr: String::new(),
            })
        }

        async fn spawn_login(
            &self,
            _spec: CliLoginSpec,
        ) -> Result<Box<dyn ProviderAuthProcess>, ProviderAuthError> {
            Err(ProviderAuthError::CommandFailed("unused".to_string()))
        }
    }

    struct MockLiveCodexProcess {
        ws_url: String,
        alive: Arc<AtomicBool>,
        terminations: Arc<AtomicUsize>,
    }

    impl ManagedCodexProcess for MockLiveCodexProcess {
        fn ws_url(&self) -> &str {
            &self.ws_url
        }

        fn is_alive(&self) -> bool {
            self.alive.load(Ordering::SeqCst)
        }

        fn terminate(&self) {
            self.alive.store(false, Ordering::SeqCst);
            self.terminations.fetch_add(1, Ordering::SeqCst);
        }
    }

    struct MockManagedCodexTransport {
        next_port: AtomicUsize,
        spawned: StdMutex<Vec<(Arc<AtomicBool>, Arc<AtomicUsize>)>>,
    }

    impl MockManagedCodexTransport {
        fn new() -> Self {
            Self {
                next_port: AtomicUsize::new(45_900),
                spawned: StdMutex::new(Vec::new()),
            }
        }

        fn latest_process(&self) -> (Arc<AtomicBool>, Arc<AtomicUsize>) {
            self.spawned
                .lock()
                .unwrap()
                .last()
                .cloned()
                .expect("expected at least one spawned mock codex process")
        }
    }

    #[async_trait]
    impl ManagedCodexTransport for MockManagedCodexTransport {
        async fn spawn(
            &self,
            _config: &ManagedCodexConfig,
        ) -> Result<Box<dyn ManagedCodexProcess>, ChatProviderError> {
            let port = self.next_port.fetch_add(1, Ordering::SeqCst);
            let alive = Arc::new(AtomicBool::new(true));
            let terminations = Arc::new(AtomicUsize::new(0));
            self.spawned
                .lock()
                .unwrap()
                .push((Arc::clone(&alive), Arc::clone(&terminations)));
            Ok(Box::new(MockLiveCodexProcess {
                ws_url: format!("ws://127.0.0.1:{port}"),
                alive,
                terminations,
            }))
        }
    }

    let tmp = tempfile::tempdir().expect("temp data dir");
    let backend = Arc::new(crate::InMemoryOwnerBackend::new());
    let org_id = OrgId::new("org_delete_conflict_test").unwrap();
    backend
        .seed_organization(
            dispatch_core::Organization::new(
                org_id.clone(),
                "Delete Conflict Org",
                "delete-conflict",
            )
            .unwrap(),
        )
        .await
        .expect("seed org");
    let server_cfg = Arc::new(dispatch_core::ServerConfig::from_map(&HashMap::new()).unwrap());
    let owner = OwnerService::new(backend, server_cfg);
    let chat_runtime = ChatRuntimeEngine::from_env_map(&HashMap::new());

    let gate_next_logout = Arc::new(AtomicBool::new(false));
    let logout_entered = Arc::new(Notify::new());
    let logout_release = Arc::new(Notify::new());
    let cli_transport = Arc::new(GatedLogoutCliTransport {
        gate_next_logout: Arc::clone(&gate_next_logout),
        logout_entered: Arc::clone(&logout_entered),
        logout_release: Arc::clone(&logout_release),
    });
    let codex_transport = Arc::new(MockManagedCodexTransport::new());
    let svc = ProviderSetupService::in_memory_default()
        .with_data_dir(tmp.path().to_path_buf())
        .with_allow_insecure_local_urls(true)
        .with_allow_local_external_ws(true)
        .with_codex_transport(Arc::clone(&codex_transport) as Arc<dyn ManagedCodexTransport>)
        .with_auth_manager(Arc::new(ProviderAuthManager::with_transport(
            cli_transport,
            Duration::from_secs(30),
        )));

    // 1) Seed Codex `managed_local`, connect it via `test_provider`, and start its live
    //    `ManagedCodexSupervisor`. A concurrent `POST /test` (which only updates `updated_at`
    //    and `account_hint`) or double-click `delete_credentials` MUST NOT trigger spurious
    //    409 Conflicts.
    let _ = svc
        .update_provider(
            &owner,
            &chat_runtime,
            Some(org_id.as_str()),
            RuntimeKind::Codex,
            UpdateRuntimeProviderRequest {
                mode: Some(MODE_MANAGED_LOCAL.to_string()),
                ..Default::default()
            },
        )
        .await
        .expect("seed managed_local codex");
    let tested = svc
        .test_provider(
            &owner,
            &chat_runtime,
            Some(org_id.as_str()),
            RuntimeKind::Codex,
        )
        .await
        .expect("connect managed_local codex");
    assert_eq!(tested.status, RuntimeProviderStatus::Connected);

    gate_next_logout.store(true, Ordering::SeqCst);
    let svc_del_test = svc.clone();
    let owner_del_test = owner.clone();
    let runtime_del_test = chat_runtime.clone();
    let org_del_test = org_id.as_str().to_string();
    let del_during_test = tokio::spawn(async move {
        svc_del_test
            .delete_credentials(
                &owner_del_test,
                &runtime_del_test,
                Some(&org_del_test),
                RuntimeKind::Codex,
            )
            .await
    });
    logout_entered.notified().await;

    // Run a concurrent status probe updating `updated_at` / `account_hint` while delete is
    // in flight, then also run a double-click delete. Neither may cause a spurious 409.
    let _ = svc
        .test_provider(
            &owner,
            &chat_runtime,
            Some(org_id.as_str()),
            RuntimeKind::Codex,
        )
        .await
        .expect("concurrent test_provider succeeds");
    let _ = svc
        .delete_credentials(
            &owner,
            &chat_runtime,
            Some(org_id.as_str()),
            RuntimeKind::Codex,
        )
        .await
        .expect("double-click delete_credentials succeeds");
    logout_release.notify_one();
    let first_del = del_during_test.await.unwrap().expect(
        "delete_credentials must NOT return spurious Conflict after POST /test or double-click",
    );
    assert_eq!(first_del.status, RuntimeProviderStatus::AuthRequired);

    // 2) True structural conflict with a live `ManagedCodexSupervisor`: start delete on the
    //    default isolated directory, concurrently move Codex `managed_local` to a fresh
    //    `app_data_dir` and start its live `ManagedCodexSupervisor`. The stale delete MUST
    //    return `Conflict` AND leave the live supervisor running untouched!
    let _ = svc
        .test_provider(
            &owner,
            &chat_runtime,
            Some(org_id.as_str()),
            RuntimeKind::Codex,
        )
        .await
        .expect("re-connect managed_local codex");

    gate_next_logout.store(true, Ordering::SeqCst);
    let svc_del_sup = svc.clone();
    let owner_del_sup = owner.clone();
    let runtime_del_sup = chat_runtime.clone();
    let org_del_sup = org_id.as_str().to_string();
    let del_sup_task = tokio::spawn(async move {
        svc_del_sup
            .delete_credentials(
                &owner_del_sup,
                &runtime_del_sup,
                Some(&org_del_sup),
                RuntimeKind::Codex,
            )
            .await
    });
    logout_entered.notified().await;

    let new_app_dir = svc
        .default_isolated_dir(&org_id, RuntimeKind::Codex)
        .unwrap()
        .join("isolated-v2");
    let _ = svc
        .update_provider(
            &owner,
            &chat_runtime,
            Some(org_id.as_str()),
            RuntimeKind::Codex,
            UpdateRuntimeProviderRequest {
                mode: Some(MODE_MANAGED_LOCAL.to_string()),
                app_data_dir: Some(new_app_dir.display().to_string()),
                ..Default::default()
            },
        )
        .await
        .expect("concurrent update to new isolated dir succeeds");
    let reconnected = svc
        .test_provider(
            &owner,
            &chat_runtime,
            Some(org_id.as_str()),
            RuntimeKind::Codex,
        )
        .await
        .expect("connect new managed_local supervisor");
    assert_eq!(reconnected.status, RuntimeProviderStatus::Connected);

    let live_sup = svc
        .managed_codex
        .lock()
        .unwrap()
        .get(&org_id)
        .cloned()
        .expect("live ManagedCodexSupervisor must be registered");
    let _ = live_sup
        .ensure_provider()
        .await
        .expect("start mock live codex process");
    let (proc_alive, proc_terminations) = codex_transport.latest_process();
    assert!(proc_alive.load(Ordering::SeqCst));
    assert_eq!(proc_terminations.load(Ordering::SeqCst), 0);

    logout_release.notify_one();
    let sup_conflict = del_sup_task
        .await
        .unwrap()
        .expect_err("stale delete_credentials must abort with Conflict");
    assert!(
        matches!(sup_conflict, OwnerError::Conflict(_)),
        "expected OwnerError::Conflict on concurrent dir update, got: {sup_conflict:?}"
    );
    assert!(
        svc.managed_codex.lock().unwrap().contains_key(&org_id),
        "stale Conflict delete must NOT remove live ManagedCodexSupervisor"
    );
    assert!(
        proc_alive.load(Ordering::SeqCst),
        "stale Conflict delete must leave live ManagedCodexSupervisor process running"
    );
    assert_eq!(
        proc_terminations.load(Ordering::SeqCst),
        0,
        "stale Conflict delete must NOT terminate live ManagedCodexSupervisor"
    );

    // 3) True structural conflict switching `managed_local` -> `external_ws` with a fresh
    //    secret: stale delete MUST return `Conflict` and preserve the saved secret.
    gate_next_logout.store(true, Ordering::SeqCst);
    let svc_del = svc.clone();
    let owner_del = owner.clone();
    let runtime_del = chat_runtime.clone();
    let org_del = org_id.as_str().to_string();
    let del_task = tokio::spawn(async move {
        svc_del
            .delete_credentials(&owner_del, &runtime_del, Some(&org_del), RuntimeKind::Codex)
            .await
    });
    logout_entered.notified().await;

    let updated = svc
        .update_provider(
            &owner,
            &chat_runtime,
            Some(org_id.as_str()),
            RuntimeKind::Codex,
            UpdateRuntimeProviderRequest {
                mode: Some(MODE_EXTERNAL_WS.to_string()),
                ws_url: Some("ws://127.0.0.1:4555".to_string()),
                secret: Some("fresh_secret_token".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect("concurrent update succeeds");
    assert!(updated.has_saved_secret);

    logout_release.notify_one();
    let del_err = del_task
        .await
        .unwrap()
        .expect_err("stale delete_credentials must abort with Conflict");
    assert!(
        matches!(del_err, OwnerError::Conflict(_)),
        "expected OwnerError::Conflict on version mismatch, got: {del_err:?}"
    );
    let stored_after = owner
        .backend()
        .get_runtime_provider_config(&org_id, RuntimeKind::Codex)
        .await
        .unwrap()
        .expect("config row preserved");
    assert_eq!(stored_after.mode, MODE_EXTERNAL_WS);
    assert!(
        stored_after.encrypted_secret_blob.is_some(),
        "concurrently saved secret must not be wiped by stale delete"
    );

    // 4) Verify `delete_credentials` surfaces hot-reload failures instead of discarding them.
    *svc.forced_hot_reload_error.lock().unwrap() = Some("simulated hot-reload failure".to_string());
    let item = svc
        .delete_credentials(
            &owner,
            &chat_runtime,
            Some(org_id.as_str()),
            RuntimeKind::Codex,
        )
        .await
        .expect("delete_credentials returns provider item with surfaced hot-reload error");
    assert_eq!(item.status, RuntimeProviderStatus::Error);
    assert_eq!(
        item.last_error.as_deref(),
        Some("simulated hot-reload failure")
    );
    let persisted = owner
        .backend()
        .get_runtime_provider_config(&org_id, RuntimeKind::Codex)
        .await
        .unwrap()
        .expect("persisted row present");
    assert_eq!(persisted.last_status.as_deref(), Some("error"));
    assert_eq!(
        persisted.last_error.as_deref(),
        Some("simulated hot-reload failure")
    );
}

#[tokio::test]
async fn delete_credentials_failed_logout_conflict_preserves_connected_status_and_live_supervisor()
{
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use async_trait::async_trait;
    use tokio::sync::Notify;

    use crate::runtime::{
        ChatProviderError, CliCommandOutput, CliCommandSpec, CliLoginSpec, ManagedCodexProcess,
        ProviderAuthProcess,
    };

    struct GatedFailingLogoutCliTransport {
        gate_next_logout: Arc<AtomicBool>,
        logout_entered: Arc<Notify>,
        logout_release: Arc<Notify>,
    }

    #[async_trait]
    impl ProviderCliTransport for GatedFailingLogoutCliTransport {
        fn binary_exists(&self, _binary: &str) -> bool {
            true
        }

        async fn run_command(
            &self,
            spec: CliCommandSpec,
        ) -> Result<CliCommandOutput, ProviderAuthError> {
            if spec.args.first().map(String::as_str) == Some("logout") {
                if self.gate_next_logout.swap(false, Ordering::SeqCst) {
                    self.logout_entered.notify_one();
                    self.logout_release.notified().await;
                }
                return Ok(CliCommandOutput {
                    exit_code: Some(1),
                    stdout: String::new(),
                    stderr: "keyring unavailable; logout failed".to_string(),
                });
            }
            Ok(CliCommandOutput {
                exit_code: Some(0),
                stdout: "Logged in as dev@example.com".to_string(),
                stderr: String::new(),
            })
        }

        async fn spawn_login(
            &self,
            _spec: CliLoginSpec,
        ) -> Result<Box<dyn ProviderAuthProcess>, ProviderAuthError> {
            Err(ProviderAuthError::CommandFailed("unused".to_string()))
        }
    }

    struct MockLiveCodexProcess {
        ws_url: String,
        alive: Arc<AtomicBool>,
        terminations: Arc<AtomicUsize>,
    }

    impl ManagedCodexProcess for MockLiveCodexProcess {
        fn ws_url(&self) -> &str {
            &self.ws_url
        }

        fn is_alive(&self) -> bool {
            self.alive.load(Ordering::SeqCst)
        }

        fn terminate(&self) {
            self.alive.store(false, Ordering::SeqCst);
            self.terminations.fetch_add(1, Ordering::SeqCst);
        }
    }

    struct MockManagedCodexTransport {
        next_port: AtomicUsize,
        spawned: StdMutex<Vec<(Arc<AtomicBool>, Arc<AtomicUsize>)>>,
    }

    impl MockManagedCodexTransport {
        fn new() -> Self {
            Self {
                next_port: AtomicUsize::new(46_100),
                spawned: StdMutex::new(Vec::new()),
            }
        }

        fn latest_process(&self) -> (Arc<AtomicBool>, Arc<AtomicUsize>) {
            self.spawned
                .lock()
                .unwrap()
                .last()
                .cloned()
                .expect("expected at least one spawned mock codex process")
        }
    }

    #[async_trait]
    impl ManagedCodexTransport for MockManagedCodexTransport {
        async fn spawn(
            &self,
            _config: &ManagedCodexConfig,
        ) -> Result<Box<dyn ManagedCodexProcess>, ChatProviderError> {
            let port = self.next_port.fetch_add(1, Ordering::SeqCst);
            let alive = Arc::new(AtomicBool::new(true));
            let terminations = Arc::new(AtomicUsize::new(0));
            self.spawned
                .lock()
                .unwrap()
                .push((Arc::clone(&alive), Arc::clone(&terminations)));
            Ok(Box::new(MockLiveCodexProcess {
                ws_url: format!("ws://127.0.0.1:{port}"),
                alive,
                terminations,
            }))
        }
    }

    let tmp = tempfile::tempdir().expect("temp data dir");
    let backend = Arc::new(crate::InMemoryOwnerBackend::new());
    let org_id = OrgId::new("org_failed_logout_conflict").unwrap();
    backend
        .seed_organization(
            dispatch_core::Organization::new(
                org_id.clone(),
                "Failed Logout Conflict Org",
                "failed-logout-conflict",
            )
            .unwrap(),
        )
        .await
        .expect("seed org");
    let server_cfg = Arc::new(dispatch_core::ServerConfig::from_map(&HashMap::new()).unwrap());
    let owner = OwnerService::new(backend, server_cfg);
    let chat_runtime = ChatRuntimeEngine::from_env_map(&HashMap::new());

    let gate_next_logout = Arc::new(AtomicBool::new(false));
    let logout_entered = Arc::new(Notify::new());
    let logout_release = Arc::new(Notify::new());
    let cli_transport = Arc::new(GatedFailingLogoutCliTransport {
        gate_next_logout: Arc::clone(&gate_next_logout),
        logout_entered: Arc::clone(&logout_entered),
        logout_release: Arc::clone(&logout_release),
    });
    let codex_transport = Arc::new(MockManagedCodexTransport::new());
    let svc = ProviderSetupService::in_memory_default()
        .with_data_dir(tmp.path().to_path_buf())
        .with_allow_insecure_local_urls(true)
        .with_codex_transport(Arc::clone(&codex_transport) as Arc<dyn ManagedCodexTransport>)
        .with_auth_manager(Arc::new(ProviderAuthManager::with_transport(
            cli_transport,
            Duration::from_secs(30),
        )));

    let _ = svc
        .update_provider(
            &owner,
            &chat_runtime,
            Some(org_id.as_str()),
            RuntimeKind::Codex,
            UpdateRuntimeProviderRequest {
                mode: Some(MODE_MANAGED_LOCAL.to_string()),
                ..Default::default()
            },
        )
        .await
        .expect("seed managed_local codex");
    let tested = svc
        .test_provider(
            &owner,
            &chat_runtime,
            Some(org_id.as_str()),
            RuntimeKind::Codex,
        )
        .await
        .expect("connect managed_local codex");
    assert_eq!(tested.status, RuntimeProviderStatus::Connected);

    // Start a delete whose CLI logout will fail (and whose follow-up status probe still shows
    // signed-in credentials), pausing while logout is in flight.
    gate_next_logout.store(true, Ordering::SeqCst);
    let svc_del = svc.clone();
    let owner_del = owner.clone();
    let runtime_del = chat_runtime.clone();
    let org_del = org_id.as_str().to_string();
    let del_task = tokio::spawn(async move {
        svc_del
            .delete_credentials(&owner_del, &runtime_del, Some(&org_del), RuntimeKind::Codex)
            .await
    });
    logout_entered.notified().await;

    // Perform a concurrent structural update targeting the EXACT SAME isolated directory
    // (changing `config_json` by explicitly setting `app_data_dir` to the default isolated
    // dir), then reconnect and start a live `ManagedCodexSupervisor`.
    let same_isolated_dir = svc
        .default_isolated_dir(&org_id, RuntimeKind::Codex)
        .expect("default isolated dir");
    let _ = svc
        .update_provider(
            &owner,
            &chat_runtime,
            Some(org_id.as_str()),
            RuntimeKind::Codex,
            UpdateRuntimeProviderRequest {
                mode: Some(MODE_MANAGED_LOCAL.to_string()),
                app_data_dir: Some(same_isolated_dir.display().to_string()),
                ..Default::default()
            },
        )
        .await
        .expect("concurrent structural update targeting same isolated dir succeeds");
    let reconnected = svc
        .test_provider(
            &owner,
            &chat_runtime,
            Some(org_id.as_str()),
            RuntimeKind::Codex,
        )
        .await
        .expect("reconnect updated provider");
    assert_eq!(reconnected.status, RuntimeProviderStatus::Connected);
    assert_eq!(
        reconnected.account_hint.as_deref(),
        Some("Logged in as dev@example.com")
    );

    let live_sup = svc
        .managed_codex
        .lock()
        .unwrap()
        .get(&org_id)
        .cloned()
        .expect("live ManagedCodexSupervisor must be registered");
    let _ = live_sup
        .ensure_provider()
        .await
        .expect("start live mock codex process");
    let (proc_alive, proc_terminations) = codex_transport.latest_process();
    assert!(proc_alive.load(Ordering::SeqCst));
    assert_eq!(proc_terminations.load(Ordering::SeqCst), 0);
    let delete_epoch_before = svc.delete_epoch(&org_id, RuntimeKind::Codex);

    // Release the failed logout: delete MUST return Conflict WITHOUT clobbering status,
    // clearing `account_hint`, bumping `delete_epoch`, or shutting down the live supervisor.
    logout_release.notify_one();
    let err = del_task
        .await
        .unwrap()
        .expect_err("stale delete_credentials must return Conflict");
    assert!(
        matches!(err, OwnerError::Conflict(_)),
        "expected OwnerError::Conflict on failed logout race, got: {err:?}"
    );

    let persisted = owner
        .backend()
        .get_runtime_provider_config(&org_id, RuntimeKind::Codex)
        .await
        .unwrap()
        .expect("provider config row preserved");
    assert_eq!(
        persisted.last_status.as_deref(),
        Some(RuntimeProviderStatus::Connected.as_str()),
        "failed logout conflict must NOT overwrite connected status"
    );
    assert_eq!(
        persisted.last_error, None,
        "failed logout conflict must NOT inject logout error onto updated row"
    );
    let stored_cfg: StoredProviderConfigJson =
        serde_json::from_value(persisted.config_json).expect("decode stored config");
    assert_eq!(
        stored_cfg.account_hint.as_deref(),
        Some("Logged in as dev@example.com"),
        "failed logout conflict must NOT clear account_hint"
    );
    assert_eq!(
        svc.delete_epoch(&org_id, RuntimeKind::Codex),
        delete_epoch_before,
        "failed logout conflict must NOT bump delete_epoch"
    );
    assert!(
        svc.managed_codex.lock().unwrap().contains_key(&org_id),
        "failed logout conflict must NOT remove live ManagedCodexSupervisor"
    );
    assert!(
        proc_alive.load(Ordering::SeqCst),
        "failed logout conflict must leave live ManagedCodexSupervisor running"
    );
    assert_eq!(
        proc_terminations.load(Ordering::SeqCst),
        0,
        "failed logout conflict must NOT terminate live ManagedCodexSupervisor"
    );
}
