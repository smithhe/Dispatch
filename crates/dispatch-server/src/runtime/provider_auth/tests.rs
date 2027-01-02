//! Tests for process group cleanup, status parsing, and login cancellation.

use std::os::unix::process::CommandExt as _;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use dispatch_core::{OrgId, RuntimeKind};
use tokio::sync::{mpsc, oneshot};

use crate::auth::SecretToken;
use crate::runtime::signal_process_group;

use super::commands::build_official_login_spec;
use super::manager::ProviderAuthManager;
use super::output::{extract_account_hint, is_cli_authenticated};
use super::transport::StdAuthKillerInner;
use super::types::{
    CliCommandOutput, CliCommandSpec, CliLoginSpec, ProviderAuthError, ProviderAuthKiller,
    ProviderAuthProcess, ProviderAuthSessionState, ProviderCliTransport,
};

#[test]
fn auth_killer_kills_surviving_sigterm_ignoring_descendant_after_leader_reaped() {
    let mut cmd = Command::new("/bin/sh");
    cmd.args([
        "-c",
        "(/bin/sh -c 'trap \"\" TERM; sleep 60' >/dev/null 2>&1 </dev/null &); exit 0",
    ])
    .stdin(Stdio::null())
    .stdout(Stdio::null())
    .stderr(Stdio::null())
    .process_group(0);
    let mut child = cmd.spawn().expect("spawn auth test process group");
    let pgid = child.id();
    let _ = child.wait().expect("reap leader");

    assert_eq!(
        signal_process_group(pgid, "0"),
        Some(true),
        "surviving descendant should keep process group alive after leader exits"
    );

    let killer = StdAuthKillerInner {
        pgid,
        grace: Duration::from_millis(80),
        child: Arc::new(StdMutex::new(None)),
        leader_exited: AtomicBool::new(true),
        terminated: AtomicBool::new(false),
    };
    killer.terminate_blocking();
    assert!(killer.terminated.load(Ordering::SeqCst));

    let deadline = Instant::now() + Duration::from_secs(2);
    while signal_process_group(pgid, "0") != Some(false) {
        assert!(
            Instant::now() < deadline,
            "surviving auth descendant in PGID {pgid} was not killed by terminate_blocking"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn cursor_status_parses_leading_tip_and_nested_user_info_email() {
    let auth_out = CliCommandOutput {
        exit_code: Some(0),
        stdout: "Tip: You can start the Cursor CLI with `cursor-agent`.\n{\"status\":\"authenticated\",\"isAuthenticated\":true,\"userInfo\":{\"email\":\"dev@example.com\",\"username\":\"dev\"}}\n".to_string(),
        stderr: String::new(),
    };
    assert!(is_cli_authenticated(RuntimeKind::CursorCloud, &auth_out));
    assert_eq!(
        extract_account_hint(RuntimeKind::CursorCloud, &auth_out).as_deref(),
        Some("dev@example.com")
    );

    let unauth_out = CliCommandOutput {
        exit_code: Some(0),
        stdout: "Tip: You can start the Cursor CLI with `cursor-agent`.\n{\"status\":\"unauthenticated\",\"isAuthenticated\":false,\"userInfo\":{\"email\":\"dev@example.com\"}}\n".to_string(),
        stderr: String::new(),
    };
    assert!(!is_cli_authenticated(RuntimeKind::CursorCloud, &unauth_out));
    assert_eq!(
        extract_account_hint(RuntimeKind::CursorCloud, &unauth_out),
        None
    );
}

#[tokio::test]
async fn cancelling_start_login_cleans_up_starting_entry_and_terminates_orphaned_process() {
    use std::sync::atomic::AtomicUsize;

    use tokio::sync::Notify;

    struct CountingKiller {
        terminations: Arc<AtomicUsize>,
        terminated_notify: Arc<Notify>,
    }

    impl ProviderAuthKiller for CountingKiller {
        fn terminate(&self) {
            self.terminations.fetch_add(1, Ordering::SeqCst);
            self.terminated_notify.notify_one();
        }
    }

    struct DummyAuthProcess {
        killer: Arc<dyn ProviderAuthKiller>,
        _out_tx: mpsc::Sender<String>,
        _exit_tx: oneshot::Sender<Option<i32>>,
        output_rx: Option<mpsc::Receiver<String>>,
        exit_rx: Option<oneshot::Receiver<Option<i32>>>,
    }

    impl ProviderAuthProcess for DummyAuthProcess {
        fn write_stdin_secret(&mut self, _secret: &SecretToken) -> Result<(), ProviderAuthError> {
            Ok(())
        }

        fn take_output_rx(&mut self) -> Option<mpsc::Receiver<String>> {
            self.output_rx.take()
        }

        fn take_exit_rx(&mut self) -> Option<oneshot::Receiver<Option<i32>>> {
            self.exit_rx.take()
        }

        fn killer(&self) -> Arc<dyn ProviderAuthKiller> {
            Arc::clone(&self.killer)
        }
    }

    struct GatedAuthTransport {
        entered: Arc<Notify>,
        release: Arc<Notify>,
        terminations: Arc<AtomicUsize>,
        terminated_notify: Arc<Notify>,
    }

    #[async_trait]
    impl ProviderCliTransport for GatedAuthTransport {
        fn binary_exists(&self, _binary: &str) -> bool {
            true
        }

        async fn run_command(
            &self,
            _spec: CliCommandSpec,
        ) -> Result<CliCommandOutput, ProviderAuthError> {
            Ok(CliCommandOutput {
                exit_code: Some(0),
                stdout: String::new(),
                stderr: String::new(),
            })
        }

        async fn spawn_login(
            &self,
            _spec: CliLoginSpec,
        ) -> Result<Box<dyn ProviderAuthProcess>, ProviderAuthError> {
            self.entered.notify_one();
            self.release.notified().await;
            let (out_tx, out_rx) = mpsc::channel(4);
            let (exit_tx, exit_rx) = oneshot::channel();
            Ok(Box::new(DummyAuthProcess {
                killer: Arc::new(CountingKiller {
                    terminations: Arc::clone(&self.terminations),
                    terminated_notify: Arc::clone(&self.terminated_notify),
                }),
                _out_tx: out_tx,
                _exit_tx: exit_tx,
                output_rx: Some(out_rx),
                exit_rx: Some(exit_rx),
            }))
        }
    }

    let transport = Arc::new(GatedAuthTransport {
        entered: Arc::new(Notify::new()),
        release: Arc::new(Notify::new()),
        terminations: Arc::new(AtomicUsize::new(0)),
        terminated_notify: Arc::new(Notify::new()),
    });
    let manager = Arc::new(ProviderAuthManager::with_transport(
        Arc::clone(&transport) as Arc<dyn ProviderCliTransport>,
        Duration::from_secs(30),
    ));
    let org_id = OrgId::new("org_auth_cancel").unwrap();
    let spec = build_official_login_spec(RuntimeKind::Codex, "codex".to_string(), None);

    let mgr_task = Arc::clone(&manager);
    let org_task = org_id.clone();
    let spec_task = spec.clone();
    let handle = tokio::spawn(async move { mgr_task.start_login(org_task, spec_task, None).await });
    transport.entered.notified().await;

    assert_eq!(
        manager
            .get_status(&org_id, RuntimeKind::Codex)
            .map(|s| s.status),
        Some(ProviderAuthSessionState::Starting)
    );

    // Cancel `start_login` before `spawn_login` completes or the TTL watcher spawns.
    handle.abort();
    let _ = handle.await;

    // `StartingAuthGuard` MUST remove the stuck `Starting` entry immediately.
    assert_eq!(manager.get_status(&org_id, RuntimeKind::Codex), None);

    // When the cancelled `spawn_login` later completes, its process MUST be terminated.
    transport.release.notify_one();
    tokio::time::timeout(
        Duration::from_secs(2),
        transport.terminated_notify.notified(),
    )
    .await
    .expect("cancelled start_login must terminate newly spawned process");
    assert_eq!(transport.terminations.load(Ordering::SeqCst), 1);

    // A subsequent `start_login` MUST NOT be blocked by `SessionAlreadyActive`.
    let mgr_next = Arc::clone(&manager);
    let org_next = org_id.clone();
    let next_handle = tokio::spawn(async move { mgr_next.start_login(org_next, spec, None).await });
    transport.entered.notified().await;
    transport.release.notify_one();
    let snap = tokio::time::timeout(Duration::from_secs(2), next_handle)
        .await
        .expect("subsequent start_login completes")
        .unwrap()
        .expect("subsequent start_login must succeed after cancelled start");
    assert!(snap.status.is_active());
    manager.shutdown_all().await;
}
