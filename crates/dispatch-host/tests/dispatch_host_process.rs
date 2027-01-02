//! Real-process integration test spawning the compiled `dispatch-host` binary against a real
//! loopback `dispatch-server`.
//!
//! Verifies the complete end-to-end host daemon lifecycle:
//! 1. Mint pairing token via authenticated owner HTTP API (`POST /api/v1/hosts/pairing-tokens`).
//! 2. Run `dispatch-host link --no-run` into an isolated `TempDir` and verify single-use replay rejection.
//! 3. Spawn `dispatch-host run` and verify the host transitions to `online` in `GET /api/v1/hosts`.
//! 4. Send `SIGTERM` to `dispatch-host run` and verify clean graceful shutdown + `offline` status.
//! 5. Restart `dispatch-host run` and verify seamless reconnect back to `online`.
//! 6. Unlink/revoke host via `DELETE /api/v1/hosts/{host_id}` and verify the daemon terminates and
//!    revoked credentials are rejected on any subsequent reconnect attempt.

use std::collections::HashMap;
use std::fs;
use std::io::Read as _;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use chrono::{Duration as ChronoDuration, Utc};
use dispatch_core::{OrgId, Organization, ServerConfig, Team, TeamId};
use dispatch_server::auth::crypto::{NATIVE_OWNER_TOKEN_PREFIX, hash_native_owner_token};
use dispatch_server::auth::{
    AuthPolicy, AuthService, InMemorySessionStore, InMemoryWorkerTokenStore, OwnerSession,
    SessionKind, SessionStore, system_clock,
};
use dispatch_server::owner::{InMemoryOwnerBackend, OwnerBackend, ProviderSetupService};
use dispatch_server::{AppState, build_router};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::watch;

struct ProcessOutput {
    status: ExitStatus,
    stdout: String,
    stderr: String,
}

impl ProcessOutput {
    fn combined_output(&self) -> String {
        format!("stdout:\n{}\nstderr:\n{}", self.stdout, self.stderr)
    }
}

struct ChildGuard {
    child: Option<Child>,
    stdout_buf: Arc<Mutex<String>>,
    stderr_buf: Arc<Mutex<String>>,
    stdout_thread: Option<thread::JoinHandle<()>>,
    stderr_thread: Option<thread::JoinHandle<()>>,
}

impl ChildGuard {
    fn spawn(bin: &str, args: &[&str], label: &str) -> Self {
        let mut child = Command::new(bin)
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap_or_else(|err| panic!("failed to spawn {label}: {err}"));

        let stdout = child.stdout.take().expect("child stdout pipe");
        let stderr = child.stderr.take().expect("child stderr pipe");

        let stdout_buf = Arc::new(Mutex::new(String::new()));
        let stderr_buf = Arc::new(Mutex::new(String::new()));

        let out_clone = Arc::clone(&stdout_buf);
        let stdout_thread = thread::spawn(move || {
            let mut reader = stdout;
            let mut bytes = Vec::new();
            let _ = reader.read_to_end(&mut bytes);
            *out_clone.lock().unwrap_or_else(|e| e.into_inner()) =
                String::from_utf8_lossy(&bytes).into_owned();
        });

        let err_clone = Arc::clone(&stderr_buf);
        let stderr_thread = thread::spawn(move || {
            let mut reader = stderr;
            let mut bytes = Vec::new();
            let _ = reader.read_to_end(&mut bytes);
            *err_clone.lock().unwrap_or_else(|e| e.into_inner()) =
                String::from_utf8_lossy(&bytes).into_owned();
        });

        Self {
            child: Some(child),
            stdout_buf,
            stderr_buf,
            stdout_thread: Some(stdout_thread),
            stderr_thread: Some(stderr_thread),
        }
    }

    #[cfg(unix)]
    fn id(&self) -> u32 {
        self.child.as_ref().expect("active child").id()
    }

    fn snapshot_output(&self) -> (String, String) {
        let out = self
            .stdout_buf
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let err = self
            .stderr_buf
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        (out, err)
    }

    async fn wait_with_timeout(&mut self, timeout: Duration, label: &str) -> ProcessOutput {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let status_opt = {
                let child = self.child.as_mut().expect("active child");
                child.try_wait().expect("try_wait child")
            };
            if let Some(status) = status_opt {
                self.child.take();
                if let Some(t) = self.stdout_thread.take() {
                    let _ = t.join();
                }
                if let Some(t) = self.stderr_thread.take() {
                    let _ = t.join();
                }
                let (stdout, stderr) = self.snapshot_output();
                return ProcessOutput {
                    status,
                    stdout,
                    stderr,
                };
            }
            if tokio::time::Instant::now() >= deadline {
                if let Some(mut child) = self.child.take() {
                    let _ = child.kill();
                    let _ = child.wait();
                }
                if let Some(t) = self.stdout_thread.take() {
                    let _ = t.join();
                }
                if let Some(t) = self.stderr_thread.take() {
                    let _ = t.join();
                }
                let (stdout, stderr) = self.snapshot_output();
                panic!(
                    "timed out after {timeout:?} waiting for {label} to exit\nstdout:\n{stdout}\nstderr:\n{stderr}"
                );
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        if let Some(t) = self.stdout_thread.take() {
            let _ = t.join();
        }
        if let Some(t) = self.stderr_thread.take() {
            let _ = t.join();
        }
    }
}

#[cfg(unix)]
fn send_sigterm(pid: u32) {
    let status = Command::new("kill")
        .args(["-TERM", &pid.to_string()])
        .status()
        .expect("invoke kill -TERM");
    assert!(status.success(), "kill -TERM {pid} failed");
}

async fn wait_for_host_status(
    http: &reqwest::Client,
    base_url: &str,
    owner_token: &str,
    host_id: &str,
    expected_status: &str,
    timeout: Duration,
) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let resp: Value = http
            .get(format!("{base_url}/api/v1/hosts"))
            .bearer_auth(owner_token)
            .send()
            .await
            .expect("GET /api/v1/hosts")
            .json()
            .await
            .expect("parse hosts response");
        if let Some(host) = resp["hosts"]
            .as_array()
            .and_then(|arr| arr.iter().find(|h| h["id"].as_str() == Some(host_id)))
            && host["connection_status"].as_str() == Some(expected_status)
        {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for host `{host_id}` to reach status `{expected_status}`; last response: {resp}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dispatch_host_binary_link_run_sigterm_reconnect_and_revoke() {
    let bin = env!("CARGO_BIN_EXE_dispatch-host");

    let temp_dir = TempDir::new().expect("create isolated tempdir");
    let server_data_dir = temp_dir.path().join("server-data");
    let host_data_dir = temp_dir.path().join("host-data");

    // 1. Start real loopback dispatch-server.
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback server");
    let base_url = format!("http://{}", listener.local_addr().unwrap());

    let mut env = HashMap::new();
    env.insert("OBJECT_STORE_BACKEND".into(), "memory".into());
    env.insert("DISPATCH_PUBLIC_URL".into(), base_url.clone());
    env.insert("DISPATCH_WEB_ORIGIN".into(), base_url.clone());
    let cfg = Arc::new(ServerConfig::from_map(&env).expect("valid server config"));

    let now = Utc::now();
    let owner_token = format!("{NATIVE_OWNER_TOKEN_PREFIX}host_proc_owner_001");
    let sessions = Arc::new(InMemorySessionStore::new());
    sessions
        .create(OwnerSession::new(
            "sess_host_proc".to_string(),
            hash_native_owner_token(&owner_token),
            SessionKind::NativeBearer,
            "owner-sub-host-proc".to_string(),
            Some("owner@example.org".to_string()),
            Some("Owner".to_string()),
            None,
            now,
            now + ChronoDuration::hours(4),
        ))
        .await
        .expect("create owner session");

    let auth = AuthService::new(
        Arc::clone(&cfg),
        sessions,
        Arc::new(InMemoryWorkerTokenStore::new()),
        AuthPolicy::default(),
        system_clock(),
    );

    let backend = Arc::new(InMemoryOwnerBackend::new());
    let org_id = OrgId::new("org_host_proc").unwrap();
    let team_id = TeamId::new("team_host_proc").unwrap();
    backend
        .seed_organization(Organization::new(org_id.clone(), "Host Proc Org", "host-proc").unwrap())
        .await
        .unwrap();
    backend
        .seed_team(Team::new(team_id, org_id, "Ops", "OPS").unwrap())
        .await
        .unwrap();

    let providers = ProviderSetupService::in_memory_default().with_data_dir(server_data_dir);
    let state = AppState::with_auth(cfg, auth)
        .with_owner_backend(Arc::clone(&backend) as Arc<dyn OwnerBackend>)
        .with_provider_setup_service(providers);

    let router = build_router(state.clone()).expect("build router");
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn(async move {
        let _ = axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                while !*shutdown_rx.borrow() {
                    if shutdown_rx.changed().await.is_err() {
                        break;
                    }
                }
            })
            .await;
    });

    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();

    // 2. Mint single-use pairing token via owner HTTP API.
    let pair_resp: Value = http
        .post(format!("{base_url}/api/v1/hosts/pairing-tokens"))
        .bearer_auth(&owner_token)
        .json(&json!({ "label": "Real Process Host" }))
        .send()
        .await
        .expect("mint pairing token")
        .json()
        .await
        .expect("parse pairing token");
    let pairing_token = pair_resp["token"]
        .as_str()
        .expect("pairing token")
        .to_string();
    assert!(pairing_token.starts_with("dpair_"));

    // 3. Run real `dispatch-host link --no-run` into isolated TempDir under ChildGuard + deadline.
    let host_data_dir_str = host_data_dir.to_str().unwrap();
    let mut link_proc = ChildGuard::spawn(
        bin,
        &[
            "link",
            "--server",
            &base_url,
            "--token",
            &pairing_token,
            "--name",
            "Real Process Host",
            "--data-dir",
            host_data_dir_str,
            "--no-run",
        ],
        "dispatch-host link --no-run",
    );
    let link_out = link_proc
        .wait_with_timeout(Duration::from_secs(15), "dispatch-host link --no-run")
        .await;
    assert!(
        link_out.status.success(),
        "dispatch-host link --no-run failed ({}):\n{}",
        link_out.status,
        link_out.combined_output()
    );

    let creds_path = host_data_dir.join("host.json");
    assert!(creds_path.exists(), "host.json must be written by link");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let dir_mode = fs::metadata(&host_data_dir).unwrap().permissions().mode() & 0o777;
        let file_mode = fs::metadata(&creds_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(dir_mode, 0o700);
        assert_eq!(file_mode, 0o600);
    }

    let creds_json: Value =
        serde_json::from_str(&fs::read_to_string(&creds_path).unwrap()).expect("parse host.json");
    let host_id = creds_json["host_id"]
        .as_str()
        .expect("host_id in host.json")
        .to_string();

    // Replay of the single-use pairing token MUST fail with exit code 1, HTTP 401 rejection,
    // and MUST NOT write a `host.json` credentials file!
    let replay_dir = temp_dir.path().join("replay-host-data");
    let replay_dir_str = replay_dir.to_str().unwrap();
    let mut replay_proc = ChildGuard::spawn(
        bin,
        &[
            "link",
            "--server",
            &base_url,
            "--token",
            &pairing_token,
            "--data-dir",
            replay_dir_str,
            "--no-run",
        ],
        "dispatch-host link replay",
    );
    let replay_out = replay_proc
        .wait_with_timeout(Duration::from_secs(15), "dispatch-host link replay")
        .await;
    assert_eq!(
        replay_out.status.code(),
        Some(1),
        "replaying single-use pairing token must exit with code 1; {}",
        replay_out.combined_output()
    );
    let replay_combined = replay_out.combined_output();
    assert!(
        replay_combined.contains("401"),
        "replaying single-use pairing token must report HTTP 401 rejection; got:\n{replay_combined}"
    );
    assert!(
        !replay_dir.join("host.json").exists(),
        "failed pairing token replay MUST NOT write host.json"
    );

    // 4. Spawn real `dispatch-host run` (#1) and wait until host comes online.
    let mut daemon1 = ChildGuard::spawn(
        bin,
        &["run", "--data-dir", host_data_dir_str],
        "dispatch-host run #1",
    );
    wait_for_host_status(
        &http,
        &base_url,
        &owner_token,
        &host_id,
        "online",
        Duration::from_secs(10),
    )
    .await;

    // 5. Send SIGTERM (Unix) and verify clean graceful shutdown + host drops to offline.
    #[cfg(unix)]
    {
        send_sigterm(daemon1.id());
        let exit1 = daemon1
            .wait_with_timeout(Duration::from_secs(10), "dispatch-host run #1 SIGTERM")
            .await;
        assert!(
            exit1.status.success(),
            "dispatch-host run must exit cleanly on SIGTERM, got: {}; {}",
            exit1.status,
            exit1.combined_output()
        );
    }
    #[cfg(not(unix))]
    {
        if let Some(child) = daemon1.child.as_mut() {
            let _ = child.kill();
        }
        let _ = daemon1
            .wait_with_timeout(Duration::from_secs(10), "dispatch-host run #1 kill")
            .await;
    }
    wait_for_host_status(
        &http,
        &base_url,
        &owner_token,
        &host_id,
        "offline",
        Duration::from_secs(10),
    )
    .await;

    // 6. Restart `dispatch-host run` (#2) and confirm clean reconnect back to online.
    let mut daemon2 = ChildGuard::spawn(
        bin,
        &["run", "--data-dir", host_data_dir_str],
        "dispatch-host run #2 (restart)",
    );
    wait_for_host_status(
        &http,
        &base_url,
        &owner_token,
        &host_id,
        "online",
        Duration::from_secs(10),
    )
    .await;

    // 7. Unlink/revoke host via DELETE /api/v1/hosts/{host_id} -> daemon terminates with exit code 1
    //    and HTTP 401 rejection, and revoked credentials are rejected on any subsequent reconnect!
    let unlink_resp = http
        .delete(format!("{base_url}/api/v1/hosts/{host_id}"))
        .bearer_auth(&owner_token)
        .send()
        .await
        .expect("DELETE /api/v1/hosts/{host_id}");
    assert_eq!(unlink_resp.status(), reqwest::StatusCode::OK);

    let exit2 = daemon2
        .wait_with_timeout(Duration::from_secs(10), "dispatch-host run #2 after revoke")
        .await;
    assert_eq!(
        exit2.status.code(),
        Some(1),
        "revoked dispatch-host run must exit with code 1; {}",
        exit2.combined_output()
    );
    let exit2_combined = exit2.combined_output();
    assert!(
        exit2_combined.contains("401"),
        "revoked dispatch-host run must report HTTP 401 rejection; got:\n{exit2_combined}"
    );

    // Subsequent `dispatch-host run` (#5) using the revoked host.json MUST fail cleanly (exit 1 + 401).
    let mut revoked_proc = ChildGuard::spawn(
        bin,
        &["run", "--data-dir", host_data_dir_str],
        "dispatch-host run (revoked reconnect)",
    );
    let revoked_run = revoked_proc
        .wait_with_timeout(
            Duration::from_secs(15),
            "dispatch-host run (revoked reconnect)",
        )
        .await;
    assert_eq!(
        revoked_run.status.code(),
        Some(1),
        "revoked host credentials must fail reconnect with exit code 1; {}",
        revoked_run.combined_output()
    );
    let revoked_combined = revoked_run.combined_output();
    assert!(
        revoked_combined.contains("401"),
        "revoked host reconnect must report HTTP 401 rejection; got:\n{revoked_combined}"
    );

    // Bounded clean server shutdown.
    let _ = shutdown_tx.send(true);
    state.comms_runtime.shutdown();
    state.chat_runtime.shutdown();
    state.hosts.shutdown_all().await;
    state.providers.shutdown_all().await;
    let mut server_task = server_task;
    if tokio::time::timeout(Duration::from_secs(5), &mut server_task)
        .await
        .is_err()
    {
        server_task.abort();
        let _ = server_task.await;
    }
}
