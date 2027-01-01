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
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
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

struct ChildGuard {
    child: Option<Child>,
}

impl ChildGuard {
    fn new(child: Child) -> Self {
        Self { child: Some(child) }
    }

    fn id(&self) -> u32 {
        self.child.as_ref().expect("active child").id()
    }

    async fn wait_with_timeout(&mut self, timeout: Duration) -> std::process::ExitStatus {
        let child = self.child.as_mut().expect("active child");
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if let Some(status) = child.try_wait().expect("try_wait child") {
                self.child.take();
                return status;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for dispatch-host child process to exit"
            );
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
    }
}

fn send_sigterm(pid: u32) {
    #[cfg(unix)]
    {
        let status = Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status()
            .expect("invoke kill -TERM");
        assert!(status.success(), "kill -TERM {pid} failed");
    }
    #[cfg(not(unix))]
    {
        let _ = pid;
    }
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

    // 3. Run real `dispatch-host link --no-run` into isolated TempDir.
    let bin_str = bin.to_string();
    let link_base = base_url.clone();
    let link_token = pairing_token.clone();
    let link_dir = host_data_dir.to_str().unwrap().to_string();
    let link_out = tokio::task::spawn_blocking(move || {
        Command::new(&bin_str)
            .args([
                "link",
                "--server",
                &link_base,
                "--token",
                &link_token,
                "--name",
                "Real Process Host",
                "--data-dir",
                &link_dir,
                "--no-run",
            ])
            .output()
            .expect("run dispatch-host link --no-run")
    })
    .await
    .expect("join link command");
    assert!(
        link_out.status.success(),
        "dispatch-host link --no-run failed: stderr={}",
        String::from_utf8_lossy(&link_out.stderr)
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

    // Replay of the single-use pairing token MUST fail.
    let replay_dir = temp_dir.path().join("replay-host-data");
    let bin_str = bin.to_string();
    let replay_base = base_url.clone();
    let replay_token = pairing_token.clone();
    let replay_dir_str = replay_dir.to_str().unwrap().to_string();
    let replay_out = tokio::task::spawn_blocking(move || {
        Command::new(&bin_str)
            .args([
                "link",
                "--server",
                &replay_base,
                "--token",
                &replay_token,
                "--data-dir",
                &replay_dir_str,
                "--no-run",
            ])
            .output()
            .expect("run replayed dispatch-host link")
    })
    .await
    .expect("join replay command");
    assert!(
        !replay_out.status.success(),
        "replaying single-use pairing token must fail"
    );

    // 4. Spawn real `dispatch-host run` and wait until host comes online.
    let mut daemon1 = ChildGuard::new(
        Command::new(bin)
            .args(["run", "--data-dir", host_data_dir.to_str().unwrap()])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn dispatch-host run #1"),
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

    // 5. Send SIGTERM and verify clean graceful shutdown + host drops to offline.
    send_sigterm(daemon1.id());
    let exit1 = daemon1.wait_with_timeout(Duration::from_secs(10)).await;
    assert!(
        exit1.success(),
        "dispatch-host run must exit cleanly on SIGTERM, got: {exit1}"
    );
    wait_for_host_status(
        &http,
        &base_url,
        &owner_token,
        &host_id,
        "offline",
        Duration::from_secs(10),
    )
    .await;

    // 6. Restart `dispatch-host run` and confirm clean reconnect back to online.
    let mut daemon2 = ChildGuard::new(
        Command::new(bin)
            .args(["run", "--data-dir", host_data_dir.to_str().unwrap()])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn dispatch-host run #2"),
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

    // 7. Unlink/revoke host via DELETE /api/v1/hosts/{host_id} -> daemon exits with error &
    //    revoked credentials are rejected on subsequent run!
    let unlink_resp = http
        .delete(format!("{base_url}/api/v1/hosts/{host_id}"))
        .bearer_auth(&owner_token)
        .send()
        .await
        .expect("DELETE /api/v1/hosts/{host_id}");
    assert_eq!(unlink_resp.status(), reqwest::StatusCode::OK);

    let exit2 = daemon2.wait_with_timeout(Duration::from_secs(10)).await;
    assert!(
        !exit2.success(),
        "revoked dispatch-host run must exit with revocation error"
    );

    // Subsequent `dispatch-host run` using the revoked host.json MUST fail cleanly (401 rejected).
    let bin_str = bin.to_string();
    let revoked_dir = host_data_dir.to_str().unwrap().to_string();
    let revoked_run = tokio::task::spawn_blocking(move || {
        Command::new(&bin_str)
            .args(["run", "--data-dir", &revoked_dir])
            .output()
            .expect("run dispatch-host with revoked credentials")
    })
    .await
    .expect("join revoked run command");
    assert!(
        !revoked_run.status.success(),
        "revoked host credentials must be rejected on reconnect"
    );

    // Clean server shutdown.
    let _ = shutdown_tx.send(true);
    state.comms_runtime.shutdown();
    state.chat_runtime.shutdown();
    state.hosts.shutdown_all().await;
    state.providers.shutdown_all().await;
    let _ = server_task.await;
}
