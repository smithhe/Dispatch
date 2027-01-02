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
use std::io::Read;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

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

struct PipeReader {
    partial: Arc<Mutex<Vec<u8>>>,
    done_rx: Option<mpsc::Receiver<String>>,
}

impl PipeReader {
    fn spawn<R: Read + Send + 'static>(mut reader: R) -> Self {
        let partial = Arc::new(Mutex::new(Vec::new()));
        let partial_clone = Arc::clone(&partial);
        let (done_tx, done_rx) = mpsc::channel();
        thread::spawn(move || {
            let mut chunk = [0u8; 4096];
            loop {
                match reader.read(&mut chunk) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        partial_clone
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .extend_from_slice(&chunk[..n]);
                    }
                }
            }
            let collected =
                String::from_utf8_lossy(&partial_clone.lock().unwrap_or_else(|e| e.into_inner()))
                    .into_owned();
            let _ = done_tx.send(collected);
        });
        Self {
            partial,
            done_rx: Some(done_rx),
        }
    }

    fn snapshot(&self) -> String {
        String::from_utf8_lossy(&self.partial.lock().unwrap_or_else(|e| e.into_inner()))
            .into_owned()
    }

    async fn collect_until(&mut self, deadline: tokio::time::Instant) -> String {
        let Some(rx) = self.done_rx.take() else {
            return self.snapshot();
        };
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return rx.try_recv().unwrap_or_else(|_| self.snapshot());
        }
        let partial = Arc::clone(&self.partial);
        match tokio::task::spawn_blocking(move || rx.recv_timeout(remaining)).await {
            Ok(Ok(output)) => output,
            _ => String::from_utf8_lossy(&partial.lock().unwrap_or_else(|e| e.into_inner()))
                .into_owned(),
        }
    }

    fn drain_bounded_sync(&mut self, timeout: Duration) {
        let Some(rx) = self.done_rx.take() else {
            return;
        };
        if timeout.is_zero() {
            let _ = rx.try_recv();
        } else {
            let _ = rx.recv_timeout(timeout);
        }
    }
}

struct ChildGuard {
    child: Option<Child>,
    stdout_reader: PipeReader,
    stderr_reader: PipeReader,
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

        Self {
            child: Some(child),
            stdout_reader: PipeReader::spawn(stdout),
            stderr_reader: PipeReader::spawn(stderr),
        }
    }

    #[cfg(unix)]
    fn id(&self) -> u32 {
        self.child.as_ref().expect("active child").id()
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
                // Bound pipe draining strictly within the remaining command deadline so a
                // descendant still holding stdout/stderr FDs open can never hang the test.
                let drain_deadline =
                    deadline.min(tokio::time::Instant::now() + Duration::from_secs(2));
                let (stdout, stderr) = tokio::join!(
                    self.stdout_reader.collect_until(drain_deadline),
                    self.stderr_reader.collect_until(drain_deadline),
                );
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
                let flush_deadline = tokio::time::Instant::now() + Duration::from_millis(250);
                let (stdout, stderr) = tokio::join!(
                    self.stdout_reader.collect_until(flush_deadline),
                    self.stderr_reader.collect_until(flush_deadline),
                );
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
        // Bounded drain so Drop can never hang if a descendant keeps stdio pipes open.
        let drop_deadline = Instant::now() + Duration::from_millis(250);
        let rem_out = drop_deadline.saturating_duration_since(Instant::now());
        self.stdout_reader.drain_bounded_sync(rem_out);
        let rem_err = drop_deadline.saturating_duration_since(Instant::now());
        self.stderr_reader.drain_bounded_sync(rem_err);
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
        replay_combined.contains("host pairing failed (HTTP 401 Unauthorized)"),
        "replaying single-use pairing token must report HTTP 401 Unauthorized rejection; got:\n{replay_combined}"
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
        exit2_combined.contains("rejected host credentials (HTTP 401)"),
        "revoked dispatch-host run must report HTTP 401 credential rejection; got:\n{exit2_combined}"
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
        revoked_combined.contains("rejected host credentials (HTTP 401)"),
        "revoked host reconnect must report HTTP 401 credential rejection; got:\n{revoked_combined}"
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dispatch_host_link_supports_token_file_stdin_env_and_rejects_symlink_token_file() {
    use std::io::Write as _;

    let bin = env!("CARGO_BIN_EXE_dispatch-host");
    let temp_dir = TempDir::new().expect("tempdir");
    let server_data_dir = temp_dir.path().join("server-data");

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
    let owner_token = format!("{NATIVE_OWNER_TOKEN_PREFIX}host_tok_sources_001");
    let sessions = Arc::new(InMemorySessionStore::new());
    sessions
        .create(OwnerSession::new(
            "sess_host_tok_sources".to_string(),
            hash_native_owner_token(&owner_token),
            SessionKind::NativeBearer,
            "owner-sub-tok-sources".to_string(),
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
    let org_id = OrgId::new("org_tok_src").unwrap();
    let team_id = TeamId::new("team_tok_src").unwrap();
    backend
        .seed_organization(Organization::new(org_id.clone(), "Tok Src Org", "tok-src").unwrap())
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
    let mut server_task = tokio::spawn(async move {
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

    let mint_token = |label: &'static str| {
        let http = http.clone();
        let base_url = base_url.clone();
        let owner_token = owner_token.clone();
        async move {
            let resp: Value = http
                .post(format!("{base_url}/api/v1/hosts/pairing-tokens"))
                .bearer_auth(&owner_token)
                .json(&json!({ "label": label }))
                .send()
                .await
                .expect("mint pairing token")
                .json()
                .await
                .expect("parse pairing token");
            resp["token"].as_str().expect("token").to_string()
        }
    };

    // 1. `--token-file` succeeds on a regular file (and warns on Unix when group/world-readable).
    let file_token = mint_token("From File").await;
    let token_file = temp_dir.path().join("pairing.token");
    fs::write(&token_file, format!("{file_token}\n")).expect("write token file");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        fs::set_permissions(&token_file, fs::Permissions::from_mode(0o644)).expect("chmod 0644");
    }
    let data_file_dir = temp_dir.path().join("host-file");
    let mut file_proc = ChildGuard::spawn(
        bin,
        &[
            "link",
            "--server",
            &base_url,
            "--token-file",
            token_file.to_str().unwrap(),
            "--data-dir",
            data_file_dir.to_str().unwrap(),
            "--no-run",
        ],
        "dispatch-host link --token-file",
    );
    let file_out = file_proc
        .wait_with_timeout(Duration::from_secs(15), "dispatch-host link --token-file")
        .await;
    assert!(
        file_out.status.success(),
        "--token-file failed:\n{}",
        file_out.combined_output()
    );
    #[cfg(unix)]
    assert!(
        file_out.combined_output().contains("chmod 0600"),
        "expected permissive --token-file warning, got:\n{}",
        file_out.combined_output()
    );
    assert!(data_file_dir.join("host.json").exists());

    // 2. `--token-file` pointing to a symlink is rejected before contacting the server.
    #[cfg(unix)]
    {
        let symlink_token = mint_token("Symlink Reject").await;
        let real_tok = temp_dir.path().join("real.token");
        let link_tok = temp_dir.path().join("link.token");
        fs::write(&real_tok, &symlink_token).expect("write real token");
        std::os::unix::fs::symlink(&real_tok, &link_tok).expect("create symlink");
        let sym_data_dir = temp_dir.path().join("host-symlink");
        let mut sym_proc = ChildGuard::spawn(
            bin,
            &[
                "link",
                "--server",
                &base_url,
                "--token-file",
                link_tok.to_str().unwrap(),
                "--data-dir",
                sym_data_dir.to_str().unwrap(),
                "--no-run",
            ],
            "dispatch-host link --token-file symlink",
        );
        let sym_out = sym_proc
            .wait_with_timeout(Duration::from_secs(15), "dispatch-host symlink reject")
            .await;
        assert!(
            !sym_out.status.success(),
            "symlinked --token-file must fail"
        );
        assert!(
            sym_out.combined_output().contains("symlink"),
            "expected symlink error, got:\n{}",
            sym_out.combined_output()
        );
        assert!(!sym_data_dir.join("host.json").exists());
    }

    // 3. `DISPATCH_HOST_PAIRING_TOKEN` env var links cleanly.
    let env_token = mint_token("From Env").await;
    let env_data_dir = temp_dir.path().join("host-env");
    let env_out = Command::new(bin)
        .args([
            "link",
            "--server",
            &base_url,
            "--data-dir",
            env_data_dir.to_str().unwrap(),
            "--no-run",
        ])
        .env("DISPATCH_HOST_PAIRING_TOKEN", &env_token)
        .stdin(Stdio::null())
        .output()
        .expect("run link with env var");
    assert!(
        env_out.status.success(),
        "DISPATCH_HOST_PAIRING_TOKEN link failed: stderr={}",
        String::from_utf8_lossy(&env_out.stderr)
    );
    assert!(env_data_dir.join("host.json").exists());

    // 4. `--token-stdin` links cleanly.
    let stdin_token = mint_token("From Stdin").await;
    let stdin_data_dir = temp_dir.path().join("host-stdin");
    let mut stdin_child = Command::new(bin)
        .args([
            "link",
            "--server",
            &base_url,
            "--token-stdin",
            "--data-dir",
            stdin_data_dir.to_str().unwrap(),
            "--no-run",
        ])
        .env_remove("DISPATCH_HOST_PAIRING_TOKEN")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn link --token-stdin");
    stdin_child
        .stdin
        .take()
        .expect("stdin pipe")
        .write_all(format!("{stdin_token}\n").as_bytes())
        .expect("write token to stdin");
    let stdin_out = stdin_child
        .wait_with_output()
        .expect("wait link --token-stdin");
    assert!(
        stdin_out.status.success(),
        "--token-stdin link failed: stderr={}",
        String::from_utf8_lossy(&stdin_out.stderr)
    );
    assert!(stdin_data_dir.join("host.json").exists());

    let _ = shutdown_tx.send(true);
    state.comms_runtime.shutdown();
    state.chat_runtime.shutdown();
    state.hosts.shutdown_all().await;
    state.providers.shutdown_all().await;
    if tokio::time::timeout(Duration::from_secs(5), &mut server_task)
        .await
        .is_err()
    {
        server_task.abort();
        let _ = server_task.await;
    }
}
