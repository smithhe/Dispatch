//! Managed local `codex app-server` loopback supervisor and [`HarnessProvider`] wrapper.
//!
//! When Codex is configured in `managed_local` mode and authenticated via official `codex login`,
//! [`ManagedCodexSupervisor`] lazily spawns a loopback-only
//! `codex app-server --listen ws://127.0.0.1:<ephemeral_port> --ws-auth capability-token --ws-token-sha256 <hex>`
//! in its own process group, waits until the loopback port accepts TCP connections, connects
//! [`CodexChatProvider`] with the per-spawn CSPRNG capability token, and tears it down cleanly on
//! config switch, disconnect, or [`Drop`].

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::io::Read as _;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use dispatch_core::{ChatSessionId, ChatTurnId, OrgId, RuntimeKind};
use http::header::{AUTHORIZATION, HeaderValue};
use ring::rand::{SecureRandom as _, SystemRandom};
use sha2::{Digest as _, Sha256};
use tokio::sync::{Mutex as AsyncMutex, mpsc};
use tokio_tungstenite::connect_async_with_config;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use url::Url;
use zeroize::Zeroizing;

use crate::storage::Redactor;

use super::chat_provider::{
    ChatProviderError, ChatProviderTurnOutput, ChatProviderTurnRequest, ChatSessionCompactOutput,
    ChatSessionCompactRequest, ChatTurnEvent, CodexChatProvider, HarnessCapabilities,
    HarnessProvider, HarnessProviderDescriptor,
};
use super::codex::CodexAdapterConfig;
use super::types::RuntimeSecret;
use super::{
    ensure_persistent_restricted_dir, process_group_is_empty, redact_secrets,
    sanitized_absolute_path_env, signal_process_group,
};

/// Default Codex CLI binary name.
pub const DEFAULT_CODEX_BINARY: &str = "codex";
/// Default startup wait budget for a managed `codex app-server` to begin listening on loopback.
pub const DEFAULT_CODEX_STARTUP_TIMEOUT: Duration = Duration::from_secs(10);
/// Default graceful termination window (`SIGTERM` -> `SIGKILL`) for managed `codex app-server`.
pub const DEFAULT_CODEX_SHUTDOWN_GRACE: Duration = Duration::from_millis(500);
/// Maximum attempts when retrying ephemeral port selection to mitigate bind-drop-spawn races.
const MAX_PORT_ALLOC_RETRIES: usize = 3;
/// Maximum retained stderr bytes from a managed `codex app-server` process for startup diagnostics.
const MAX_MANAGED_STDERR_BYTES: usize = 8 * 1024;

const SAFE_CODEX_INHERITED_ENV: &[&str] = &[
    "PATH",
    "LANG",
    "LC_ALL",
    "LC_CTYPE",
    "TERM",
    "TZ",
    "USER",
    "LOGNAME",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "NO_PROXY",
    "http_proxy",
    "https_proxy",
    "no_proxy",
];

const USER_HOME_CODEX_ENV: &[&str] = &[
    "HOME",
    "XDG_CONFIG_HOME",
    "XDG_CACHE_HOME",
    "XDG_DATA_HOME",
    "XDG_STATE_HOME",
    "CODEX_HOME",
    "TMPDIR",
];

/// Configuration for [`ManagedCodexSupervisor`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagedCodexConfig {
    /// Path or name of the official `codex` CLI binary.
    pub binary: String,
    /// Optional isolated `HOME`/`CODEX_HOME` directory (when `None`, inherits the host CLI login).
    pub isolated_home_dir: Option<PathBuf>,
    /// Optional override for `dispatch-mcp` binary path injected into Codex threads.
    pub mcp_bin: String,
    /// Maximum time to wait for `codex app-server --listen ws://127.0.0.1:<port>` to accept TCP.
    pub startup_timeout: Duration,
    /// Grace window between `SIGTERM` and `SIGKILL` during process-group teardown.
    pub shutdown_grace: Duration,
    /// Additional non-secret environment variables to pass through.
    pub extra_env: BTreeMap<String, String>,
}

impl Default for ManagedCodexConfig {
    fn default() -> Self {
        Self {
            binary: DEFAULT_CODEX_BINARY.to_string(),
            isolated_home_dir: None,
            mcp_bin: "dispatch-mcp".to_string(),
            startup_timeout: DEFAULT_CODEX_STARTUP_TIMEOUT,
            shutdown_grace: DEFAULT_CODEX_SHUTDOWN_GRACE,
            extra_env: BTreeMap::new(),
        }
    }
}

/// Handle to a running managed `codex app-server` instance.
pub trait ManagedCodexProcess: Send + Sync {
    /// Returns the loopback WebSocket URL (`ws://127.0.0.1:<port>`).
    fn ws_url(&self) -> &str;

    /// Returns the optional per-spawn capability bearer token for WebSocket authentication.
    fn auth_token(&self) -> Option<&RuntimeSecret> {
        None
    }

    /// Returns `true` while the supervised child process has not exited.
    fn is_alive(&self) -> bool;

    /// Terminates the managed process group cleanly (`SIGTERM` -> grace -> `SIGKILL` + reap).
    fn terminate(&self);
}

/// Pluggable transport for spawning a managed loopback `codex app-server` process (allows
/// deterministic in-process mock testing without spawning the external `codex` binary).
#[async_trait]
pub trait ManagedCodexTransport: Send + Sync {
    async fn spawn(
        &self,
        config: &ManagedCodexConfig,
    ) -> Result<Box<dyn ManagedCodexProcess>, ChatProviderError>;
}

fn generate_capability_token_and_sha256() -> Result<(RuntimeSecret, String), ChatProviderError> {
    let rng = SystemRandom::new();
    let mut raw = Zeroizing::new([0u8; 32]);
    rng.fill(raw.as_mut())
        .map_err(|_| ChatProviderError::Unavailable {
            reason: "OS CSPRNG unavailable for managed codex capability token".to_string(),
            retryable: true,
        })?;
    let mut token_hex = Zeroizing::new(String::with_capacity(64));
    for byte in raw.as_slice() {
        use std::fmt::Write as _;
        let _ = write!(&mut token_hex, "{byte:02x}");
    }
    let digest: [u8; 32] = Sha256::digest(token_hex.as_bytes()).into();
    let mut sha_hex = String::with_capacity(64);
    for byte in &digest {
        use std::fmt::Write as _;
        let _ = write!(&mut sha_hex, "{byte:02x}");
    }
    Ok((RuntimeSecret::new(token_hex.as_str()), sha_hex))
}

struct StdManagedCodexInner {
    pgid: u32,
    shutdown_grace: Duration,
    child: StdMutex<Option<Child>>,
    leader_exited: AtomicBool,
    torn_down: AtomicBool,
}

impl StdManagedCodexInner {
    fn is_alive(&self) -> bool {
        if self.torn_down.load(Ordering::SeqCst) || self.leader_exited.load(Ordering::SeqCst) {
            return false;
        }
        let mut guard = self.child.lock().unwrap_or_else(|e| e.into_inner());
        let Some(ref mut child) = *guard else {
            self.leader_exited.store(true, Ordering::SeqCst);
            return false;
        };
        match child.try_wait() {
            Ok(None) => true,
            Ok(Some(_)) | Err(_) => {
                *guard = None;
                self.leader_exited.store(true, Ordering::SeqCst);
                // Only mark fully torn down if no descendants remain in the process group; if any
                // descendants survived, keep `torn_down == false` so `teardown_blocking` cleans
                // up the process group cleanly.
                if process_group_is_empty(self.pgid) {
                    self.torn_down.store(true, Ordering::SeqCst);
                }
                false
            }
        }
    }

    fn teardown_blocking(&self) {
        if self.torn_down.swap(true, Ordering::SeqCst) {
            return;
        }
        // Hold the child lock across `try_wait()` and `SIGTERM` so the leader cannot be reaped
        // concurrently before we signal its PGID. Even if the leader already exited, check whether
        // descendants survive in the process group before returning.
        {
            let mut guard = self.child.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(ref mut child) = *guard
                && matches!(child.try_wait(), Ok(Some(_)))
            {
                *guard = None;
                self.leader_exited.store(true, Ordering::SeqCst);
            }
            if guard.is_none() && process_group_is_empty(self.pgid) {
                return;
            }
            let _ = signal_process_group(self.pgid, "TERM");
        }

        let deadline = Instant::now() + self.shutdown_grace;
        while Instant::now() < deadline {
            let done = {
                let mut guard = self.child.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(ref mut child) = *guard
                    && matches!(child.try_wait(), Ok(Some(_)))
                {
                    *guard = None;
                    self.leader_exited.store(true, Ordering::SeqCst);
                }
                guard.is_none() && process_group_is_empty(self.pgid)
            };
            if done {
                return;
            }
            std::thread::sleep(Duration::from_millis(20));
        }

        let mut guard = self.child.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(ref mut child) = *guard
            && matches!(child.try_wait(), Ok(Some(_)))
        {
            *guard = None;
            self.leader_exited.store(true, Ordering::SeqCst);
        }
        if let Some(ref mut child) = *guard {
            let _ = signal_process_group(self.pgid, "KILL");
            let _ = child.kill();
            let _ = child.wait();
            *guard = None;
            self.leader_exited.store(true, Ordering::SeqCst);
        } else if !process_group_is_empty(self.pgid) {
            // Leader already exited/reaped, but descendants survived past grace — force-kill PGID.
            let _ = signal_process_group(self.pgid, "KILL");
        }
    }
}

/// RAII guard ensuring a newly spawned managed `codex app-server` is torn down cleanly if the
/// async readiness wait is cancelled or dropped mid-startup.
struct StartupTeardownGuard(Option<Arc<StdManagedCodexInner>>);

impl StartupTeardownGuard {
    fn inner(&self) -> &Arc<StdManagedCodexInner> {
        self.0.as_ref().expect("startup teardown guard still armed")
    }

    fn disarm(&mut self) -> Arc<StdManagedCodexInner> {
        self.0.take().expect("startup teardown guard still armed")
    }
}

impl Drop for StartupTeardownGuard {
    fn drop(&mut self) {
        if let Some(inner) = self.0.take()
            && !inner.torn_down.load(Ordering::SeqCst)
        {
            let fallback = Arc::clone(&inner);
            if std::thread::Builder::new()
                .name("dispatch-codex-startup-cancel".to_string())
                .spawn(move || inner.teardown_blocking())
                .is_err()
            {
                fallback.teardown_blocking();
            }
        }
    }
}

struct StdManagedCodexProcess {
    ws_url: String,
    auth_token: RuntimeSecret,
    inner: Arc<StdManagedCodexInner>,
}

impl Drop for StdManagedCodexProcess {
    fn drop(&mut self) {
        if self.inner.torn_down.load(Ordering::SeqCst) {
            return;
        }
        // Offload blocking process-group reap onto a dedicated OS thread so Drop never stalls
        // Tokio runtime worker threads.
        let inner = Arc::clone(&self.inner);
        let fallback = Arc::clone(&self.inner);
        if std::thread::Builder::new()
            .name("dispatch-codex-reap".to_string())
            .spawn(move || inner.teardown_blocking())
            .is_err()
        {
            fallback.teardown_blocking();
        }
    }
}

impl ManagedCodexProcess for StdManagedCodexProcess {
    fn ws_url(&self) -> &str {
        &self.ws_url
    }

    fn auth_token(&self) -> Option<&RuntimeSecret> {
        Some(&self.auth_token)
    }

    fn is_alive(&self) -> bool {
        self.inner.is_alive()
    }

    fn terminate(&self) {
        self.inner.teardown_blocking();
    }
}

/// Production [`ManagedCodexTransport`] spawning
/// `codex app-server --listen ws://127.0.0.1:<port> --ws-auth capability-token --ws-token-sha256 <hex>`
/// inside its own Unix process group and waiting until the loopback port accepts connections.
#[derive(Debug, Default, Clone)]
pub struct StdManagedCodexTransport;

#[async_trait]
impl ManagedCodexTransport for StdManagedCodexTransport {
    async fn spawn(
        &self,
        config: &ManagedCodexConfig,
    ) -> Result<Box<dyn ManagedCodexProcess>, ChatProviderError> {
        let binary = config.binary.trim();
        if binary.is_empty() {
            return Err(ChatProviderError::Unavailable {
                reason: "codex binary path must not be empty".to_string(),
                retryable: false,
            });
        }

        let mut last_err = ChatProviderError::Unavailable {
            reason: "failed to spawn managed codex app-server".to_string(),
            retryable: true,
        };

        for attempt in 0..MAX_PORT_ALLOC_RETRIES {
            let (auth_token, token_sha256) = generate_capability_token_and_sha256()?;

            // Bind an ephemeral loopback port and release it right before spawning `codex app-server`.
            let listener = std::net::TcpListener::bind("127.0.0.1:0").map_err(|err| {
                ChatProviderError::Unavailable {
                    reason: format!(
                        "failed to allocate loopback port for managed codex app-server: {err}"
                    ),
                    retryable: true,
                }
            })?;
            let port = listener
                .local_addr()
                .map_err(|err| ChatProviderError::Unavailable {
                    reason: format!(
                        "failed to inspect loopback port for managed codex app-server: {err}"
                    ),
                    retryable: true,
                })?
                .port();
            drop(listener);

            let ws_url = format!("ws://127.0.0.1:{port}");
            let binary_owned = binary.to_string();
            let listen_arg = ws_url.clone();
            let sha_arg = token_sha256;
            let isolated_home = match config.isolated_home_dir.clone() {
                Some(path) if path.is_relative() => {
                    let cwd =
                        std::env::current_dir().map_err(|err| ChatProviderError::Unavailable {
                            reason: format!(
                                "failed to resolve working directory for managed codex home: {err}"
                            ),
                            retryable: false,
                        })?;
                    Some(cwd.join(path))
                }
                other => other,
            };
            let extra_env = config.extra_env.clone();
            let shutdown_grace = config.shutdown_grace;
            let stderr_buf: Arc<StdMutex<Vec<u8>>> = Arc::new(StdMutex::new(Vec::new()));
            let stderr_buf_spawn = Arc::clone(&stderr_buf);

            let mut startup_guard = tokio::task::spawn_blocking(
                move || -> Result<StartupTeardownGuard, ChatProviderError> {
                    let mut cmd = Command::new(&binary_owned);
                    cmd.args([
                        "app-server",
                        "--listen",
                        &listen_arg,
                        "--ws-auth",
                        "capability-token",
                        "--ws-token-sha256",
                        &sha_arg,
                    ])
                    .env_clear()
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::piped());

                    for key in SAFE_CODEX_INHERITED_ENV {
                        if *key == "PATH" {
                            if let Some(val) = sanitized_absolute_path_env() {
                                cmd.env(key, val);
                            }
                        } else if let Some(val) = std::env::var_os(key) {
                            cmd.env(key, val);
                        }
                    }
                    if let Some(ref home_dir) = isolated_home {
                        let xdg_config = home_dir.join("config");
                        let xdg_cache = home_dir.join("cache");
                        let codex_home = home_dir.join(".codex");
                        let tmp_dir = home_dir.join("tmp");
                        for dir in [home_dir, &xdg_config, &xdg_cache, &codex_home, &tmp_dir] {
                            ensure_persistent_restricted_dir(dir).map_err(|err| {
                                ChatProviderError::Unavailable {
                                    reason: format!(
                                        "failed preparing managed codex directory `{}`: {err}",
                                        dir.display()
                                    ),
                                    retryable: false,
                                }
                            })?;
                        }
                        cmd.env("HOME", home_dir);
                        cmd.env("XDG_CONFIG_HOME", &xdg_config);
                        cmd.env("XDG_CACHE_HOME", &xdg_cache);
                        cmd.env("CODEX_HOME", &codex_home);
                        cmd.env("TMPDIR", &tmp_dir);
                    } else {
                        for key in USER_HOME_CODEX_ENV {
                            if let Some(val) = std::env::var_os(key) {
                                cmd.env(key, val);
                            }
                        }
                    }
                    for (k, v) in &extra_env {
                        cmd.env(k, v);
                    }
                    if isolated_home.is_some() {
                        // Prevent host `/etc/gitconfig` and `~/.gitconfig` from injecting external
                        // helpers (`fsmonitor`, `pager`, `diff.external`, `textconv`, `gpg.program`)
                        // into read-only git commands executed by isolated managed harnesses, and
                        // neutralize `BASH_ENV` so non-interactive `bash -c` cannot source
                        // arbitrary scripts.
                        cmd.env("GIT_CONFIG_GLOBAL", "/dev/null");
                        cmd.env("GIT_CONFIG_SYSTEM", "/dev/null");
                        cmd.env("GIT_PAGER", "cat");
                        cmd.env("BASH_ENV", "/dev/null");
                    }

                    #[cfg(unix)]
                    {
                        use std::os::unix::process::CommandExt as _;
                        cmd.process_group(0);
                    }

                    let mut child = cmd.spawn().map_err(|err| {
                        let retryable = !matches!(
                            err.kind(),
                            std::io::ErrorKind::NotFound | std::io::ErrorKind::PermissionDenied
                        );
                        let redactor = Redactor::new();
                        let raw = format!(
                            "failed to spawn managed codex app-server `{binary_owned}`: {err}"
                        );
                        let safe = redactor
                            .redact_str(&raw)
                            .redacted_str()
                            .unwrap_or("failed to spawn managed codex app-server")
                            .to_string();
                        ChatProviderError::Unavailable {
                            reason: safe,
                            retryable,
                        }
                    })?;

                    // Drain stderr continuously in a background thread so the pipe never fills or
                    // deadlocks, retaining a bounded diagnostic snippet for startup error messages.
                    if let Some(mut stderr_pipe) = child.stderr.take() {
                        let buf_arc = Arc::clone(&stderr_buf_spawn);
                        let _ = std::thread::Builder::new()
                            .name("dispatch-codex-stderr".to_string())
                            .spawn(move || {
                                let mut chunk = [0u8; 1024];
                                while let Ok(n) = stderr_pipe.read(&mut chunk) {
                                    if n == 0 {
                                        break;
                                    }
                                    let mut guard =
                                        buf_arc.lock().unwrap_or_else(|e| e.into_inner());
                                    let rem = MAX_MANAGED_STDERR_BYTES.saturating_sub(guard.len());
                                    if rem > 0 {
                                        guard.extend_from_slice(&chunk[..n.min(rem)]);
                                    }
                                }
                            });
                    }

                    let pgid = child.id();
                    let inner = Arc::new(StdManagedCodexInner {
                        pgid,
                        shutdown_grace,
                        child: StdMutex::new(Some(child)),
                        leader_exited: AtomicBool::new(false),
                        torn_down: AtomicBool::new(false),
                    });
                    // Arm RAII teardown guard immediately inside `spawn_blocking` so cancelling or
                    // dropping the outer `spawn()` future before `.await` returns still tears down
                    // the spawned process group cleanly.
                    Ok(StartupTeardownGuard(Some(inner)))
                },
            )
            .await
            .map_err(|_| ChatProviderError::Unavailable {
                reason: "managed codex app-server spawn task panicked".to_string(),
                retryable: true,
            })??;

            // Wait until the loopback WebSocket listener accepts our capability token handshake
            // AND the child remains alive (preventing false readiness against stale/foreign listeners).
            let deadline = tokio::time::Instant::now() + config.startup_timeout;
            loop {
                if !startup_guard.inner().is_alive() {
                    let tear = startup_guard.disarm();
                    let _ = tokio::task::spawn_blocking(move || tear.teardown_blocking()).await;
                    let diag = read_redacted_stderr(&stderr_buf, &[auth_token.expose()]);
                    let reason = match diag {
                        Some(snippet) => format!(
                            "managed codex app-server exited before accepting connections: {snippet}"
                        ),
                        None => "managed codex app-server exited before accepting connections"
                            .to_string(),
                    };
                    last_err = ChatProviderError::Unavailable {
                        reason,
                        retryable: true,
                    };
                    break;
                }
                let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
                if !rem.is_zero()
                    && probe_managed_ws_ready(&ws_url, &auth_token, rem.min(Duration::from_secs(2)))
                        .await
                    && startup_guard.inner().is_alive()
                {
                    let live_inner = startup_guard.disarm();
                    return Ok(Box::new(StdManagedCodexProcess {
                        ws_url,
                        auth_token,
                        inner: live_inner,
                    }));
                }
                if tokio::time::Instant::now() >= deadline {
                    let tear = startup_guard.disarm();
                    let _ = tokio::task::spawn_blocking(move || tear.teardown_blocking()).await;
                    let diag = read_redacted_stderr(&stderr_buf, &[auth_token.expose()]);
                    let reason = match diag {
                        Some(snippet) => format!(
                            "timed out waiting for managed codex app-server to listen on loopback: {snippet}"
                        ),
                        None => {
                            "timed out waiting for managed codex app-server to listen on loopback"
                                .to_string()
                        }
                    };
                    return Err(ChatProviderError::Unavailable {
                        reason,
                        retryable: true,
                    });
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }

            if attempt + 1 < MAX_PORT_ALLOC_RETRIES {
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
            return Err(last_err);
        }

        Err(last_err)
    }
}

fn read_redacted_stderr(buf: &Arc<StdMutex<Vec<u8>>>, extra_secrets: &[&str]) -> Option<String> {
    let raw = {
        let guard = buf.lock().unwrap_or_else(|e| e.into_inner());
        if guard.is_empty() {
            return None;
        }
        String::from_utf8_lossy(&guard).into_owned()
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let scrubbed = redact_secrets(trimmed, extra_secrets);
    let redactor = Redactor::new();
    let safe = redactor
        .redact_str(&scrubbed)
        .redacted_str()
        .unwrap_or("")
        .chars()
        .take(400)
        .collect::<String>();
    if safe.is_empty() { None } else { Some(safe) }
}

async fn probe_managed_ws_ready(
    ws_url: &str,
    auth_token: &RuntimeSecret,
    budget: Duration,
) -> bool {
    let Ok(mut req) = ws_url.into_client_request() else {
        return false;
    };
    let Ok(mut hdr) = HeaderValue::from_str(&format!("Bearer {}", auth_token.expose())) else {
        return false;
    };
    hdr.set_sensitive(true);
    req.headers_mut().insert(AUTHORIZATION, hdr);

    let ws_cfg = WebSocketConfig::default();
    match tokio::time::timeout(budget, connect_async_with_config(req, Some(ws_cfg), false)).await {
        Ok(Ok((mut ws, _))) => {
            let _ = tokio::time::timeout(Duration::from_millis(250), ws.close(None)).await;
            true
        }
        _ => false,
    }
}

struct ActiveManagedInstance {
    process: Box<dyn ManagedCodexProcess>,
    provider: Arc<CodexChatProvider>,
    port: Option<u16>,
}

/// Supervises a single lazily spawned loopback `codex app-server` process and binds a
/// [`CodexChatProvider`] to its live WebSocket URL.
pub struct ManagedCodexSupervisor {
    config: ManagedCodexConfig,
    transport: Arc<dyn ManagedCodexTransport>,
    active: AsyncMutex<Option<ActiveManagedInstance>>,
    active_port: StdMutex<Option<u16>>,
    tracked_ports: Option<Arc<StdMutex<HashMap<u16, usize>>>>,
}

impl fmt::Debug for ManagedCodexSupervisor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ManagedCodexSupervisor")
            .field("binary", &self.config.binary)
            .field("startup_timeout", &self.config.startup_timeout)
            .finish()
    }
}

impl ManagedCodexSupervisor {
    /// Creates a new supervisor backed by [`StdManagedCodexTransport`].
    pub fn new(config: ManagedCodexConfig) -> Self {
        Self::with_transport(config, Arc::new(StdManagedCodexTransport))
    }

    /// Creates a new supervisor backed by a custom [`ManagedCodexTransport`] (for tests).
    pub fn with_transport(
        config: ManagedCodexConfig,
        transport: Arc<dyn ManagedCodexTransport>,
    ) -> Self {
        Self {
            config,
            transport,
            active: AsyncMutex::new(None),
            active_port: StdMutex::new(None),
            tracked_ports: None,
        }
    }

    /// Registers a shared refcounted port tracker updated whenever this supervisor starts or stops
    /// a managed loopback `codex app-server` process, allowing `external_ws` providers to
    /// dynamically exclude active managed Codex loopback ports at runtime.
    pub fn with_tracked_ports(mut self, tracked_ports: Arc<StdMutex<HashMap<u16, usize>>>) -> Self {
        self.tracked_ports = Some(tracked_ports);
        self
    }

    fn track_active_port(&self, next: Option<u16>) {
        *self.active_port.lock().unwrap_or_else(|e| e.into_inner()) = next;
        if let (Some(tracker), Some(new_port)) = (&self.tracked_ports, next) {
            let mut map = tracker.lock().unwrap_or_else(|e| e.into_inner());
            *map.entry(new_port).or_insert(0) += 1;
        }
    }

    fn release_tracked_port(
        tracked_ports: &Option<Arc<StdMutex<HashMap<u16, usize>>>>,
        port: Option<u16>,
    ) {
        if let (Some(tracker), Some(old_port)) = (tracked_ports, port) {
            let mut map = tracker.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(count) = map.get_mut(&old_port) {
                if *count <= 1 {
                    map.remove(&old_port);
                } else {
                    *count -= 1;
                }
            }
        }
    }

    /// Returns the configuration bound to this supervisor (for reuse comparison on hot-reload).
    pub fn config(&self) -> &ManagedCodexConfig {
        &self.config
    }

    /// Returns the currently bound loopback port if a managed server is active (non-blocking).
    pub fn current_port(&self) -> Option<u16> {
        *self.active_port.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Returns a live [`CodexChatProvider`] connected to the supervised loopback `codex app-server`,
    /// lazily spawning or restarting the managed process if needed.
    pub async fn ensure_provider(&self) -> Result<Arc<CodexChatProvider>, ChatProviderError> {
        let (provider, _, _) = self.ensure_provider_and_endpoint().await?;
        Ok(provider)
    }

    /// Ensures the managed loopback `codex app-server` is running and returns its WebSocket URL
    /// and optional per-process bearer auth token (used by live `model/list` discovery).
    pub async fn ensure_ws_endpoint(
        &self,
    ) -> Result<(String, Option<RuntimeSecret>), ChatProviderError> {
        let (_, ws_url, auth_token) = self.ensure_provider_and_endpoint().await?;
        Ok((ws_url, auth_token))
    }

    async fn ensure_provider_and_endpoint(
        &self,
    ) -> Result<(Arc<CodexChatProvider>, String, Option<RuntimeSecret>), ChatProviderError> {
        // Loop until `self.active` is empty (or live), reaping any dead instance outside the mutex
        // and releasing its tracked port inside the `spawn_blocking` closure so cancelling
        // `ensure_provider()` never leaks a tracked port.
        let mut guard = loop {
            let mut guard = self.active.lock().await;
            if let Some(ref inst) = *guard {
                if inst.process.is_alive() {
                    return Ok((
                        Arc::clone(&inst.provider),
                        inst.process.ws_url().to_string(),
                        inst.process.auth_token().cloned(),
                    ));
                }
                if let Some(dead) = guard.take() {
                    *self.active_port.lock().unwrap_or_else(|e| e.into_inner()) = None;
                    drop(guard);
                    let tracker = self.tracked_ports.clone();
                    let dead_port = dead.port;
                    let dead_proc = dead.process;
                    let _ = tokio::task::spawn_blocking(move || {
                        dead_proc.terminate();
                        Self::release_tracked_port(&tracker, dead_port);
                    })
                    .await;
                    continue;
                }
            }
            break guard;
        };

        let process = self.transport.spawn(&self.config).await?;
        let ws_url = process.ws_url().to_string();
        let auth_token = process.auth_token().cloned();
        let port = Url::parse(&ws_url).ok().and_then(|u| u.port());
        let mut cfg = CodexAdapterConfig::new(ws_url.clone())
            .with_mcp_bin(&self.config.mcp_bin)
            .with_isolated_home(self.config.isolated_home_dir.is_some());
        if let Some(ref token) = auth_token {
            cfg = cfg.with_auth_token(token.clone());
        }
        let provider = match CodexChatProvider::new(cfg) {
            Ok(p) => Arc::new(p),
            Err(err) => {
                drop(guard);
                let _ = tokio::task::spawn_blocking(move || process.terminate()).await;
                return Err(err);
            }
        };
        let cloned = Arc::clone(&provider);
        self.track_active_port(port);
        *guard = Some(ActiveManagedInstance {
            process,
            provider,
            port,
        });
        Ok((cloned, ws_url, auth_token))
    }

    /// Returns the currently active loopback WebSocket URL if a managed server is running.
    pub async fn current_ws_url(&self) -> Option<String> {
        let guard = self.active.lock().await;
        guard
            .as_ref()
            .filter(|inst| inst.process.is_alive())
            .map(|inst| inst.process.ws_url().to_string())
    }

    /// Returns the currently running [`CodexChatProvider`] without spawning a new process.
    pub async fn current_provider(&self) -> Option<Arc<CodexChatProvider>> {
        let guard = self.active.lock().await;
        guard
            .as_ref()
            .filter(|inst| inst.process.is_alive())
            .map(|inst| Arc::clone(&inst.provider))
    }

    /// Cleanly terminates any running managed `codex app-server` process group without holding
    /// the supervisor mutex during blocking teardown.
    pub async fn shutdown(&self) {
        let taken = {
            let mut guard = self.active.lock().await;
            *self.active_port.lock().unwrap_or_else(|e| e.into_inner()) = None;
            guard.take()
        };
        if let Some(inst) = taken {
            let port = inst.port;
            let tracker = self.tracked_ports.clone();
            let _ = tokio::task::spawn_blocking(move || {
                inst.process.terminate();
                Self::release_tracked_port(&tracker, port);
            })
            .await;
        }
    }
}

impl Drop for ManagedCodexSupervisor {
    fn drop(&mut self) {
        *self.active_port.lock().unwrap_or_else(|e| e.into_inner()) = None;
        if let Ok(mut guard) = self.active.try_lock()
            && let Some(inst) = guard.take()
        {
            let proc_handle = inst.process;
            let port = inst.port;
            let tracker = self.tracked_ports.clone();
            if std::thread::Builder::new()
                .name("dispatch-codex-sup-drop".to_string())
                .spawn(move || {
                    proc_handle.terminate();
                    Self::release_tracked_port(&tracker, port);
                })
                .is_err()
            {
                // Best-effort fallback if OS refuses thread spawn.
                Self::release_tracked_port(&self.tracked_ports, port);
            }
        }
    }
}

/// [`HarnessProvider`] implementation for Codex in `managed_local` mode.
///
/// Lazily launches and supervises a loopback-only `codex app-server` via
/// [`ManagedCodexSupervisor`] on the first turn and tears it down cleanly on drop or replacement.
#[derive(Debug)]
pub struct ManagedCodexChatProvider {
    supervisor: Arc<ManagedCodexSupervisor>,
    models: Vec<String>,
}

impl ManagedCodexChatProvider {
    pub fn new(supervisor: Arc<ManagedCodexSupervisor>) -> Self {
        Self {
            supervisor,
            models: vec![
                "gpt-5.3-codex".to_string(),
                "gpt-5.2-codex".to_string(),
                "o3".to_string(),
            ],
        }
    }

    pub fn supervisor(&self) -> &Arc<ManagedCodexSupervisor> {
        &self.supervisor
    }
}

#[async_trait]
impl HarnessProvider for ManagedCodexChatProvider {
    fn runtime_kind(&self) -> RuntimeKind {
        RuntimeKind::Codex
    }

    fn descriptor(&self) -> HarnessProviderDescriptor {
        HarnessProviderDescriptor {
            runtime_kind: RuntimeKind::Codex,
            provider_id: "codex-managed-local".to_string(),
            display_name: "Codex (Managed Local)".to_string(),
            configured: true,
            models: self.models.clone(),
            capabilities: HarnessCapabilities {
                supports_streaming: true,
                supports_session_resume: true,
                supports_mcp: true,
                supports_steer: true,
                supports_interrupt: true,
                supports_worktree_edits: true,
                supports_native_compact: true,
            },
        }
    }

    async fn run_turn(
        &self,
        req: ChatProviderTurnRequest,
        event_tx: mpsc::Sender<ChatTurnEvent>,
    ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
        let provider = self.supervisor.ensure_provider().await?;
        provider.run_turn(req, event_tx).await
    }

    async fn steer_turn(
        &self,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        guidance: &str,
    ) -> Result<(), ChatProviderError> {
        let Some(provider) = self.supervisor.current_provider().await else {
            return Err(ChatProviderError::TurnNotRunning);
        };
        provider.steer_turn(session_id, turn_id, guidance).await
    }

    async fn interrupt_turn(
        &self,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        reason: &str,
    ) -> Result<(), ChatProviderError> {
        let Some(provider) = self.supervisor.current_provider().await else {
            return Err(ChatProviderError::TurnNotRunning);
        };
        provider.interrupt_turn(session_id, turn_id, reason).await
    }

    async fn compact_session(
        &self,
        req: ChatSessionCompactRequest,
    ) -> Result<ChatSessionCompactOutput, ChatProviderError> {
        let provider = self.supervisor.ensure_provider().await?;
        provider.compact_session(req).await
    }

    async fn evict_session(&self, org_id: &OrgId, session_id: &ChatSessionId) {
        if let Some(provider) = self.supervisor.current_provider().await {
            provider.evict_session(org_id, session_id).await;
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::process::CommandExt as _;

    #[test]
    fn teardown_kills_surviving_sigterm_ignoring_descendant_after_leader_exits() {
        // Spawn a leader that forks a SIGTERM-ignoring descendant in the same process group and
        // immediately exits 0.
        let mut cmd = Command::new("/bin/sh");
        cmd.args([
            "-c",
            "(/bin/sh -c 'trap \"\" TERM; sleep 60' >/dev/null 2>&1 </dev/null &); exit 0",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .process_group(0);
        let child = cmd.spawn().expect("spawn test process group");
        let pgid = child.id();
        let inner = StdManagedCodexInner {
            pgid,
            shutdown_grace: Duration::from_millis(80),
            child: StdMutex::new(Some(child)),
            leader_exited: AtomicBool::new(false),
            torn_down: AtomicBool::new(false),
        };

        // Wait until the leader exits and `is_alive()` reaps it.
        let wait_deadline = Instant::now() + Duration::from_secs(2);
        while inner.is_alive() {
            assert!(
                Instant::now() < wait_deadline,
                "leader did not exit in time"
            );
            std::thread::sleep(Duration::from_millis(10));
        }

        // Descendant must still be alive in the PGID, so `torn_down` MUST remain false.
        assert_eq!(
            signal_process_group(pgid, "0"),
            Some(true),
            "surviving descendant should keep process group alive after leader exits"
        );
        assert!(
            !inner.torn_down.load(Ordering::SeqCst),
            "is_alive() must not mark torn_down while descendants remain in PGID"
        );

        // `teardown_blocking()` must escalate to SIGKILL on `-pgid` even though the leader was
        // already reaped.
        inner.teardown_blocking();
        assert!(inner.torn_down.load(Ordering::SeqCst));

        let kill_deadline = Instant::now() + Duration::from_secs(2);
        while signal_process_group(pgid, "0") != Some(false) {
            assert!(
                Instant::now() < kill_deadline,
                "surviving descendant in PGID {pgid} was not killed by teardown_blocking"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}
