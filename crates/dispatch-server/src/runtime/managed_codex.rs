//! Managed local `codex app-server` loopback supervisor and [`HarnessProvider`] wrapper.
//!
//! When Codex is configured in `managed_local` mode and authenticated via official `codex login`,
//! [`ManagedCodexSupervisor`] lazily spawns a loopback-only
//! `codex app-server --listen ws://127.0.0.1:<ephemeral_port>` in its own process group, waits
//! until the loopback port accepts TCP connections, connects [`CodexChatProvider`] to it, and
//! tears it down cleanly on config switch, disconnect, or [`Drop`].

use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use dispatch_core::{ChatSessionId, ChatTurnId, OrgId, RuntimeKind};
use tokio::net::TcpStream;
use tokio::sync::{Mutex as AsyncMutex, mpsc};

use crate::storage::Redactor;

use super::antigravity_transport::classify_kill_output;
use super::chat_provider::{
    ChatProviderError, ChatProviderTurnOutput, ChatProviderTurnRequest, ChatTurnEvent,
    CodexChatProvider, HarnessCapabilities, HarnessProvider, HarnessProviderDescriptor,
};
use super::codex::CodexAdapterConfig;

/// Default Codex CLI binary name.
pub const DEFAULT_CODEX_BINARY: &str = "codex";
/// Default startup wait budget for a managed `codex app-server` to begin listening on loopback.
pub const DEFAULT_CODEX_STARTUP_TIMEOUT: Duration = Duration::from_secs(10);
/// Default graceful termination window (`SIGTERM` -> `SIGKILL`) for managed `codex app-server`.
pub const DEFAULT_CODEX_SHUTDOWN_GRACE: Duration = Duration::from_millis(500);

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

#[cfg(unix)]
fn signal_process_group(pgid: u32, signal: &'static str) -> Option<bool> {
    let script = match signal {
        "0" => "kill -0 \"-$1\"",
        "TERM" => "kill -TERM \"-$1\"",
        "KILL" => "kill -KILL \"-$1\"",
        _ => return None,
    };
    let output = Command::new("/bin/sh")
        .arg("-c")
        .arg(script)
        .arg("_")
        .arg(pgid.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .output()
        .ok()?;
    let stderr = String::from_utf8_lossy(&output.stderr);
    classify_kill_output(output.status.code(), &stderr)
}

#[cfg(not(unix))]
fn signal_process_group(_pgid: u32, _signal: &'static str) -> Option<bool> {
    None
}

struct StdManagedCodexProcess {
    ws_url: String,
    pgid: u32,
    shutdown_grace: Duration,
    child: StdMutex<Child>,
    torn_down: AtomicBool,
}

impl StdManagedCodexProcess {
    fn teardown(&self) {
        if self.torn_down.swap(true, Ordering::SeqCst) {
            return;
        }
        let _ = signal_process_group(self.pgid, "TERM");
        let deadline = Instant::now() + self.shutdown_grace;
        while Instant::now() < deadline {
            let exited = {
                let mut child = self.child.lock().unwrap_or_else(|e| e.into_inner());
                matches!(child.try_wait(), Ok(Some(_)))
            };
            if exited && signal_process_group(self.pgid, "0") == Some(false) {
                return;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        let _ = signal_process_group(self.pgid, "KILL");
        {
            let mut child = self.child.lock().unwrap_or_else(|e| e.into_inner());
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl Drop for StdManagedCodexProcess {
    fn drop(&mut self) {
        self.teardown();
    }
}

impl ManagedCodexProcess for StdManagedCodexProcess {
    fn ws_url(&self) -> &str {
        &self.ws_url
    }

    fn is_alive(&self) -> bool {
        if self.torn_down.load(Ordering::SeqCst) {
            return false;
        }
        let mut child = self.child.lock().unwrap_or_else(|e| e.into_inner());
        matches!(child.try_wait(), Ok(None))
    }

    fn terminate(&self) {
        self.teardown();
    }
}

/// Production [`ManagedCodexTransport`] spawning `codex app-server --listen ws://127.0.0.1:<port>`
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
        let isolated_home = config.isolated_home_dir.clone();
        let extra_env = config.extra_env.clone();
        let shutdown_grace = config.shutdown_grace;

        let proc_handle = tokio::task::spawn_blocking(
            move || -> Result<StdManagedCodexProcess, ChatProviderError> {
                let mut cmd = Command::new(&binary_owned);
                cmd.args(["app-server", "--listen", &listen_arg])
                    .env_clear()
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null());

                for key in SAFE_CODEX_INHERITED_ENV {
                    if let Some(val) = std::env::var_os(key) {
                        cmd.env(key, val);
                    }
                }
                if let Some(ref home_dir) = isolated_home {
                    let xdg_config = home_dir.join("config");
                    let xdg_cache = home_dir.join("cache");
                    let _ = std::fs::create_dir_all(home_dir);
                    let _ = std::fs::create_dir_all(&xdg_config);
                    let _ = std::fs::create_dir_all(&xdg_cache);
                    #[cfg(unix)]
                    {
                        use std::os::unix::fs::PermissionsExt as _;
                        let mode = std::fs::Permissions::from_mode(0o700);
                        let _ = std::fs::set_permissions(home_dir, mode.clone());
                        let _ = std::fs::set_permissions(&xdg_config, mode.clone());
                        let _ = std::fs::set_permissions(&xdg_cache, mode);
                    }
                    cmd.env("HOME", home_dir);
                    cmd.env("XDG_CONFIG_HOME", &xdg_config);
                    cmd.env("XDG_CACHE_HOME", &xdg_cache);
                    cmd.env("CODEX_HOME", home_dir.join(".codex"));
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

                #[cfg(unix)]
                {
                    use std::os::unix::process::CommandExt as _;
                    cmd.process_group(0);
                }

                let child = cmd.spawn().map_err(|err| {
                    let retryable = !matches!(
                        err.kind(),
                        std::io::ErrorKind::NotFound | std::io::ErrorKind::PermissionDenied
                    );
                    let redactor = Redactor::new();
                    let raw =
                        format!("failed to spawn managed codex app-server `{binary_owned}`: {err}");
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

                let pgid = child.id();
                Ok(StdManagedCodexProcess {
                    ws_url,
                    pgid,
                    shutdown_grace,
                    child: StdMutex::new(child),
                    torn_down: AtomicBool::new(false),
                })
            },
        )
        .await
        .map_err(|_| ChatProviderError::Unavailable {
            reason: "managed codex app-server spawn task panicked".to_string(),
            retryable: true,
        })??;

        // Wait until loopback port accepts TCP connections (or child exits / times out).
        let addr = format!("127.0.0.1:{port}");
        let deadline = tokio::time::Instant::now() + config.startup_timeout;
        loop {
            if !proc_handle.is_alive() {
                proc_handle.teardown();
                return Err(ChatProviderError::Unavailable {
                    reason: "managed codex app-server exited before accepting connections"
                        .to_string(),
                    retryable: true,
                });
            }
            if TcpStream::connect(&addr).await.is_ok() {
                return Ok(Box::new(proc_handle));
            }
            if tokio::time::Instant::now() >= deadline {
                proc_handle.teardown();
                return Err(ChatProviderError::Unavailable {
                    reason: "timed out waiting for managed codex app-server to listen on loopback"
                        .to_string(),
                    retryable: true,
                });
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

struct ActiveManagedInstance {
    process: Box<dyn ManagedCodexProcess>,
    provider: Arc<CodexChatProvider>,
}

/// Supervises a single lazily spawned loopback `codex app-server` process and binds a
/// [`CodexChatProvider`] to its live WebSocket URL.
pub struct ManagedCodexSupervisor {
    config: ManagedCodexConfig,
    transport: Arc<dyn ManagedCodexTransport>,
    active: AsyncMutex<Option<ActiveManagedInstance>>,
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
        }
    }

    /// Returns a live [`CodexChatProvider`] connected to the supervised loopback `codex app-server`,
    /// lazily spawning or restarting the managed process if needed.
    pub async fn ensure_provider(&self) -> Result<Arc<CodexChatProvider>, ChatProviderError> {
        let mut guard = self.active.lock().await;
        if let Some(ref inst) = *guard {
            if inst.process.is_alive() {
                return Ok(Arc::clone(&inst.provider));
            }
            inst.process.terminate();
            *guard = None;
        }

        let process = self.transport.spawn(&self.config).await?;
        let ws_url = process.ws_url().to_string();
        let cfg = CodexAdapterConfig::new(ws_url).with_mcp_bin(&self.config.mcp_bin);
        let provider = match CodexChatProvider::new(cfg) {
            Ok(p) => Arc::new(p),
            Err(err) => {
                process.terminate();
                return Err(err);
            }
        };
        let cloned = Arc::clone(&provider);
        *guard = Some(ActiveManagedInstance { process, provider });
        Ok(cloned)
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

    /// Cleanly terminates any running managed `codex app-server` process group.
    pub async fn shutdown(&self) {
        let taken = {
            let mut guard = self.active.lock().await;
            guard.take()
        };
        if let Some(inst) = taken {
            let _ = tokio::task::spawn_blocking(move || {
                inst.process.terminate();
            })
            .await;
        }
    }
}

impl Drop for ManagedCodexSupervisor {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.active.try_lock()
            && let Some(inst) = guard.take()
        {
            inst.process.terminate();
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

    async fn evict_session(&self, org_id: &OrgId, session_id: &ChatSessionId) {
        if let Some(provider) = self.supervisor.current_provider().await {
            provider.evict_session(org_id, session_id).await;
        }
    }
}
