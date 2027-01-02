//! ACP v1 stdio transport traits, isolated sandbox directory management, and production process runner.

use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::Value;
use tokio::sync::mpsc;

use crate::writing::config::AcpHarnessConfig;

use super::super::super::os_sandbox::AcpOsSandboxMode;
use super::super::super::{
    DEFAULT_MAX_RESPONSE_BYTES, ensure_persistent_restricted_dir, signal_process_group,
};
use super::super::normalization::sanitize_provider_text;
use super::super::sandbox::{AcpChatSandboxDir, resolve_acp_abs_path};
use super::super::types::ChatProviderError;

const ACP_CHAT_SAFE_INHERITED_ENV: &[&str] = &["PATH", "LANG", "LC_ALL", "TERM"];
const ACP_CHAT_OPT_IN_USER_HOME_ENV: &[&str] = &[
    "HOME",
    "USER",
    "XDG_CONFIG_HOME",
    "XDG_CACHE_HOME",
    "XDG_RUNTIME_DIR",
];
const ACP_CHAT_FORBIDDEN_EXTRA_ENV_EXACT: &[&str] = &["HOME", "TMPDIR", "USER"];
const ACP_CHAT_FORBIDDEN_EXTRA_ENV_PREFIXES: &[&str] = &["XDG_", "LD_", "DYLD_", "GIT_"];
const ACP_CHAT_FORBIDDEN_ENV_SUBSTRINGS: &[&str] = &[
    "TOKEN",
    "SECRET",
    "KEY",
    "PASS",
    "CREDENTIAL",
    "AUTH",
    "COOKIE",
    "DATABASE_URL",
    "LINEAR_",
    "GITHUB_",
    "OIDC_",
    "OBJECT_STORE_",
    "DISPATCH_WORKER_",
];
const ACP_CHAT_STDIN_QUEUE_CAP: usize = 32;
const ACP_CHAT_STDOUT_CHANNEL_CAP: usize = 128;
const ACP_CHAT_STDERR_DIAG_BYTES: usize = 4096;
const ACP_CHAT_TERM_GRACE: Duration = Duration::from_millis(150);
const ACP_CHAT_KILL_REAP_TIMEOUT: Duration = Duration::from_secs(2);
const ACP_CHAT_KILL_REAP_POLL: Duration = Duration::from_millis(20);

fn is_acp_chat_env_key_allowed(key: &str) -> bool {
    let upper = key.trim().to_ascii_uppercase();
    if upper.is_empty() || upper.contains('=') {
        return false;
    }
    if ACP_CHAT_FORBIDDEN_EXTRA_ENV_EXACT
        .iter()
        .any(|exact| upper == *exact)
    {
        return false;
    }
    if ACP_CHAT_FORBIDDEN_EXTRA_ENV_PREFIXES
        .iter()
        .any(|prefix| upper.starts_with(prefix))
    {
        return false;
    }
    !ACP_CHAT_FORBIDDEN_ENV_SUBSTRINGS
        .iter()
        .any(|forbidden| upper.contains(forbidden))
}

pub(super) fn signal_acp_process_group(pgid: u32, signal: &'static str) -> Option<bool> {
    signal_process_group(pgid, signal)
}

/// Bidirectional NDJSON JSON-RPC 2.0 connection to a live ACP v1 stdio agent process (or an
/// in-process mock transport in unit/integration tests).
#[async_trait]
pub trait AcpChatConnection: Send {
    /// Sends a single JSON-RPC 2.0 frame to the ACP agent without blocking executor threads.
    async fn send_frame(&mut self, frame: Value) -> Result<(), ChatProviderError>;

    /// Receives the next JSON-RPC 2.0 frame from the ACP agent, or `None` on stdout EOF.
    async fn recv_frame(&mut self) -> Result<Option<Value>, ChatProviderError>;

    /// Non-blockingly drains any stale queued frames left over from a prior turn before starting a
    /// new prompt on a reused live connection.
    fn drain_stale_frames(&mut self) {}

    /// Returns `true` when the underlying child process/transport is still alive and healthy.
    fn is_alive(&self) -> bool;

    /// Returns `true` when the underlying ACP subprocess is confined by an OS-level
    /// workspace-write sandbox (e.g. Linux Landlock LSM) enforced by the kernel for
    /// the entire process tree.
    fn os_sandbox_active(&self) -> bool {
        false
    }

    /// Idempotently shuts down and reaps the underlying process group (also guaranteed on Drop).
    async fn terminate(&mut self);
}

/// Pluggable transport factory spawning persistent [`AcpChatConnection`] instances for
/// [`AntigravityChatProvider`].
#[async_trait]
pub trait AcpChatTransport: Send + Sync {
    /// Spawns a new ACP v1 stdio connection rooted at `working_directory` (or a fresh ephemeral
    /// `0700` directory when `working_directory` is `None`), returning `(connection, resolved_cwd)`.
    /// When `isolate_git_config` is `true`, host Git configuration (`GIT_CONFIG_GLOBAL`,
    /// `GIT_CONFIG_SYSTEM`, `GIT_PAGER`) is neutralized for `/comms` read-only inspection safety.
    async fn connect(
        &self,
        working_directory: Option<&Path>,
        isolate_git_config: bool,
    ) -> Result<(Box<dyn AcpChatConnection>, PathBuf), ChatProviderError>;

    /// Spawns a new ACP v1 stdio connection with the requested [`AcpOsSandboxMode`].
    async fn connect_with_sandbox(
        &self,
        working_directory: Option<&Path>,
        isolate_git_config: bool,
        sandbox_mode: AcpOsSandboxMode,
    ) -> Result<(Box<dyn AcpChatConnection>, PathBuf), ChatProviderError> {
        let _ = sandbox_mode;
        self.connect(working_directory, isolate_git_config).await
    }
}

struct StdAcpProcessGuardInner {
    pgid: u32,
    child: StdMutex<Child>,
    stdin_tx: StdMutex<Option<std::sync::mpsc::SyncSender<String>>>,
    torn_down: AtomicBool,
    _sandbox: AcpChatSandboxDir,
}

impl StdAcpProcessGuardInner {
    fn is_alive(&self) -> bool {
        if self.torn_down.load(Ordering::SeqCst) {
            return false;
        }
        let mut child = self.child.lock().unwrap_or_else(|e| e.into_inner());
        matches!(child.try_wait(), Ok(None))
    }

    fn teardown_blocking(&self) {
        if self.torn_down.swap(true, Ordering::SeqCst) {
            return;
        }
        // Close stdin first so cooperative ACP servers exit cleanly on EOF.
        *self.stdin_tx.lock().unwrap_or_else(|e| e.into_inner()) = None;

        let check_gone = || -> bool {
            let mut child = self.child.lock().unwrap_or_else(|e| e.into_inner());
            let leader_reaped = matches!(child.try_wait(), Ok(Some(_)));
            #[cfg(unix)]
            let group_gone = signal_acp_process_group(self.pgid, "0") == Some(false);
            #[cfg(not(unix))]
            let group_gone = true;
            leader_reaped && group_gone
        };

        if check_gone() {
            return;
        }

        let _ = signal_acp_process_group(self.pgid, "TERM");
        let term_deadline = Instant::now() + ACP_CHAT_TERM_GRACE;
        while Instant::now() < term_deadline {
            if check_gone() {
                return;
            }
            std::thread::sleep(ACP_CHAT_KILL_REAP_POLL);
        }

        let _ = signal_acp_process_group(self.pgid, "KILL");
        {
            let mut child = self.child.lock().unwrap_or_else(|e| e.into_inner());
            let _ = child.kill();
        }
        let kill_deadline = Instant::now() + ACP_CHAT_KILL_REAP_TIMEOUT;
        while Instant::now() < kill_deadline {
            if check_gone() {
                return;
            }
            let _ = signal_acp_process_group(self.pgid, "KILL");
            std::thread::sleep(ACP_CHAT_KILL_REAP_POLL);
        }
        let mut child = self.child.lock().unwrap_or_else(|e| e.into_inner());
        let _ = child.try_wait();
    }
}

struct StdAcpProcessGuard {
    inner: Option<Arc<StdAcpProcessGuardInner>>,
}

impl Drop for StdAcpProcessGuard {
    fn drop(&mut self) {
        let Some(inner) = self.inner.take() else {
            return;
        };
        if inner.torn_down.load(Ordering::SeqCst) {
            return;
        }
        // Close stdin immediately without blocking, then offload the blocking process-group reap
        // and sandbox cleanup onto a dedicated OS thread so Drop never stalls Tokio worker threads.
        *inner.stdin_tx.lock().unwrap_or_else(|e| e.into_inner()) = None;
        let fallback_inner = Arc::clone(&inner);
        let spawned = std::thread::Builder::new()
            .name("dispatch-acp-chat-reap".to_string())
            .spawn(move || {
                inner.teardown_blocking();
            });
        if spawned.is_err() {
            // Fallback only if OS refuses to spawn a cleanup thread.
            fallback_inner.teardown_blocking();
        }
    }
}

struct StdAcpChatConnection {
    diagnostic_label: &'static str,
    guard: StdAcpProcessGuard,
    stdout_rx: mpsc::Receiver<Value>,
    stderr_tail: Arc<StdMutex<Vec<u8>>>,
    os_sandbox_active: bool,
}

impl StdAcpChatConnection {
    fn stderr_snippet(&self) -> String {
        let bytes = self
            .stderr_tail
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if bytes.is_empty() {
            return String::new();
        }
        let raw = String::from_utf8_lossy(&bytes);
        sanitize_provider_text(raw.trim(), &[])
            .chars()
            .take(256)
            .collect()
    }
}

#[async_trait]
impl AcpChatConnection for StdAcpChatConnection {
    async fn send_frame(&mut self, frame: Value) -> Result<(), ChatProviderError> {
        let Some(inner) = self.guard.inner.as_ref() else {
            return Err(ChatProviderError::Unavailable {
                reason: format!("{} ACP process already terminated", self.diagnostic_label),
                retryable: true,
            });
        };
        let serialized = frame.to_string();
        let guard = inner.stdin_tx.lock().unwrap_or_else(|e| e.into_inner());
        let Some(ref tx) = *guard else {
            return Err(ChatProviderError::Unavailable {
                reason: format!("{} ACP stdin is closed", self.diagnostic_label),
                retryable: true,
            });
        };
        match tx.try_send(serialized) {
            Ok(()) => Ok(()),
            Err(std::sync::mpsc::TrySendError::Full(_)) => Err(ChatProviderError::Unavailable {
                reason: format!("{} ACP stdin queue is full", self.diagnostic_label),
                retryable: true,
            }),
            Err(std::sync::mpsc::TrySendError::Disconnected(_)) => {
                Err(ChatProviderError::Unavailable {
                    reason: format!("{} ACP stdin writer disconnected", self.diagnostic_label),
                    retryable: true,
                })
            }
        }
    }

    async fn recv_frame(&mut self) -> Result<Option<Value>, ChatProviderError> {
        match self.stdout_rx.recv().await {
            Some(val) => Ok(Some(val)),
            None => {
                let snippet = self.stderr_snippet();
                if !snippet.is_empty() && !self.is_alive() {
                    tracing::debug!(
                        provider = self.diagnostic_label,
                        stderr = %snippet,
                        "ACP stdout closed with stderr"
                    );
                }
                Ok(None)
            }
        }
    }

    fn drain_stale_frames(&mut self) {
        while self.stdout_rx.try_recv().is_ok() {}
    }

    fn is_alive(&self) -> bool {
        self.guard.inner.as_ref().is_some_and(|i| i.is_alive())
    }

    fn os_sandbox_active(&self) -> bool {
        self.os_sandbox_active
    }

    async fn terminate(&mut self) {
        if let Some(inner) = self.guard.inner.as_ref().cloned() {
            let _ = tokio::task::spawn_blocking(move || inner.teardown_blocking()).await;
        }
    }
}

/// Production [`AcpChatTransport`] spawning an official ACP binary (`agy acp --stdio` or
/// `cursor-agent acp`) in an isolated process group with strict environment hygiene and RAII
/// cleanup.
#[derive(Debug, Clone)]
pub struct StdAcpChatTransport {
    config: AcpHarnessConfig,
    diagnostic_label: &'static str,
}

impl StdAcpChatTransport {
    pub fn new(config: AcpHarnessConfig) -> Self {
        Self::with_diagnostic_label(config, "antigravity")
    }

    pub fn with_diagnostic_label(config: AcpHarnessConfig, diagnostic_label: &'static str) -> Self {
        Self {
            config,
            diagnostic_label,
        }
    }
}

#[async_trait]
impl AcpChatTransport for StdAcpChatTransport {
    async fn connect(
        &self,
        working_directory: Option<&Path>,
        isolate_git_config: bool,
    ) -> Result<(Box<dyn AcpChatConnection>, PathBuf), ChatProviderError> {
        self.connect_with_sandbox(
            working_directory,
            isolate_git_config,
            AcpOsSandboxMode::WorkspaceWrite,
        )
        .await
    }

    async fn connect_with_sandbox(
        &self,
        working_directory: Option<&Path>,
        isolate_git_config: bool,
        sandbox_mode: AcpOsSandboxMode,
    ) -> Result<(Box<dyn AcpChatConnection>, PathBuf), ChatProviderError> {
        let config = self.config.clone();
        let diagnostic_label = self.diagnostic_label;
        let explicit_wd = working_directory.map(Path::to_path_buf);

        tokio::task::spawn_blocking(
            move || -> Result<(Box<dyn AcpChatConnection>, PathBuf), ChatProviderError> {
                let sandbox = AcpChatSandboxDir::create()?;
                // Resolve strictly from `explicit_wd` so PlanReadOnly and unbound sessions always
                // execute inside the fresh ephemeral `0700` sandbox directory even when
                // `AcpHarnessConfig.working_directory` is configured.
                let cwd_path = match explicit_wd.as_deref() {
                    Some(explicit) => resolve_acp_abs_path(explicit)?,
                    None => std::fs::canonicalize(&sandbox.work)
                        .unwrap_or_else(|_| sandbox.work.clone()),
                };

                let mut cmd = Command::new(&config.binary);
                cmd.args(&config.args)
                    .env_clear()
                    .current_dir(&cwd_path)
                    .stdin(Stdio::piped())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped());

                for allowed in ACP_CHAT_SAFE_INHERITED_ENV {
                    if *allowed == "PATH" {
                        if let Some(val) = super::super::super::sanitized_absolute_path_env() {
                            cmd.env(allowed, val);
                        }
                    } else if let Some(val) = std::env::var_os(allowed) {
                        cmd.env(allowed, val);
                    }
                }
                let mut isolated_home_abs: Option<PathBuf> = None;
                if config.inherit_user_home {
                    for allowed in ACP_CHAT_OPT_IN_USER_HOME_ENV {
                        if let Some(val) = std::env::var_os(allowed) {
                            cmd.env(allowed, val);
                        }
                    }
                    cmd.env("TMPDIR", &sandbox.tmp);
                } else if let Some(ref isolated_home) = config.isolated_home_dir {
                    let abs_home = resolve_acp_abs_path(isolated_home)?;
                    let iso_config = abs_home.join("config");
                    let iso_cache = abs_home.join("cache");
                    for dir in [&abs_home, &iso_config, &iso_cache] {
                        ensure_persistent_restricted_dir(dir).map_err(|err| {
                            ChatProviderError::Unavailable {
                                reason: format!(
                                    "failed preparing {diagnostic_label} isolated directory `{}`: {err}",
                                    dir.display()
                                ),
                                retryable: false,
                            }
                        })?;
                    }
                    cmd.env("HOME", &abs_home);
                    cmd.env("XDG_CONFIG_HOME", &iso_config);
                    cmd.env("XDG_CACHE_HOME", &iso_cache);
                    cmd.env("TMPDIR", &sandbox.tmp);
                    isolated_home_abs = Some(abs_home);
                } else {
                    cmd.env("HOME", &sandbox.home);
                    cmd.env("XDG_CONFIG_HOME", &sandbox.xdg_config);
                    cmd.env("XDG_CACHE_HOME", &sandbox.xdg_cache);
                    cmd.env("TMPDIR", &sandbox.tmp);
                }
                for extra_key in &config.extra_env_allowlist {
                    let trimmed = extra_key.trim();
                    if is_acp_chat_env_key_allowed(trimmed)
                        && let Some(val) = std::env::var_os(trimmed)
                    {
                        cmd.env(trimmed, val);
                    }
                }
                if isolate_git_config {
                    // Prevent host `/etc/gitconfig` and `~/.gitconfig` from injecting external
                    // helpers (`fsmonitor`, `pager`, `diff.external`, `textconv`, `gpg.program`)
                    // into read-only git commands executed by the ACP harness during `/comms`
                    // turns, and neutralize `BASH_ENV` so non-interactive `bash -c` cannot source
                    // arbitrary scripts, while keeping personal `/chat` git config intact.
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

                // Prepare kernel-enforced workspace-write confinement (Linux Landlock LSM) when
                // requested and not inheriting the user's real `$HOME`. Intentionally do NOT
                // grant write access to any external `.git` worktree pointer target read from an
                // untrusted `.git` file.
                #[cfg(target_os = "linux")]
                let prepared_landlock = if sandbox_mode == AcpOsSandboxMode::WorkspaceWrite
                    && !config.inherit_user_home
                {
                    let mut writable_dirs = vec![cwd_path.clone(), sandbox.tmp.clone()];
                    if let Some(ref abs_home) = isolated_home_abs {
                        writable_dirs.push(abs_home.clone());
                    } else {
                        writable_dirs.push(sandbox.home.clone());
                        writable_dirs.push(sandbox.xdg_config.clone());
                        writable_dirs.push(sandbox.xdg_cache.clone());
                    }
                    match super::super::super::os_sandbox::prepare_linux_landlock_workspace_sandbox(
                        &writable_dirs,
                    ) {
                        Ok(Some(prepared)) => {
                            let abi_version = prepared.abi_version();
                            prepared.apply_to_command(&mut cmd);
                            Some((prepared, abi_version))
                        }
                        Ok(None) => {
                            tracing::warn!(
                                provider = diagnostic_label,
                                "Linux Landlock LSM unavailable on running kernel; spawning ACP subprocess without OS sandbox (failing closed to static verifier)"
                            );
                            None
                        }
                        Err(err) => {
                            return Err(ChatProviderError::Unavailable {
                                reason: format!(
                                    "failed preparing {diagnostic_label} Linux Landlock workspace sandbox: {err}"
                                ),
                                retryable: false,
                            });
                        }
                    }
                } else {
                    None
                };

                #[cfg(not(target_os = "linux"))]
                let _ = (&sandbox_mode, &isolated_home_abs);

                let mut child = cmd.spawn().map_err(|err| {
                    let retryable = !matches!(
                        err.kind(),
                        std::io::ErrorKind::NotFound | std::io::ErrorKind::PermissionDenied
                    );
                    ChatProviderError::Unavailable {
                        reason: sanitize_provider_text(
                            &format!("failed to spawn ACP binary `{}`: {err}", config.binary),
                            &[],
                        ),
                        retryable,
                    }
                })?;

                #[cfg(target_os = "linux")]
                let os_sandbox_active = match prepared_landlock {
                    Some((prepared, abi_version)) => {
                        drop(prepared);
                        tracing::debug!(
                            provider = diagnostic_label,
                            abi_version,
                            cwd = %cwd_path.display(),
                            "applied Linux Landlock workspace sandbox to ACP subprocess"
                        );
                        true
                    }
                    None => false,
                };
                #[cfg(not(target_os = "linux"))]
                let os_sandbox_active = false;

                let pgid = child.id();
                let kill_unmanaged_child = |child: &mut Child, pgid: u32| {
                    let _ = signal_acp_process_group(pgid, "KILL");
                    let _ = child.kill();
                    let _ = child.wait();
                };

                let Some(stdin) = child.stdin.take() else {
                    kill_unmanaged_child(&mut child, pgid);
                    return Err(ChatProviderError::Unavailable {
                        reason: "ACP subprocess stdin pipe unavailable".to_string(),
                        retryable: true,
                    });
                };
                let Some(stdout) = child.stdout.take() else {
                    kill_unmanaged_child(&mut child, pgid);
                    return Err(ChatProviderError::Unavailable {
                        reason: "ACP subprocess stdout pipe unavailable".to_string(),
                        retryable: true,
                    });
                };
                let stderr_tail = Arc::new(StdMutex::new(Vec::new()));
                if let Some(mut stderr) = child.stderr.take() {
                    let tail = Arc::clone(&stderr_tail);
                    if let Err(err) = std::thread::Builder::new()
                        .name("dispatch-acp-chat-stderr".to_string())
                        .spawn(move || {
                            let mut scratch = [0u8; 2048];
                            while let Ok(n) = stderr.read(&mut scratch) {
                                if n == 0 {
                                    break;
                                }
                                let mut buf = tail.lock().unwrap_or_else(|e| e.into_inner());
                                let remaining =
                                    ACP_CHAT_STDERR_DIAG_BYTES.saturating_sub(buf.len());
                                if remaining > 0 {
                                    buf.extend_from_slice(&scratch[..n.min(remaining)]);
                                }
                            }
                        })
                    {
                        kill_unmanaged_child(&mut child, pgid);
                        return Err(ChatProviderError::Unavailable {
                            reason: format!("failed to spawn ACP stderr reader thread: {err}"),
                            retryable: true,
                        });
                    }
                }

                let (stdin_tx, stdin_rx) =
                    std::sync::mpsc::sync_channel::<String>(ACP_CHAT_STDIN_QUEUE_CAP);
                if let Err(err) = std::thread::Builder::new()
                    .name("dispatch-acp-chat-stdin".to_string())
                    .spawn(move || {
                        let mut stdin = stdin;
                        while let Ok(line) = stdin_rx.recv() {
                            if writeln!(stdin, "{line}").is_err() || stdin.flush().is_err() {
                                break;
                            }
                        }
                    })
                {
                    kill_unmanaged_child(&mut child, pgid);
                    return Err(ChatProviderError::Unavailable {
                        reason: format!("failed to spawn ACP stdin writer thread: {err}"),
                        retryable: true,
                    });
                }

                let (stdout_tx, stdout_rx) = mpsc::channel::<Value>(ACP_CHAT_STDOUT_CHANNEL_CAP);
                if let Err(err) = std::thread::Builder::new()
                    .name("dispatch-acp-chat-stdout".to_string())
                    .spawn(move || {
                        let mut reader = BufReader::with_capacity(4096, stdout);
                        let mut line_buf = Vec::with_capacity(1024);
                        let mut discarding_oversized = false;
                        loop {
                            let available = match reader.fill_buf() {
                                Ok([]) | Err(_) => break,
                                Ok(chunk) => chunk,
                            };
                            let consumed =
                                if let Some(nl_pos) = available.iter().position(|&b| b == b'\n') {
                                    let segment = &available[..nl_pos];
                                    if !discarding_oversized
                                        && line_buf.len().saturating_add(segment.len())
                                            <= DEFAULT_MAX_RESPONSE_BYTES
                                    {
                                        line_buf.extend_from_slice(segment);
                                        if let Ok(line) = std::str::from_utf8(&line_buf)
                                            && let Ok(parsed) =
                                                serde_json::from_str::<Value>(line.trim())
                                            && stdout_tx.blocking_send(parsed).is_err()
                                        {
                                            break;
                                        }
                                    }
                                    line_buf.clear();
                                    discarding_oversized = false;
                                    nl_pos + 1
                                } else {
                                    if !discarding_oversized {
                                        if line_buf.len().saturating_add(available.len())
                                            <= DEFAULT_MAX_RESPONSE_BYTES
                                        {
                                            line_buf.extend_from_slice(available);
                                        } else {
                                            line_buf.clear();
                                            discarding_oversized = true;
                                        }
                                    }
                                    available.len()
                                };
                            reader.consume(consumed);
                        }
                    })
                {
                    kill_unmanaged_child(&mut child, pgid);
                    return Err(ChatProviderError::Unavailable {
                        reason: format!("failed to spawn ACP stdout reader thread: {err}"),
                        retryable: true,
                    });
                }

                let guard = StdAcpProcessGuard {
                    inner: Some(Arc::new(StdAcpProcessGuardInner {
                        pgid,
                        child: StdMutex::new(child),
                        stdin_tx: StdMutex::new(Some(stdin_tx)),
                        torn_down: AtomicBool::new(false),
                        _sandbox: sandbox,
                    })),
                };
                let conn = StdAcpChatConnection {
                    diagnostic_label,
                    guard,
                    stdout_rx,
                    stderr_tail,
                    os_sandbox_active,
                };
                Ok((Box::new(conn), cwd_path))
            },
        )
        .await
        .map_err(|_| ChatProviderError::Unavailable {
            reason: format!("{diagnostic_label} ACP connect task panicked"),
            retryable: true,
        })?
    }
}
