//! Official CLI browser-OAuth login session manager and status/logout transport for Dispatch
//! runtime providers (`codex`, `agy`, `cursor-agent`).
//!
//! Strictly invokes official CLI login/status/logout subcommands:
//! - Codex: `codex login --device-auth`, `codex login status`, `codex logout`
//! - Antigravity: `agy login --no-browser`, `agy login --status`, `agy logout`
//! - Cursor: `NO_OPEN_BROWSER=1 cursor-agent login`, `cursor-agent status --format json`,
//!   `cursor-agent logout`
//!
//! Enforces strict security & lifecycle hygiene:
//! - At most 1 active auth session per `(org_id, runtime_kind)`
//! - Bounded TTL (default 5 minutes) with automatic process-group teardown (`SIGTERM` -> `SIGKILL`)
//! - Captures & exposes ONLY official per-provider `https://` sign-in URLs and optional device
//!   codes; redacts all diagnostic output via [`Redactor`] and NEVER logs or echoes submitted
//!   authorization codes.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dispatch_core::{OrgId, RuntimeKind};
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;
use tokio::sync::{mpsc, oneshot};
use url::Url;
use utoipa::ToSchema;

use crate::auth::SecretToken;
use crate::auth::crypto::generate_public_id;
use crate::storage::Redactor;

use super::{
    ensure_persistent_restricted_dir, process_group_is_empty, sanitized_absolute_path_env,
    signal_process_group,
};

/// Default bounded TTL for an active browser-OAuth CLI login session (5 minutes).
pub const DEFAULT_AUTH_SESSION_TTL: Duration = Duration::from_secs(300);
/// Default timeout for non-interactive status / logout CLI probes.
pub const DEFAULT_CLI_PROBE_TIMEOUT: Duration = Duration::from_secs(15);
/// Maximum accepted length of a user-pasted OAuth authorization code.
pub const MAX_AUTH_CODE_BYTES: usize = 2048;
/// Maximum captured diagnostic bytes per CLI probe output stream.
const MAX_CLI_CAPTURE_BYTES: usize = 32 * 1024;
/// Hard per-line capture cap (16 KiB) for streaming CLI login stdout/stderr lines.
const MAX_AUTH_STREAM_LINE_BYTES: usize = 16 * 1024;
/// Grace window between `SIGTERM` and `SIGKILL` when cancelling an auth session.
const AUTH_KILL_GRACE: Duration = Duration::from_millis(300);

const SAFE_CLI_INHERITED_ENV: &[&str] = &[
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

const USER_HOME_CLI_ENV: &[&str] = &[
    "HOME",
    "XDG_CONFIG_HOME",
    "XDG_CACHE_HOME",
    "XDG_DATA_HOME",
    "XDG_STATE_HOME",
    "CODEX_HOME",
    "TMPDIR",
];

/// Lifecycle state of an active or recently finished browser-OAuth CLI login session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum ProviderAuthSessionState {
    Starting,
    AwaitingBrowser,
    AwaitingCode,
    Completed,
    Failed,
    Cancelled,
}

impl ProviderAuthSessionState {
    pub const fn is_active(self) -> bool {
        matches!(
            self,
            Self::Starting | Self::AwaitingBrowser | Self::AwaitingCode
        )
    }
}

/// Public secret-free snapshot of a provider browser-OAuth login session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ProviderAuthSessionSnapshot {
    pub session_id: String,
    pub runtime_kind: RuntimeKind,
    pub status: ProviderAuthSessionState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auth_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub device_code: Option<String>,
    pub needs_code_input: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub started_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

/// Non-interactive CLI command specification (for status probes and official logout).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CliCommandSpec {
    pub runtime_kind: RuntimeKind,
    pub binary: String,
    pub args: Vec<String>,
    pub isolated_home_dir: Option<PathBuf>,
    pub extra_env: BTreeMap<String, String>,
    pub timeout: Duration,
}

/// Interactive browser-OAuth CLI login specification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CliLoginSpec {
    pub runtime_kind: RuntimeKind,
    pub binary: String,
    pub args: Vec<String>,
    pub isolated_home_dir: Option<PathBuf>,
    pub extra_env: BTreeMap<String, String>,
    pub needs_code_input: bool,
}

/// Bounded captured output from a non-interactive CLI probe or logout invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CliCommandOutput {
    pub exit_code: Option<i32>,
    pub stdout: String,
    pub stderr: String,
}

impl CliCommandOutput {
    pub fn success(&self) -> bool {
        self.exit_code == Some(0)
    }
}

/// Errors produced by [`ProviderCliTransport`] or [`ProviderAuthManager`].
#[derive(Debug, Error)]
pub enum ProviderAuthError {
    #[error("CLI binary `{0}` was not found")]
    BinaryNotFound(String),
    #[error("an authentication session is already in progress for this provider")]
    SessionAlreadyActive,
    #[error("no active authentication session exists for this provider")]
    NoActiveSession,
    #[error("this provider sign-in flow does not accept pasted authorization codes")]
    CodeInputNotSupported,
    #[error("invalid authorization code: {0}")]
    InvalidCode(&'static str),
    #[error("CLI command failed: {0}")]
    CommandFailed(String),
}

/// Live handle to an interactive browser-OAuth CLI subprocess.
pub trait ProviderAuthProcess: Send {
    /// Writes a single line (e.g., user-pasted OAuth authorization code) to child stdin without
    /// logging the secret.
    fn write_stdin_secret(&mut self, secret: &SecretToken) -> Result<(), ProviderAuthError>;

    /// Takes the bounded line stream emitting combined stdout/stderr lines from the login CLI.
    fn take_output_rx(&mut self) -> Option<mpsc::Receiver<String>>;

    /// Takes the oneshot completion receiver resolving to `Ok(exit_code)` when the child exits.
    fn take_exit_rx(&mut self) -> Option<oneshot::Receiver<Option<i32>>>;

    /// Returns a thread-safe handle that can terminate the child's process group cleanly.
    fn killer(&self) -> Arc<dyn ProviderAuthKiller>;
}

/// Thread-safe handle to terminate a spawned auth login process group cleanly.
pub trait ProviderAuthKiller: Send + Sync {
    fn terminate(&self);
}

/// Pluggable CLI transport trait enabling deterministic mock tests for binary checks, status
/// probes, logout, and streaming OAuth login sessions.
#[async_trait]
pub trait ProviderCliTransport: Send + Sync {
    /// Checks whether `binary` resolves to an existing executable on the host.
    fn binary_exists(&self, binary: &str) -> bool;

    /// Runs a short-lived non-interactive CLI command (`status` or `logout`) with bounded capture.
    async fn run_command(
        &self,
        spec: CliCommandSpec,
    ) -> Result<CliCommandOutput, ProviderAuthError>;

    /// Spawns an interactive browser-OAuth CLI login process.
    async fn spawn_login(
        &self,
        spec: CliLoginSpec,
    ) -> Result<Box<dyn ProviderAuthProcess>, ProviderAuthError>;
}

fn configure_cli_env(
    cmd: &mut Command,
    runtime_kind: RuntimeKind,
    isolated_home_dir: Option<&Path>,
    extra_env: &BTreeMap<String, String>,
) -> Result<(), ProviderAuthError> {
    cmd.env_clear();
    for key in SAFE_CLI_INHERITED_ENV {
        if *key == "PATH" {
            if let Some(val) = sanitized_absolute_path_env() {
                cmd.env(key, val);
            }
        } else if let Some(val) = std::env::var_os(key) {
            cmd.env(key, val);
        }
    }
    if let Some(home_dir) = isolated_home_dir {
        let resolved_home = if home_dir.is_relative() {
            let cwd = std::env::current_dir().map_err(|err| {
                ProviderAuthError::CommandFailed(format!(
                    "failed resolving working directory for isolated provider home: {err}"
                ))
            })?;
            cwd.join(home_dir)
        } else {
            home_dir.to_path_buf()
        };
        let xdg_config = resolved_home.join("config");
        let xdg_cache = resolved_home.join("cache");
        let tmp_dir = resolved_home.join("tmp");
        for dir in [&resolved_home, &xdg_config, &xdg_cache, &tmp_dir] {
            ensure_persistent_restricted_dir(dir).map_err(|err| {
                ProviderAuthError::CommandFailed(format!(
                    "failed preparing isolated provider directory `{}`: {err}",
                    dir.display()
                ))
            })?;
        }
        cmd.env("HOME", &resolved_home);
        cmd.env("XDG_CONFIG_HOME", &xdg_config);
        cmd.env("XDG_CACHE_HOME", &xdg_cache);
        cmd.env("TMPDIR", &tmp_dir);
        if runtime_kind == RuntimeKind::Codex {
            let codex_home = resolved_home.join(".codex");
            ensure_persistent_restricted_dir(&codex_home).map_err(|err| {
                ProviderAuthError::CommandFailed(format!(
                    "failed preparing isolated CODEX_HOME directory `{}`: {err}",
                    codex_home.display()
                ))
            })?;
            cmd.env("CODEX_HOME", &codex_home);
        }
    } else {
        for key in USER_HOME_CLI_ENV {
            if let Some(val) = std::env::var_os(key) {
                cmd.env(key, val);
            }
        }
    }
    for (k, v) in extra_env {
        cmd.env(k, v);
    }
    Ok(())
}

fn is_executable_file(path: &Path) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        meta.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

/// Checks whether `binary` exists on `PATH` (or as a direct executable path).
pub fn resolve_binary_exists(binary: &str) -> bool {
    let trimmed = binary.trim();
    if trimmed.is_empty() || trimmed.contains('\0') {
        return false;
    }
    let path = Path::new(trimmed);
    if path.components().count() > 1 || path.is_absolute() {
        return is_executable_file(path);
    }
    let Some(path_env) = std::env::var_os("PATH") else {
        return false;
    };
    for dir in std::env::split_paths(&path_env) {
        if dir.as_os_str().is_empty() || !dir.is_absolute() {
            continue;
        }
        if is_executable_file(&dir.join(trimmed)) {
            return true;
        }
    }
    false
}

struct StdAuthKillerInner {
    pgid: u32,
    grace: Duration,
    child: Arc<StdMutex<Option<Child>>>,
    leader_exited: AtomicBool,
    terminated: AtomicBool,
}

impl StdAuthKillerInner {
    fn terminate_blocking(&self) {
        if self.terminated.swap(true, Ordering::SeqCst) {
            return;
        }
        // Hold the child lock across `try_wait()` and `SIGTERM` so the wait thread cannot reap the
        // leader concurrently before we signal its PGID. Even if the leader has already exited,
        // check whether descendants remain alive in the process group before returning.
        {
            let mut guard = self.child.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(ref mut ch) = *guard
                && matches!(ch.try_wait(), Ok(Some(_)))
            {
                *guard = None;
                self.leader_exited.store(true, Ordering::SeqCst);
            }
            if guard.is_none() && process_group_is_empty(self.pgid) {
                return;
            }
            let _ = signal_process_group(self.pgid, "TERM");
        }

        let deadline = Instant::now() + self.grace;
        while Instant::now() < deadline {
            let done = {
                let mut guard = self.child.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(ref mut ch) = *guard
                    && matches!(ch.try_wait(), Ok(Some(_)))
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

struct StdAuthKiller {
    inner: Arc<StdAuthKillerInner>,
}

impl ProviderAuthKiller for StdAuthKiller {
    fn terminate(&self) {
        self.inner.terminate_blocking();
    }
}

impl Drop for StdAuthKiller {
    fn drop(&mut self) {
        if self.inner.terminated.load(Ordering::SeqCst) {
            return;
        }
        // Non-blocking OS-thread safety net if the killer is dropped while the child is still live.
        let inner = Arc::clone(&self.inner);
        let _ = std::thread::Builder::new()
            .name("dispatch-auth-killer-reap".to_string())
            .spawn(move || inner.terminate_blocking());
    }
}

struct StdProviderAuthProcess {
    stdin_tx: Option<std::sync::mpsc::SyncSender<SecretToken>>,
    output_rx: Option<mpsc::Receiver<String>>,
    exit_rx: Option<oneshot::Receiver<Option<i32>>>,
    killer: Arc<StdAuthKiller>,
}

impl ProviderAuthProcess for StdProviderAuthProcess {
    fn write_stdin_secret(&mut self, secret: &SecretToken) -> Result<(), ProviderAuthError> {
        let Some(ref tx) = self.stdin_tx else {
            return Err(ProviderAuthError::CommandFailed(
                "login process stdin is closed".to_string(),
            ));
        };
        tx.try_send(secret.clone()).map_err(|_| {
            ProviderAuthError::CommandFailed(
                "login process stdin is no longer accepting input".to_string(),
            )
        })
    }

    fn take_output_rx(&mut self) -> Option<mpsc::Receiver<String>> {
        self.output_rx.take()
    }

    fn take_exit_rx(&mut self) -> Option<oneshot::Receiver<Option<i32>>> {
        self.exit_rx.take()
    }

    fn killer(&self) -> Arc<dyn ProviderAuthKiller> {
        Arc::clone(&self.killer) as Arc<dyn ProviderAuthKiller>
    }
}

/// Production [`ProviderCliTransport`] invoking official provider CLI binaries in isolated
/// process groups with strict env hygiene.
#[derive(Debug, Default, Clone)]
pub struct StdProviderCliTransport;

#[async_trait]
impl ProviderCliTransport for StdProviderCliTransport {
    fn binary_exists(&self, binary: &str) -> bool {
        resolve_binary_exists(binary)
    }

    async fn run_command(
        &self,
        spec: CliCommandSpec,
    ) -> Result<CliCommandOutput, ProviderAuthError> {
        let binary = spec.binary.trim().to_string();
        if binary.is_empty() {
            return Err(ProviderAuthError::BinaryNotFound(binary));
        }
        let timeout_dur = spec.timeout.max(Duration::from_millis(100));

        tokio::task::spawn_blocking(move || -> Result<CliCommandOutput, ProviderAuthError> {
            let mut cmd = Command::new(&binary);
            cmd.args(&spec.args)
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());
            configure_cli_env(
                &mut cmd,
                spec.runtime_kind,
                spec.isolated_home_dir.as_deref(),
                &spec.extra_env,
            )?;
            #[cfg(unix)]
            {
                use std::os::unix::process::CommandExt as _;
                cmd.process_group(0);
            }

            let mut child = cmd.spawn().map_err(|err| {
                if err.kind() == std::io::ErrorKind::NotFound {
                    ProviderAuthError::BinaryNotFound(binary.clone())
                } else {
                    ProviderAuthError::CommandFailed(format!("failed to spawn `{binary}`: {err}"))
                }
            })?;

            let pgid = child.id();
            let stdout_handle = child.stdout.take().map(|mut pipe| {
                std::thread::spawn(move || {
                    let mut buf = Vec::new();
                    let mut chunk = [0u8; 2048];
                    while let Ok(n) = pipe.read(&mut chunk) {
                        if n == 0 {
                            break;
                        }
                        let rem = MAX_CLI_CAPTURE_BYTES.saturating_sub(buf.len());
                        if rem > 0 {
                            buf.extend_from_slice(&chunk[..n.min(rem)]);
                        }
                    }
                    String::from_utf8_lossy(&buf).into_owned()
                })
            });
            let stderr_handle = child.stderr.take().map(|mut pipe| {
                std::thread::spawn(move || {
                    let mut buf = Vec::new();
                    let mut chunk = [0u8; 2048];
                    while let Ok(n) = pipe.read(&mut chunk) {
                        if n == 0 {
                            break;
                        }
                        let rem = MAX_CLI_CAPTURE_BYTES.saturating_sub(buf.len());
                        if rem > 0 {
                            buf.extend_from_slice(&chunk[..n.min(rem)]);
                        }
                    }
                    String::from_utf8_lossy(&buf).into_owned()
                })
            });

            let deadline = Instant::now() + timeout_dur;
            let status = loop {
                match child.try_wait() {
                    Ok(Some(st)) => break Some(st),
                    Ok(None) => {
                        if Instant::now() >= deadline {
                            let _ = signal_process_group(pgid, "TERM");
                            std::thread::sleep(Duration::from_millis(100));
                            let _ = signal_process_group(pgid, "KILL");
                            let _ = child.kill();
                            let _ = child.wait();
                            break None;
                        }
                        std::thread::sleep(Duration::from_millis(25));
                    }
                    Err(_) => {
                        let _ = signal_process_group(pgid, "KILL");
                        let _ = child.kill();
                        let _ = child.wait();
                        break None;
                    }
                }
            };

            let stdout = stdout_handle
                .and_then(|h| h.join().ok())
                .unwrap_or_default();
            let stderr = stderr_handle
                .and_then(|h| h.join().ok())
                .unwrap_or_default();
            let Some(st) = status else {
                return Err(ProviderAuthError::CommandFailed(format!(
                    "`{binary}` probe timed out"
                )));
            };
            Ok(CliCommandOutput {
                exit_code: st.code(),
                stdout,
                stderr,
            })
        })
        .await
        .map_err(|_| ProviderAuthError::CommandFailed("CLI probe task panicked".to_string()))?
    }

    async fn spawn_login(
        &self,
        spec: CliLoginSpec,
    ) -> Result<Box<dyn ProviderAuthProcess>, ProviderAuthError> {
        let binary = spec.binary.trim().to_string();
        if binary.is_empty() {
            return Err(ProviderAuthError::BinaryNotFound(binary));
        }
        tokio::task::spawn_blocking(
            move || -> Result<Box<dyn ProviderAuthProcess>, ProviderAuthError> {
                let mut cmd = Command::new(&binary);
                cmd.args(&spec.args)
                    .stdin(Stdio::piped())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped());
                configure_cli_env(
                    &mut cmd,
                    spec.runtime_kind,
                    spec.isolated_home_dir.as_deref(),
                    &spec.extra_env,
                )?;
                #[cfg(unix)]
                {
                    use std::os::unix::process::CommandExt as _;
                    cmd.process_group(0);
                }

                let mut child = cmd.spawn().map_err(|err| {
                    if err.kind() == std::io::ErrorKind::NotFound {
                        ProviderAuthError::BinaryNotFound(binary.clone())
                    } else {
                        ProviderAuthError::CommandFailed(format!(
                            "failed to spawn `{binary}` login: {err}"
                        ))
                    }
                })?;

                let pgid = child.id();
                let kill_and_reap = |child: &mut Child, pgid: u32| {
                    let _ = signal_process_group(pgid, "KILL");
                    let _ = child.kill();
                    let _ = child.wait();
                };

                let stdin = child.stdin.take();
                let stdout = child.stdout.take();
                let stderr = child.stderr.take();

                let (stdin_tx, stdin_rx) = std::sync::mpsc::sync_channel::<SecretToken>(4);
                if let Some(mut stdin_pipe) = stdin
                    && let Err(err) = std::thread::Builder::new()
                        .name("dispatch-provider-auth-stdin".to_string())
                        .spawn(move || {
                            while let Ok(secret) = stdin_rx.recv() {
                                if writeln!(stdin_pipe, "{}", secret.expose()).is_err()
                                    || stdin_pipe.flush().is_err()
                                {
                                    break;
                                }
                            }
                        })
                {
                    kill_and_reap(&mut child, pgid);
                    return Err(ProviderAuthError::CommandFailed(format!(
                        "failed spawning auth stdin thread: {err}"
                    )));
                }

                let (output_tx, output_rx) = mpsc::channel::<String>(64);
                if let Some(out) = stdout {
                    let tx = output_tx.clone();
                    if let Err(err) = std::thread::Builder::new()
                        .name("dispatch-provider-auth-stdout".to_string())
                        .spawn(move || pump_bounded_lines(out, tx))
                    {
                        kill_and_reap(&mut child, pgid);
                        return Err(ProviderAuthError::CommandFailed(format!(
                            "failed spawning auth stdout thread: {err}"
                        )));
                    }
                }
                if let Some(err_pipe) = stderr {
                    let tx = output_tx;
                    if let Err(err) = std::thread::Builder::new()
                        .name("dispatch-provider-auth-stderr".to_string())
                        .spawn(move || pump_bounded_lines(err_pipe, tx))
                    {
                        kill_and_reap(&mut child, pgid);
                        return Err(ProviderAuthError::CommandFailed(format!(
                            "failed spawning auth stderr thread: {err}"
                        )));
                    }
                }

                let child_arc = Arc::new(StdMutex::new(Some(child)));
                let killer_inner = Arc::new(StdAuthKillerInner {
                    pgid,
                    grace: AUTH_KILL_GRACE,
                    child: Arc::clone(&child_arc),
                    leader_exited: AtomicBool::new(false),
                    terminated: AtomicBool::new(false),
                });
                let killer = Arc::new(StdAuthKiller {
                    inner: Arc::clone(&killer_inner),
                });

                let (exit_tx, exit_rx) = oneshot::channel::<Option<i32>>();
                let wait_child = Arc::clone(&child_arc);
                let wait_killer = Arc::clone(&killer_inner);
                if let Err(err) = std::thread::Builder::new()
                    .name("dispatch-provider-auth-wait".to_string())
                    .spawn(move || {
                        loop {
                            let status = {
                                let mut guard =
                                    wait_child.lock().unwrap_or_else(|e| e.into_inner());
                                match guard.as_mut() {
                                    Some(ch) => match ch.try_wait() {
                                        Ok(Some(st)) => {
                                            // Clear child handle and mark leader exited immediately
                                            // under the lock; only mark `terminated` if the entire
                                            // PGID is already empty so surviving descendants are
                                            // still torn down by `terminate_blocking`.
                                            *guard = None;
                                            wait_killer.leader_exited.store(true, Ordering::SeqCst);
                                            if process_group_is_empty(wait_killer.pgid) {
                                                wait_killer
                                                    .terminated
                                                    .store(true, Ordering::SeqCst);
                                            }
                                            Some(Ok(Some(st)))
                                        }
                                        Ok(None) => Some(Ok(None)),
                                        Err(e) => {
                                            *guard = None;
                                            wait_killer.leader_exited.store(true, Ordering::SeqCst);
                                            if process_group_is_empty(wait_killer.pgid) {
                                                wait_killer
                                                    .terminated
                                                    .store(true, Ordering::SeqCst);
                                            }
                                            Some(Err(e))
                                        }
                                    },
                                    None => None,
                                }
                            };
                            match status {
                                None => {
                                    let _ = exit_tx.send(None);
                                    return;
                                }
                                Some(Ok(Some(st))) => {
                                    let _ = exit_tx.send(st.code());
                                    return;
                                }
                                Some(Ok(None)) => {
                                    // Do NOT prematurely call `ch.kill()` while `terminate_blocking`
                                    // is in its `SIGTERM` grace window; keep polling until the
                                    // child exits or `terminate_blocking` reaps and clears `guard`.
                                    std::thread::sleep(Duration::from_millis(40));
                                }
                                Some(Err(_)) => {
                                    let _ = exit_tx.send(None);
                                    return;
                                }
                            }
                        }
                    })
                {
                    killer_inner.terminate_blocking();
                    return Err(ProviderAuthError::CommandFailed(format!(
                        "failed spawning auth wait thread: {err}"
                    )));
                }

                Ok(Box::new(StdProviderAuthProcess {
                    stdin_tx: Some(stdin_tx),
                    output_rx: Some(output_rx),
                    exit_rx: Some(exit_rx),
                    killer,
                }))
            },
        )
        .await
        .map_err(|_| ProviderAuthError::CommandFailed("login spawn task panicked".to_string()))?
    }
}

/// Bounded line reader splitting on `\n` or `\r`, capping every line at [`MAX_AUTH_STREAM_LINE_BYTES`]
/// and discarding oversized remainders until the next delimiter so a runaway CLI can never OOM.
fn pump_bounded_lines<R: std::io::Read>(reader: R, tx: mpsc::Sender<String>) {
    let mut buf_reader = BufReader::with_capacity(4096, reader);
    let mut line_buf = Vec::with_capacity(512);
    let mut discarding = false;

    loop {
        let available = match buf_reader.fill_buf() {
            Ok([]) | Err(_) => {
                if !discarding && !line_buf.is_empty() {
                    let trimmed = String::from_utf8_lossy(&line_buf).trim().to_string();
                    if !trimmed.is_empty() {
                        let _ = tx.blocking_send(trimmed);
                    }
                }
                break;
            }
            Ok(chunk) => chunk,
        };

        let consumed = if let Some(delim_pos) =
            available.iter().position(|&b| b == b'\n' || b == b'\r')
        {
            let segment = &available[..delim_pos];
            if !discarding
                && line_buf.len().saturating_add(segment.len()) <= MAX_AUTH_STREAM_LINE_BYTES
            {
                line_buf.extend_from_slice(segment);
                let trimmed = String::from_utf8_lossy(&line_buf).trim().to_string();
                if !trimmed.is_empty() && tx.blocking_send(trimmed).is_err() {
                    break;
                }
            }
            line_buf.clear();
            discarding = false;
            delim_pos + 1
        } else {
            if !discarding {
                if line_buf.len().saturating_add(available.len()) <= MAX_AUTH_STREAM_LINE_BYTES {
                    line_buf.extend_from_slice(available);
                } else {
                    line_buf.clear();
                    discarding = true;
                }
            }
            available.len()
        };
        buf_reader.consume(consumed);
    }
}

/// Strips ANSI CSI (including private `?`/`=`/`>` prefixes) and OSC (`\x1b]...\x07` / `\x1b]...\x1b\\`)
/// escape sequences from CLI output before URL/device-code extraction.
fn strip_ansi_codes(input: &str) -> String {
    static OSC_RE: std::sync::LazyLock<Regex> = std::sync::LazyLock::new(|| {
        Regex::new(r"\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)").expect("osc regex")
    });
    static CSI_RE: std::sync::LazyLock<Regex> =
        std::sync::LazyLock::new(|| Regex::new(r"\x1b\[[?=>]?[0-9;]*[A-Za-z]").expect("csi regex"));
    let no_osc = OSC_RE.replace_all(input, "");
    CSI_RE.replace_all(&no_osc, "").into_owned()
}

fn is_allowed_oauth_host(runtime_kind: RuntimeKind, host: &str) -> bool {
    let lower = host.trim_end_matches('.').to_ascii_lowercase();
    match runtime_kind {
        RuntimeKind::Codex => {
            matches!(
                lower.as_str(),
                "auth.openai.com" | "chatgpt.com" | "openai.com"
            ) || lower.ends_with(".openai.com")
                || lower.ends_with(".chatgpt.com")
        }
        RuntimeKind::Antigravity => matches!(
            lower.as_str(),
            "accounts.google.com" | "oauth2.googleapis.com"
        ),
        RuntimeKind::CursorCloud => {
            lower == "cursor.com" || lower.ends_with(".cursor.com") || lower.ends_with(".cursor.sh")
        }
    }
}

/// Extracts the first official `https://` sign-in URL matching `runtime_kind`'s OAuth host
/// allowlist from a CLI output line.
///
/// Strictly enforces `https://`, allowed provider host, no embedded userinfo, no fragment, and no
/// ASCII control characters.
pub fn extract_official_auth_url(runtime_kind: RuntimeKind, line: &str) -> Option<String> {
    static URL_RE: std::sync::LazyLock<Regex> = std::sync::LazyLock::new(|| {
        Regex::new(r"https://[^\s\x00-\x1f\x7f<>\x22'\x60]+").expect("url regex")
    });
    let clean = strip_ansi_codes(line);
    for m in URL_RE.find_iter(&clean) {
        let candidate = m.as_str().trim_end_matches(['.', ',', ')', ']', ';', ':']);
        if candidate.bytes().any(|b| b.is_ascii_control()) {
            continue;
        }
        let Ok(parsed) = Url::parse(candidate) else {
            continue;
        };
        if parsed.scheme() == "https"
            && parsed.username().is_empty()
            && parsed.password().is_none()
            && parsed.fragment().is_none()
            && let Some(host) = parsed.host_str()
            && is_allowed_oauth_host(runtime_kind, host)
        {
            return Some(parsed.as_str().to_string());
        }
    }
    None
}

/// Extracts an optional one-time device code (e.g., `ABCD-1234` or standalone `ABCD-EFGH`) printed
/// by `codex login --device-auth`.
pub fn extract_device_code(line: &str) -> Option<String> {
    static DEVICE_CODE_RE: std::sync::LazyLock<Regex> = std::sync::LazyLock::new(|| {
        Regex::new(r"\b([A-Z0-9]{4,5}-[A-Z0-9]{4,5})\b").expect("device code regex")
    });
    let clean = strip_ansi_codes(line);
    let trimmed_clean = clean.trim();
    // Avoid matching URL path/query segments that happen to contain uppercase hex.
    let without_urls = if let Some(idx) = clean.find("https://") {
        &clean[..idx]
    } else {
        clean.as_str()
    };
    for caps in DEVICE_CODE_RE.captures_iter(without_urls) {
        let candidate = &caps[1];
        if trimmed_clean == candidate
            || candidate.chars().any(|c| c.is_ascii_digit())
            || clean.to_ascii_lowercase().contains("code")
        {
            return Some(candidate.to_string());
        }
    }
    None
}

/// Callback invoked asynchronously when a scoped CLI login session finishes with exit code `0`.
pub type OnScopedAuthCompletedCallback = Arc<
    dyn Fn(
            String,
            RuntimeKind,
        )
            -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send>>
        + Send
        + Sync,
>;

/// Callback invoked asynchronously when a CLI login session finishes with exit code `0`.
///
/// Awaited **before** publishing [`ProviderAuthSessionState::Completed`] so the UI never observes
/// `Completed` before persistence and live registry hot-reload have finished. Returning `Err(msg)`
/// transitions the auth session to [`ProviderAuthSessionState::Failed`] with a redacted error.
pub type OnAuthCompletedCallback = Arc<
    dyn Fn(
            OrgId,
            RuntimeKind,
        )
            -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send>>
        + Send
        + Sync,
>;

struct AuthSessionEntry {
    snapshot: ProviderAuthSessionSnapshot,
    killer: Option<Arc<dyn ProviderAuthKiller>>,
    process_stdin: Option<Box<dyn ProviderAuthProcess>>,
    code_submitted: bool,
}

/// Scoped manager for official browser-OAuth CLI login sessions (supporting both org-level and
/// per-agent scopes).
///
/// Enforces at most 1 active auth session per `(scope_key, runtime_kind)`, bounded TTL with
/// automatic process-group teardown, strict output redaction, and clean shutdown on [`Drop`].
pub struct ProviderAuthManager {
    transport: Arc<dyn ProviderCliTransport>,
    session_ttl: Duration,
    sessions: Arc<StdMutex<HashMap<(String, RuntimeKind), AuthSessionEntry>>>,
}

impl fmt::Debug for ProviderAuthManager {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let count = self
            .sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len();
        f.debug_struct("ProviderAuthManager")
            .field("session_ttl", &self.session_ttl)
            .field("tracked_sessions", &count)
            .finish()
    }
}

impl Drop for ProviderAuthManager {
    fn drop(&mut self) {
        let killers: Vec<Arc<dyn ProviderAuthKiller>> = {
            let mut map = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            map.values_mut()
                .filter_map(|entry| {
                    entry.process_stdin = None;
                    entry.killer.take()
                })
                .collect()
        };
        if !killers.is_empty() {
            let _ = std::thread::Builder::new()
                .name("dispatch-auth-mgr-drop".to_string())
                .spawn(move || {
                    for killer in killers {
                        killer.terminate();
                    }
                });
        }
    }
}

enum AuthSpawnHandoff {
    Pending,
    Completed(Result<Box<dyn ProviderAuthProcess>, ProviderAuthError>),
    Taken,
    Cancelled,
}

/// RAII guard cleaning up an active `Starting` session entry (and terminating any login process
/// spawned before cancellation) if `start_login_scoped` fails, panics, or is dropped before the
/// background TTL watcher takes ownership.
struct StartingAuthGuard {
    sessions: Arc<StdMutex<HashMap<(String, RuntimeKind), AuthSessionEntry>>>,
    key: (String, RuntimeKind),
    session_id: String,
    spawn_handoff: Option<Arc<StdMutex<AuthSpawnHandoff>>>,
    armed: bool,
}

impl StartingAuthGuard {
    fn attach_spawn_handoff(&mut self, handoff: Arc<StdMutex<AuthSpawnHandoff>>) {
        self.spawn_handoff = Some(handoff);
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for StartingAuthGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        self.armed = false;

        let entry_killer = {
            let mut map = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            if map.get(&self.key).is_some_and(|e| {
                e.snapshot.session_id == self.session_id && e.snapshot.status.is_active()
            }) {
                map.remove(&self.key).and_then(|e| e.killer)
            } else {
                None
            }
        };

        let mut handoff_killer: Option<Arc<dyn ProviderAuthKiller>> = None;
        if let Some(handoff) = self.spawn_handoff.take() {
            let mut h = handoff.lock().unwrap_or_else(|e| e.into_inner());
            let prev = std::mem::replace(&mut *h, AuthSpawnHandoff::Cancelled);
            if let AuthSpawnHandoff::Completed(Ok(proc_handle)) = prev {
                handoff_killer = Some(proc_handle.killer());
            }
        }

        if entry_killer.is_some() || handoff_killer.is_some() {
            let _ = std::thread::Builder::new()
                .name("dispatch-auth-start-cancel".to_string())
                .spawn(move || {
                    if let Some(k) = entry_killer {
                        k.terminate();
                    }
                    if let Some(k) = handoff_killer {
                        k.terminate();
                    }
                });
        }
    }
}

impl ProviderAuthManager {
    /// Creates a new manager backed by [`StdProviderCliTransport`] and [`DEFAULT_AUTH_SESSION_TTL`].
    pub fn new() -> Self {
        Self::with_transport(Arc::new(StdProviderCliTransport), DEFAULT_AUTH_SESSION_TTL)
    }

    /// Creates a new manager with a custom [`ProviderCliTransport`] and bounded TTL (for tests).
    pub fn with_transport(transport: Arc<dyn ProviderCliTransport>, session_ttl: Duration) -> Self {
        Self {
            transport,
            session_ttl: session_ttl.max(Duration::from_millis(25)),
            sessions: Arc::new(StdMutex::new(HashMap::new())),
        }
    }

    /// Returns a reference to the underlying [`ProviderCliTransport`].
    pub fn transport(&self) -> &Arc<dyn ProviderCliTransport> {
        &self.transport
    }

    fn org_scope_key(org_id: &OrgId) -> String {
        format!("org:{}", org_id.as_str())
    }

    /// Returns the current or most recent auth session snapshot for `(org_id, runtime_kind)`.
    pub fn get_status(
        &self,
        org_id: &OrgId,
        runtime_kind: RuntimeKind,
    ) -> Option<ProviderAuthSessionSnapshot> {
        self.get_status_scoped(&Self::org_scope_key(org_id), runtime_kind)
    }

    /// Returns the current or most recent auth session snapshot for `(scope_key, runtime_kind)`.
    pub fn get_status_scoped(
        &self,
        scope_key: &str,
        runtime_kind: RuntimeKind,
    ) -> Option<ProviderAuthSessionSnapshot> {
        let map = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        map.get(&(scope_key.to_string(), runtime_kind))
            .map(|entry| entry.snapshot.clone())
    }

    /// Cleanly terminates all active browser-OAuth CLI subprocesses across all organizations.
    pub async fn shutdown_all(&self) {
        let killers: Vec<Arc<dyn ProviderAuthKiller>> = {
            let mut map = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            let mut out = Vec::new();
            for entry in map.values_mut() {
                entry.process_stdin = None;
                if entry.snapshot.status.is_active() {
                    entry.snapshot.status = ProviderAuthSessionState::Cancelled;
                    entry.snapshot.updated_at = Utc::now();
                }
                if let Some(k) = entry.killer.take() {
                    out.push(k);
                }
            }
            out
        };
        if !killers.is_empty() {
            let _ = tokio::task::spawn_blocking(move || {
                for killer in killers {
                    killer.terminate();
                }
            })
            .await;
        }
    }

    /// Starts an official browser-OAuth CLI login session for `(org_id, runtime_kind)`.
    ///
    /// Enforces a hard cap of 1 active session per `(org_id, runtime_kind)`.
    pub async fn start_login(
        &self,
        org_id: OrgId,
        spec: CliLoginSpec,
        on_completed: Option<OnAuthCompletedCallback>,
    ) -> Result<ProviderAuthSessionSnapshot, ProviderAuthError> {
        let scope_key = Self::org_scope_key(&org_id);
        let wrapped = on_completed.map(|cb| -> OnScopedAuthCompletedCallback {
            let org_id = org_id.clone();
            Arc::new(move |_scope, kind| cb(org_id.clone(), kind))
        });
        self.start_login_scoped(scope_key, spec, wrapped).await
    }

    /// Starts an official browser-OAuth CLI login session for an arbitrary `(scope_key, runtime_kind)`
    /// (such as `agent:<agent_id>`).
    pub async fn start_login_scoped(
        &self,
        scope_key: String,
        spec: CliLoginSpec,
        on_completed: Option<OnScopedAuthCompletedCallback>,
    ) -> Result<ProviderAuthSessionSnapshot, ProviderAuthError> {
        let runtime_kind = spec.runtime_kind;
        let key = (scope_key.clone(), runtime_kind);
        let needs_code_input = spec.needs_code_input;
        let session_id = generate_public_id("pauth_", 12)
            .map_err(|_| ProviderAuthError::CommandFailed("CSPRNG unavailable".to_string()))?;

        // Reserve slot atomically before spawning subprocess so concurrent starts cannot race.
        let now = Utc::now();
        let expires_at = now
            + chrono::Duration::from_std(self.session_ttl)
                .unwrap_or(chrono::Duration::seconds(300));
        let initial_snapshot = ProviderAuthSessionSnapshot {
            session_id: session_id.clone(),
            runtime_kind,
            status: ProviderAuthSessionState::Starting,
            auth_url: None,
            device_code: None,
            needs_code_input,
            error: None,
            started_at: now,
            updated_at: now,
            expires_at,
        };
        let replaced_killer: Option<Arc<dyn ProviderAuthKiller>> = {
            let mut map = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(existing) = map.get(&key)
                && existing.snapshot.status.is_active()
            {
                return Err(ProviderAuthError::SessionAlreadyActive);
            }
            map.insert(
                key.clone(),
                AuthSessionEntry {
                    snapshot: initial_snapshot.clone(),
                    killer: None,
                    process_stdin: None,
                    code_submitted: false,
                },
            )
            .and_then(|old| old.killer)
        };
        // Guard the `Starting` reservation across every `.await` until the TTL watcher is spawned
        // so cancelling or failing mid-start never leaks a permanently stuck `Starting` entry.
        let mut starting_guard = StartingAuthGuard {
            sessions: Arc::clone(&self.sessions),
            key: key.clone(),
            session_id: session_id.clone(),
            spawn_handoff: None,
            armed: true,
        };
        if let Some(old_killer) = replaced_killer {
            let _ = tokio::task::spawn_blocking(move || old_killer.terminate()).await;
        }

        let handoff = Arc::new(StdMutex::new(AuthSpawnHandoff::Pending));
        starting_guard.attach_spawn_handoff(Arc::clone(&handoff));
        let transport = Arc::clone(&self.transport);
        let handoff_for_spawn = Arc::clone(&handoff);
        let spawn_task = tokio::spawn(async move {
            let res = transport.spawn_login(spec).await;
            let cancelled_killer = {
                let mut h = handoff_for_spawn.lock().unwrap_or_else(|e| e.into_inner());
                if matches!(*h, AuthSpawnHandoff::Cancelled) {
                    res.ok().map(|proc_handle| proc_handle.killer())
                } else {
                    *h = AuthSpawnHandoff::Completed(res);
                    None
                }
            };
            if let Some(killer) = cancelled_killer {
                let _ = tokio::task::spawn_blocking(move || killer.terminate()).await;
            }
        });

        if let Err(err) = spawn_task.await {
            return Err(ProviderAuthError::CommandFailed(format!(
                "auth login spawn task failed: {err}"
            )));
        }
        let mut proc_handle = {
            let mut h = handoff.lock().unwrap_or_else(|e| e.into_inner());
            match std::mem::replace(&mut *h, AuthSpawnHandoff::Taken) {
                AuthSpawnHandoff::Completed(res) => res?,
                _ => {
                    return Err(ProviderAuthError::CommandFailed(
                        "auth login spawn handoff did not complete".to_string(),
                    ));
                }
            }
        };

        let killer = proc_handle.killer();
        let output_rx = proc_handle.take_output_rx();
        let exit_rx = proc_handle.take_exit_rx();

        // Check both session_id AND active status so a `cancel()` arriving mid-spawn immediately
        // terminates the newly spawned subprocess outside the mutex lock (zero leak).
        let cancelled_during_spawn = {
            let mut map = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = map.get_mut(&key)
                && entry.snapshot.session_id == session_id
                && entry.snapshot.status.is_active()
            {
                entry.killer = Some(Arc::clone(&killer));
                entry.process_stdin = Some(proc_handle);
                false
            } else {
                true
            }
        };
        if cancelled_during_spawn {
            starting_guard.disarm();
            let _ = tokio::task::spawn_blocking(move || killer.terminate()).await;
            return Err(ProviderAuthError::NoActiveSession);
        }

        // Spawn background watcher to parse official HTTPS URLs & device codes, enforce TTL, and
        // handle completion/failure cleanly.
        let sessions_arc = Arc::clone(&self.sessions);
        let ttl = self.session_ttl;
        let watch_key = key.clone();
        let watch_session_id = session_id.clone();
        tokio::spawn(async move {
            let deadline = tokio::time::Instant::now() + ttl;
            let mut output_rx = output_rx;
            let mut exit_rx = exit_rx;
            let mut last_diagnostic: Option<String> = None;

            loop {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    let k = Arc::clone(&killer);
                    let _ = tokio::task::spawn_blocking(move || k.terminate()).await;
                    let mut map = sessions_arc.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(entry) = map.get_mut(&watch_key)
                        && entry.snapshot.session_id == watch_session_id
                        && entry.snapshot.status.is_active()
                    {
                        entry.snapshot.status = ProviderAuthSessionState::Failed;
                        entry.snapshot.error = Some("Sign-in session timed out.".to_string());
                        entry.snapshot.updated_at = Utc::now();
                        entry.killer = None;
                        entry.process_stdin = None;
                    }
                    return;
                }

                tokio::select! {
                    line = async {
                        match output_rx.as_mut() {
                            Some(rx) => rx.recv().await,
                            None => std::future::pending::<Option<String>>().await,
                        }
                    } => {
                        match line {
                            Some(raw_line) => {
                                let extracted_url = extract_official_auth_url(watch_key.1, &raw_line);
                                let extracted_code = extract_device_code(&raw_line);
                                let redactor = Redactor::new();
                                let clean = strip_ansi_codes(&raw_line);
                                let safe_line = redactor
                                    .redact_str(clean.trim())
                                    .redacted_str()
                                    .unwrap_or("")
                                    .chars()
                                    .take(240)
                                    .collect::<String>();
                                if !safe_line.is_empty() {
                                    last_diagnostic = Some(safe_line);
                                }
                                let mut map = sessions_arc.lock().unwrap_or_else(|e| e.into_inner());
                                if let Some(entry) = map.get_mut(&watch_key)
                                    && entry.snapshot.session_id == watch_session_id
                                    && entry.snapshot.status.is_active()
                                {
                                    // First valid match wins so trailing docs/help links never clobber the OAuth URL,
                                    // and once `submit_code` has been accepted never regress back to `AwaitingCode`.
                                    if entry.snapshot.auth_url.is_none()
                                        && let Some(url) = extracted_url
                                    {
                                        entry.snapshot.auth_url = Some(url);
                                        if !entry.code_submitted {
                                            entry.snapshot.status = if entry.snapshot.needs_code_input {
                                                ProviderAuthSessionState::AwaitingCode
                                            } else {
                                                ProviderAuthSessionState::AwaitingBrowser
                                            };
                                        }
                                        entry.snapshot.updated_at = Utc::now();
                                    }
                                    if entry.snapshot.device_code.is_none()
                                        && let Some(code) = extracted_code
                                    {
                                        entry.snapshot.device_code = Some(code);
                                        entry.snapshot.updated_at = Utc::now();
                                    }
                                }
                            }
                            None => {
                                output_rx = None;
                                if exit_rx.is_none() {
                                    return;
                                }
                            }
                        }
                    }
                    exit_res = async {
                        match exit_rx.as_mut() {
                            Some(rx) => rx.await,
                            None => std::future::pending().await,
                        }
                    } => {
                        if let Some(ref mut rx) = output_rx {
                            while let Ok(raw_line) = rx.try_recv() {
                                let redactor = Redactor::new();
                                let clean = strip_ansi_codes(&raw_line);
                                let safe_line = redactor
                                    .redact_str(clean.trim())
                                    .redacted_str()
                                    .unwrap_or("")
                                    .chars()
                                    .take(240)
                                    .collect::<String>();
                                if !safe_line.is_empty() {
                                    last_diagnostic = Some(safe_line);
                                }
                            }
                        }
                        let exit_code = exit_res.ok().flatten();
                        let succeeded = exit_code == Some(0);
                        let is_still_active = {
                            let mut map = sessions_arc.lock().unwrap_or_else(|e| e.into_inner());
                            if let Some(entry) = map.get_mut(&watch_key)
                                && entry.snapshot.session_id == watch_session_id
                                && entry.snapshot.status.is_active()
                            {
                                entry.killer = None;
                                entry.process_stdin = None;
                                if !succeeded {
                                    entry.snapshot.updated_at = Utc::now();
                                    entry.snapshot.status = ProviderAuthSessionState::Failed;
                                    entry.snapshot.error = Some(match last_diagnostic {
                                        Some(diag) if !diag.is_empty() => diag,
                                        _ => format!(
                                            "Sign-in CLI exited with status {}",
                                            exit_code
                                                .map(|c| c.to_string())
                                                .unwrap_or_else(|| "terminated".to_string())
                                        ),
                                    });
                                    false
                                } else {
                                    true
                                }
                            } else {
                                false
                            }
                        };
                        if is_still_active {
                            // Await persistence + registry hot-reload BEFORE publishing `Completed`
                            // so callers never observe `Completed` alongside stale `auth_required`.
                            let callback_result = match on_completed {
                                Some(cb) => cb(watch_key.0.clone(), watch_key.1).await,
                                None => Ok(()),
                            };
                            let mut map = sessions_arc.lock().unwrap_or_else(|e| e.into_inner());
                            if let Some(entry) = map.get_mut(&watch_key)
                                && entry.snapshot.session_id == watch_session_id
                                && entry.snapshot.status.is_active()
                            {
                                entry.snapshot.updated_at = Utc::now();
                                match callback_result {
                                    Ok(()) => {
                                        entry.snapshot.status = ProviderAuthSessionState::Completed;
                                        entry.snapshot.error = None;
                                    }
                                    Err(err_msg) => {
                                        let redactor = Redactor::new();
                                        let safe = redactor
                                            .redact_str(err_msg.trim())
                                            .redacted_str()
                                            .unwrap_or("sign-in verification failed")
                                            .chars()
                                            .take(240)
                                            .collect::<String>();
                                        entry.snapshot.status = ProviderAuthSessionState::Failed;
                                        entry.snapshot.error = Some(if safe.is_empty() {
                                            "sign-in verification failed".to_string()
                                        } else {
                                            safe
                                        });
                                    }
                                }
                            }
                        }
                        return;
                    }
                    _ = tokio::time::sleep(remaining) => {}
                }
            }
        });
        starting_guard.disarm();

        // Give the login CLI a brief head start (up to 400ms) so the initial response often
        // already includes the sign-in URL and device code without waiting for the first poll.
        let quick_deadline = tokio::time::Instant::now() + Duration::from_millis(400);
        while tokio::time::Instant::now() < quick_deadline {
            let current = self.get_status_scoped(&scope_key, runtime_kind);
            if let Some(ref snap) = current
                && (snap.auth_url.is_some() || !snap.status.is_active())
            {
                return Ok(snap.clone());
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        Ok(self
            .get_status_scoped(&scope_key, runtime_kind)
            .unwrap_or(initial_snapshot))
    }

    /// Pipes a user-pasted OAuth authorization code to the active login session's stdin without
    /// logging or persisting the code.
    pub fn submit_code(
        &self,
        org_id: &OrgId,
        runtime_kind: RuntimeKind,
        raw_code: SecretToken,
    ) -> Result<ProviderAuthSessionSnapshot, ProviderAuthError> {
        self.submit_code_scoped(&Self::org_scope_key(org_id), runtime_kind, raw_code)
    }

    /// Pipes a user-pasted OAuth authorization code to the active scoped login session's stdin.
    pub fn submit_code_scoped(
        &self,
        scope_key: &str,
        runtime_kind: RuntimeKind,
        raw_code: SecretToken,
    ) -> Result<ProviderAuthSessionSnapshot, ProviderAuthError> {
        let trimmed = raw_code.expose().trim();
        if trimmed.is_empty() {
            return Err(ProviderAuthError::InvalidCode(
                "authorization code must not be empty",
            ));
        }
        if trimmed.len() > MAX_AUTH_CODE_BYTES {
            return Err(ProviderAuthError::InvalidCode(
                "authorization code exceeds maximum length",
            ));
        }
        if trimmed.bytes().any(|b| b.is_ascii_control()) {
            return Err(ProviderAuthError::InvalidCode(
                "authorization code must not contain ASCII control characters",
            ));
        }
        let sanitized = SecretToken::new(trimmed.to_string());

        let mut map = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        let Some(entry) = map.get_mut(&(scope_key.to_string(), runtime_kind)) else {
            return Err(ProviderAuthError::NoActiveSession);
        };
        if !entry.snapshot.status.is_active() {
            return Err(ProviderAuthError::NoActiveSession);
        }
        if !entry.snapshot.needs_code_input {
            return Err(ProviderAuthError::CodeInputNotSupported);
        }
        let Some(ref mut proc_handle) = entry.process_stdin else {
            return Err(ProviderAuthError::NoActiveSession);
        };
        proc_handle.write_stdin_secret(&sanitized)?;
        entry.code_submitted = true;
        entry.snapshot.status = ProviderAuthSessionState::AwaitingBrowser;
        entry.snapshot.updated_at = Utc::now();
        Ok(entry.snapshot.clone())
    }

    /// Cancels any active login session for `(org_id, runtime_kind)` and terminates its process
    /// group cleanly.
    ///
    /// When `expected_session_id` is `Some(id)` and the currently tracked session has a different
    /// `session_id`, this call is a safe no-op that returns the current snapshot without killing
    /// the newer session.
    pub async fn cancel(
        &self,
        org_id: &OrgId,
        runtime_kind: RuntimeKind,
        expected_session_id: Option<&str>,
    ) -> Result<ProviderAuthSessionSnapshot, ProviderAuthError> {
        self.cancel_scoped(
            &Self::org_scope_key(org_id),
            runtime_kind,
            expected_session_id,
        )
        .await
    }

    /// Cancels any active login session for `(scope_key, runtime_kind)` and terminates its process
    /// group cleanly.
    pub async fn cancel_scoped(
        &self,
        scope_key: &str,
        runtime_kind: RuntimeKind,
        expected_session_id: Option<&str>,
    ) -> Result<ProviderAuthSessionSnapshot, ProviderAuthError> {
        let (killer, snapshot) = {
            let mut map = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            let Some(entry) = map.get_mut(&(scope_key.to_string(), runtime_kind)) else {
                return Err(ProviderAuthError::NoActiveSession);
            };
            if let Some(expected) = expected_session_id.map(str::trim).filter(|s| !s.is_empty())
                && entry.snapshot.session_id != expected
            {
                return Ok(entry.snapshot.clone());
            }
            let killer = entry.killer.take();
            entry.process_stdin = None;
            if entry.snapshot.status.is_active() {
                entry.snapshot.status = ProviderAuthSessionState::Cancelled;
                entry.snapshot.error = None;
                entry.snapshot.updated_at = Utc::now();
            }
            (killer, entry.snapshot.clone())
        };
        if let Some(k) = killer {
            let _ = tokio::task::spawn_blocking(move || k.terminate()).await;
        }
        Ok(snapshot)
    }
}

impl Default for ProviderAuthManager {
    fn default() -> Self {
        Self::new()
    }
}

/// Builds the official CLI login specification for `runtime_kind`.
pub fn build_official_login_spec(
    runtime_kind: RuntimeKind,
    binary: String,
    isolated_home_dir: Option<PathBuf>,
) -> CliLoginSpec {
    let mut extra_env = BTreeMap::new();
    match runtime_kind {
        RuntimeKind::Codex => CliLoginSpec {
            runtime_kind,
            binary,
            args: vec!["login".to_string(), "--device-auth".to_string()],
            isolated_home_dir,
            extra_env,
            needs_code_input: false,
        },
        RuntimeKind::Antigravity => CliLoginSpec {
            runtime_kind,
            binary,
            args: vec!["login".to_string(), "--no-browser".to_string()],
            isolated_home_dir,
            extra_env,
            needs_code_input: true,
        },
        RuntimeKind::CursorCloud => {
            extra_env.insert("NO_OPEN_BROWSER".to_string(), "1".to_string());
            CliLoginSpec {
                runtime_kind,
                binary,
                args: vec!["login".to_string()],
                isolated_home_dir,
                extra_env,
                needs_code_input: false,
            }
        }
    }
}

/// Builds the official CLI status-probe specification for `runtime_kind`.
pub fn build_official_status_spec(
    runtime_kind: RuntimeKind,
    binary: String,
    isolated_home_dir: Option<PathBuf>,
) -> CliCommandSpec {
    let args = match runtime_kind {
        RuntimeKind::Codex => vec!["login".to_string(), "status".to_string()],
        RuntimeKind::Antigravity => vec!["login".to_string(), "--status".to_string()],
        RuntimeKind::CursorCloud => vec![
            "status".to_string(),
            "--format".to_string(),
            "json".to_string(),
        ],
    };
    CliCommandSpec {
        runtime_kind,
        binary,
        args,
        isolated_home_dir,
        extra_env: BTreeMap::new(),
        timeout: DEFAULT_CLI_PROBE_TIMEOUT,
    }
}

/// Builds the official CLI logout specification for `runtime_kind`.
pub fn build_official_logout_spec(
    runtime_kind: RuntimeKind,
    binary: String,
    isolated_home_dir: Option<PathBuf>,
) -> CliCommandSpec {
    CliCommandSpec {
        runtime_kind,
        binary,
        args: vec!["logout".to_string()],
        isolated_home_dir,
        extra_env: BTreeMap::new(),
        timeout: DEFAULT_CLI_PROBE_TIMEOUT,
    }
}

fn contains_negated_auth_phrase(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    lower.contains("not logged in")
        || lower.contains("not signed in")
        || lower.contains("unauthenticated")
        || lower.contains("logged_out")
        || lower.contains("logged out")
}

/// Extracts the JSON object payload from `cursor-agent status --format json` output, tolerating
/// leading non-JSON lines such as `Tip: You can start the Cursor CLI with ...`.
fn parse_cursor_status_json(stdout: &str) -> Option<Value> {
    let clean = strip_ansi_codes(stdout);
    let trimmed = clean.trim();
    if let Ok(val) = serde_json::from_str::<Value>(trimmed)
        && val.is_object()
    {
        return Some(val);
    }
    for (idx, ch) in trimmed.char_indices() {
        if ch == '{' && (idx == 0 || trimmed.as_bytes()[idx - 1] == b'\n') {
            let slice = &trimmed[idx..];
            if let Ok(val) = serde_json::from_str::<Value>(slice)
                && val.is_object()
            {
                return Some(val);
            }
            let mut de = serde_json::Deserializer::from_str(slice).into_iter::<Value>();
            if let Some(Ok(val)) = de.next()
                && val.is_object()
            {
                return Some(val);
            }
        }
    }
    None
}

/// Determines whether the official CLI status probe output indicates an authenticated session.
///
/// Empirically handles `cursor-agent status --format json`, which exits `0` even when
/// unauthenticated (`{"status":"unauthenticated","isAuthenticated":false,...}`) and may prepend a
/// non-JSON `Tip:` line before the JSON object.
pub fn is_cli_authenticated(runtime_kind: RuntimeKind, output: &CliCommandOutput) -> bool {
    if !output.success() {
        return false;
    }
    if runtime_kind == RuntimeKind::CursorCloud
        && let Some(val) = parse_cursor_status_json(&output.stdout)
    {
        if let Some(status) = val.get("status").and_then(Value::as_str)
            && contains_negated_auth_phrase(status)
        {
            return false;
        }
        if let Some(flag) = val.get("isAuthenticated").and_then(Value::as_bool) {
            return flag;
        }
        for key in ["loggedIn", "logged_in", "authenticated"] {
            if let Some(flag) = val.get(key).and_then(Value::as_bool) {
                return flag;
            }
        }
        // Fail closed if JSON did not explicitly report an authenticated status.
        if let Some(status) = val.get("status").and_then(Value::as_str) {
            let lower = status.to_ascii_lowercase();
            return lower == "authenticated" || lower == "logged_in";
        }
        return false;
    }
    let combined = format!("{}\n{}", output.stdout, output.stderr);
    !contains_negated_auth_phrase(&combined)
}

/// Fail-closed check determining whether a CLI status probe output explicitly confirms that no
/// active credentials remain, never treating crashed, signal-terminated, or unrelated-error probes
/// as confirmed sign-out.
pub fn is_cli_explicitly_signed_out(runtime_kind: RuntimeKind, output: &CliCommandOutput) -> bool {
    if output.exit_code.is_none() {
        return false;
    }
    if runtime_kind == RuntimeKind::CursorCloud
        && let Some(val) = parse_cursor_status_json(&output.stdout)
    {
        if let Some(status) = val.get("status").and_then(Value::as_str)
            && contains_negated_auth_phrase(status)
        {
            return true;
        }
        for key in ["isAuthenticated", "loggedIn", "logged_in", "authenticated"] {
            if val.get(key).and_then(Value::as_bool) == Some(false) {
                return true;
            }
        }
        return false;
    }
    let combined = format!("{}\n{}", output.stdout, output.stderr);
    let clean = strip_ansi_codes(&combined);
    contains_negated_auth_phrase(&clean)
}

/// Extracts a safe, non-secret account/auth hint from a successful status CLI output.
pub fn extract_account_hint(
    runtime_kind: RuntimeKind,
    output: &CliCommandOutput,
) -> Option<String> {
    if !is_cli_authenticated(runtime_kind, output) {
        return None;
    }
    let redactor = Redactor::new();

    if runtime_kind == RuntimeKind::CursorCloud
        && let Some(val) = parse_cursor_status_json(&output.stdout)
    {
        let user_info = val.get("userInfo");
        let candidates = [
            val.get("email"),
            user_info.and_then(|u| u.get("email")),
            val.get("username"),
            user_info.and_then(|u| u.get("username")),
            val.get("user"),
            val.get("account"),
            user_info.and_then(|u| u.get("name")),
        ];
        for candidate in candidates.into_iter().flatten() {
            if let Some(s) = candidate.as_str().map(str::trim)
                && !s.is_empty()
            {
                let safe = redactor
                    .redact_str(s)
                    .redacted_str()
                    .unwrap_or("")
                    .chars()
                    .take(120)
                    .collect::<String>();
                if !safe.is_empty() {
                    return Some(safe);
                }
            }
        }
        // Valid Cursor JSON without an explicit email/account field — never fall through to raw JSON.
        return None;
    }

    let combined = format!("{}\n{}", output.stdout, output.stderr);
    let clean = strip_ansi_codes(&combined);
    for line in clean.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || contains_negated_auth_phrase(trimmed) {
            continue;
        }
        let lower = trimmed.to_ascii_lowercase();
        if lower.contains("logged in")
            || lower.contains("signed in")
            || lower.contains("authenticated")
            || trimmed.contains('@')
        {
            let safe = redactor
                .redact_str(trimmed)
                .redacted_str()
                .unwrap_or("")
                .chars()
                .take(120)
                .collect::<String>();
            if !safe.is_empty() {
                return Some(safe);
            }
        }
    }
    None
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::process::CommandExt as _;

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
            fn write_stdin_secret(
                &mut self,
                _secret: &SecretToken,
            ) -> Result<(), ProviderAuthError> {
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
        let handle =
            tokio::spawn(async move { mgr_task.start_login(org_task, spec_task, None).await });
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
        let next_handle =
            tokio::spawn(async move { mgr_next.start_login(org_next, spec, None).await });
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
}
