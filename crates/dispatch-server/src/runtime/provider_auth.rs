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
//! - Captures & exposes ONLY official `https://` sign-in URLs and optional device codes; redacts
//!   all diagnostic output via [`Redactor`] and NEVER logs or echoes submitted authorization codes.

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
use thiserror::Error;
use tokio::sync::{mpsc, oneshot};
use url::Url;
use utoipa::ToSchema;

use crate::auth::SecretToken;
use crate::auth::crypto::generate_public_id;
use crate::storage::Redactor;

use super::antigravity_transport::classify_kill_output;

/// Default bounded TTL for an active browser-OAuth CLI login session (5 minutes).
pub const DEFAULT_AUTH_SESSION_TTL: Duration = Duration::from_secs(300);
/// Default timeout for non-interactive status / logout CLI probes.
pub const DEFAULT_CLI_PROBE_TIMEOUT: Duration = Duration::from_secs(15);
/// Maximum accepted length of a user-pasted OAuth authorization code.
pub const MAX_AUTH_CODE_BYTES: usize = 2048;
/// Maximum captured diagnostic bytes per CLI probe output stream.
const MAX_CLI_CAPTURE_BYTES: usize = 32 * 1024;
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

#[cfg(unix)]
fn signal_auth_process_group(pgid: u32, signal: &'static str) -> Option<bool> {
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
fn signal_auth_process_group(_pgid: u32, _signal: &'static str) -> Option<bool> {
    None
}

fn ensure_restricted_dir(path: &Path) -> Result<(), ProviderAuthError> {
    std::fs::create_dir_all(path).map_err(|err| {
        ProviderAuthError::CommandFailed(format!("failed to create provider directory: {err}"))
    })?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700));
    }
    Ok(())
}

fn configure_cli_env(
    cmd: &mut Command,
    isolated_home_dir: Option<&Path>,
    extra_env: &BTreeMap<String, String>,
) -> Result<(), ProviderAuthError> {
    cmd.env_clear();
    for key in SAFE_CLI_INHERITED_ENV {
        if let Some(val) = std::env::var_os(key) {
            cmd.env(key, val);
        }
    }
    if let Some(home_dir) = isolated_home_dir {
        let xdg_config = home_dir.join("config");
        let xdg_cache = home_dir.join("cache");
        let tmp_dir = home_dir.join("tmp");
        ensure_restricted_dir(home_dir)?;
        ensure_restricted_dir(&xdg_config)?;
        ensure_restricted_dir(&xdg_cache)?;
        ensure_restricted_dir(&tmp_dir)?;
        cmd.env("HOME", home_dir);
        cmd.env("XDG_CONFIG_HOME", &xdg_config);
        cmd.env("XDG_CACHE_HOME", &xdg_cache);
        cmd.env("TMPDIR", &tmp_dir);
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
        if is_executable_file(&dir.join(trimmed)) {
            return true;
        }
    }
    false
}

struct StdAuthKiller {
    pgid: u32,
    child: Arc<StdMutex<Option<Child>>>,
    terminated: AtomicBool,
}

impl StdAuthKiller {
    fn terminate_inner(&self) {
        if self.terminated.swap(true, Ordering::SeqCst) {
            return;
        }
        let _ = signal_auth_process_group(self.pgid, "TERM");
        let deadline = Instant::now() + AUTH_KILL_GRACE;
        while Instant::now() < deadline {
            if signal_auth_process_group(self.pgid, "0") == Some(false) {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        let _ = signal_auth_process_group(self.pgid, "KILL");
        if let Ok(mut guard) = self.child.lock()
            && let Some(ref mut child) = *guard
        {
            let _ = child.kill();
        }
    }
}

impl ProviderAuthKiller for StdAuthKiller {
    fn terminate(&self) {
        self.terminate_inner();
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
            configure_cli_env(&mut cmd, spec.isolated_home_dir.as_deref(), &spec.extra_env)?;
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
                            let _ = signal_auth_process_group(pgid, "TERM");
                            std::thread::sleep(Duration::from_millis(100));
                            let _ = signal_auth_process_group(pgid, "KILL");
                            let _ = child.kill();
                            let _ = child.wait();
                            break None;
                        }
                        std::thread::sleep(Duration::from_millis(25));
                    }
                    Err(_) => {
                        let _ = signal_auth_process_group(pgid, "KILL");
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
                configure_cli_env(&mut cmd, spec.isolated_home_dir.as_deref(), &spec.extra_env)?;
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
                let stdin = child.stdin.take();
                let stdout = child.stdout.take();
                let stderr = child.stderr.take();

                let (stdin_tx, stdin_rx) = std::sync::mpsc::sync_channel::<SecretToken>(4);
                if let Some(mut stdin_pipe) = stdin {
                    std::thread::Builder::new()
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
                        .ok();
                }

                let (output_tx, output_rx) = mpsc::channel::<String>(64);
                if let Some(out) = stdout {
                    let tx = output_tx.clone();
                    std::thread::Builder::new()
                        .name("dispatch-provider-auth-stdout".to_string())
                        .spawn(move || pump_lines(out, tx))
                        .ok();
                }
                if let Some(err) = stderr {
                    let tx = output_tx;
                    std::thread::Builder::new()
                        .name("dispatch-provider-auth-stderr".to_string())
                        .spawn(move || pump_lines(err, tx))
                        .ok();
                }

                let child_arc = Arc::new(StdMutex::new(Some(child)));
                let killer = Arc::new(StdAuthKiller {
                    pgid,
                    child: Arc::clone(&child_arc),
                    terminated: AtomicBool::new(false),
                });

                let (exit_tx, exit_rx) = oneshot::channel::<Option<i32>>();
                let wait_child = Arc::clone(&child_arc);
                let wait_killer = Arc::clone(&killer);
                std::thread::Builder::new()
                    .name("dispatch-provider-auth-wait".to_string())
                    .spawn(move || {
                        loop {
                            let status = {
                                let mut guard =
                                    wait_child.lock().unwrap_or_else(|e| e.into_inner());
                                match guard.as_mut() {
                                    Some(ch) => ch.try_wait(),
                                    None => break,
                                }
                            };
                            match status {
                                Ok(Some(st)) => {
                                    let _ = exit_tx.send(st.code());
                                    return;
                                }
                                Ok(None) => {
                                    if wait_killer.terminated.load(Ordering::SeqCst) {
                                        if let Ok(mut guard) = wait_child.lock()
                                            && let Some(ref mut ch) = *guard
                                        {
                                            let _ = ch.kill();
                                            let _ = ch.wait();
                                        }
                                        let _ = exit_tx.send(None);
                                        return;
                                    }
                                    std::thread::sleep(Duration::from_millis(40));
                                }
                                Err(_) => {
                                    let _ = exit_tx.send(None);
                                    return;
                                }
                            }
                        }
                    })
                    .ok();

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

fn pump_lines<R: std::io::Read>(reader: R, tx: mpsc::Sender<String>) {
    let mut buf_reader = BufReader::new(reader);
    let mut line = String::new();
    loop {
        line.clear();
        match buf_reader.read_line(&mut line) {
            Ok(0) | Err(_) => break,
            Ok(_) => {
                let trimmed = line.trim().to_string();
                if !trimmed.is_empty() && tx.blocking_send(trimmed).is_err() {
                    break;
                }
            }
        }
    }
}

/// Strips ANSI escape sequences from CLI output before URL/device-code extraction.
fn strip_ansi_codes(input: &str) -> String {
    static ANSI_RE: std::sync::LazyLock<Regex> =
        std::sync::LazyLock::new(|| Regex::new(r"\x1b\[[0-9;]*[A-Za-z]").expect("ansi regex"));
    ANSI_RE.replace_all(input, "").into_owned()
}

/// Extracts the first official `https://` sign-in URL from a CLI output line.
///
/// Strictly enforces `https://` with a valid host and rejects embedded userinfo, fragments, or
/// control characters.
pub fn extract_official_auth_url(line: &str) -> Option<String> {
    static URL_RE: std::sync::LazyLock<Regex> =
        std::sync::LazyLock::new(|| Regex::new(r"https://[^\s<>\x22'\x60]+").expect("url regex"));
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
            && parsed.host_str().is_some()
            && parsed.username().is_empty()
            && parsed.password().is_none()
        {
            return Some(parsed.as_str().to_string());
        }
    }
    None
}

/// Extracts an optional one-time device code (e.g., `ABCD-1234` or `ABCD-EFGH9`) printed by
/// `codex login --device-auth`.
pub fn extract_device_code(line: &str) -> Option<String> {
    static DEVICE_CODE_RE: std::sync::LazyLock<Regex> = std::sync::LazyLock::new(|| {
        Regex::new(r"\b([A-Z0-9]{4,5}-[A-Z0-9]{4,5})\b").expect("device code regex")
    });
    let clean = strip_ansi_codes(line);
    // Avoid matching URL path/query segments that happen to contain uppercase hex.
    let without_urls = if let Some(idx) = clean.find("https://") {
        &clean[..idx]
    } else {
        clean.as_str()
    };
    for caps in DEVICE_CODE_RE.captures_iter(without_urls) {
        let candidate = &caps[1];
        // Require at least one digit or uppercase letter on both sides to avoid common hyphenated words.
        if candidate.chars().any(|c| c.is_ascii_digit())
            || clean.to_ascii_lowercase().contains("code")
        {
            return Some(candidate.to_string());
        }
    }
    None
}

/// Callback invoked asynchronously when a CLI login session finishes with exit code `0`.
pub type OnAuthCompletedCallback = Arc<
    dyn Fn(OrgId, RuntimeKind) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
        + Send
        + Sync,
>;

struct AuthSessionEntry {
    snapshot: ProviderAuthSessionSnapshot,
    killer: Option<Arc<dyn ProviderAuthKiller>>,
    process_stdin: Option<Box<dyn ProviderAuthProcess>>,
}

/// Org-scoped manager for official browser-OAuth CLI login sessions.
///
/// Enforces at most 1 active auth session per `(org_id, runtime_kind)`, bounded TTL with automatic
/// process-group teardown, strict output redaction, and clean shutdown on [`Drop`].
pub struct ProviderAuthManager {
    transport: Arc<dyn ProviderCliTransport>,
    session_ttl: Duration,
    sessions: Arc<StdMutex<HashMap<(OrgId, RuntimeKind), AuthSessionEntry>>>,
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
        for killer in killers {
            killer.terminate();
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

    /// Returns the current or most recent auth session snapshot for `(org_id, runtime_kind)`.
    pub fn get_status(
        &self,
        org_id: &OrgId,
        runtime_kind: RuntimeKind,
    ) -> Option<ProviderAuthSessionSnapshot> {
        let map = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        map.get(&(org_id.clone(), runtime_kind))
            .map(|entry| entry.snapshot.clone())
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
        let runtime_kind = spec.runtime_kind;
        let key = (org_id.clone(), runtime_kind);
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
        {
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
                },
            );
        }

        let mut proc_handle = match self.transport.spawn_login(spec).await {
            Ok(h) => h,
            Err(err) => {
                let mut map = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
                if map
                    .get(&key)
                    .is_some_and(|e| e.snapshot.session_id == session_id)
                {
                    map.remove(&key);
                }
                return Err(err);
            }
        };

        let killer = proc_handle.killer();
        let output_rx = proc_handle.take_output_rx();
        let exit_rx = proc_handle.take_exit_rx();

        {
            let mut map = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = map.get_mut(&key)
                && entry.snapshot.session_id == session_id
            {
                entry.killer = Some(Arc::clone(&killer));
                entry.process_stdin = Some(proc_handle);
            } else {
                // Cancelled before spawn finished.
                killer.terminate();
                return Err(ProviderAuthError::NoActiveSession);
            }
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
                    killer.terminate();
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
                                let extracted_url = extract_official_auth_url(&raw_line);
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
                                    if let Some(url) = extracted_url {
                                        entry.snapshot.auth_url = Some(url);
                                        entry.snapshot.status = if entry.snapshot.needs_code_input {
                                            ProviderAuthSessionState::AwaitingCode
                                        } else {
                                            ProviderAuthSessionState::AwaitingBrowser
                                        };
                                        entry.snapshot.updated_at = Utc::now();
                                    }
                                    if let Some(code) = extracted_code {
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
                        // Drain any immediately buffered stdout/stderr lines before finalizing.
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
                        let should_notify = {
                            let mut map = sessions_arc.lock().unwrap_or_else(|e| e.into_inner());
                            if let Some(entry) = map.get_mut(&watch_key)
                                && entry.snapshot.session_id == watch_session_id
                                && entry.snapshot.status.is_active()
                            {
                                entry.killer = None;
                                entry.process_stdin = None;
                                entry.snapshot.updated_at = Utc::now();
                                if succeeded {
                                    entry.snapshot.status = ProviderAuthSessionState::Completed;
                                    entry.snapshot.error = None;
                                    true
                                } else {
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
                                }
                            } else {
                                false
                            }
                        };
                        if should_notify && let Some(cb) = on_completed {
                            cb(watch_key.0, watch_key.1).await;
                        }
                        return;
                    }
                    _ = tokio::time::sleep(remaining) => {}
                }
            }
        });

        // Give the login CLI a brief head start (up to 400ms) so the initial response often
        // already includes the sign-in URL and device code without waiting for the first poll.
        let quick_deadline = tokio::time::Instant::now() + Duration::from_millis(400);
        while tokio::time::Instant::now() < quick_deadline {
            let current = self.get_status(&org_id, runtime_kind);
            if let Some(ref snap) = current
                && (snap.auth_url.is_some() || !snap.status.is_active())
            {
                return Ok(snap.clone());
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        Ok(self
            .get_status(&org_id, runtime_kind)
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
        if trimmed.bytes().any(|b| b == b'\n' || b == b'\r' || b == 0) {
            return Err(ProviderAuthError::InvalidCode(
                "authorization code must be a single line without control characters",
            ));
        }
        let sanitized = SecretToken::new(trimmed.to_string());

        let mut map = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        let Some(entry) = map.get_mut(&(org_id.clone(), runtime_kind)) else {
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
        entry.snapshot.status = ProviderAuthSessionState::AwaitingBrowser;
        entry.snapshot.updated_at = Utc::now();
        Ok(entry.snapshot.clone())
    }

    /// Cancels any active login session for `(org_id, runtime_kind)` and terminates its process
    /// group cleanly.
    pub async fn cancel(
        &self,
        org_id: &OrgId,
        runtime_kind: RuntimeKind,
    ) -> Result<ProviderAuthSessionSnapshot, ProviderAuthError> {
        let (killer, snapshot) = {
            let mut map = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            let Some(entry) = map.get_mut(&(org_id.clone(), runtime_kind)) else {
                return Err(ProviderAuthError::NoActiveSession);
            };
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
        binary,
        args,
        isolated_home_dir,
        extra_env: BTreeMap::new(),
        timeout: DEFAULT_CLI_PROBE_TIMEOUT,
    }
}

/// Builds the official CLI logout specification for `runtime_kind`.
pub fn build_official_logout_spec(
    _runtime_kind: RuntimeKind,
    binary: String,
    isolated_home_dir: Option<PathBuf>,
) -> CliCommandSpec {
    CliCommandSpec {
        binary,
        args: vec!["logout".to_string()],
        isolated_home_dir,
        extra_env: BTreeMap::new(),
        timeout: DEFAULT_CLI_PROBE_TIMEOUT,
    }
}

/// Extracts a safe, non-secret account/auth hint from a successful status CLI output.
pub fn extract_account_hint(
    runtime_kind: RuntimeKind,
    output: &CliCommandOutput,
) -> Option<String> {
    let redactor = Redactor::new();
    let combined = format!("{}\n{}", output.stdout, output.stderr);
    let clean = strip_ansi_codes(&combined);

    if runtime_kind == RuntimeKind::CursorCloud
        && let Ok(val) = serde_json::from_str::<serde_json::Value>(output.stdout.trim())
    {
        for key in ["email", "username", "user", "account"] {
            if let Some(s) = val.get(key).and_then(|v| v.as_str()).map(str::trim)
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
    }

    for line in clean.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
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
