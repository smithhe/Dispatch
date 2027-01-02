//! First-class agent runtime adapters (`Codex`, `CursorCloud`, `Antigravity`),
//! execution runtime persistence bridge, and execution guardrail & honest-stop supervisor.

pub mod antigravity;
pub mod antigravity_transport;
pub mod chat_provider;
pub mod codex;
pub mod cursor_cloud;
pub mod managed_codex;
pub use dispatch_os_sandbox as os_sandbox;
pub mod provider_auth;
pub mod store;
pub mod supervisor;
mod supervisor_ops;
pub mod types;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dispatch_core::{AgentId, ExecutionId, HostId, RuntimeKind, TerminalOutcome};
use url::{Host, Url};

pub use antigravity::{
    AcpPermissionPolicy, AcpProcessTransport, AntigravityAdapter, AntigravityAdapterConfig,
    ForceKillResult, GracefulCancelResult, MockAcpProcessTransport, MockProcessBehavior,
    ProcessLaunchSpec, ProcessProbeState, ProcessSpawnReceipt, StdAcpProcessTransport,
};
pub use chat_provider::{
    AcpChatConnection, AcpChatProvider, AcpChatTransport, AntigravityChatProvider,
    CancelApprovalOutcome, ChatApprovalBridge, ChatApprovalDecision, ChatApprovalRequest,
    ChatProviderError, ChatProviderRegistry, ChatProviderTurnOutput, ChatProviderTurnRequest,
    ChatSessionCompactOutput, ChatSessionCompactRequest, ChatTurnEvent, CodexChatProvider,
    CursorCloudChatProvider, DEFAULT_ACP_CHAT_HANDSHAKE_TIMEOUT, DEFAULT_CURSOR_ACP_ARGS,
    DEFAULT_CURSOR_ACP_BINARY, HarnessCapabilities, HarnessProvider, HarnessProviderDescriptor,
    HarnessProviderRegistry, MAX_ACP_CHAT_HANDSHAKE_TIMEOUT, MockCompactBehavior,
    MockHarnessProvider, MockTurnBehavior, PendingChatApproval, RecordedMockCompactCall,
    RecordedMockTurnCall, StdAcpChatTransport, normalize_acp_notification,
    normalize_codex_notification,
};
pub use codex::{CodexAdapter, CodexAdapterConfig};
pub use cursor_cloud::{CursorCloudAdapter, CursorCloudAdapterConfig, normalize_cursor_repository};
pub use managed_codex::{
    DEFAULT_CODEX_BINARY, DEFAULT_CODEX_SHUTDOWN_GRACE, DEFAULT_CODEX_STARTUP_TIMEOUT,
    ManagedCodexChatProvider, ManagedCodexConfig, ManagedCodexProcess, ManagedCodexSupervisor,
    ManagedCodexTransport, StdManagedCodexTransport,
};
pub use os_sandbox::{
    AcpOsSandboxMode, MIN_WORKSPACE_SANDBOX_LANDLOCK_ABI, OsSandboxProbeStatus, probe_os_sandbox,
};
pub use provider_auth::{
    CliCommandOutput, CliCommandSpec, CliLoginSpec, DEFAULT_AUTH_SESSION_TTL,
    DEFAULT_CLI_PROBE_TIMEOUT, MAX_AUTH_CODE_BYTES, OnAuthCompletedCallback,
    OnScopedAuthCompletedCallback, ProviderAuthError, ProviderAuthKiller, ProviderAuthManager,
    ProviderAuthProcess, ProviderAuthSessionSnapshot, ProviderAuthSessionState,
    ProviderCliTransport, StdProviderCliTransport, build_official_login_spec,
    build_official_logout_spec, build_official_status_spec, extract_account_hint,
    extract_device_code, extract_official_auth_url, is_cli_authenticated,
    is_cli_explicitly_signed_out, resolve_binary_exists,
};
pub use store::{
    ExecutionRuntimeStore, InMemoryExecutionRuntimeStore, PersistedRuntimeSession,
    PostgresExecutionRuntimeStore, RuntimeStoreError,
};
pub use supervisor::{
    ExecutionSupervisor, SupervisorConfig, SupervisorError, SupervisorEvent, SupervisorStopOutcome,
    UnknownHoldReconciliationReport,
};
pub use types::{
    CheckpointAck, ManualClock, McpBridgeConfig, RuntimeClock, RuntimeError, RuntimeLaunchReceipt,
    RuntimeLaunchRequest, RuntimeSecret, RuntimeSessionHandle, RuntimeSessionStatus,
    RuntimeStopVerification, TokioClock,
};

/// Ensures a persistent directory strictly beneath `confined_root` exists as a real (non-symlink)
/// directory with `0o700` permissions on Unix.
///
/// OS/mount symlink ancestors at or above `confined_root` (such as macOS `/tmp -> /private/tmp`
/// or `/var -> /private/var`) are canonicalized safely, while **every** intermediate and leaf
/// component strictly beneath `confined_root` is checked via `symlink_metadata` so symlinks
/// inside the Dispatch-managed subtree are always rejected even when the target already exists.
pub fn ensure_persistent_restricted_dir_under(
    confined_root: &std::path::Path,
    path: &std::path::Path,
) -> std::io::Result<()> {
    if confined_root.as_os_str().is_empty() || path.as_os_str().is_empty() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "directory path must not be empty",
        ));
    }
    if confined_root
        .components()
        .any(|c| matches!(c, std::path::Component::ParentDir))
        || path
            .components()
            .any(|c| matches!(c, std::path::Component::ParentDir))
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "directory path must not contain `..`",
        ));
    }

    ensure_persistent_restricted_dir(confined_root)?;
    let canon_root = std::fs::canonicalize(confined_root)?;

    let rel = path
        .strip_prefix(confined_root)
        .or_else(|_| path.strip_prefix(&canon_root))
        .map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                format!(
                    "path `{}` escapes confined root `{}`",
                    path.display(),
                    confined_root.display()
                ),
            )
        })?;

    let mut current = canon_root;
    for component in rel.components() {
        match component {
            std::path::Component::CurDir => continue,
            std::path::Component::Normal(seg) => {
                current.push(seg);
            }
            _ => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    format!(
                        "invalid path component under confined root `{}`",
                        path.display()
                    ),
                ));
            }
        }
        match std::fs::symlink_metadata(&current) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::PermissionDenied,
                        format!(
                            "refusing to traverse or use symlinked directory `{}` under confined root",
                            current.display()
                        ),
                    ));
                }
                if !meta.is_dir() {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::AlreadyExists,
                        format!("path `{}` exists and is not a directory", current.display()),
                    ));
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                match std::fs::create_dir(&current) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                        let meta = std::fs::symlink_metadata(&current)?;
                        if meta.file_type().is_symlink() || !meta.is_dir() {
                            return Err(std::io::Error::new(
                                std::io::ErrorKind::PermissionDenied,
                                format!("path `{}` is not a real directory", current.display()),
                            ));
                        }
                    }
                    Err(e) => return Err(e),
                }
            }
            Err(err) => return Err(err),
        }
    }

    restrict_existing_dir_fd(&current)?;
    Ok(())
}

fn normalize_restricted_dir_path(path: &std::path::Path) -> std::path::PathBuf {
    let normalized: std::path::PathBuf = path.components().collect();
    if normalized.as_os_str().is_empty() {
        std::path::PathBuf::from(".")
    } else {
        normalized
    }
}

/// Opens an existing real directory without following symlinks (`O_NOFOLLOW | O_DIRECTORY`),
/// verifies metadata on the opened descriptor (`fstat`), and tightens its mode to `0o700` via
/// `fchmod` so validation and permission tightening operate on the exact same inode.
///
/// Returns `Ok(true)` when the directory existed and was restricted, `Ok(false)` when the path
/// does not exist (`NotFound`), or `Err` when the target is a symlink, non-directory, or
/// inaccessible.
#[cfg(unix)]
fn try_restrict_existing_dir_fd(path: &std::path::Path) -> std::io::Result<bool> {
    use std::os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _};

    let file = match std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_DIRECTORY)
        .open(path)
    {
        Ok(file) => file,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(err) if err.raw_os_error() == Some(libc::ELOOP) => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                format!("refusing to use symlinked directory `{}`", path.display()),
            ));
        }
        Err(err) if err.raw_os_error() == Some(libc::ENOTDIR) => {
            return match std::fs::symlink_metadata(path) {
                Ok(meta) if meta.file_type().is_symlink() => Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    format!("refusing to use symlinked directory `{}`", path.display()),
                )),
                Ok(meta) if !meta.is_dir() => Err(std::io::Error::new(
                    std::io::ErrorKind::AlreadyExists,
                    format!("path `{}` exists and is not a directory", path.display()),
                )),
                _ => Err(err),
            };
        }
        Err(err) => return Err(err),
    };

    let meta = file.metadata()?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            format!("path `{}` is not a real directory", path.display()),
        ));
    }
    file.set_permissions(std::fs::Permissions::from_mode(0o700))?;
    Ok(true)
}

#[cfg(not(unix))]
fn try_restrict_existing_dir_fd(path: &std::path::Path) -> std::io::Result<bool> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    format!("refusing to use symlinked directory `{}`", path.display()),
                ));
            }
            if !meta.is_dir() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::AlreadyExists,
                    format!("path `{}` exists and is not a directory", path.display()),
                ));
            }
            Ok(true)
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(err),
    }
}

fn restrict_existing_dir_fd(path: &std::path::Path) -> std::io::Result<()> {
    if try_restrict_existing_dir_fd(path)? {
        Ok(())
    } else {
        Err(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            format!(
                "directory `{}` disappeared before restricting permissions",
                path.display()
            ),
        ))
    }
}

/// Ensures a persistent directory exists as a real (non-symlink) directory with `0o700`
/// permissions on Unix.
///
/// Unlike ephemeral nonce sandbox helpers that fail on `AlreadyExists`, this helper tolerates
/// pre-existing real directories and canonicalizes OS/mount symlink ancestors (such as macOS
/// `/tmp -> /private/tmp` or `/var -> /private/var`), while failing closed on symlinks at the
/// target path or anywhere within newly created components, regular files, or permission errors.
pub(crate) fn ensure_persistent_restricted_dir(path: &std::path::Path) -> std::io::Result<()> {
    if path.as_os_str().is_empty() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "directory path must not be empty",
        ));
    }
    if path
        .components()
        .any(|c| matches!(c, std::path::Component::ParentDir))
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "directory path must not contain `..`",
        ));
    }

    // Strip trailing `/` and `.` segments so `O_NOFOLLOW` never traverses a symlinked target via
    // `/path/link/` or `/path/link/.`.
    let norm_path = normalize_restricted_dir_path(path);

    // Fast path: if the target already exists, open with `O_NOFOLLOW | O_DIRECTORY`, verify
    // metadata on the opened descriptor, and enforce 0o700 via `fchmod` on the exact same inode.
    if try_restrict_existing_dir_fd(&norm_path)? {
        return Ok(());
    }

    // Locate the longest existing ancestor and canonicalize it so OS symlink mounts
    // (e.g. `/tmp -> /private/tmp`) resolve cleanly, then create every missing segment
    // iteratively while rejecting any symlink or non-directory encountered along the tail.
    let mut ancestor = norm_path;
    let mut missing_tail: Vec<std::ffi::OsString> = Vec::new();
    loop {
        match std::fs::symlink_metadata(&ancestor) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    if missing_tail.is_empty() {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::PermissionDenied,
                            format!(
                                "refusing to use symlinked directory `{}`",
                                ancestor.display()
                            ),
                        ));
                    }
                    let canonical = std::fs::canonicalize(&ancestor)?;
                    if !canonical.is_dir() {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::PermissionDenied,
                            format!(
                                "symlinked ancestor `{}` does not resolve to a directory",
                                ancestor.display()
                            ),
                        ));
                    }
                    ancestor = canonical;
                    break;
                }
                if !meta.is_dir() {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::AlreadyExists,
                        format!(
                            "path `{}` exists and is not a directory",
                            ancestor.display()
                        ),
                    ));
                }
                ancestor = std::fs::canonicalize(&ancestor)?;
                break;
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                let Some(name) = ancestor.file_name() else {
                    return Err(err);
                };
                missing_tail.push(name.to_os_string());
                let Some(parent) = ancestor.parent() else {
                    return Err(err);
                };
                if parent.as_os_str().is_empty() {
                    ancestor = std::env::current_dir()?;
                    break;
                }
                ancestor = parent.to_path_buf();
            }
            Err(err) => return Err(err),
        }
    }

    for seg in missing_tail.into_iter().rev() {
        ancestor.push(seg);
        match std::fs::create_dir(&ancestor) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                let meta = std::fs::symlink_metadata(&ancestor)?;
                if meta.file_type().is_symlink() || !meta.is_dir() {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::PermissionDenied,
                        format!("path `{}` is not a real directory", ancestor.display()),
                    ));
                }
            }
            Err(e) => return Err(e),
        }
    }

    restrict_existing_dir_fd(&ancestor)?;
    Ok(())
}

/// Sends a Unix signal (`"0"`, `"TERM"`, or `"KILL"`) to process group `-pgid` with `LC_ALL=C`
/// so `classify_kill_output` receives deterministic English diagnostics.
///
/// Rejects `pgid == 0` fail-closed so we can never signal our own process group.
#[cfg(unix)]
pub(crate) fn signal_process_group(pgid: u32, signal: &'static str) -> Option<bool> {
    if pgid == 0 {
        return None;
    }
    let script = match signal {
        "0" => "kill -0 \"-$1\"",
        "TERM" => "kill -TERM \"-$1\"",
        "KILL" => "kill -KILL \"-$1\"",
        _ => return None,
    };
    let output = std::process::Command::new("/bin/sh")
        .args(["-c", script, "_", &pgid.to_string()])
        .env("LC_ALL", "C")
        .env("LANG", "C")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .output()
        .ok()?;
    let stderr = String::from_utf8_lossy(&output.stderr);
    antigravity_transport::classify_kill_output(output.status.code(), &stderr)
}

#[cfg(not(unix))]
pub(crate) fn signal_process_group(_pgid: u32, _signal: &'static str) -> Option<bool> {
    None
}

/// Returns `true` when no processes remain in process group `-pgid`.
///
/// On Unix, probes `kill -0 -pgid`; on non-Unix platforms without POSIX process groups,
/// returns `true` so callers do not stall for the full grace window after normal child exit.
#[cfg(unix)]
pub(crate) fn process_group_is_empty(pgid: u32) -> bool {
    signal_process_group(pgid, "0") == Some(false)
}

#[cfg(not(unix))]
pub(crate) fn process_group_is_empty(_pgid: u32) -> bool {
    true
}

/// Returns a sanitized `PATH` environment value containing only non-empty, absolute directories
/// so child-process `execvp` resolution matches bare-binary validation and never searches `.` or
/// relative working directories.
pub(crate) fn sanitized_absolute_path_env() -> Option<std::ffi::OsString> {
    let raw = std::env::var_os("PATH")?;
    let filtered: Vec<std::path::PathBuf> = std::env::split_paths(&raw)
        .filter(|dir| !dir.as_os_str().is_empty() && dir.is_absolute())
        .collect();
    if filtered.is_empty() {
        return None;
    }
    std::env::join_paths(filtered).ok()
}

/// Default HTTP/WS user-agent header sent by Dispatch runtime adapters.
pub const DEFAULT_RUNTIME_USER_AGENT: &str = concat!("dispatch-server/", env!("CARGO_PKG_VERSION"));
/// Default bounded response body limit (2 MiB) for runtime adapter HTTP responses.
pub const DEFAULT_MAX_RESPONSE_BYTES: usize = 2 * 1024 * 1024;
/// Maximum error body snippet size retained when formatting remote HTTP error responses.
pub(crate) const MAX_ERROR_BODY_BYTES: usize = 8 * 1024;
const MAX_ERROR_SNIPPET_CHARS: usize = 256;
const MIN_MAX_RESPONSE_BYTES: usize = 1024;

/// Abstraction over a concrete agent execution runtime (`Codex`, `CursorCloud`,
/// or `Antigravity`).
#[async_trait]
pub trait RuntimeAdapter: Send + Sync {
    /// Returns the [`RuntimeKind`] implemented by this adapter.
    fn kind(&self) -> RuntimeKind;

    /// Launches a per-ticket isolated execution session with deterministic idempotency protection.
    async fn launch(&self, req: RuntimeLaunchRequest)
    -> Result<RuntimeLaunchReceipt, RuntimeError>;

    /// Polls current execution/session status without spuriously killing an active run.
    async fn poll_status(
        &self,
        handle: &RuntimeSessionHandle,
    ) -> Result<RuntimeSessionStatus, RuntimeError>;

    /// Requests a graceful soft checkpoint / yield (e.g., at the 45-minute guardrail mark).
    async fn request_checkpoint(
        &self,
        handle: &RuntimeSessionHandle,
        reason: &str,
    ) -> Result<CheckpointAck, RuntimeError>;

    /// Requests cancellation and honestly verifies whether termination was confirmed.
    ///
    /// Adapters MUST return [`RuntimeStopVerification::ConfirmedStopped`] ONLY when the runtime
    /// confirms the execution has terminated; ambiguous or transport-failed stops MUST return
    /// [`RuntimeStopVerification::Unknown`] or [`RuntimeStopVerification::StillRunning`].
    async fn cancel(
        &self,
        handle: &RuntimeSessionHandle,
        reason: &str,
    ) -> Result<RuntimeStopVerification, RuntimeError>;

    /// Re-attaches and probes an in-flight session after a transport disconnect without
    /// spuriously terminating an authorized run.
    async fn reattach(
        &self,
        handle: &RuntimeSessionHandle,
    ) -> Result<RuntimeSessionStatus, RuntimeError>;

    /// Releases adapter-level occupancy locks (such as per-agent slots) once the
    /// coordinator explicitly reconciles an `UnknownHold` execution (for example after an
    /// `AmbiguousLaunch` that never returned a [`RuntimeSessionHandle`]).
    async fn release_reconciled_slot(
        &self,
        _execution_id: &ExecutionId,
        _agent_id: &AgentId,
        _host_id: Option<&HostId>,
    ) {
    }

    /// Checks whether the adapter already holds a durable local terminal tombstone for `handle`
    /// without performing remote network I/O, returning `(outcome, exited_at, detail)` so
    /// cancellation or post-crash reconciliation preserves natural `Completed`/`Failed` exits and
    /// their exact confirmation timestamp.
    async fn cached_terminal_outcome(
        &self,
        _handle: &RuntimeSessionHandle,
    ) -> Option<(TerminalOutcome, Option<DateTime<Utc>>, String)> {
        None
    }

    /// Notifies the adapter that `handle` was recovered from durable storage on coordinator
    /// restart so adapter-local cleanup mappings (such as local state tombstones) stay
    /// synchronized across restarts.
    async fn on_session_rehydrated(&self, _handle: &RuntimeSessionHandle) {}
}

/// Registry mapping [`RuntimeKind`] variants to concrete [`RuntimeAdapter`] implementations.
#[derive(Default)]
pub struct RuntimeRegistry {
    adapters: BTreeMap<RuntimeKind, Arc<dyn RuntimeAdapter>>,
}

impl RuntimeRegistry {
    /// Creates an empty [`RuntimeRegistry`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a runtime adapter under its declared [`RuntimeAdapter::kind`], replacing any
    /// previously registered adapter for the same kind.
    pub fn register(&mut self, adapter: Arc<dyn RuntimeAdapter>) -> &mut Self {
        self.adapters.insert(adapter.kind(), adapter);
        self
    }

    /// Looks up the registered adapter for `kind`.
    pub fn adapter(&self, kind: RuntimeKind) -> Result<Arc<dyn RuntimeAdapter>, RuntimeError> {
        self.adapters
            .get(&kind)
            .cloned()
            .ok_or(RuntimeError::AdapterNotRegistered(kind))
    }

    /// Returns `true` when an adapter is registered for `kind`.
    pub fn contains(&self, kind: RuntimeKind) -> bool {
        self.adapters.contains_key(&kind)
    }

    /// Returns all registered [`RuntimeKind`] entries in deterministic order.
    pub fn registered_kinds(&self) -> Vec<RuntimeKind> {
        self.adapters.keys().copied().collect()
    }
}

impl std::fmt::Debug for RuntimeRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RuntimeRegistry")
            .field("registered_kinds", &self.registered_kinds())
            .finish()
    }
}

/// Validates an outbound HTTP(S) runtime endpoint URL:
/// - Enforces `https://` for all non-loopback hosts.
/// - Permits `http://` strictly for loopback hosts (`localhost`, `127.0.0.1`, `::1`) for local
///   mock testing.
/// - Rejects embedded credentials, query strings, fragments, port `0`, backslashes, and control
///   characters.
pub(crate) fn validate_http_endpoint_url(
    field: &'static str,
    raw: &str,
) -> Result<Url, RuntimeError> {
    let parsed = parse_clean_endpoint_url(field, raw)?;
    let Some(host) = parsed.host() else {
        return Err(RuntimeError::InvalidConfig {
            field,
            reason: "URL must include a host".to_string(),
        });
    };
    match parsed.scheme() {
        "https" => Ok(parsed),
        "http" if is_loopback_host(&host) => Ok(parsed),
        "http" => Err(RuntimeError::InvalidConfig {
            field,
            reason: "plaintext http is only permitted for loopback hosts (localhost, 127.0.0.1, ::1); use https for remote endpoints".to_string(),
        }),
        _ => Err(RuntimeError::InvalidConfig {
            field,
            reason: "scheme must be https (or http for loopback hosts)".to_string(),
        }),
    }
}

/// Validates an outbound WebSocket runtime endpoint URL:
/// - Enforces `wss://` for all non-loopback hosts.
/// - Permits `ws://` strictly for loopback hosts (`localhost`, `127.0.0.1`, `::1`) for local
///   mock testing.
/// - Rejects embedded credentials, query strings, fragments, port `0`, backslashes, and control
///   characters.
pub(crate) fn validate_ws_endpoint_url(
    field: &'static str,
    raw: &str,
) -> Result<Url, RuntimeError> {
    let parsed = parse_clean_endpoint_url(field, raw)?;
    let Some(host) = parsed.host() else {
        return Err(RuntimeError::InvalidConfig {
            field,
            reason: "URL must include a host".to_string(),
        });
    };
    match parsed.scheme() {
        "wss" => Ok(parsed),
        "ws" if is_loopback_host(&host) => Ok(parsed),
        "ws" => Err(RuntimeError::InvalidConfig {
            field,
            reason: "plaintext ws is only permitted for loopback hosts (localhost, 127.0.0.1, ::1); use wss for remote endpoints".to_string(),
        }),
        _ => Err(RuntimeError::InvalidConfig {
            field,
            reason: "scheme must be wss (or ws for loopback hosts)".to_string(),
        }),
    }
}

fn parse_clean_endpoint_url(field: &'static str, raw: &str) -> Result<Url, RuntimeError> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.contains('\\')
        || !trimmed.bytes().all(|b| b.is_ascii_graphic())
    {
        return Err(RuntimeError::InvalidConfig {
            field,
            reason: "URL must contain only printable ASCII characters without control chars"
                .to_string(),
        });
    }
    let parsed = Url::parse(trimmed).map_err(|_| RuntimeError::InvalidConfig {
        field,
        reason: "malformed URL".to_string(),
    })?;
    if !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
        || parsed.port() == Some(0)
    {
        return Err(RuntimeError::InvalidConfig {
            field,
            reason: "URL must not contain credentials, query, fragment, or port 0".to_string(),
        });
    }
    Ok(parsed)
}

pub(crate) fn is_loopback_host(host: &Host<&str>) -> bool {
    match host {
        Host::Domain(domain) => domain.eq_ignore_ascii_case("localhost"),
        Host::Ipv4(ip) => ip.is_loopback(),
        Host::Ipv6(ip) => ip.is_loopback(),
    }
}

pub(crate) fn is_forbidden_always_v4(v4: std::net::Ipv4Addr) -> bool {
    v4.is_link_local()
        || v4.is_unspecified()
        || v4.is_multicast()
        || v4.is_broadcast()
        || v4.is_documentation()
        || v4.octets()[0] == 0
}

pub(crate) fn is_local_or_private_v4(v4: std::net::Ipv4Addr) -> bool {
    let o = v4.octets();
    let is_cgnat = o[0] == 100 && (o[1] & 0xc0) == 64;
    v4.is_loopback() || v4.is_private() || is_cgnat
}

pub(crate) fn is_forbidden_always_ip(ip: std::net::IpAddr) -> bool {
    match ip {
        std::net::IpAddr::V4(v4) => is_forbidden_always_v4(v4),
        std::net::IpAddr::V6(v6) => {
            if let Some(v4) = v6.to_ipv4_mapped() {
                return is_forbidden_always_v4(v4);
            }
            v6.is_unspecified() || v6.is_multicast() || v6.is_unicast_link_local()
        }
    }
}

pub(crate) fn is_local_or_private_ip(ip: std::net::IpAddr) -> bool {
    match ip {
        std::net::IpAddr::V4(v4) => is_local_or_private_v4(v4),
        std::net::IpAddr::V6(v6) => {
            if let Some(v4) = v6.to_ipv4_mapped() {
                return is_local_or_private_v4(v4);
            }
            v6.is_loopback() || v6.is_unique_local()
        }
    }
}

pub(crate) fn is_loopback_ip(ip: std::net::IpAddr) -> bool {
    match ip {
        std::net::IpAddr::V4(v4) => v4.is_loopback(),
        std::net::IpAddr::V6(v6) => v6
            .to_ipv4_mapped()
            .map(|v4| v4.is_loopback())
            .unwrap_or_else(|| v6.is_loopback()),
    }
}

/// Resolves and validates the target WebSocket endpoint's IP addresses before connecting so
/// subsequent TCP/TLS dials can be pinned to the validated [`std::net::SocketAddr`] list without
/// DNS-rebinding TOCTOU.
pub(crate) async fn resolve_and_validate_ws_addrs(
    parsed: &Url,
    allow_local_or_private: bool,
    forbidden_loopback_ports: &[u16],
) -> Result<Vec<std::net::SocketAddr>, String> {
    let port = parsed
        .port_or_known_default()
        .ok_or_else(|| "WebSocket URL has an unsupported scheme".to_string())?;
    let addrs: Vec<std::net::SocketAddr> = match parsed.host() {
        Some(Host::Ipv4(v4)) => vec![std::net::SocketAddr::new(std::net::IpAddr::V4(v4), port)],
        Some(Host::Ipv6(v6)) => vec![std::net::SocketAddr::new(std::net::IpAddr::V6(v6), port)],
        Some(Host::Domain(domain)) => tokio::net::lookup_host((domain, port))
            .await
            .map_err(|_| "WebSocket host failed DNS resolution".to_string())?
            .collect(),
        None => return Err("WebSocket URL must include a host".to_string()),
    };
    if addrs.is_empty() {
        return Err("WebSocket host did not resolve to any IP address".to_string());
    }
    for addr in &addrs {
        let ip = addr.ip();
        if is_forbidden_always_ip(ip) {
            return Err(
                "WebSocket URL must not resolve to link-local, metadata, or unroutable IP addresses"
                    .to_string(),
            );
        }
        if is_loopback_ip(ip) && forbidden_loopback_ports.contains(&port) {
            return Err(
                "WebSocket URL cannot target an active Dispatch-managed local Codex port"
                    .to_string(),
            );
        }
        if !allow_local_or_private && is_local_or_private_ip(ip) {
            return Err(
                "local or private external_ws URLs are disabled by server policy".to_string(),
            );
        }
    }
    Ok(addrs)
}

/// Dials a WebSocket connection strictly to one of the pre-validated [`std::net::SocketAddr`]
/// endpoints while preserving the original hostname in `req` for HTTP `Host` and TLS SNI
/// certificate verification (eliminating DNS-rebinding TOCTOU).
pub(crate) async fn connect_pinned_ws(
    req: http::Request<()>,
    addrs: &[std::net::SocketAddr],
    ws_cfg: tokio_tungstenite::tungstenite::protocol::WebSocketConfig,
    budget: Duration,
) -> Result<
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
    String,
> {
    if addrs.is_empty() {
        return Err("no validated WebSocket target addresses available".to_string());
    }
    let deadline = tokio::time::Instant::now() + budget;
    let mut last_tcp_err = None;
    let mut connected_stream = None;
    for addr in addrs {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        if rem.is_zero() {
            return Err("WebSocket connect timed out".to_string());
        }
        let per_addr = rem
            .min(Duration::from_secs(2))
            .max(Duration::from_millis(250))
            .min(rem);
        match tokio::time::timeout(per_addr, tokio::net::TcpStream::connect(*addr)).await {
            Ok(Ok(stream)) => {
                connected_stream = Some(stream);
                break;
            }
            Ok(Err(err)) => {
                last_tcp_err = Some(err.to_string());
            }
            Err(_) => {
                last_tcp_err = Some(format!("WebSocket TCP connect timed out for {addr}"));
                continue;
            }
        }
    }
    let stream = connected_stream.ok_or_else(|| {
        last_tcp_err
            .map(|e| format!("WebSocket TCP connect failed: {e}"))
            .unwrap_or_else(|| "WebSocket TCP connect failed".to_string())
    })?;

    let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
    if rem.is_zero() {
        return Err("WebSocket TLS/upgrade timed out".to_string());
    }
    let (ws, _) = tokio::time::timeout(
        rem,
        tokio_tungstenite::client_async_tls_with_config(req, stream, Some(ws_cfg), None),
    )
    .await
    .map_err(|_| "WebSocket TLS/upgrade timed out".to_string())?
    .map_err(|err| format!("WebSocket upgrade failed: {err}"))?;
    Ok(ws)
}

/// Validates standard bounded-response configuration fields.
pub(crate) fn validate_max_response_bytes(
    field: &'static str,
    max_bytes: usize,
) -> Result<(), RuntimeError> {
    if max_bytes < MIN_MAX_RESPONSE_BYTES {
        return Err(RuntimeError::InvalidConfig {
            field,
            reason: format!("must be at least {MIN_MAX_RESPONSE_BYTES} bytes"),
        });
    }
    Ok(())
}

/// Replaces every non-empty secret occurrence in `text` with `[REDACTED]`.
pub(crate) fn redact_secrets(text: &str, secrets: &[&str]) -> String {
    let mut out = text.to_string();
    for secret in secrets {
        if !secret.is_empty() {
            out = out.replace(secret, "[REDACTED]");
        }
    }
    out
}

/// Builds a pure-Rust `rustls` `reqwest::Client` with redirects strictly disabled so bearer
/// tokens and API keys can never be forwarded across HTTP redirects.
pub(crate) fn build_secure_http_client(
    timeout: Duration,
    user_agent: &str,
) -> Result<reqwest::Client, RuntimeError> {
    if timeout.is_zero() {
        return Err(RuntimeError::InvalidConfig {
            field: "request_timeout",
            reason: "timeout must be strictly greater than zero".to_string(),
        });
    }
    if user_agent.trim().is_empty()
        || user_agent.bytes().any(|b| b.is_ascii_control())
        || http::header::HeaderValue::from_str(user_agent).is_err()
    {
        return Err(RuntimeError::InvalidConfig {
            field: "user_agent",
            reason: "user_agent must be a non-empty valid HTTP header without control chars"
                .to_string(),
        });
    }
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(timeout)
        .user_agent(user_agent)
        .build()
        .map_err(|err| RuntimeError::InvalidConfig {
            field: "http_client",
            reason: format!("failed to construct HTTP client: {err}"),
        })
}

/// Resolves and validates `base_url` against destination host/IP security policy and returns a
/// DNS-pinned `reqwest::Client` (`Policy::none()` + `resolve_to_addrs`) to eliminate DNS-rebinding
/// TOCTOU on live Cursor Cloud API requests.
pub(crate) async fn build_pinned_cursor_http_client(
    base_url: &Url,
    timeout: Duration,
    user_agent: &str,
    enforce_public_ip: bool,
    allowed_hosts: &[String],
) -> Result<reqwest::Client, String> {
    let Some(host_str) = base_url.host_str() else {
        return Err("API base URL must include a host".to_string());
    };
    let host_lower = host_str.trim_end_matches('.').to_ascii_lowercase();
    if enforce_public_ip {
        if base_url.scheme() != "https" {
            return Err("Cursor Cloud API base URL must use https://".to_string());
        }
        if host_lower == "localhost"
            || host_lower.ends_with(".localhost")
            || host_lower.ends_with(".local")
            || host_lower.ends_with(".internal")
        {
            return Err(
                "Cursor Cloud API base URL must not target local or internal hostnames".to_string(),
            );
        }
        let host_allowed = host_lower == "api.cursor.com"
            || host_lower.ends_with(".cursor.com")
            || allowed_hosts.iter().any(|h| h == &host_lower);
        if !host_allowed {
            return Err(
                "Cursor Cloud API base URL host is not in the configured allowlist".to_string(),
            );
        }
    }
    let port = base_url
        .port_or_known_default()
        .ok_or_else(|| "Cursor Cloud API base URL has an unsupported scheme".to_string())?;
    let addrs: Vec<std::net::SocketAddr> = match base_url.host() {
        Some(Host::Ipv4(v4)) => vec![std::net::SocketAddr::new(std::net::IpAddr::V4(v4), port)],
        Some(Host::Ipv6(v6)) => vec![std::net::SocketAddr::new(std::net::IpAddr::V6(v6), port)],
        Some(Host::Domain(domain)) => tokio::net::lookup_host((domain, port))
            .await
            .map_err(|_| "Cursor Cloud API host failed DNS resolution".to_string())?
            .collect(),
        None => return Err("Cursor Cloud API base URL must include a host".to_string()),
    };
    if addrs.is_empty() {
        return Err("Cursor Cloud API host did not resolve to any IP address".to_string());
    }
    for addr in &addrs {
        let ip = addr.ip();
        if is_forbidden_always_ip(ip) {
            return Err(
                "Cursor Cloud API URL must not resolve to link-local, metadata, or unroutable IP addresses"
                    .to_string(),
            );
        }
        if enforce_public_ip && is_local_or_private_ip(ip) {
            return Err(
                "Cursor Cloud API URL must not resolve to loopback or private network addresses"
                    .to_string(),
            );
        }
    }
    let mut builder = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(timeout)
        .user_agent(user_agent);
    if enforce_public_ip {
        builder = builder.https_only(true);
    }
    if matches!(base_url.host(), Some(Host::Domain(_))) {
        builder = builder.resolve_to_addrs(host_str, &addrs);
    }
    builder
        .build()
        .map_err(|err| format!("failed to construct pinned HTTP client: {err}"))
}

/// Reads an HTTP response body up to `max_bytes`, failing closed with
/// [`RuntimeError::ResponseTooLarge`] if exceeded.
pub(crate) async fn read_bounded_http_body(
    response: &mut reqwest::Response,
    max_bytes: usize,
    runtime: RuntimeKind,
    secrets: &[&str],
) -> Result<Vec<u8>, RuntimeError> {
    if let Some(len) = response.content_length()
        && len > max_bytes as u64
    {
        return Err(RuntimeError::ResponseTooLarge { runtime, max_bytes });
    }
    let mut buf = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|err| RuntimeError::Transport {
            runtime,
            message: redact_secrets(&err.to_string(), secrets),
        })?
    {
        if buf.len().saturating_add(chunk.len()) > max_bytes {
            return Err(RuntimeError::ResponseTooLarge { runtime, max_bytes });
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(buf)
}

/// Reads a truncated, redacted snippet of an HTTP error response body for diagnostics.
pub(crate) async fn read_redacted_error_snippet(
    response: &mut reqwest::Response,
    secrets: &[&str],
) -> String {
    let mut buf = Vec::new();
    while let Ok(Some(chunk)) = response.chunk().await {
        let remaining = MAX_ERROR_BODY_BYTES.saturating_sub(buf.len());
        buf.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
        if buf.len() >= MAX_ERROR_BODY_BYTES {
            break;
        }
    }
    let raw = String::from_utf8_lossy(&buf);
    let redacted = redact_secrets(&raw, secrets);
    let mut snippet = String::new();
    for (idx, ch) in redacted.chars().enumerate() {
        if idx >= MAX_ERROR_SNIPPET_CHARS {
            snippet.push_str("...");
            break;
        }
        snippet.push(ch);
    }
    snippet.trim().to_string()
}

/// Ensures a runtime adapter received a request or handle matching its own [`RuntimeKind`].
pub(crate) fn ensure_runtime_kind(
    expected: RuntimeKind,
    actual: RuntimeKind,
) -> Result<(), RuntimeError> {
    if expected != actual {
        return Err(RuntimeError::RuntimeMismatch { expected, actual });
    }
    Ok(())
}

/// Validates a remote/local `session_id` before storing or encoding it into an authenticated URL
/// path segment, rejecting path traversal (`..`, `/`, `\`), query/fragment injection (`?`, `#`,
/// `%`), whitespace, and control characters.
pub(crate) fn validate_session_id(
    runtime: RuntimeKind,
    session_id: &str,
) -> Result<(), RuntimeError> {
    if session_id.is_empty()
        || session_id.len() > 128
        || session_id != session_id.trim()
        || session_id == "."
        || session_id == ".."
        || session_id.contains("..")
        || !session_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-' | b':'))
    {
        return Err(RuntimeError::Protocol {
            runtime,
            message: "invalid session_id: must be 1..=128 safe path-segment characters".to_string(),
        });
    }
    Ok(())
}

/// Safely constructs an endpoint URL containing a validated `session_id` as a single path segment
/// via [`Url::path_segments_mut`], preventing raw string interpolation and path/query injection.
pub(crate) fn build_session_url(
    base_url: &Url,
    prefix_segments: &[&str],
    session_id: &str,
    suffix_segments: &[&str],
    runtime: RuntimeKind,
) -> Result<Url, RuntimeError> {
    validate_session_id(runtime, session_id)?;
    let mut url = base_url.clone();
    {
        let mut segments = url
            .path_segments_mut()
            .map_err(|_| RuntimeError::Protocol {
                runtime,
                message: "base URL cannot be a base for session path segments".to_string(),
            })?;
        segments.pop_if_empty();
        for seg in prefix_segments {
            segments.push(seg);
        }
        segments.push(session_id);
        for seg in suffix_segments {
            segments.push(seg);
        }
    }
    Ok(url)
}

/// Evaluates a remote cancel/stop response with strict fail-closed precedence:
/// - `confirmed_stopped == Some(false)` ALWAYS prevents returning a confirmed terminal stop.
/// - Natural terminal states (`completed`, `succeeded`, `failed`) map to
///   [`RuntimeStopVerification::AlreadyTerminal`] so executions that finished naturally right
///   before `cancel()` arrived are preserved instead of trapped in `UnknownHold` or clobbered to
///   `Cancelled`.
/// - Active/in-progress states (`still_running`, `running`, `stopping`, `queued`, `cancelling`,
///   `pending`), contradictory fields (`completed` + `failed`, or running + terminal), and
///   unrecognized status/verification tokens fail closed to `StillRunning` or `Unknown`.
#[cfg(test)]
pub(crate) fn evaluate_stop_verification(
    confirmed_stopped: Option<bool>,
    verification: Option<&str>,
    status: Option<&str>,
    detail: Option<String>,
    fallback_unknown: &str,
) -> RuntimeStopVerification {
    let detail = detail.filter(|s| !s.trim().is_empty());

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum StopToken {
        Absent,
        Stopped,
        NaturalCompleted,
        NaturalFailed,
        Running,
        Unknown,
    }

    let classify = |raw: Option<&str>| -> StopToken {
        match raw.map(str::trim).filter(|s| !s.is_empty()) {
            None => StopToken::Absent,
            Some("confirmed_stopped" | "stopped" | "cancelled") => StopToken::Stopped,
            Some("completed" | "succeeded") => StopToken::NaturalCompleted,
            Some("failed") => StopToken::NaturalFailed,
            Some(
                "still_running" | "running" | "stopping" | "queued" | "cancelling" | "pending",
            ) => StopToken::Running,
            Some(_) => StopToken::Unknown,
        }
    };

    let v = classify(verification);
    let s = classify(status);
    let says_stopped = v == StopToken::Stopped || s == StopToken::Stopped;
    let says_completed = v == StopToken::NaturalCompleted || s == StopToken::NaturalCompleted;
    let says_failed = v == StopToken::NaturalFailed || s == StopToken::NaturalFailed;
    let says_terminal = says_stopped || says_completed || says_failed;
    let says_running = v == StopToken::Running || s == StopToken::Running;
    let says_unknown = v == StopToken::Unknown || s == StopToken::Unknown;

    // Fail closed if `confirmed_stopped` explicitly says false.
    if confirmed_stopped == Some(false) {
        if says_terminal || says_unknown {
            return RuntimeStopVerification::Unknown {
                reason: detail.unwrap_or_else(|| {
                    "contradictory stop response: confirmed_stopped=false with terminal/unknown indicator".to_string()
                }),
            };
        }
        return RuntimeStopVerification::StillRunning { detail };
    }

    // Fail closed if any field reports unknown/unrecognized or contradicts another field.
    if says_unknown {
        return RuntimeStopVerification::Unknown {
            reason: detail.unwrap_or_else(|| fallback_unknown.to_string()),
        };
    }
    if says_completed && says_failed {
        return RuntimeStopVerification::Unknown {
            reason: detail.unwrap_or_else(|| {
                "contradictory stop response: both completed and failed indicators present"
                    .to_string()
            }),
        };
    }
    if says_running {
        if confirmed_stopped == Some(true) || says_terminal {
            return RuntimeStopVerification::Unknown {
                reason: detail.unwrap_or_else(|| {
                    "contradictory stop response: both running and terminal indicators present"
                        .to_string()
                }),
            };
        }
        return RuntimeStopVerification::StillRunning { detail };
    }

    if says_completed {
        return RuntimeStopVerification::AlreadyTerminal {
            outcome: TerminalOutcome::Completed,
            detail,
        };
    }
    if says_failed {
        return RuntimeStopVerification::AlreadyTerminal {
            outcome: TerminalOutcome::Failed,
            detail,
        };
    }
    if confirmed_stopped == Some(true) || says_stopped {
        return RuntimeStopVerification::ConfirmedStopped { detail };
    }

    RuntimeStopVerification::Unknown {
        reason: detail.unwrap_or_else(|| fallback_unknown.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::antigravity_transport::classify_kill_output;

    #[test]
    fn evaluate_stop_verification_preserves_natural_terminal_and_fails_closed_on_contradictions() {
        assert_eq!(
            evaluate_stop_verification(Some(true), None, Some("completed"), None, "unknown"),
            RuntimeStopVerification::AlreadyTerminal {
                outcome: TerminalOutcome::Completed,
                detail: None,
            }
        );
        assert_eq!(
            evaluate_stop_verification(
                Some(true),
                Some("confirmed_stopped"),
                Some("succeeded"),
                Some("finished naturally".to_string()),
                "unknown",
            ),
            RuntimeStopVerification::AlreadyTerminal {
                outcome: TerminalOutcome::Completed,
                detail: Some("finished naturally".to_string()),
            }
        );
        assert_eq!(
            evaluate_stop_verification(None, None, Some("failed"), None, "unknown"),
            RuntimeStopVerification::AlreadyTerminal {
                outcome: TerminalOutcome::Failed,
                detail: None,
            }
        );
        assert!(matches!(
            evaluate_stop_verification(Some(false), None, Some("completed"), None, "unknown"),
            RuntimeStopVerification::Unknown { .. }
        ));
        assert!(matches!(
            evaluate_stop_verification(None, Some("completed"), Some("failed"), None, "unknown"),
            RuntimeStopVerification::Unknown { .. }
        ));
        assert!(matches!(
            evaluate_stop_verification(None, Some("running"), Some("completed"), None, "unknown"),
            RuntimeStopVerification::Unknown { .. }
        ));
        assert_eq!(
            evaluate_stop_verification(Some(true), None, Some("cancelled"), None, "unknown"),
            RuntimeStopVerification::ConfirmedStopped { detail: None }
        );
    }

    #[test]
    fn classify_kill_output_distinguishes_esrch_from_eperm_and_shell_errors() {
        assert_eq!(classify_kill_output(Some(0), ""), Some(true));
        assert_eq!(
            classify_kill_output(Some(1), "_: 1: kill: No such process\n"),
            Some(false)
        );
        assert_eq!(
            classify_kill_output(Some(1), "sh: line 0: kill: (-123) - No such process\n"),
            Some(false)
        );
        // EPERM must fail closed to Unknown (`None`), never `Some(false)`!
        assert_eq!(
            classify_kill_output(Some(1), "_: 1: kill: Operation not permitted\n"),
            None
        );
        assert_eq!(
            classify_kill_output(Some(1), "kill: permission denied\n"),
            None
        );
        // Empty stderr on non-zero exit, unexpected exit codes, or signal termination -> `None`!
        assert_eq!(classify_kill_output(Some(1), ""), None);
        assert_eq!(classify_kill_output(Some(2), "No such process"), None);
        assert_eq!(classify_kill_output(Some(127), "kill: not found"), None);
        assert_eq!(classify_kill_output(None, "No such process"), None);
    }

    #[cfg(unix)]
    #[test]
    fn ensure_persistent_restricted_dir_uses_nofollow_fchmod_and_rejects_symlinks_and_files() {
        use std::os::unix::fs::PermissionsExt as _;

        let dir = tempfile::tempdir().expect("tempdir");

        // 1. Existing 0o755 directory is tightened to 0o700 via descriptor-based fchmod.
        let existing = dir.path().join("existing-0755");
        std::fs::create_dir(&existing).expect("mkdir existing");
        std::fs::set_permissions(&existing, std::fs::Permissions::from_mode(0o755))
            .expect("chmod 0o755");
        ensure_persistent_restricted_dir(&existing).expect("existing dir should tighten");
        let existing_mode = std::fs::metadata(&existing)
            .expect("metadata existing")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(existing_mode, 0o700);

        // 2. Symlinked target (including trailing `/` and `/.`) fails closed with PermissionDenied
        //    without altering target directory permissions.
        let target = dir.path().join("symlink-target-0755");
        std::fs::create_dir(&target).expect("mkdir target");
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o755))
            .expect("chmod target 0o755");
        let link = dir.path().join("dir-link");
        std::os::unix::fs::symlink(&target, &link).expect("symlink");
        for candidate in [
            link.clone(),
            std::path::PathBuf::from(format!("{}/", link.display())),
            std::path::PathBuf::from(format!("{}/.", link.display())),
        ] {
            let err = ensure_persistent_restricted_dir(&candidate)
                .expect_err("symlinked dir must be rejected");
            assert_eq!(
                err.kind(),
                std::io::ErrorKind::PermissionDenied,
                "expected PermissionDenied for `{}`: {err}",
                candidate.display()
            );
        }
        let target_mode = std::fs::metadata(&target)
            .expect("metadata target")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(
            target_mode, 0o755,
            "symlinked target directory must not have permissions mutated"
        );

        // 3. Regular file at target path fails closed with AlreadyExists.
        let reg_file = dir.path().join("not-a-dir");
        std::fs::write(&reg_file, b"hello").expect("write file");
        let file_err =
            ensure_persistent_restricted_dir(&reg_file).expect_err("regular file must be rejected");
        assert_eq!(file_err.kind(), std::io::ErrorKind::AlreadyExists);

        // 4. Multi-segment missing directory is created and restricted to 0o700.
        let nested = dir.path().join("nested").join("leaf");
        ensure_persistent_restricted_dir(&nested).expect("nested dir creation");
        let nested_mode = std::fs::metadata(&nested)
            .expect("metadata nested")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(nested_mode, 0o700);
    }
}
