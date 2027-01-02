//! ACP MCP bridge fingerprinting, per-session dynamic token files, and capability probing.

use std::collections::HashMap;
use std::fmt;
use std::io::{Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};

use super::super::super::types::McpBridgeConfig;
use super::super::sandbox::{generate_acp_sandbox_nonce, resolve_acp_abs_path};
use super::super::types::ChatProviderError;
use super::transport::signal_acp_process_group;

/// Keys ignored when building or fingerprinting ACP `mcpServers[0].env` so credentials are
/// strictly controlled by Dispatch and ephemeral per-turn IDs (`DISPATCH_CHAT_TURN_ID`,
/// `DISPATCH_COMMS_TURN_ID`) never bust warm per-session MCP pooling.
fn is_acp_mcp_ignored_extra_env_key(key: &str) -> bool {
    key.eq_ignore_ascii_case("DISPATCH_MCP_BIN")
        || key.eq_ignore_ascii_case("DISPATCH_MCP_URL")
        || key.eq_ignore_ascii_case("DISPATCH_SERVER_URL")
        || key.eq_ignore_ascii_case("DISPATCH_WORKER_TOKEN")
        || key.eq_ignore_ascii_case("DISPATCH_WORKER_TOKEN_FILE")
        || key.eq_ignore_ascii_case("DISPATCH_CHAT_TURN_ID")
        || key.eq_ignore_ascii_case("DISPATCH_COMMS_TURN_ID")
}

pub(super) fn fingerprint_mcp_bridge(
    mcp_bin: &str,
    bridge: Option<&McpBridgeConfig>,
) -> Option<[u8; 32]> {
    let bridge = bridge?;
    let mut hasher = Sha256::new();
    let resolved_bin = {
        let trimmed = mcp_bin.trim();
        if trimmed.is_empty() {
            "dispatch-mcp"
        } else {
            trimmed
        }
    };
    hasher.update((resolved_bin.len() as u64).to_le_bytes());
    hasher.update(resolved_bin.as_bytes());
    hasher.update((bridge.endpoint_url.len() as u64).to_le_bytes());
    hasher.update(bridge.endpoint_url.as_bytes());
    hasher.update([u8::from(bridge.comms_room_scoped)]);
    for (k, v) in &bridge.extra_env {
        if is_acp_mcp_ignored_extra_env_key(k) {
            continue;
        }
        hasher.update((k.len() as u64).to_le_bytes());
        hasher.update(k.as_bytes());
        hasher.update((v.len() as u64).to_le_bytes());
        hasher.update(v.as_bytes());
    }
    Some(hasher.finalize().into())
}

/// Owner-restricted (`0700` dir / `0600` file) per-session token file backing warm pooled
/// MCP-attached ACP sessions.
///
/// The token file is atomically populated before each turn begins and atomically wiped to 0 bytes
/// on every turn exit path so idle pooled `dispatch-mcp` processes fail closed without valid
/// credentials on disk. Dropping this handle wipes and removes the entire private directory.
pub(super) struct AcpMcpTokenFile {
    dir: tempfile::TempDir,
    path: PathBuf,
    path_str: String,
}

impl fmt::Debug for AcpMcpTokenFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AcpMcpTokenFile")
            .field("path", &self.path)
            .finish()
    }
}

impl AcpMcpTokenFile {
    pub(super) fn create() -> Result<Self, ChatProviderError> {
        let base_tmp = resolve_acp_abs_path(&std::env::temp_dir())?;
        let dir = tempfile::Builder::new()
            .prefix("dispatch-acp-mcp-")
            .tempdir_in(&base_tmp)
            .map_err(|err| ChatProviderError::Unavailable {
                reason: format!("failed to establish isolated ACP MCP token directory: {err}"),
                retryable: false,
            })?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).map_err(
                |err| ChatProviderError::Unavailable {
                    reason: format!("failed to secure 0700 ACP MCP token directory: {err}"),
                    retryable: false,
                },
            )?;
            let meta = std::fs::symlink_metadata(dir.path()).map_err(|err| {
                ChatProviderError::Unavailable {
                    reason: format!("failed to verify ACP MCP token directory: {err}"),
                    retryable: false,
                }
            })?;
            if !meta.file_type().is_dir() || (meta.permissions().mode() & 0o777) != 0o700 {
                return Err(ChatProviderError::Unavailable {
                    reason: "ACP MCP token directory failed 0700 permission verification"
                        .to_string(),
                    retryable: false,
                });
            }
        }
        let path = dir.path().join("worker-token");
        let Some(path_str) = path.to_str().map(str::to_string) else {
            return Err(ChatProviderError::Unavailable {
                reason: "ACP MCP token file path is not valid UTF-8".to_string(),
                retryable: false,
            });
        };
        Ok(Self {
            dir,
            path,
            path_str,
        })
    }

    pub(super) fn path_str(&self) -> &str {
        &self.path_str
    }

    fn atomic_replace_bytes_io(&self, bytes: &[u8]) -> std::io::Result<()> {
        let tmp_path = self
            .dir
            .path()
            .join(format!("worker-token.tmp-{}", generate_acp_sandbox_nonce()));
        let write_result: std::io::Result<()> = (|| {
            let mut opts = std::fs::OpenOptions::new();
            opts.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt as _;
                opts.mode(0o600);
            }
            let mut file = opts.open(&tmp_path)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt as _;
                file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
            }
            file.write_all(bytes)?;
            file.flush()?;
            drop(file);
            std::fs::rename(&tmp_path, &self.path)?;
            Ok(())
        })();
        if write_result.is_err() {
            let _ = std::fs::remove_file(&tmp_path);
        }
        write_result
    }

    fn write_token(&self, token: &str) -> Result<(), ChatProviderError> {
        self.atomic_replace_bytes_io(token.as_bytes())
            .map_err(|err| ChatProviderError::Unavailable {
                reason: format!("failed to update ACP MCP token file: {err}"),
                retryable: false,
            })
    }

    /// Atomically replaces the token file with 0 bytes, falling back to `remove_file` if atomic
    /// replacement fails. Succeeds ONLY if the token file is guaranteed empty or absent on disk.
    fn clear(&self) -> Result<(), std::io::Error> {
        match self.atomic_replace_bytes_io(b"") {
            Ok(()) => Ok(()),
            Err(_replace_err) => match std::fs::remove_file(&self.path) {
                Ok(()) => Ok(()),
                Err(rm_err) if rm_err.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(rm_err) => Err(rm_err),
            },
        }
    }
}

impl Drop for AcpMcpTokenFile {
    fn drop(&mut self) {
        let _ = self.clear();
        let _ = std::fs::remove_file(&self.path);
    }
}

/// RAII guard guaranteeing [`AcpMcpTokenFile::clear`] executes on every turn exit path
/// (completion, error, timeout, interrupt, steer failure, or drop/panic).
pub(super) struct ActiveAcpMcpTokenGuard {
    token_file: Option<Arc<AcpMcpTokenFile>>,
}

impl ActiveAcpMcpTokenGuard {
    pub(super) fn arm(
        token_file: Arc<AcpMcpTokenFile>,
        token: &str,
    ) -> Result<Self, ChatProviderError> {
        token_file.write_token(token)?;
        Ok(Self {
            token_file: Some(token_file),
        })
    }

    /// Clears the token file and disarms the guard so [`Drop`] does not double-clear.
    pub(super) fn clear_and_disarm(mut self) -> Result<(), std::io::Error> {
        if let Some(tf) = self.token_file.take() {
            tf.clear()?;
        }
        Ok(())
    }
}

impl Drop for ActiveAcpMcpTokenGuard {
    fn drop(&mut self) {
        if let Some(tf) = self.token_file.take() {
            let _ = tf.clear();
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct McpCapabilityCacheKey {
    canonical_path: PathBuf,
    modified: Option<std::time::SystemTime>,
    len: u64,
}

fn resolve_mcp_executable_path(mcp_bin: &str) -> Option<PathBuf> {
    let trimmed = mcp_bin.trim();
    let bin = if trimmed.is_empty() {
        "dispatch-mcp"
    } else {
        trimmed
    };
    let path = Path::new(bin);
    if path.components().count() > 1 {
        return path.is_file().then(|| path.to_path_buf());
    }
    let path_var = super::super::super::sanitized_absolute_path_env()?;
    for dir in std::env::split_paths(&path_var) {
        let candidate = dir.join(bin);
        if candidate.is_file() {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt as _;
                if std::fs::metadata(&candidate)
                    .map(|m| (m.permissions().mode() & 0o111) != 0)
                    .unwrap_or(false)
                {
                    return Some(candidate);
                }
            }
            #[cfg(not(unix))]
            {
                return Some(candidate);
            }
        }
    }
    None
}

pub(in crate::runtime::chat_provider) fn probe_mcp_dynamic_token_file_blocking(
    mcp_bin: &str,
) -> bool {
    use std::sync::OnceLock;
    static CACHE: OnceLock<StdMutex<HashMap<McpCapabilityCacheKey, bool>>> = OnceLock::new();

    let resolved_bin = {
        let trimmed = mcp_bin.trim();
        if trimmed.is_empty() {
            "dispatch-mcp"
        } else {
            trimmed
        }
    };
    let resolved_path = resolve_mcp_executable_path(resolved_bin);
    let cache_key = resolved_path.as_ref().and_then(|path| {
        let meta = std::fs::metadata(path).ok()?;
        if !meta.is_file() {
            return None;
        }
        let canonical_path = std::fs::canonicalize(path).unwrap_or_else(|_| path.clone());
        Some(McpCapabilityCacheKey {
            canonical_path,
            modified: meta.modified().ok(),
            len: meta.len(),
        })
    });

    if let Some(ref key) = cache_key {
        let map = CACHE
            .get_or_init(|| StdMutex::new(HashMap::new()))
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(&cached) = map.get(key) {
            return cached;
        }
    }

    let exec_target = resolved_path
        .as_deref()
        .unwrap_or_else(|| Path::new(resolved_bin));
    let mut cmd = Command::new(exec_target);
    cmd.arg("--print-capabilities")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .env_clear();
    if let Some(path_env) = super::super::super::sanitized_absolute_path_env() {
        cmd.env("PATH", path_env);
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt as _;
        cmd.process_group(0);
    }

    let (supported, deterministic) = match cmd.spawn() {
        Ok(mut child) => {
            let pgid = child.id();
            let stdout_rx = child.stdout.take().map(|stdout| {
                let (tx, rx) = std::sync::mpsc::sync_channel(1);
                std::thread::spawn(move || {
                    let mut buf = Vec::new();
                    let _ = stdout.take(4096).read_to_end(&mut buf);
                    let _ = tx.send(buf);
                });
                rx
            });
            let deadline = Instant::now() + Duration::from_secs(2);
            let exit_status = loop {
                match child.try_wait() {
                    Ok(Some(status)) => break Some(status),
                    Ok(None) => {
                        if Instant::now() >= deadline {
                            let _ = signal_acp_process_group(pgid, "KILL");
                            let _ = child.kill();
                            let _ = child.wait();
                            break None;
                        }
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    Err(_) => {
                        let _ = signal_acp_process_group(pgid, "KILL");
                        let _ = child.kill();
                        let _ = child.wait();
                        break None;
                    }
                }
            };
            match exit_status {
                Some(status) if status.success() => match stdout_rx {
                    Some(rx) => {
                        let remaining = deadline.saturating_duration_since(Instant::now());
                        let read_result = match rx
                            .recv_timeout(remaining.min(Duration::from_millis(50)))
                        {
                            Ok(buf) => Ok(buf),
                            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                                Err(std::sync::mpsc::RecvTimeoutError::Disconnected)
                            }
                            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                                // A descendant process is still holding stdout open after
                                // the child exited; kill the process group so EOF arrives.
                                let _ = signal_acp_process_group(pgid, "KILL");
                                let remaining_after_kill =
                                    deadline.saturating_duration_since(Instant::now());
                                rx.recv_timeout(remaining_after_kill.max(Duration::from_millis(50)))
                            }
                        };
                        match read_result {
                            Ok(stdout_buf) => {
                                let ok = serde_json::from_slice::<Value>(&stdout_buf)
                                    .ok()
                                    .and_then(|v| {
                                        v.get("dynamic_token_file").and_then(Value::as_bool)
                                    })
                                    .unwrap_or(false);
                                (ok, true)
                            }
                            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => (false, true),
                            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => (false, false),
                        }
                    }
                    None => (false, true),
                },
                Some(_) => {
                    if let Some(rx) = stdout_rx {
                        let remaining = deadline.saturating_duration_since(Instant::now());
                        if matches!(
                            rx.recv_timeout(remaining.min(Duration::from_millis(50))),
                            Err(std::sync::mpsc::RecvTimeoutError::Timeout)
                        ) {
                            let _ = signal_acp_process_group(pgid, "KILL");
                            let remaining_after_kill =
                                deadline.saturating_duration_since(Instant::now());
                            let _ = rx
                                .recv_timeout(remaining_after_kill.max(Duration::from_millis(50)));
                        }
                    }
                    (false, true)
                }
                None => (false, false),
            }
        }
        Err(_) => (false, false),
    };

    if deterministic && let Some(key) = cache_key {
        let mut map = CACHE
            .get_or_init(|| StdMutex::new(HashMap::new()))
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if map.len() >= 64 {
            map.clear();
        }
        map.insert(key, supported);
    }

    supported
}

pub(super) async fn probe_mcp_dynamic_token_file(mcp_bin: &str) -> bool {
    let bin = mcp_bin.to_string();
    tokio::task::spawn_blocking(move || probe_mcp_dynamic_token_file_blocking(&bin))
        .await
        .unwrap_or(false)
}

pub(super) fn build_acp_chat_mcp_servers(
    mcp_bin: &str,
    bridge: Option<(&McpBridgeConfig, Option<&AcpMcpTokenFile>)>,
) -> Value {
    let Some((bridge, token_file)) = bridge else {
        return json!([]);
    };
    let mut env_entries: Vec<Value> = Vec::new();
    for (k, v) in &bridge.extra_env {
        if !is_acp_mcp_ignored_extra_env_key(k) {
            env_entries.push(json!({ "name": k, "value": v }));
        }
    }
    env_entries.push(json!({
        "name": "DISPATCH_SERVER_URL",
        "value": bridge.endpoint_url,
    }));
    if let Some(token_file) = token_file {
        env_entries.push(json!({
            "name": "DISPATCH_WORKER_TOKEN_FILE",
            "value": token_file.path_str(),
        }));
    } else {
        env_entries.push(json!({
            "name": "DISPATCH_WORKER_TOKEN",
            "value": bridge.worker_token.expose(),
        }));
    }
    let resolved_bin = {
        let trimmed = mcp_bin.trim();
        if trimmed.is_empty() {
            "dispatch-mcp"
        } else {
            trimmed
        }
    };
    json!([
        {
            "name": "dispatch",
            "command": resolved_bin,
            "args": [],
            "env": env_entries,
        }
    ])
}
