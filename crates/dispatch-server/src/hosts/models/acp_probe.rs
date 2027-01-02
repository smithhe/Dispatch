//! Bounded one-shot ACP stdio subprocess probing with RAII process-group cancellation guards.

use std::io::{BufRead, BufReader as StdBufReader, Read as _, Write};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Condvar, Mutex as StdMutex};
use std::time::{Duration, Instant};

use dispatch_core::RuntimeKind;
use serde_json::{Value, json};

use crate::hosts::protocol::AgentModelOption;
use crate::runtime::{
    ensure_persistent_restricted_dir, process_group_is_empty, sanitized_absolute_path_env,
    signal_process_group,
};

use super::json_parsers::{parse_acp_session_new_models, parse_cursor_list_available_models};
use super::normalize::normalize_and_cap_models;
use super::sanitize::looks_like_auth_error;

/// Maximum line length accepted during ACP stdio model probing.
pub(super) const MAX_ACP_PROBE_LINE_BYTES: usize = 512 * 1024;
/// Maximum cumulative stdout bytes read across all lines during a single ACP stdio probe.
pub(super) const MAX_ACP_PROBE_TOTAL_BYTES: usize = 4 * 1024 * 1024;
const SAFE_ACP_INHERITED_ENV: &[&str] = &["PATH", "LANG", "LC_ALL", "TERM", "TZ", "TMPDIR"];

#[derive(Default)]
pub(super) struct AcpProbeCancelState {
    pub(super) cancelled: bool,
    pub(super) pgid: Option<u32>,
    pub(super) in_flight_signals: usize,
}

pub(super) type SharedAcpProbeCancel = Arc<(StdMutex<AcpProbeCancelState>, Condvar)>;

/// Decrements `in_flight_signals` and wakes any waiter in [`AcpProbeProcessGuard::terminate_now`]
/// once a `terminate_probe_pgid` call finishes (even on unwind). If dropped BEFORE termination
/// ran (e.g., cleanup thread failed to spawn or was dropped during shutdown), restores `st.pgid`
/// so [`AcpProbeProcessGuard::terminate_now`] never deadlocks and still terminates descendants.
pub(super) struct SignalFlightGuard {
    pub(super) shared: SharedAcpProbeCancel,
    pub(super) pgid: Option<u32>,
}

impl SignalFlightGuard {
    fn run_and_finish(mut self) {
        if let Some(pgid) = self.pgid.take() {
            terminate_probe_pgid(pgid);
        }
        // `Drop` decrements `in_flight_signals` and wakes waiters without restoring `pgid`.
    }
}

impl Drop for SignalFlightGuard {
    fn drop(&mut self) {
        let (lock, cvar) = &*self.shared;
        let mut st = lock.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(pgid) = self.pgid.take() {
            st.pgid.get_or_insert(pgid);
        }
        st.in_flight_signals = st.in_flight_signals.saturating_sub(1);
        cvar.notify_all();
    }
}

/// Async-future drop guard guaranteeing that cancelling or timing out
/// [`probe_acp_available_models`] marks the probe cancelled and dispatches PGID termination on a
/// dedicated OS thread (avoiding blocking Tokio workers or starving Tokio's blocking pool), with
/// an inline fallback if thread creation fails.
struct AcpProbeAsyncCancelGuard {
    shared: SharedAcpProbeCancel,
}

impl Drop for AcpProbeAsyncCancelGuard {
    fn drop(&mut self) {
        let (lock, _cvar) = &*self.shared;
        let pgid = {
            let mut st = lock.lock().unwrap_or_else(|e| e.into_inner());
            st.cancelled = true;
            match st.pgid.take() {
                Some(pgid) => {
                    st.in_flight_signals += 1;
                    Some(pgid)
                }
                None => None,
            }
        };
        if let Some(pgid) = pgid {
            let shared = Arc::clone(&self.shared);
            let spawn_res = std::thread::Builder::new()
                .name("acp-probe-cancel".to_string())
                .spawn({
                    let shared = Arc::clone(&shared);
                    move || {
                        SignalFlightGuard {
                            shared,
                            pgid: Some(pgid),
                        }
                        .run_and_finish();
                    }
                });
            if spawn_res.is_err() {
                // `in_flight_signals` stayed held across the failed spawn; run cleanup inline now.
                SignalFlightGuard {
                    shared,
                    pgid: Some(pgid),
                }
                .run_and_finish();
            }
        }
    }
}

/// RAII process-group terminator for short-lived ACP stdio probe subprocesses.
/// Uses `st.pgid.take()` as the sole permission to signal the PGID and loops until BOTH
/// `st.pgid.is_none()` AND `st.in_flight_signals == 0` BEFORE reaping `child` via `wait()`,
/// preventing PID-reuse races and draining any restored `pgid`.
struct AcpProbeProcessGuard {
    shared: SharedAcpProbeCancel,
    child: Option<Child>,
}

impl AcpProbeProcessGuard {
    fn terminate_now(&mut self) {
        let (lock, cvar) = &*self.shared;
        loop {
            let pgid = {
                let mut st = lock.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(pgid) = st.pgid.take() {
                    st.in_flight_signals += 1;
                    Some(pgid)
                } else if st.in_flight_signals > 0 {
                    let _st = cvar.wait(st).unwrap_or_else(|e| e.into_inner());
                    continue;
                } else {
                    break;
                }
            };
            if let Some(pgid) = pgid {
                SignalFlightGuard {
                    shared: Arc::clone(&self.shared),
                    pgid: Some(pgid),
                }
                .run_and_finish();
            }
        }
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl Drop for AcpProbeProcessGuard {
    fn drop(&mut self) {
        self.terminate_now();
    }
}

fn terminate_probe_pgid(pgid: u32) {
    let _ = signal_process_group(pgid, "TERM");
    if !process_group_is_empty(pgid) {
        let _ = signal_process_group(pgid, "KILL");
    }
}

/// Spawns a bounded one-shot ACP stdio subprocess (`initialize` -> `session/new`) inside
/// `isolated_home` to read `result.models.availableModels[]` as a fallback when CLI model listing
/// is unavailable or empty.
pub async fn probe_acp_available_models(
    runtime_kind: RuntimeKind,
    binary: &str,
    args: &[&str],
    isolated_home: &Path,
    timeout: Duration,
) -> Result<Vec<AgentModelOption>, String> {
    let binary_owned = binary.to_string();
    let args_owned: Vec<String> = args.iter().map(|s| (*s).to_string()).collect();
    let home_owned = isolated_home.to_path_buf();
    let cancel_shared: SharedAcpProbeCancel = Arc::new((
        StdMutex::new(AcpProbeCancelState::default()),
        Condvar::new(),
    ));
    let _async_cancel_guard = AcpProbeAsyncCancelGuard {
        shared: Arc::clone(&cancel_shared),
    };
    let worker_shared = Arc::clone(&cancel_shared);

    let handle = tokio::task::spawn_blocking(move || {
        probe_acp_available_models_blocking(
            runtime_kind,
            &binary_owned,
            &args_owned,
            &home_owned,
            timeout,
            worker_shared,
        )
    });

    match tokio::time::timeout(timeout, handle).await {
        Ok(Ok(res)) => res,
        Ok(Err(_)) => Err("ACP model probe task terminated unexpectedly".to_string()),
        Err(_) => Err("Timed out awaiting ACP model probe response".to_string()),
    }
}

fn probe_acp_available_models_blocking(
    runtime_kind: RuntimeKind,
    binary: &str,
    args: &[String],
    isolated_home: &Path,
    timeout: Duration,
    cancel_shared: SharedAcpProbeCancel,
) -> Result<Vec<AgentModelOption>, String> {
    if cancel_shared
        .0
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .cancelled
    {
        return Err("ACP model probe cancelled".to_string());
    }

    let resolved_home = if isolated_home.is_relative() {
        std::env::current_dir()
            .map_err(|err| format!("failed resolving isolated home working directory: {err}"))?
            .join(isolated_home)
    } else {
        isolated_home.to_path_buf()
    };
    let xdg_config = resolved_home.join("config");
    let xdg_cache = resolved_home.join("cache");
    let tmp_dir = resolved_home.join("tmp");
    for dir in [&resolved_home, &xdg_config, &xdg_cache, &tmp_dir] {
        ensure_persistent_restricted_dir(dir)
            .map_err(|err| format!("failed preparing isolated ACP probe directory: {err}"))?;
    }

    let mut cmd = Command::new(binary);
    cmd.args(args)
        .current_dir(&resolved_home)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());

    cmd.env_clear();
    for key in SAFE_ACP_INHERITED_ENV {
        if *key == "PATH" {
            if let Some(val) = sanitized_absolute_path_env() {
                cmd.env("PATH", val);
            }
        } else if let Ok(val) = std::env::var(key) {
            cmd.env(key, val);
        }
    }
    cmd.env("HOME", &resolved_home)
        .env("XDG_CONFIG_HOME", &xdg_config)
        .env("XDG_CACHE_HOME", &xdg_cache)
        .env("TMPDIR", &tmp_dir)
        .env("NO_COLOR", "1");
    if runtime_kind == RuntimeKind::Codex {
        let codex_home = resolved_home.join(".codex");
        ensure_persistent_restricted_dir(&codex_home)
            .map_err(|err| format!("failed preparing isolated CODEX_HOME directory: {err}"))?;
        cmd.env("CODEX_HOME", &codex_home);
    }

    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt as _;
        cmd.process_group(0);
    }

    // Re-check cancellation right before spawning.
    if cancel_shared
        .0
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .cancelled
    {
        return Err("ACP model probe cancelled".to_string());
    }

    let mut child = cmd
        .spawn()
        .map_err(|err| format!("failed spawning ACP model probe `{binary}`: {err}"))?;
    let pgid = Some(child.id());

    // Atomically register `pgid` OR immediately reap if cancelled while `spawn()` was in flight.
    {
        let mut st = cancel_shared.0.lock().unwrap_or_else(|e| e.into_inner());
        if st.cancelled {
            drop(st);
            if let Some(p) = pgid {
                terminate_probe_pgid(p);
            }
            let _ = child.kill();
            let _ = child.wait();
            return Err("ACP model probe cancelled".to_string());
        }
        st.pgid = pgid;
    }

    let mut stdin = child
        .stdin
        .take()
        .ok_or_else(|| "ACP probe child missing stdin".to_string())?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| "ACP probe child missing stdout".to_string())?;
    let mut guard = AcpProbeProcessGuard {
        shared: cancel_shared,
        child: Some(child),
    };

    let mut reader = StdBufReader::new(stdout);
    let deadline = Instant::now() + timeout;

    let client_capabilities = if runtime_kind == RuntimeKind::CursorCloud {
        json!({
            "_meta": {
                "parameterizedModelPicker": true,
            }
        })
    } else {
        json!({})
    };

    let init_line = serde_json::to_string(&json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": 1,
            "clientCapabilities": client_capabilities,
            "clientInfo": {
                "name": "dispatch",
                "version": env!("CARGO_PKG_VERSION"),
            }
        }
    }))
    .map_err(|e| e.to_string())?;

    write_acp_line(&mut stdin, &init_line, deadline)?;
    let init_val = match read_acp_jsonrpc_response(&mut reader, 1, deadline)? {
        Ok(val) => val,
        Err((_code, rpc_err)) => {
            guard.terminate_now();
            return Err(rpc_err);
        }
    };

    // Cursor ACP (`cursor-agent acp`) advertises `cursor_login` in `initialize.result.authMethods`
    // and requires an explicit `authenticate` call before querying models or opening sessions.
    let mut next_rpc_id: u64 = 2;
    if runtime_kind == RuntimeKind::CursorCloud
        && acp_advertises_auth_method(&init_val, "cursor_login")
    {
        let auth_id = next_rpc_id;
        next_rpc_id += 1;
        let auth_line = serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "id": auth_id,
            "method": "authenticate",
            "params": {
                "methodId": "cursor_login",
            }
        }))
        .map_err(|e| e.to_string())?;
        write_acp_line(&mut stdin, &auth_line, deadline)?;
        if let Err((_code, rpc_err)) = read_acp_jsonrpc_response(&mut reader, auth_id, deadline)? {
            guard.terminate_now();
            return Err(rpc_err);
        }
    }

    // Cursor ACP supports `cursor/list_available_models` returning clean base models with rich
    // per-model `configOptions` (context, reasoning_effort, effort, fast, optimize_for, thinking).
    // Fall back to `session/new` only if the method is unsupported (`-32601`) or returns empty/error.
    if runtime_kind == RuntimeKind::CursorCloud {
        let list_id = next_rpc_id;
        next_rpc_id += 1;
        let list_line = serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "id": list_id,
            "method": "cursor/list_available_models",
            "params": {}
        }))
        .map_err(|e| e.to_string())?;
        write_acp_line(&mut stdin, &list_line, deadline)?;
        match read_acp_jsonrpc_response(&mut reader, list_id, deadline)? {
            Ok(result_val) => {
                let models = parse_cursor_list_available_models(&result_val);
                if !models.is_empty() {
                    guard.terminate_now();
                    return Ok(models);
                }
            }
            Err((_code, rpc_err)) => {
                if looks_like_auth_error(&rpc_err) {
                    guard.terminate_now();
                    return Err(rpc_err);
                }
            }
        }
    }

    let session_new_id = next_rpc_id;
    let session_new_line = serde_json::to_string(&json!({
        "jsonrpc": "2.0",
        "id": session_new_id,
        "method": "session/new",
        "params": {
            "cwd": resolved_home.to_string_lossy(),
            "mcpServers": [],
        }
    }))
    .map_err(|e| e.to_string())?;

    write_acp_line(&mut stdin, &session_new_line, deadline)?;
    let session_res = read_acp_jsonrpc_response(&mut reader, session_new_id, deadline)?;
    guard.terminate_now();

    match session_res {
        Ok(result_val) => Ok(normalize_and_cap_models(parse_acp_session_new_models(
            &result_val,
        ))),
        Err((_code, rpc_err)) => Err(rpc_err),
    }
}

fn acp_advertises_auth_method(init_result: &Value, method_id: &str) -> bool {
    init_result
        .get("authMethods")
        .or_else(|| init_result.get("auth_methods"))
        .and_then(Value::as_array)
        .is_some_and(|methods| {
            methods.iter().any(|entry| {
                entry
                    .get("id")
                    .or_else(|| entry.get("methodId"))
                    .and_then(Value::as_str)
                    == Some(method_id)
            })
        })
}

fn write_acp_line(
    stdin: &mut std::process::ChildStdin,
    line: &str,
    deadline: Instant,
) -> Result<(), String> {
    if Instant::now() >= deadline {
        return Err("Timed out writing to ACP model probe".to_string());
    }
    let mut payload = String::with_capacity(line.len() + 1);
    payload.push_str(line);
    payload.push('\n');
    stdin
        .write_all(payload.as_bytes())
        .and_then(|()| stdin.flush())
        .map_err(|err| format!("Failed writing to ACP model probe: {err}"))
}

pub(super) fn read_acp_jsonrpc_response<R: BufRead>(
    reader: &mut R,
    expected_id: u64,
    deadline: Instant,
) -> Result<Result<Value, (Option<i64>, String)>, String> {
    let mut buf = Vec::new();
    let mut total_bytes_read: usize = 0;
    loop {
        buf.clear();
        if Instant::now() >= deadline {
            return Err("Timed out awaiting ACP model probe response".to_string());
        }
        let n = reader
            .by_ref()
            .take((MAX_ACP_PROBE_LINE_BYTES + 1) as u64)
            .read_until(b'\n', &mut buf)
            .map_err(|err| format!("Failed reading ACP model probe output: {err}"))?;
        if n == 0 {
            return Err("ACP model probe exited before returning a response".to_string());
        }
        if buf.len() > MAX_ACP_PROBE_LINE_BYTES {
            return Err("ACP model probe emitted an oversized JSON-RPC line".to_string());
        }
        total_bytes_read = total_bytes_read.saturating_add(n);
        if total_bytes_read > MAX_ACP_PROBE_TOTAL_BYTES {
            return Err("ACP model probe exceeded maximum output budget".to_string());
        }
        let Ok(line) = std::str::from_utf8(&buf) else {
            continue;
        };
        let trimmed = line.trim();
        if !trimmed.starts_with('{') {
            continue;
        }
        let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        if val.get("id").and_then(Value::as_u64) != Some(expected_id) {
            continue;
        }
        if let Some(err_obj) = val.get("error") {
            let code = err_obj.get("code").and_then(Value::as_i64);
            let msg = err_obj
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("ACP server returned an error");
            return Ok(Err((code, msg.to_string())));
        }
        return Ok(Ok(val.get("result").cloned().unwrap_or(Value::Null)));
    }
}
