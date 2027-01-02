//! Local sandboxed ACP v1 stdio writing harness implementation.

use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::{Value, json};

use super::super::config::AcpHarnessConfig;
use super::process::{AcpSubprocess, spawn_stderr_drain_thread, spawn_stdin_writer_thread};
use super::prompt::build_stage_prompt;
use super::protocol::{
    ACP_INIT_RPC_ID, ACP_SESSION_NEW_RPC_ID, ACP_SESSION_PROMPT_RPC_ID, extract_direct_result_text,
    spawn_stdout_reader_thread, wait_for_rpc_response,
};
use super::sandbox::{
    IsolatedSandboxDir, OPT_IN_USER_HOME_ENV_ALLOWLIST, SAFE_INHERITED_ENV_ALLOWLIST,
    is_env_key_allowed, is_unsuitable_isolated_home_path, resolve_explicit_cwd,
    validate_isolated_home_dir_before_mutation,
};
use super::types::{
    StageRefineRequest, StageRefineResponse, WritingHarness, WritingHarnessError,
    redact_error_message,
};

/// Local ACP v1 stdio harness (`agy acp --stdio` by default).
///
/// Spawns a fresh isolated process group per stage inside an ephemeral empty `0700` sandbox
/// directory (never the server's `current_dir()`) with `env_clear()` + isolated `HOME`/`XDG_*`/
/// `TMPDIR`, advertises disabled FS/terminal capabilities and empty `mcpServers`, rejects any
/// permission/tool requests fail-closed, wraps untrusted draft prose in per-request random nonce
/// delimiters, collects only `agent_message_chunk` output over a bounded channel, and guarantees
/// idempotent `session/cancel` + process-group teardown leaving zero orphans.
#[derive(Debug, Clone)]
pub struct AcpWritingHarness {
    config: AcpHarnessConfig,
}

impl AcpWritingHarness {
    pub fn new(config: AcpHarnessConfig) -> Self {
        Self { config }
    }

    pub fn config(&self) -> &AcpHarnessConfig {
        &self.config
    }
}

impl Default for AcpWritingHarness {
    fn default() -> Self {
        Self::new(AcpHarnessConfig::default())
    }
}

struct AbortOnDrop(Arc<AtomicBool>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

#[async_trait]
impl WritingHarness for AcpWritingHarness {
    async fn refine_stage(
        &self,
        req: StageRefineRequest,
    ) -> Result<StageRefineResponse, WritingHarnessError> {
        let config = self.config.clone();
        let abort_flag = Arc::clone(&req.cancel_flag);
        let _drop_guard = AbortOnDrop(Arc::clone(&abort_flag));
        let worker_abort = Arc::clone(&abort_flag);

        tokio::task::spawn_blocking(move || run_acp_stage_blocking(&config, &req, &worker_abort))
            .await
            .map_err(|err| WritingHarnessError::Transport {
                message: redact_error_message(&format!("acp stage worker panicked: {err}")),
                retryable: true,
            })?
    }
}

fn run_acp_stage_blocking(
    config: &AcpHarnessConfig,
    req: &StageRefineRequest,
    abort_flag: &AtomicBool,
) -> Result<StageRefineResponse, WritingHarnessError> {
    let assembled_prompt = build_stage_prompt(req);
    run_acp_prompt_blocking(
        config,
        "dispatch-writing-pipeline",
        &assembled_prompt,
        req.timeout,
        abort_flag,
    )
}

/// Runs a single-shot prompt through a sandboxed local ACP v1 stdio subprocess with an ephemeral
/// `0700` temp directory, cleared environment, disabled FS/terminal capabilities, empty
/// `mcpServers`, fail-closed permission rejection, bounded stdout capture, and idempotent
/// process-group teardown.
pub(crate) fn run_acp_prompt_blocking(
    config: &AcpHarnessConfig,
    client_name: &str,
    assembled_prompt: &str,
    timeout: Duration,
    abort_flag: &AtomicBool,
) -> Result<StageRefineResponse, WritingHarnessError> {
    let started = Instant::now();
    if abort_flag.load(Ordering::SeqCst) {
        return Err(WritingHarnessError::Cancelled);
    }
    let total_deadline =
        started
            .checked_add(timeout)
            .ok_or_else(|| WritingHarnessError::Transport {
                message: "stage timeout exceeded monotonic clock range".to_string(),
                retryable: false,
            })?;
    if Instant::now() >= total_deadline {
        return Err(WritingHarnessError::Timeout {
            elapsed: started.elapsed(),
        });
    }
    let handshake_deadline = started
        .checked_add(config.handshake_timeout)
        .map_or(total_deadline, |d| d.min(total_deadline));

    if config.binary.trim().is_empty() {
        return Err(WritingHarnessError::Transport {
            message: "ACP binary must not be empty".to_string(),
            retryable: false,
        });
    }

    // Always establish a fresh empty `0700` temporary sandbox directory. Never default to the
    // server's `current_dir()`.
    let sandbox = IsolatedSandboxDir::create()?;
    let mut cwd_path = match config.working_directory.as_deref() {
        Some(explicit) => resolve_explicit_cwd(explicit)?,
        None => sandbox.cwd.clone(),
    };

    if config.working_directory.is_some() {
        let cwd_meta =
            std::fs::metadata(&cwd_path).map_err(|err| WritingHarnessError::Transport {
                message: redact_error_message(&format!(
                    "ACP working_directory `{}` is unavailable: {err}",
                    cwd_path.display()
                )),
                retryable: false,
            })?;
        if !cwd_meta.is_dir() {
            return Err(WritingHarnessError::Transport {
                message: redact_error_message(&format!(
                    "ACP working_directory `{}` is not a directory",
                    cwd_path.display()
                )),
                retryable: false,
            });
        }
        if !config.inherit_user_home {
            let canon_cwd =
                std::fs::canonicalize(&cwd_path).map_err(|err| WritingHarnessError::Transport {
                    message: redact_error_message(&format!(
                        "failed canonicalizing ACP working_directory `{}`: {err}",
                        cwd_path.display()
                    )),
                    retryable: false,
                })?;
            if cwd_path.parent().is_none() || canon_cwd.parent().is_none() {
                return Err(WritingHarnessError::Transport {
                    message: "refusing to grant ACP sandbox write access to filesystem root"
                        .to_string(),
                    retryable: false,
                });
            }
            if is_unsuitable_isolated_home_path(&canon_cwd) {
                return Err(WritingHarnessError::Transport {
                    message: redact_error_message(&format!(
                        "refusing to grant ACP sandbox write access to unsuitable working_directory `{}`",
                        cwd_path.display()
                    )),
                    retryable: false,
                });
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt as _;
                let canon_meta = std::fs::symlink_metadata(&canon_cwd).map_err(|err| {
                    WritingHarnessError::Transport {
                        message: redact_error_message(&format!(
                            "failed inspecting ACP working_directory `{}`: {err}",
                            cwd_path.display()
                        )),
                        retryable: false,
                    }
                })?;
                if canon_meta.permissions().mode() & 0o1000 != 0 {
                    return Err(WritingHarnessError::Transport {
                        message: redact_error_message(&format!(
                            "refusing to grant ACP sandbox write access to sticky-bit shared working_directory `{}`",
                            cwd_path.display()
                        )),
                        retryable: false,
                    });
                }
            }
            cwd_path = canon_cwd;
        }
    }

    let resolved_cwd =
        cwd_path
            .to_str()
            .map(str::to_string)
            .ok_or_else(|| WritingHarnessError::Transport {
                message: "ACP working directory is not valid UTF-8".to_string(),
                retryable: false,
            })?;

    // Validate `isolated_home_dir` BEFORE preparing Landlock or mutating any permissions on disk.
    let validated_isolated_home = if !config.inherit_user_home {
        match config.isolated_home_dir.as_deref() {
            Some(isolated_home) => Some(validate_isolated_home_dir_before_mutation(isolated_home)?),
            None => None,
        }
    } else {
        None
    };

    if abort_flag.load(Ordering::SeqCst) {
        return Err(WritingHarnessError::Cancelled);
    }

    // Validate Linux Landlock sandbox configuration BEFORE creating or chmodding any persistent
    // `isolated_home_dir`, so invalid configs never mutate existing directory permissions.
    #[cfg(target_os = "linux")]
    let mut prepared_landlock = if !config.inherit_user_home {
        let mut writable_dirs = vec![cwd_path.clone(), sandbox.tmp.clone()];
        match validated_isolated_home.as_ref() {
            Some((abs_home, true)) => {
                writable_dirs.push(abs_home.clone());
            }
            Some((_, false)) => {
                // Pre-validate `cwd_path` + `sandbox.tmp` before creating `abs_home` on disk;
                // once `abs_home` is created below, rebuild the ruleset including `abs_home`.
            }
            None => {
                writable_dirs.push(sandbox.home.clone());
                writable_dirs.push(sandbox.xdg_config.clone());
                writable_dirs.push(sandbox.xdg_cache.clone());
            }
        }
        match dispatch_os_sandbox::prepare_linux_landlock_workspace_sandbox(&writable_dirs) {
            Ok(Some(prepared)) => {
                let abi_version = prepared.abi_version();
                Some((prepared, abi_version))
            }
            Ok(None) => {
                tracing::warn!(
                    client = client_name,
                    "Linux Landlock LSM unavailable on running kernel; spawning writing ACP subprocess without OS sandbox"
                );
                None
            }
            Err(err) => {
                return Err(WritingHarnessError::Transport {
                    message: redact_error_message(&format!(
                        "failed preparing Linux Landlock workspace sandbox: {err}"
                    )),
                    retryable: false,
                });
            }
        }
    } else {
        None
    };

    let mut cmd = Command::new(&config.binary);
    cmd.args(&config.args)
        .env_clear()
        .current_dir(&cwd_path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    for allowed in SAFE_INHERITED_ENV_ALLOWLIST {
        if let Some(val) = std::env::var_os(allowed) {
            cmd.env(allowed, val);
        }
    }
    if config.inherit_user_home {
        for allowed in OPT_IN_USER_HOME_ENV_ALLOWLIST {
            if let Some(val) = std::env::var_os(allowed) {
                cmd.env(allowed, val);
            }
        }
        cmd.env("TMPDIR", &sandbox.tmp);
    } else if let Some((abs_home, existed_before)) = validated_isolated_home {
        let iso_config = abs_home.join("config");
        let iso_cache = abs_home.join("cache");
        for dir in [&abs_home, &iso_config, &iso_cache] {
            crate::runtime::ensure_persistent_restricted_dir(dir).map_err(|err| {
                WritingHarnessError::Transport {
                    message: redact_error_message(&format!(
                        "failed preparing ACP isolated directory `{}`: {err}",
                        dir.display()
                    )),
                    retryable: false,
                }
            })?;
        }
        #[cfg(target_os = "linux")]
        if !existed_before {
            drop(prepared_landlock.take());
            let writable_dirs = vec![cwd_path.clone(), sandbox.tmp.clone(), abs_home.clone()];
            prepared_landlock =
                match dispatch_os_sandbox::prepare_linux_landlock_workspace_sandbox(&writable_dirs)
                {
                    Ok(Some(prepared)) => {
                        let abi_version = prepared.abi_version();
                        Some((prepared, abi_version))
                    }
                    Ok(None) => None,
                    Err(err) => {
                        return Err(WritingHarnessError::Transport {
                            message: redact_error_message(&format!(
                                "failed preparing Linux Landlock workspace sandbox: {err}"
                            )),
                            retryable: false,
                        });
                    }
                };
        }
        #[cfg(not(target_os = "linux"))]
        let _ = existed_before;
        cmd.env("HOME", &abs_home);
        cmd.env("XDG_CONFIG_HOME", &iso_config);
        cmd.env("XDG_CACHE_HOME", &iso_cache);
        cmd.env("TMPDIR", &sandbox.tmp);
    } else {
        cmd.env("HOME", &sandbox.home);
        cmd.env("XDG_CONFIG_HOME", &sandbox.xdg_config);
        cmd.env("XDG_CACHE_HOME", &sandbox.xdg_cache);
        cmd.env("TMPDIR", &sandbox.tmp);
    }
    for extra_key in &config.extra_env_allowlist {
        let trimmed = extra_key.trim();
        if is_env_key_allowed(trimmed)
            && let Some(val) = std::env::var_os(trimmed)
        {
            cmd.env(trimmed, val);
        }
    }

    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt as _;
        cmd.process_group(0);
    }

    #[cfg(target_os = "linux")]
    if let Some((ref prepared, _)) = prepared_landlock {
        prepared.apply_to_command(&mut cmd);
    }

    let mut child = cmd.spawn().map_err(|err| {
        let retryable = !matches!(
            err.kind(),
            std::io::ErrorKind::NotFound | std::io::ErrorKind::PermissionDenied
        );
        WritingHarnessError::Transport {
            message: redact_error_message(&format!(
                "failed to spawn ACP binary `{}`: {err}",
                config.binary
            )),
            retryable,
        }
    })?;

    #[cfg(target_os = "linux")]
    if let Some((prepared, abi_version)) = prepared_landlock {
        drop(prepared);
        tracing::debug!(
            client = client_name,
            abi_version,
            cwd = %cwd_path.display(),
            "applied Linux Landlock workspace sandbox to writing ACP subprocess"
        );
    }

    let pgid = child.id();
    let stdin_tx = child.stdin.take().map(spawn_stdin_writer_thread);
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| WritingHarnessError::Transport {
            message: "ACP subprocess stdout pipe unavailable".to_string(),
            retryable: true,
        })?;
    let stderr_tail = Arc::new(StdMutex::new(Vec::new()));
    if let Some(stderr) = child.stderr.take() {
        spawn_stderr_drain_thread(stderr, Arc::clone(&stderr_tail));
    }

    let rx = spawn_stdout_reader_thread(stdout);
    let mut proc = AcpSubprocess {
        pgid,
        child,
        stdin_tx,
        session_id: None,
        cancel_grace: config.cancel_grace,
        torn_down: false,
    };

    // 1. ACP `initialize` handshake (id = 1) advertising zero FS/terminal client capabilities.
    let init_msg = json!({
        "jsonrpc": "2.0",
        "id": ACP_INIT_RPC_ID,
        "method": "initialize",
        "params": {
            "protocolVersion": 1,
            "clientInfo": {
                "name": client_name,
                "version": env!("CARGO_PKG_VERSION"),
            },
            "clientCapabilities": {
                "fs": {
                    "readTextFile": false,
                    "writeTextFile": false,
                },
                "terminal": false,
            },
        }
    });
    if let Err(err) = proc.send_json(&init_msg) {
        proc.teardown(false);
        return Err(err);
    }

    let _init_result = match wait_for_rpc_response(
        &rx,
        &mut proc,
        ACP_INIT_RPC_ID,
        "initialize",
        handshake_deadline,
        started,
        abort_flag,
        &stderr_tail,
        None,
    ) {
        Ok(res) => res,
        Err(err) => {
            proc.teardown(false);
            return Err(err);
        }
    };

    // 2. ACP `session/new` (id = 2) with isolated empty cwd and empty `mcpServers`.
    let session_new_msg = json!({
        "jsonrpc": "2.0",
        "id": ACP_SESSION_NEW_RPC_ID,
        "method": "session/new",
        "params": {
            "cwd": resolved_cwd,
            "mcpServers": [],
        }
    });
    if let Err(err) = proc.send_json(&session_new_msg) {
        proc.teardown(false);
        return Err(err);
    }

    let session_new_result = match wait_for_rpc_response(
        &rx,
        &mut proc,
        ACP_SESSION_NEW_RPC_ID,
        "session/new",
        handshake_deadline,
        started,
        abort_flag,
        &stderr_tail,
        None,
    ) {
        Ok(res) => res,
        Err(err) => {
            proc.teardown(false);
            return Err(err);
        }
    };

    let Some(session_id) = session_new_result
        .get("sessionId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
    else {
        proc.teardown(false);
        return Err(WritingHarnessError::Protocol {
            message: "ACP `session/new` response missing non-empty `sessionId`".to_string(),
        });
    };
    proc.session_id = Some(session_id.clone());

    // 3. ACP `session/prompt` (id = 3) with nonce-delimited prompt.
    let prompt_msg = json!({
        "jsonrpc": "2.0",
        "id": ACP_SESSION_PROMPT_RPC_ID,
        "method": "session/prompt",
        "params": {
            "sessionId": session_id,
            "prompt": [
                {
                    "type": "text",
                    "text": assembled_prompt,
                }
            ]
        }
    });
    if let Err(err) = proc.send_json(&prompt_msg) {
        proc.teardown(true);
        return Err(err);
    }

    let mut accumulated_text = String::new();
    let prompt_result = match wait_for_rpc_response(
        &rx,
        &mut proc,
        ACP_SESSION_PROMPT_RPC_ID,
        "session/prompt",
        total_deadline,
        started,
        abort_flag,
        &stderr_tail,
        Some(&mut accumulated_text),
    ) {
        Ok(res) => res,
        Err(err) => {
            let needs_cancel = matches!(
                err,
                WritingHarnessError::Timeout { .. } | WritingHarnessError::Cancelled
            );
            proc.teardown(needs_cancel);
            return Err(err);
        }
    };

    // Always tear down the persistent stdio server after our single-shot turn finishes.
    proc.teardown(false);

    let stop_reason = prompt_result
        .get("stopReason")
        .and_then(Value::as_str)
        .unwrap_or("");
    match stop_reason {
        "end_turn" => {
            let refined_text = if !accumulated_text.trim().is_empty() {
                accumulated_text
            } else {
                extract_direct_result_text(&prompt_result).unwrap_or_default()
            };
            let model = prompt_result
                .get("model")
                .and_then(Value::as_str)
                .map(str::to_string);
            Ok(StageRefineResponse {
                refined_text,
                model,
            })
        }
        "refusal" => Err(WritingHarnessError::Refused {
            reason: "ACP session returned stopReason=refusal".to_string(),
        }),
        "cancelled" => Err(WritingHarnessError::Cancelled),
        other => Err(WritingHarnessError::Protocol {
            message: redact_error_message(&format!(
                "ACP `session/prompt` returned unexpected stopReason `{other}`"
            )),
        }),
    }
}
