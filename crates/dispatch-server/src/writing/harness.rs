//! Pluggable writing stage harnesses: [`AcpWritingHarness`] (local ACP v1 stdio subprocess),
//! [`NoopWritingHarness`], and [`MockWritingHarness`].

use std::fmt;
use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::{Value, json};
use thiserror::Error;

use crate::storage::Redactor;

use super::config::AcpHarnessConfig;
use super::policy::{AttributionContext, HumanChannel};

/// Explicit allowlist of non-secret environment variables inherited by the local ACP writing
/// subprocess after `Command::env_clear()`.
const SAFE_INHERITED_ENV_ALLOWLIST: &[&str] = &[
    "PATH",
    "HOME",
    "USER",
    "LANG",
    "LC_ALL",
    "TERM",
    "TMPDIR",
    "XDG_CONFIG_HOME",
    "XDG_CACHE_HOME",
    "XDG_RUNTIME_DIR",
];

/// Environment key substrings that are ALWAYS blocked from inheritance into the writing harness.
const FORBIDDEN_ENV_SUBSTRINGS: &[&str] = &[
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

const ACP_INIT_RPC_ID: u64 = 1;
const ACP_SESSION_NEW_RPC_ID: u64 = 2;
const ACP_SESSION_PROMPT_RPC_ID: u64 = 3;

const MAX_ACP_LINE_BYTES: usize = 2 * 1024 * 1024;
const MAX_ACCUMULATED_OUTPUT_BYTES: usize = 512 * 1024;
const MAX_STDERR_DIAG_BYTES: usize = 4096;
const STDIN_QUEUE_CAPACITY: usize = 16;
const IO_POLL_SLICE: Duration = Duration::from_millis(20);
const TERM_GRACE: Duration = Duration::from_millis(150);
const KILL_REAP_TIMEOUT: Duration = Duration::from_secs(2);
const KILL_REAP_POLL: Duration = Duration::from_millis(20);

/// Input passed to [`WritingHarness::refine_stage`] for a single sequential writing stage.
#[derive(Debug, Clone)]
pub struct StageRefineRequest {
    pub stage_name: String,
    pub stage_index: usize,
    pub total_stages: usize,
    pub instructions: String,
    pub input_text: String,
    pub channel: HumanChannel,
    pub attribution: AttributionContext,
    pub timeout: Duration,
}

/// Output returned by [`WritingHarness::refine_stage`] on success.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StageRefineResponse {
    pub refined_text: String,
    pub model: Option<String>,
}

/// Errors produced by a [`WritingHarness`] implementation.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum WritingHarnessError {
    #[error("writing harness is unconfigured")]
    Unconfigured,
    #[error("writing harness timed out after {elapsed:?}")]
    Timeout { elapsed: Duration },
    #[error("writing harness transport error: {message}")]
    Transport { message: String, retryable: bool },
    #[error("writing harness protocol error: {message}")]
    Protocol { message: String },
    #[error("writing harness refused prompt: {reason}")]
    Refused { reason: String },
    #[error("writing harness cancelled")]
    Cancelled,
}

impl WritingHarnessError {
    /// Returns `true` when this error is transient and eligible for a brief bounded retry.
    pub const fn is_retryable(&self) -> bool {
        match self {
            Self::Timeout { .. } | Self::Protocol { .. } => true,
            Self::Transport { retryable, .. } => *retryable,
            Self::Unconfigured | Self::Refused { .. } | Self::Cancelled => false,
        }
    }
}

/// Pluggable backend executing a single writing-refinement stage.
#[async_trait]
pub trait WritingHarness: Send + Sync {
    async fn refine_stage(
        &self,
        req: StageRefineRequest,
    ) -> Result<StageRefineResponse, WritingHarnessError>;
}

/// No-op writing harness for tests and unconfigured/disabled deployments.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopWritingHarness {
    unconfigured: bool,
}

impl NoopWritingHarness {
    /// Returns a passthrough no-op harness that echoes `input_text` unchanged.
    pub const fn passthrough() -> Self {
        Self {
            unconfigured: false,
        }
    }

    /// Returns an unconfigured harness that always returns [`WritingHarnessError::Unconfigured`],
    /// causing the pipeline to fail open with the configured visible fallback tag.
    pub const fn unconfigured() -> Self {
        Self { unconfigured: true }
    }
}

#[async_trait]
impl WritingHarness for NoopWritingHarness {
    async fn refine_stage(
        &self,
        req: StageRefineRequest,
    ) -> Result<StageRefineResponse, WritingHarnessError> {
        if self.unconfigured {
            return Err(WritingHarnessError::Unconfigured);
        }
        Ok(StageRefineResponse {
            refined_text: req.input_text,
            model: None,
        })
    }
}

type MockHandler =
    dyn Fn(&StageRefineRequest) -> Result<StageRefineResponse, WritingHarnessError> + Send + Sync;

/// In-memory mock harness for deterministic unit and integration testing.
pub struct MockWritingHarness {
    handler: Arc<MockHandler>,
    delay: Duration,
    calls: Arc<StdMutex<Vec<StageRefineRequest>>>,
}

impl fmt::Debug for MockWritingHarness {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let count = self.calls.lock().unwrap_or_else(|e| e.into_inner()).len();
        f.debug_struct("MockWritingHarness")
            .field("delay", &self.delay)
            .field("recorded_calls", &count)
            .finish()
    }
}

impl MockWritingHarness {
    /// Creates a mock harness backed by a custom synchronous stage transformation closure.
    pub fn new<F>(handler: F) -> Self
    where
        F: Fn(&StageRefineRequest) -> Result<StageRefineResponse, WritingHarnessError>
            + Send
            + Sync
            + 'static,
    {
        Self {
            handler: Arc::new(handler),
            delay: Duration::ZERO,
            calls: Arc::new(StdMutex::new(Vec::new())),
        }
    }

    /// Adds an artificial async delay before evaluating each stage call (useful for timeout tests).
    pub const fn with_delay(mut self, delay: Duration) -> Self {
        self.delay = delay;
        self
    }

    /// Returns a snapshot of every [`StageRefineRequest`] observed so far, in call order.
    pub fn calls(&self) -> Vec<StageRefineRequest> {
        self.calls.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// Returns the total number of stage invocations recorded.
    pub fn call_count(&self) -> usize {
        self.calls.lock().unwrap_or_else(|e| e.into_inner()).len()
    }
}

#[async_trait]
impl WritingHarness for MockWritingHarness {
    async fn refine_stage(
        &self,
        req: StageRefineRequest,
    ) -> Result<StageRefineResponse, WritingHarnessError> {
        self.calls
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(req.clone());
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
        (self.handler)(&req)
    }
}

/// Local ACP v1 stdio harness (`agy acp --stdio` by default).
///
/// Spawns a fresh isolated process group per stage with `env_clear()` + explicit non-secret
/// allowlist, executes ACP v1 `initialize` -> `session/new` (with empty `mcpServers`) ->
/// `session/prompt`, rejects any tool/permission requests fail-closed, collects only
/// `agent_message_chunk` output, and guarantees `session/cancel` + process-group teardown on
/// timeout, cancellation, or completion so zero orphan subprocesses ever leak.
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
        let abort_flag = Arc::new(AtomicBool::new(false));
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

/// Assembles the single-shot stage prompt sent to the ACP writing harness.
pub(crate) fn build_stage_prompt(req: &StageRefineRequest) -> String {
    let mut prompt = String::with_capacity(req.instructions.len() + req.input_text.len() + 768);
    prompt.push_str(
        "You are executing a single prose-refinement stage in Dispatch's human-facing writing pipeline.\n",
    );
    prompt.push_str(&format!(
        "Stage: {} ({}/{})\nChannel: {}\n",
        req.stage_name,
        req.stage_index + 1,
        req.total_stages,
        req.channel.as_str(),
    ));
    prompt.push_str(
        "\nStrict preservation rules (mandatory):\n\
         1. Rewrite ONLY the prose body inside <DRAFT_TEXT>...</DRAFT_TEXT> according to the stage instructions.\n\
         2. Preserve EVERY fenced code block (``` or ~~~) character-for-character.\n\
         3. Preserve EVERY URL, ticket key, PR reference (#123), Dispatch ID, and @mention verbatim.\n\
         4. NEVER add, strip, alter, or forge author/agent attribution or speaker prefixes.\n\
         5. Do NOT execute tools, inspect files, or add preamble/commentary.\n\
         6. Output ONLY the refined text.\n\n\
         <STAGE_INSTRUCTIONS>\n",
    );
    prompt.push_str(req.instructions.trim());
    prompt.push_str("\n</STAGE_INSTRUCTIONS>\n\n<DRAFT_TEXT>\n");
    prompt.push_str(&req.input_text);
    prompt.push_str("\n</DRAFT_TEXT>\n");
    prompt
}

fn is_env_key_allowed(key: &str) -> bool {
    let upper = key.trim().to_ascii_uppercase();
    if upper.is_empty() || upper.contains('=') {
        return false;
    }
    !FORBIDDEN_ENV_SUBSTRINGS
        .iter()
        .any(|forbidden| upper.contains(forbidden))
}

fn resolve_acp_cwd(configured: Option<&PathBuf>) -> Result<String, WritingHarnessError> {
    let path = match configured {
        Some(p) if p.is_absolute() => p.clone(),
        Some(p) => std::env::current_dir()
            .map_err(|err| WritingHarnessError::Transport {
                message: format!("failed resolving relative ACP cwd: {err}"),
                retryable: false,
            })?
            .join(p),
        None => std::env::current_dir().map_err(|err| WritingHarnessError::Transport {
            message: format!("failed resolving current_dir for ACP session: {err}"),
            retryable: false,
        })?,
    };
    path.to_str()
        .map(str::to_string)
        .ok_or_else(|| WritingHarnessError::Transport {
            message: "ACP working directory is not valid UTF-8".to_string(),
            retryable: false,
        })
}

enum StdoutEvent {
    Message(Value),
    Closed,
}

struct AcpSubprocess {
    pgid: u32,
    child: Child,
    stdin_tx: Option<SyncSender<String>>,
    session_id: Option<String>,
    cancel_grace: Duration,
}

impl AcpSubprocess {
    fn send_json(&self, value: &Value) -> Result<(), WritingHarnessError> {
        let Some(ref tx) = self.stdin_tx else {
            return Err(WritingHarnessError::Transport {
                message: "ACP stdin writer is closed".to_string(),
                retryable: true,
            });
        };
        tx.try_send(value.to_string())
            .map_err(|err| WritingHarnessError::Transport {
                message: format!("failed queuing ACP stdin frame: {err}"),
                retryable: true,
            })
    }

    fn send_session_cancel(&self) {
        if let Some(ref session_id) = self.session_id {
            let cancel_msg = json!({
                "jsonrpc": "2.0",
                "method": "session/cancel",
                "params": {
                    "sessionId": session_id,
                }
            });
            let _ = self.send_json(&cancel_msg);
        }
    }

    fn teardown(&mut self, send_cancel_first: bool) {
        if send_cancel_first && self.session_id.is_some() {
            self.send_session_cancel();
            let cancel_deadline = Instant::now() + self.cancel_grace;
            while Instant::now() < cancel_deadline {
                if matches!(self.child.try_wait(), Ok(Some(_)))
                    && signal_process_group(self.pgid, "0") == Some(false)
                {
                    self.stdin_tx = None;
                    return;
                }
                std::thread::sleep(IO_POLL_SLICE);
            }
        }

        // Close stdin so cooperative stdio servers can exit cleanly on EOF.
        self.stdin_tx = None;

        if matches!(self.child.try_wait(), Ok(Some(_)))
            && signal_process_group(self.pgid, "0") == Some(false)
        {
            return;
        }

        // Escalate to SIGTERM on the entire process group.
        let _ = signal_process_group(self.pgid, "TERM");
        let term_deadline = Instant::now() + TERM_GRACE;
        while Instant::now() < term_deadline {
            if matches!(self.child.try_wait(), Ok(Some(_)))
                && signal_process_group(self.pgid, "0") == Some(false)
            {
                return;
            }
            std::thread::sleep(KILL_REAP_POLL);
        }

        // Force-kill the entire process group + direct child and reap cleanly.
        let _ = signal_process_group(self.pgid, "KILL");
        let _ = self.child.kill();
        let kill_deadline = Instant::now() + KILL_REAP_TIMEOUT;
        let mut leader_reaped = false;
        while Instant::now() < kill_deadline {
            if !leader_reaped && matches!(self.child.try_wait(), Ok(Some(_))) {
                leader_reaped = true;
            }
            let group_alive = signal_process_group(self.pgid, "0").unwrap_or(false);
            if leader_reaped && !group_alive {
                return;
            }
            if group_alive {
                let _ = signal_process_group(self.pgid, "KILL");
            }
            std::thread::sleep(KILL_REAP_POLL);
        }
        let _ = self.child.try_wait();
    }
}

impl Drop for AcpSubprocess {
    fn drop(&mut self) {
        self.teardown(false);
    }
}

fn run_acp_stage_blocking(
    config: &AcpHarnessConfig,
    req: &StageRefineRequest,
    abort_flag: &AtomicBool,
) -> Result<StageRefineResponse, WritingHarnessError> {
    let started = Instant::now();
    let total_deadline = started + req.timeout;
    let handshake_deadline = (started + config.handshake_timeout).min(total_deadline);
    let resolved_cwd = resolve_acp_cwd(config.working_directory.as_ref())?;

    let mut cmd = Command::new(&config.binary);
    cmd.args(&config.args)
        .env_clear()
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    for allowed in SAFE_INHERITED_ENV_ALLOWLIST {
        if let Some(val) = std::env::var_os(allowed) {
            cmd.env(allowed, val);
        }
    }
    for extra_key in &config.extra_env_allowlist {
        let trimmed = extra_key.trim();
        if is_env_key_allowed(trimmed)
            && let Some(val) = std::env::var_os(trimmed)
        {
            cmd.env(trimmed, val);
        }
    }
    if let Some(ref cwd) = config.working_directory {
        cmd.current_dir(cwd);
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
        WritingHarnessError::Transport {
            message: redact_error_message(&format!(
                "failed to spawn ACP binary `{}`: {err}",
                config.binary
            )),
            retryable,
        }
    })?;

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
    };

    // 1. ACP `initialize` handshake (id = 1).
    let init_msg = json!({
        "jsonrpc": "2.0",
        "id": ACP_INIT_RPC_ID,
        "method": "initialize",
        "params": {
            "protocolVersion": 1,
            "clientInfo": {
                "name": "dispatch-writing-pipeline",
                "version": env!("CARGO_PKG_VERSION"),
            },
            "clientCapabilities": {},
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

    // 2. ACP `session/new` (id = 2) with empty `mcpServers` (strictly text-only, zero tools).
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

    // 3. ACP `session/prompt` (id = 3) with assembled writing prompt.
    let assembled_prompt = build_stage_prompt(req);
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

#[allow(clippy::too_many_arguments)]
fn wait_for_rpc_response(
    rx: &Receiver<StdoutEvent>,
    proc: &mut AcpSubprocess,
    expected_id: u64,
    operation: &'static str,
    deadline: Instant,
    started: Instant,
    abort_flag: &AtomicBool,
    stderr_tail: &Arc<StdMutex<Vec<u8>>>,
    mut text_sink: Option<&mut String>,
) -> Result<Value, WritingHarnessError> {
    loop {
        if abort_flag.load(Ordering::SeqCst) {
            return Err(WritingHarnessError::Cancelled);
        }
        let now = Instant::now();
        if now >= deadline {
            return Err(WritingHarnessError::Timeout {
                elapsed: started.elapsed(),
            });
        }
        let wait_slice = deadline.saturating_duration_since(now).min(IO_POLL_SLICE);
        match rx.recv_timeout(wait_slice) {
            Ok(StdoutEvent::Message(msg)) => {
                // Handle agent-initiated JSON-RPC requests fail-closed so the subprocess never hangs.
                if let (Some(req_method), Some(req_id)) = (
                    msg.get("method").and_then(Value::as_str),
                    msg.get("id").filter(|v| !v.is_null()),
                ) {
                    let reply =
                        build_fail_closed_agent_reply(req_id, req_method, msg.get("params"));
                    let _ = proc.send_json(&reply);
                    continue;
                }

                // Collect streamed assistant prose chunks from `session/update`.
                if msg.get("method").and_then(Value::as_str) == Some("session/update") {
                    if let Some(sink) = text_sink.as_deref_mut()
                        && let Some(chunk) = extract_agent_message_chunk(&msg)
                    {
                        if sink.len().saturating_add(chunk.len()) > MAX_ACCUMULATED_OUTPUT_BYTES {
                            return Err(WritingHarnessError::Protocol {
                                message: format!(
                                    "ACP streamed output exceeded maximum {} bytes",
                                    MAX_ACCUMULATED_OUTPUT_BYTES
                                ),
                            });
                        }
                        sink.push_str(&chunk);
                    }
                    continue;
                }

                // Match JSON-RPC response by ID.
                if msg.get("method").is_none()
                    && msg.get("id").and_then(Value::as_u64) == Some(expected_id)
                {
                    if let Some(err_val) = msg.get("error").filter(|v| !v.is_null()) {
                        let raw = err_val
                            .get("message")
                            .and_then(Value::as_str)
                            .map(str::to_string)
                            .unwrap_or_else(|| err_val.to_string());
                        return Err(WritingHarnessError::Protocol {
                            message: redact_error_message(&format!(
                                "ACP `{operation}` error: {raw}"
                            )),
                        });
                    }
                    if let Some(result) = msg.get("result") {
                        return Ok(result.clone());
                    }
                    return Err(WritingHarnessError::Protocol {
                        message: format!("ACP `{operation}` response missing `result`"),
                    });
                }
            }
            Ok(StdoutEvent::Closed) | Err(mpsc::RecvTimeoutError::Disconnected) => {
                let exit_detail = match proc.child.try_wait() {
                    Ok(Some(status)) => format!(" (exited with {status})"),
                    _ => String::new(),
                };
                let stderr_snippet = read_redacted_stderr_snippet(stderr_tail);
                let suffix = if stderr_snippet.is_empty() {
                    String::new()
                } else {
                    format!(": {stderr_snippet}")
                };
                return Err(WritingHarnessError::Transport {
                    message: redact_error_message(&format!(
                        "ACP stdout closed before `{operation}` completed{exit_detail}{suffix}"
                    )),
                    retryable: true,
                });
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                if let Ok(Some(status)) = proc.child.try_wait() {
                    let stderr_snippet = read_redacted_stderr_snippet(stderr_tail);
                    let suffix = if stderr_snippet.is_empty() {
                        String::new()
                    } else {
                        format!(": {stderr_snippet}")
                    };
                    return Err(WritingHarnessError::Transport {
                        message: redact_error_message(&format!(
                            "ACP process exited with {status} before `{operation}` completed{suffix}"
                        )),
                        retryable: true,
                    });
                }
            }
        }
    }
}

fn build_fail_closed_agent_reply(req_id: &Value, method: &str, params: Option<&Value>) -> Value {
    if method == "session/request_permission" {
        let reject_option = params
            .and_then(|p| p.get("options"))
            .and_then(Value::as_array)
            .and_then(|opts| {
                opts.iter().find_map(|opt| {
                    let kind = opt.get("kind").and_then(Value::as_str)?;
                    if kind == "reject_once" || kind == "reject_always" {
                        opt.get("optionId").and_then(Value::as_str)
                    } else {
                        None
                    }
                })
            });
        let outcome = match reject_option {
            Some(option_id) => json!({ "outcome": "selected", "optionId": option_id }),
            None => json!({ "outcome": "cancelled" }),
        };
        return json!({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": { "outcome": outcome },
        });
    }

    json!({
        "jsonrpc": "2.0",
        "id": req_id,
        "error": {
            "code": -32601,
            "message": format!("method not supported by dispatch writing harness: {method}"),
        }
    })
}

fn extract_agent_message_chunk(msg: &Value) -> Option<String> {
    let update = msg.pointer("/params/update")?;
    let kind = update.get("sessionUpdate").and_then(Value::as_str)?;
    if kind != "agent_message_chunk" {
        return None;
    }

    if let Some(content) = update.get("content") {
        if let Some(text) = content.get("text").and_then(Value::as_str) {
            return Some(text.to_string());
        }
        if let Some(items) = content.as_array() {
            let mut out = String::new();
            for item in items {
                if let Some(t) = item.get("text").and_then(Value::as_str) {
                    out.push_str(t);
                }
            }
            if !out.is_empty() {
                return Some(out);
            }
        }
        if let Some(text) = content.as_str() {
            return Some(text.to_string());
        }
    }

    update
        .get("text")
        .and_then(Value::as_str)
        .map(str::to_string)
}

fn extract_direct_result_text(result: &Value) -> Option<String> {
    result
        .get("text")
        .or_else(|| result.get("output"))
        .and_then(Value::as_str)
        .map(str::to_string)
}

fn spawn_stdin_writer_thread(mut stdin: std::process::ChildStdin) -> SyncSender<String> {
    let (tx, rx) = mpsc::sync_channel::<String>(STDIN_QUEUE_CAPACITY);
    let _ = std::thread::Builder::new()
        .name("dispatch-writing-acp-stdin".to_string())
        .spawn(move || {
            while let Ok(line) = rx.recv() {
                if writeln!(stdin, "{line}").is_err() || stdin.flush().is_err() {
                    break;
                }
            }
        });
    tx
}

fn spawn_stdout_reader_thread(stdout: std::process::ChildStdout) -> Receiver<StdoutEvent> {
    let (tx, rx) = mpsc::channel::<StdoutEvent>();
    let _ = std::thread::Builder::new()
        .name("dispatch-writing-acp-stdout".to_string())
        .spawn(move || {
            let mut reader = BufReader::with_capacity(4096, stdout);
            let mut line_buf = Vec::with_capacity(1024);
            let mut discarding_oversized = false;

            loop {
                let available = match reader.fill_buf() {
                    Ok([]) | Err(_) => break,
                    Ok(chunk) => chunk,
                };

                let consumed = if let Some(nl_pos) = available.iter().position(|&b| b == b'\n') {
                    let segment = &available[..nl_pos];
                    if !discarding_oversized
                        && line_buf.len().saturating_add(segment.len()) <= MAX_ACP_LINE_BYTES
                    {
                        line_buf.extend_from_slice(segment);
                        if let Ok(line) = std::str::from_utf8(&line_buf)
                            && let Ok(parsed) = serde_json::from_str::<Value>(line.trim())
                            && tx.send(StdoutEvent::Message(parsed)).is_err()
                        {
                            break;
                        }
                    }
                    line_buf.clear();
                    discarding_oversized = false;
                    nl_pos + 1
                } else {
                    if !discarding_oversized {
                        if line_buf.len().saturating_add(available.len()) <= MAX_ACP_LINE_BYTES {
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

            let _ = tx.send(StdoutEvent::Closed);
        });
    rx
}

fn spawn_stderr_drain_thread(mut stderr: std::process::ChildStderr, tail: Arc<StdMutex<Vec<u8>>>) {
    let _ = std::thread::Builder::new()
        .name("dispatch-writing-acp-stderr".to_string())
        .spawn(move || {
            let mut buf = [0u8; 2048];
            while let Ok(n) = stderr.read(&mut buf) {
                if n == 0 {
                    break;
                }
                let mut guard = tail.lock().unwrap_or_else(|e| e.into_inner());
                if guard.len() < MAX_STDERR_DIAG_BYTES {
                    let take = (MAX_STDERR_DIAG_BYTES - guard.len()).min(n);
                    guard.extend_from_slice(&buf[..take]);
                }
            }
        });
}

fn read_redacted_stderr_snippet(tail: &Arc<StdMutex<Vec<u8>>>) -> String {
    let bytes = tail.lock().unwrap_or_else(|e| e.into_inner()).clone();
    if bytes.is_empty() {
        return String::new();
    }
    let text = String::from_utf8_lossy(&bytes);
    redact_error_message(text.trim())
        .chars()
        .take(256)
        .collect()
}

fn redact_error_message(raw: &str) -> String {
    let result = Redactor::new().redact_str(raw);
    result
        .redacted_str()
        .unwrap_or("[redaction unavailable]")
        .chars()
        .take(384)
        .collect()
}

#[cfg(unix)]
fn signal_process_group(pgid: u32, signal: &'static str) -> Option<bool> {
    if pgid == 0 {
        return None;
    }
    let script = match signal {
        "0" => "kill -0 \"-$1\"",
        "TERM" => "kill -TERM \"-$1\"",
        "KILL" => "kill -KILL \"-$1\"",
        _ => return None,
    };
    let output = Command::new("/bin/sh")
        .args(["-c", script, "_", &pgid.to_string()])
        .env("LC_ALL", "C")
        .env("LANG", "C")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .output()
        .ok()?;
    let stderr = String::from_utf8_lossy(&output.stderr);
    match output.status.code() {
        Some(0) => Some(true),
        Some(1) if stderr.to_ascii_lowercase().contains("no such process") => Some(false),
        _ => None,
    }
}

#[cfg(not(unix))]
fn signal_process_group(_pgid: u32, _signal: &'static str) -> Option<bool> {
    None
}
