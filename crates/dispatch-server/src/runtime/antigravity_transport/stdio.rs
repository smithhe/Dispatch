//! Bounded child stdio workers and stdout drain synchronization.

use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Sender, SyncSender};
use std::sync::{Arc, Condvar, Mutex as StdMutex};
use std::time::{Duration, Instant};

use serde_json::Value;
use zeroize::Zeroizing;

use super::protocol::{
    PromptTurnOutcome, SharedHeartbeat, SharedPromptOutcome, SharedStdinTx, process_acp_stdout_line,
};
use super::types::AcpPermissionPolicy;
use crate::runtime::types::RuntimeClock;
use crate::runtime::{DEFAULT_MAX_RESPONSE_BYTES, redact_secrets};

/// Strict upper bound on buffered bytes per stdout line (matches `DEFAULT_MAX_RESPONSE_BYTES` /
/// 2 MiB so real `agy acp --stdio` `initialize`, `session/new`, and `session/prompt` payloads are
/// never silently truncated while still bounding heap memory on newline-free output).
pub(super) const MAX_DRAIN_LINE_BYTES: usize = DEFAULT_MAX_RESPONSE_BYTES;
/// Bounded queue depth for asynchronous non-blocking child `stdin` writes.
const STDIN_QUEUE_CAPACITY: usize = 16;

/// Bounded wait to join/drain the background `stdout` reader thread after a child process exits
/// so OS exit visibility cannot race ahead of reading a final ACP `session/prompt` response.
pub(super) const STDOUT_DRAIN_JOIN_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StdoutDrainPhase {
    Running,
    FinishedClean,
    Panicked,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StdoutDrainWaitResult {
    /// Reader reached EOF and exited without panicking.
    Clean,
    /// Reader did not finish within the bounded wait timeout.
    TimedOut,
    /// Reader thread panicked before completing drain.
    Panicked,
}

struct StdoutDrainInner {
    phase: StdoutDrainPhase,
    #[cfg(all(test, unix))]
    waiter_entered: bool,
}

/// Coordinates joining the background `stdout` reader thread with a bounded timeout after a
/// managed process exits so OS exit visibility cannot race ahead of reading a final ACP
/// `session/prompt` response frame, while never reporting a panicked reader as cleanly drained.
pub(super) struct StdoutDrainState {
    inner: StdMutex<StdoutDrainInner>,
    cvar: Condvar,
    handle: StdMutex<Option<std::thread::JoinHandle<()>>>,
}

impl StdoutDrainState {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: StdMutex::new(StdoutDrainInner {
                phase: StdoutDrainPhase::Running,
                #[cfg(all(test, unix))]
                waiter_entered: false,
            }),
            cvar: Condvar::new(),
            handle: StdMutex::new(None),
        })
    }

    pub(super) fn set_handle(&self, join_handle: std::thread::JoinHandle<()>) {
        *self.handle.lock().unwrap_or_else(|e| e.into_inner()) = Some(join_handle);
    }

    pub(super) fn mark_finished(&self) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if inner.phase == StdoutDrainPhase::Running {
            inner.phase = StdoutDrainPhase::FinishedClean;
        }
        self.cvar.notify_all();
    }

    fn mark_panicked(&self) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.phase = StdoutDrainPhase::Panicked;
        self.cvar.notify_all();
    }

    #[cfg(all(test, unix))]
    pub(super) fn wait_until_waiter_entered(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        while !inner.waiter_entered {
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            let remaining = deadline.saturating_duration_since(now);
            let (next, wait_res) = self
                .cvar
                .wait_timeout(inner, remaining)
                .unwrap_or_else(|e| e.into_inner());
            inner = next;
            if wait_res.timed_out() && !inner.waiter_entered {
                return false;
            }
        }
        true
    }

    /// Waits up to `timeout` for the `stdout` reader thread to reach EOF and finish updating
    /// `prompt_outcome`, joining its handle once complete and inspecting any panic result.
    pub(super) fn wait_finished(&self, timeout: Duration) -> StdoutDrainWaitResult {
        let deadline = Instant::now() + timeout;
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        #[cfg(all(test, unix))]
        {
            inner.waiter_entered = true;
            self.cvar.notify_all();
        }
        while inner.phase == StdoutDrainPhase::Running {
            let now = Instant::now();
            if now >= deadline {
                return StdoutDrainWaitResult::TimedOut;
            }
            let remaining = deadline.saturating_duration_since(now);
            let (next_inner, wait_res) = self
                .cvar
                .wait_timeout(inner, remaining)
                .unwrap_or_else(|e| e.into_inner());
            inner = next_inner;
            if wait_res.timed_out() && inner.phase == StdoutDrainPhase::Running {
                return StdoutDrainWaitResult::TimedOut;
            }
        }
        let observed_phase = inner.phase;
        drop(inner);

        let join_panicked =
            if let Some(handle) = self.handle.lock().unwrap_or_else(|e| e.into_inner()).take() {
                handle.join().is_err()
            } else {
                false
            };
        if join_panicked || observed_phase == StdoutDrainPhase::Panicked {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.phase = StdoutDrainPhase::Panicked;
            StdoutDrainWaitResult::Panicked
        } else {
            StdoutDrainWaitResult::Clean
        }
    }
}

pub(super) struct StdoutDrainFinishGuard(pub(super) Arc<StdoutDrainState>);

impl Drop for StdoutDrainFinishGuard {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.mark_panicked();
        } else {
            self.0.mark_finished();
        }
    }
}

#[cfg(all(test, unix))]
#[derive(Clone, Default)]
pub(crate) struct PostHandshakeStdoutGate {
    inner: Arc<(StdMutex<PostHandshakeGateState>, Condvar)>,
}

#[cfg(all(test, unix))]
#[derive(Default)]
struct PostHandshakeGateState {
    reached: bool,
    released: bool,
}

#[cfg(all(test, unix))]
impl PostHandshakeStdoutGate {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    fn pause_until_released(&self) {
        let (lock, cvar) = &*self.inner;
        let mut state = lock.lock().unwrap_or_else(|e| e.into_inner());
        state.reached = true;
        cvar.notify_all();
        while !state.released {
            state = cvar.wait(state).unwrap_or_else(|e| e.into_inner());
        }
    }

    pub(crate) fn wait_until_reached(&self, timeout: Duration) -> bool {
        let (lock, cvar) = &*self.inner;
        let deadline = Instant::now() + timeout;
        let mut state = lock.lock().unwrap_or_else(|e| e.into_inner());
        while !state.reached {
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            let (next, res) = cvar
                .wait_timeout(state, deadline.saturating_duration_since(now))
                .unwrap_or_else(|e| e.into_inner());
            state = next;
            if res.timed_out() && !state.reached {
                return false;
            }
        }
        true
    }

    pub(crate) fn release(&self) {
        let (lock, cvar) = &*self.inner;
        let mut state = lock.lock().unwrap_or_else(|e| e.into_inner());
        state.released = true;
        cvar.notify_all();
    }
}

fn record_prompt_failure_if_unset(prompt_outcome: &SharedPromptOutcome, reason: String) {
    let mut guard = prompt_outcome.lock().unwrap_or_else(|e| e.into_inner());
    if guard.is_none() {
        *guard = Some(PromptTurnOutcome::Failed { reason });
    }
}

/// Continuously drains `stdout` using bounded `fill_buf()` / `consume()` reads so heap memory is
/// strictly capped at `MAX_DRAIN_LINE_BYTES` even on gigabytes of newline-free worker output.
///
/// Routes ACP handshake responses (`id == 1 | 2`), asynchronous `session/prompt` turn completion
/// (`id == 3`), agent-initiated JSON-RPC requests (`session/request_permission` / `-32601`), and
/// `session/update` / heartbeat notifications cleanly in a single reader loop.
///
/// Processes any remaining unterminated bytes in `line_buf` on EOF, records stdout read errors as
/// terminal failures, and marks `saw_oversized_frame = true` on lines exceeding
/// `MAX_DRAIN_LINE_BYTES` so large intermediate notifications never kill a healthy live turn
/// while processes that exit without a valid prompt response still fail closed.
#[allow(clippy::too_many_arguments)]
pub(super) fn spawn_stdout_drain_thread(
    stdout: std::process::ChildStdout,
    stdout_drain: Arc<StdoutDrainState>,
    handshake_tx: Sender<Value>,
    stdin_reply_tx: SharedStdinTx,
    permission_policy: AcpPermissionPolicy,
    last_heartbeat: SharedHeartbeat,
    prompt_outcome: SharedPromptOutcome,
    saw_oversized_frame: Arc<AtomicBool>,
    clock: Arc<dyn RuntimeClock>,
    secret_values: Vec<Zeroizing<String>>,
    #[cfg(all(test, unix))] mut post_handshake_stdout_gate: Option<PostHandshakeStdoutGate>,
) -> std::io::Result<std::thread::JoinHandle<()>> {
    std::thread::Builder::new()
        .name("dispatch-agy-stdout".to_string())
        .spawn(move || {
            let _finish_guard = StdoutDrainFinishGuard(stdout_drain);
            let mut reader = BufReader::with_capacity(4096, stdout);
            let mut line_buf = Vec::with_capacity(1024);
            let mut discarding_oversized = false;

            loop {
                let available = match reader.fill_buf() {
                    Ok([]) => {
                        if !discarding_oversized && !line_buf.is_empty() {
                            process_acp_stdout_line(
                                &line_buf,
                                &handshake_tx,
                                &stdin_reply_tx,
                                permission_policy,
                                &last_heartbeat,
                                &prompt_outcome,
                                &clock,
                                &secret_values,
                            );
                        }
                        break;
                    }
                    Ok(chunk) => chunk,
                    Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(err) => {
                        let secret_refs: Vec<&str> =
                            secret_values.iter().map(|s| s.as_str()).collect();
                        record_prompt_failure_if_unset(
                            &prompt_outcome,
                            format!(
                                "acp stdout read error: {}",
                                redact_secrets(&err.to_string(), &secret_refs)
                            ),
                        );
                        break;
                    }
                };

                let mut saw_session_new_resp = false;
                let consumed = if let Some(nl_pos) = available.iter().position(|&b| b == b'\n') {
                    let segment = &available[..nl_pos];
                    if !discarding_oversized {
                        if line_buf.len().saturating_add(segment.len()) <= MAX_DRAIN_LINE_BYTES {
                            line_buf.extend_from_slice(segment);
                            saw_session_new_resp = process_acp_stdout_line(
                                &line_buf,
                                &handshake_tx,
                                &stdin_reply_tx,
                                permission_policy,
                                &last_heartbeat,
                                &prompt_outcome,
                                &clock,
                                &secret_values,
                            );
                        } else {
                            saw_oversized_frame.store(true, Ordering::SeqCst);
                        }
                    }
                    line_buf.clear();
                    discarding_oversized = false;
                    nl_pos + 1
                } else {
                    if !discarding_oversized {
                        if line_buf.len().saturating_add(available.len()) <= MAX_DRAIN_LINE_BYTES {
                            line_buf.extend_from_slice(available);
                        } else {
                            line_buf.clear();
                            discarding_oversized = true;
                            saw_oversized_frame.store(true, Ordering::SeqCst);
                        }
                    }
                    available.len()
                };

                reader.consume(consumed);

                #[cfg(all(test, unix))]
                if saw_session_new_resp && let Some(gate) = post_handshake_stdout_gate.take() {
                    gate.pause_until_released();
                }
                #[cfg(not(all(test, unix)))]
                let _ = saw_session_new_resp;
            }
        })
}

pub(super) fn spawn_stderr_drain_thread(
    mut stderr: std::process::ChildStderr,
) -> std::io::Result<std::thread::JoinHandle<()>> {
    std::thread::Builder::new()
        .name("dispatch-agy-stderr".to_string())
        .spawn(move || {
            let mut scratch = [0u8; 4096];
            loop {
                match stderr.read(&mut scratch) {
                    Ok(0) => break,
                    Ok(_) => {}
                    Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(_) => break,
                }
            }
        })
}

pub(super) fn spawn_stdin_writer_thread(
    mut stdin: std::process::ChildStdin,
) -> std::io::Result<SyncSender<String>> {
    let (tx, rx) = std::sync::mpsc::sync_channel::<String>(STDIN_QUEUE_CAPACITY);
    std::thread::Builder::new()
        .name("dispatch-agy-stdin".to_string())
        .spawn(move || {
            while let Ok(line) = rx.recv() {
                if writeln!(stdin, "{line}").is_err() || stdin.flush().is_err() {
                    break;
                }
            }
        })?;
    Ok(tx)
}
