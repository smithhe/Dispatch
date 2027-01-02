//! ACP subprocess lifecycle, stdin/stderr worker threads, and process-group teardown.

use std::io::{Read as _, Write as _};
use std::process::Child;
#[cfg(unix)]
use std::process::{Command, Stdio};
use std::sync::mpsc::{self, SyncSender};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use super::types::{WritingHarnessError, redact_error_message};

const MAX_STDERR_DIAG_BYTES: usize = 4096;
const STDIN_QUEUE_CAPACITY: usize = 16;
pub(super) const IO_POLL_SLICE: Duration = Duration::from_millis(20);
const TERM_GRACE: Duration = Duration::from_millis(150);
const KILL_REAP_TIMEOUT: Duration = Duration::from_secs(2);
const KILL_REAP_POLL: Duration = Duration::from_millis(20);

pub(super) struct AcpSubprocess {
    pub(super) pgid: u32,
    pub(super) child: Child,
    pub(super) stdin_tx: Option<SyncSender<String>>,
    pub(super) session_id: Option<String>,
    pub(super) cancel_grace: Duration,
    pub(super) torn_down: bool,
}

impl AcpSubprocess {
    pub(super) fn send_json(&self, value: &Value) -> Result<(), WritingHarnessError> {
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

    /// Idempotently tears down the ACP child and its entire process group so `Drop` never signals
    /// a recycled PGID or spawns a redundant teardown shell after an explicit cleanup.
    pub(super) fn teardown(&mut self, send_cancel_first: bool) {
        if self.torn_down {
            return;
        }
        self.torn_down = true;

        if send_cancel_first && self.session_id.is_some() {
            self.send_session_cancel();
            if let Some(cancel_deadline) = Instant::now().checked_add(self.cancel_grace) {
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
        if let Some(term_deadline) = Instant::now().checked_add(TERM_GRACE) {
            while Instant::now() < term_deadline {
                if matches!(self.child.try_wait(), Ok(Some(_)))
                    && signal_process_group(self.pgid, "0") == Some(false)
                {
                    return;
                }
                std::thread::sleep(KILL_REAP_POLL);
            }
        }

        // Force-kill the entire process group + direct child and reap cleanly.
        let _ = signal_process_group(self.pgid, "KILL");
        let _ = self.child.kill();
        if let Some(kill_deadline) = Instant::now().checked_add(KILL_REAP_TIMEOUT) {
            let mut leader_reaped = false;
            while Instant::now() < kill_deadline {
                if !leader_reaped && matches!(self.child.try_wait(), Ok(Some(_))) {
                    leader_reaped = true;
                }
                #[cfg(unix)]
                let group_gone = signal_process_group(self.pgid, "0") == Some(false);
                #[cfg(not(unix))]
                let group_gone = true;

                if leader_reaped && group_gone {
                    return;
                }
                if !group_gone {
                    let _ = signal_process_group(self.pgid, "KILL");
                }
                std::thread::sleep(KILL_REAP_POLL);
            }
        }
        let _ = self.child.try_wait();
    }
}

impl Drop for AcpSubprocess {
    fn drop(&mut self) {
        self.teardown(false);
    }
}

pub(super) fn spawn_stdin_writer_thread(mut stdin: std::process::ChildStdin) -> SyncSender<String> {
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

pub(super) fn spawn_stderr_drain_thread(
    mut stderr: std::process::ChildStderr,
    tail: Arc<StdMutex<Vec<u8>>>,
) {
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

pub(super) fn read_redacted_stderr_snippet(tail: &Arc<StdMutex<Vec<u8>>>) -> String {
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
