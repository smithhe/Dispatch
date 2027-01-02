//! Provider CLI subprocesses, bounded output capture, and process group cleanup.

use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use tokio::sync::{mpsc, oneshot};

use crate::auth::SecretToken;
use crate::runtime::{process_group_is_empty, signal_process_group};

use super::environment::{configure_cli_env, resolve_binary_exists};
use super::types::{
    CliCommandOutput, CliCommandSpec, CliLoginSpec, ProviderAuthError, ProviderAuthKiller,
    ProviderAuthProcess, ProviderCliTransport,
};

/// Maximum captured diagnostic bytes per CLI probe output stream.
const MAX_CLI_CAPTURE_BYTES: usize = 32 * 1024;
/// Hard per-line capture cap (16 KiB) for streaming CLI login stdout/stderr lines.
const MAX_AUTH_STREAM_LINE_BYTES: usize = 16 * 1024;
/// Grace window between `SIGTERM` and `SIGKILL` when cancelling an auth session.
const AUTH_KILL_GRACE: Duration = Duration::from_millis(300);

pub(super) struct StdAuthKillerInner {
    pub(super) pgid: u32,
    pub(super) grace: Duration,
    pub(super) child: Arc<StdMutex<Option<Child>>>,
    pub(super) leader_exited: AtomicBool,
    pub(super) terminated: AtomicBool,
}

impl StdAuthKillerInner {
    pub(super) fn terminate_blocking(&self) {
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

/// Production [`crate::runtime::ProviderCliTransport`] invoking official provider CLI binaries
/// in isolated process groups with strict env hygiene.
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

/// Bounded line reader splitting on `\n` or `\r`, capping every line at
/// [`self::MAX_AUTH_STREAM_LINE_BYTES`] and discarding oversized remainders until the next
/// delimiter so a runaway CLI can never OOM.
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
