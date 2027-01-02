//! Managed child handles, shared turn state, and cached group exits.

use std::process::Child;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::mpsc::TrySendError;
use std::sync::{Arc, Mutex as StdMutex};

use chrono::{DateTime, Utc};
use dispatch_core::TerminalOutcome;

use super::process::{UnreapedGroupProbe, probe_unreaped_group_state, signal_process_group};
use super::protocol::{PromptTurnOutcome, SharedHeartbeat, SharedPromptOutcome, SharedStdinTx};
use super::stdio::StdoutDrainState;
use super::types::{ForceKillResult, ProcessProbeState};

/// Cached confirmed terminal exit metadata retained on [`self::ManagedEntry`] once OS process-group exit
/// is confirmed, so tombstone persistence retries ONLY retry `mark_process_state_exited` with the
/// original outcome and timestamp and NEVER probe or signal the potentially reused PGID again.
#[derive(Debug, Clone)]
pub(super) struct ConfirmedExitRecord {
    pub(super) tombstone_label: &'static str,
    pub(super) exited_at: DateTime<Utc>,
    pub(super) probe_state: ProcessProbeState,
    pub(super) terminal_outcome: TerminalOutcome,
    pub(super) detail: Option<String>,
    pub(super) force_kill_detail: Option<String>,
}

impl ConfirmedExitRecord {
    pub(super) fn from_prompt_outcome(
        outcome: PromptTurnOutcome,
        exited_at: DateTime<Utc>,
        force_kill_detail: Option<String>,
    ) -> Self {
        let tombstone_label = outcome.tombstone_label();
        let terminal_outcome = outcome.terminal_outcome();
        let detail = outcome.detail();
        let probe_state = outcome.into_probe_state();
        Self {
            tombstone_label,
            exited_at,
            probe_state,
            terminal_outcome,
            detail,
            force_kill_detail,
        }
    }

    pub(super) fn from_force_kill(
        tombstone_label: &'static str,
        exited_at: DateTime<Utc>,
        leader_detail: String,
    ) -> Self {
        let (terminal_outcome, probe_state) = match tombstone_label {
            "exited_success" => (
                TerminalOutcome::Completed,
                ProcessProbeState::ExitedSuccess {
                    summary: Some(leader_detail.clone()),
                },
            ),
            "exited_failure" => (
                TerminalOutcome::Failed,
                ProcessProbeState::ExitedFailure {
                    reason: leader_detail.clone(),
                },
            ),
            _ => (
                TerminalOutcome::Cancelled,
                ProcessProbeState::ExitedCancelled {
                    reason: Some(leader_detail.clone()),
                },
            ),
        };
        Self {
            tombstone_label,
            exited_at,
            probe_state,
            terminal_outcome,
            detail: Some(leader_detail.clone()),
            force_kill_detail: Some(leader_detail),
        }
    }

    pub(super) fn into_force_kill_result(self) -> ForceKillResult {
        match self.terminal_outcome {
            natural @ (TerminalOutcome::Completed | TerminalOutcome::Failed) => {
                ForceKillResult::AlreadyTerminal {
                    outcome: natural,
                    detail: self.detail.or(self.force_kill_detail),
                }
            }
            TerminalOutcome::Cancelled => ForceKillResult::ConfirmedKilled {
                detail: self.force_kill_detail.or(self.detail),
            },
        }
    }
}

#[derive(Debug, Clone)]
pub(super) enum EntryExitState {
    /// Process or its process group has not yet been confirmed exited.
    Live,
    /// Leader reap AND `signal_process_group(pgid, "0") == Some(false)` are already confirmed;
    /// awaiting stdout reader drain completion before finalizing outcome classification. `pgid`
    /// MUST NEVER be probed or signalled again.
    GroupExitedPendingDrain { status: std::process::ExitStatus },
    /// Group exit and terminal outcome classification are both confirmed; only tombstone
    /// persistence retry remains. `pgid` MUST NEVER be probed or signalled again.
    ConfirmedExit(ConfirmedExitRecord),
}

/// Wraps `std::process::Child` so we track explicitly whether the process-group leader has
/// already been reaped (`try_wait`/`wait` returned `Some(status)`). Once the leader is reaped,
/// POSIX no longer pins `pgid` in the kernel process table, so callers MUST NEVER send `SIGTERM`
/// or `SIGKILL` to `-pgid`.
pub(super) struct ManagedChild {
    child: Child,
    reaped_status: Option<std::process::ExitStatus>,
    #[cfg(all(test, unix))]
    pub(super) group_sigkill_failures_remaining: u32,
}

impl ManagedChild {
    pub(super) fn new(child: Child) -> Self {
        Self {
            child,
            reaped_status: None,
            #[cfg(all(test, unix))]
            group_sigkill_failures_remaining: 0,
        }
    }

    pub(super) fn is_reaped(&self) -> bool {
        self.reaped_status.is_some()
    }

    pub(super) fn reaped_status(&self) -> Option<std::process::ExitStatus> {
        self.reaped_status
    }

    pub(super) fn try_wait(&mut self) -> std::io::Result<Option<std::process::ExitStatus>> {
        if let Some(status) = self.reaped_status {
            return Ok(Some(status));
        }
        let res = self.child.try_wait()?;
        if let Some(status) = res {
            self.reaped_status = Some(status);
        }
        Ok(res)
    }

    pub(super) fn kill(&mut self) -> std::io::Result<()> {
        if self.reaped_status.is_some() {
            return Ok(());
        }
        self.child.kill()
    }

    pub(super) fn kill_process_group(&mut self, pgid: u32) -> Option<bool> {
        if self.is_reaped() {
            return None;
        }
        #[cfg(all(test, unix))]
        if self.group_sigkill_failures_remaining > 0 {
            self.group_sigkill_failures_remaining -= 1;
            return None;
        }
        signal_process_group(pgid, "KILL")
    }

    #[cfg(all(test, unix))]
    pub(super) fn wait(&mut self) -> std::io::Result<std::process::ExitStatus> {
        if let Some(status) = self.reaped_status {
            return Ok(status);
        }
        let status = self.child.wait()?;
        self.reaped_status = Some(status);
        Ok(status)
    }
}

/// Per-child handle separating non-blocking `stdin` dispatch from the `Child` reap lock so a
/// wedged worker with a full `stdin` pipe can NEVER block `probe_status`, `SIGTERM`, or
/// `force_kill`.
pub(super) struct ManagedEntry {
    pub(super) pgid: AtomicU32,
    pub(super) start_ticks: Option<u64>,
    pub(super) child: StdMutex<ManagedChild>,
    pub(super) stdin_tx: SharedStdinTx,
    pub(super) stdout_drain: Arc<StdoutDrainState>,
    pub(super) last_heartbeat: SharedHeartbeat,
    pub(super) prompt_outcome: SharedPromptOutcome,
    /// Set to `true` when any stdout line exceeded `MAX_DRAIN_LINE_BYTES` and was discarded.
    /// Non-fatal while the turn is running (e.g. large intermediate notifications); only fails
    /// the turn if the process exits without delivering a valid `session/prompt` response.
    pub(super) saw_oversized_frame: Arc<AtomicBool>,
    pub(super) acp_session_id: StdMutex<Option<String>>,
    /// Set to `true` once `SIGTERM` has been requested on this live process so a subsequent exit
    /// during the cancel grace period (even with exit code 0) is recorded as `exited_cancelled`
    /// rather than misclassified as a natural `Completed` exit.
    pub(super) cancel_requested: AtomicBool,
    /// Exit lifecycle state guarded under `entry.child` lock ordering so confirmed group exits
    /// never re-probe or re-signal a potentially recycled PGID on drain or tombstone retries.
    pub(super) exit_state: StdMutex<EntryExitState>,
    #[cfg(all(test, unix))]
    pub(super) force_group_probe_unavailable: AtomicBool,
}

impl ManagedEntry {
    pub(super) fn pgid(&self) -> u32 {
        self.pgid.load(Ordering::SeqCst)
    }

    pub(super) fn probe_unreaped_group_state(&self) -> UnreapedGroupProbe {
        #[cfg(all(test, unix))]
        if self.force_group_probe_unavailable.load(Ordering::SeqCst) {
            return UnreapedGroupProbe::Unavailable;
        }
        probe_unreaped_group_state(self.pgid(), self.start_ticks)
    }

    pub(super) fn try_send_stdin(&self, line: String) -> Result<(), &'static str> {
        let guard = self.stdin_tx.lock().unwrap_or_else(|e| e.into_inner());
        let Some(ref tx) = *guard else {
            return Err("worker stdin is closed");
        };
        match tx.try_send(line) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(_)) => Err("worker stdin queue is full"),
            Err(TrySendError::Disconnected(_)) => Err("worker stdin writer exited"),
        }
    }

    pub(super) fn close_stdin(&self) {
        *self.stdin_tx.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }

    pub(super) fn exit_state_snapshot(&self) -> EntryExitState {
        self.exit_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
}
