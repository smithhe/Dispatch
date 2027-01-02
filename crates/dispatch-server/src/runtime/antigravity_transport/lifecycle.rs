//! Process group shutdown, forced termination, and exit classification.

use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use dispatch_core::TerminalOutcome;

use super::managed::{ConfirmedExitRecord, EntryExitState, ManagedEntry};
use super::persistence::mark_process_state_exited;
use super::process::{UnreapedGroupProbe, can_reap_unreaped_leader, signal_process_group};
use super::protocol::PromptTurnOutcome;
use super::stdio::{MAX_DRAIN_LINE_BYTES, StdoutDrainWaitResult};
use super::types::{ForceKillResult, ProcessProbeState};
use crate::runtime::types::RuntimeClock;

/// Bounded maximum time `StdAcpProcessTransport::force_kill` waits for a killed process and its
/// process group to terminate before reporting `StillAlive` or `Unknown`.
pub(super) const FORCE_KILL_REAP_TIMEOUT: Duration = Duration::from_secs(2);
pub(super) const FORCE_KILL_REAP_POLL: Duration = Duration::from_millis(25);

/// Bounded grace wait when shutting down a persistent ACP stdio process after its prompt finishes.
const ACP_TURN_SHUTDOWN_GRACE: Duration = Duration::from_millis(250);

pub(super) enum ExitClassifyResult {
    DrainIncomplete(String),
    Confirmed(ConfirmedExitRecord),
}

/// Classifies an already-reaped process group whose PGID exit (`signal_process_group(pgid, "0")
/// == Some(false)`) has been confirmed, caching either `GroupExitedPendingDrain` (if stdout has
/// not yet drained cleanly) or `ConfirmedExit` on `entry` so subsequent retries NEVER probe or
/// signal the potentially reused `pgid` again.
///
/// Must be called while holding `entry.child`.
pub(super) fn classify_and_cache_group_exit(
    entry: &ManagedEntry,
    pid: &str,
    status: std::process::ExitStatus,
    clock: &Arc<dyn RuntimeClock>,
    cancel_detail_prefix: &str,
    drain_timeout: Duration,
) -> ExitClassifyResult {
    {
        let mut st = entry.exit_state.lock().unwrap_or_else(|e| e.into_inner());
        if let EntryExitState::ConfirmedExit(ref cached) = *st {
            return ExitClassifyResult::Confirmed(cached.clone());
        }
        if matches!(*st, EntryExitState::Live) {
            *st = EntryExitState::GroupExitedPendingDrain { status };
        }
    }

    let drain_res = entry.stdout_drain.wait_finished(drain_timeout);
    let prompt_outcome = entry
        .prompt_outcome
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone();

    if prompt_outcome.is_none() {
        match drain_res {
            StdoutDrainWaitResult::TimedOut => {
                return ExitClassifyResult::DrainIncomplete(format!(
                    "process `{pid}` exited ({status}) before stdout reader finished draining"
                ));
            }
            StdoutDrainWaitResult::Panicked => {
                return ExitClassifyResult::DrainIncomplete(format!(
                    "acp stdout reader thread panicked while draining exited process `{pid}` ({status})"
                ));
            }
            StdoutDrainWaitResult::Clean => {}
        }
    }

    let cancelled = entry.cancel_requested.load(Ordering::SeqCst);
    let saw_oversized = entry.saw_oversized_frame.load(Ordering::SeqCst);
    let record = if cancelled {
        if let Some(outcome) = prompt_outcome {
            let effective =
                outcome.normalize_after_cancel(format!("{cancel_detail_prefix} ({status})"));
            ConfirmedExitRecord::from_prompt_outcome(effective, clock.now_utc(), None)
        } else {
            let detail = Some(format!("{cancel_detail_prefix} ({status})"));
            ConfirmedExitRecord {
                tombstone_label: "exited_cancelled",
                exited_at: clock.now_utc(),
                probe_state: ProcessProbeState::ExitedCancelled {
                    reason: detail.clone(),
                },
                terminal_outcome: TerminalOutcome::Cancelled,
                detail,
                force_kill_detail: None,
            }
        }
    } else if let Some(outcome) = prompt_outcome {
        ConfirmedExitRecord::from_prompt_outcome(outcome, clock.now_utc(), None)
    } else if saw_oversized {
        let reason = format!(
            "acp stdout frame exceeded maximum size ({MAX_DRAIN_LINE_BYTES} bytes) and process exited without a valid prompt response"
        );
        ConfirmedExitRecord {
            tombstone_label: "exited_failure",
            exited_at: clock.now_utc(),
            probe_state: ProcessProbeState::ExitedFailure {
                reason: reason.clone(),
            },
            terminal_outcome: TerminalOutcome::Failed,
            detail: Some(reason),
            force_kill_detail: None,
        }
    } else if status.success() {
        ConfirmedExitRecord {
            tombstone_label: "exited_success",
            exited_at: clock.now_utc(),
            probe_state: ProcessProbeState::ExitedSuccess {
                summary: Some("process exited cleanly".to_string()),
            },
            terminal_outcome: TerminalOutcome::Completed,
            detail: Some(format!("exited with {status}")),
            force_kill_detail: None,
        }
    } else {
        let reason = format!("process exited with status {status}");
        ConfirmedExitRecord {
            tombstone_label: "exited_failure",
            exited_at: clock.now_utc(),
            probe_state: ProcessProbeState::ExitedFailure {
                reason: reason.clone(),
            },
            terminal_outcome: TerminalOutcome::Failed,
            detail: Some(format!("exited with {status}")),
            force_kill_detail: None,
        }
    };

    *entry.exit_state.lock().unwrap_or_else(|e| e.into_inner()) =
        EntryExitState::ConfirmedExit(record.clone());
    ExitClassifyResult::Confirmed(record)
}

pub(super) fn persist_confirmed_exit_tombstone(
    state_file_lock: &StdMutex<()>,
    state_dir: Option<&Path>,
    pid: &str,
    record: &ConfirmedExitRecord,
    context_label: &str,
) -> Result<(), String> {
    if let Some(dir) = state_dir
        && let Err(err) = mark_process_state_exited(
            state_file_lock,
            dir,
            pid,
            record.tombstone_label,
            record.exited_at,
        )
    {
        tracing::warn!(
            process_id = %pid,
            tombstone_label = record.tombstone_label,
            context_label,
            error = %err,
            "failed to persist process exit tombstone; preserving live entry"
        );
        return Err(format!(
            "failed to persist exit tombstone for `{pid}`: {err}"
        ));
    }
    Ok(())
}

pub(super) struct ForceKillTombstoneCtx<'a> {
    pub(super) state_file_lock: &'a StdMutex<()>,
    pub(super) state_dir: &'a Path,
}

#[allow(clippy::too_many_arguments)]
fn finalize_force_kill_group_exit(
    entry: &ManagedEntry,
    pid: &str,
    status: std::process::ExitStatus,
    tombstone_ctx: Option<ForceKillTombstoneCtx<'_>>,
    clock: &Arc<dyn RuntimeClock>,
    tombstone_label: &'static str,
    natural_outcome: Option<&PromptTurnOutcome>,
    preserve_natural_outcome: bool,
    detail_prefix: &str,
    tombstone_context_label: &str,
    drain_timeout: Duration,
) -> ForceKillResult {
    let record = if let Some(outcome) = natural_outcome {
        let rec = ConfirmedExitRecord::from_prompt_outcome(
            outcome.clone(),
            clock.now_utc(),
            Some(format!("{detail_prefix} ({status})")),
        );
        *entry.exit_state.lock().unwrap_or_else(|e| e.into_inner()) =
            EntryExitState::ConfirmedExit(rec.clone());
        rec
    } else if !preserve_natural_outcome {
        let rec = ConfirmedExitRecord::from_force_kill(
            tombstone_label,
            clock.now_utc(),
            format!("{detail_prefix} ({status})"),
        );
        *entry.exit_state.lock().unwrap_or_else(|e| e.into_inner()) =
            EntryExitState::ConfirmedExit(rec.clone());
        rec
    } else {
        match classify_and_cache_group_exit(entry, pid, status, clock, detail_prefix, drain_timeout)
        {
            ExitClassifyResult::DrainIncomplete(reason) => {
                return ForceKillResult::Unknown { reason };
            }
            ExitClassifyResult::Confirmed(rec) => rec,
        }
    };

    // Persist the exit tombstone while still holding `entry.child` (preserving the strict
    // `entry.child -> state_file_lock` lock order across all live-child exit paths).
    if let Some(ctx) = tombstone_ctx
        && let Err(reason) = persist_confirmed_exit_tombstone(
            ctx.state_file_lock,
            Some(ctx.state_dir),
            pid,
            &record,
            tombstone_context_label,
        )
    {
        return ForceKillResult::Unknown { reason };
    }
    record.into_force_kill_result()
}

#[allow(clippy::too_many_arguments)]
pub(super) fn force_kill_managed_entry(
    entry: &ManagedEntry,
    pid: &str,
    tombstone_ctx: Option<ForceKillTombstoneCtx<'_>>,
    clock: &Arc<dyn RuntimeClock>,
    mark_cancel_requested: bool,
    tombstone_label: &'static str,
    natural_outcome: Option<&PromptTurnOutcome>,
    preserve_natural_outcome: bool,
    drain_timeout: Duration,
) -> ForceKillResult {
    entry.close_stdin();
    let mut child = entry.child.lock().unwrap_or_else(|e| e.into_inner());

    // Fast paths when OS process-group exit was ALREADY confirmed earlier: NEVER probe or signal
    // the potentially reused PGID again; only finish drain/classification (if pending) and retry
    // tombstone persistence with the cached terminal record and timestamp.
    match entry.exit_state_snapshot() {
        EntryExitState::ConfirmedExit(cached) => {
            if let Some(ctx) = tombstone_ctx
                && let Err(reason) = persist_confirmed_exit_tombstone(
                    ctx.state_file_lock,
                    Some(ctx.state_dir),
                    pid,
                    &cached,
                    "force_kill_retry",
                )
            {
                return ForceKillResult::Unknown { reason };
            }
            return cached.into_force_kill_result();
        }
        EntryExitState::GroupExitedPendingDrain { status } => {
            return finalize_force_kill_group_exit(
                entry,
                pid,
                status,
                tombstone_ctx,
                clock,
                tombstone_label,
                natural_outcome,
                preserve_natural_outcome,
                "process exited",
                "force_kill_after_drain",
                drain_timeout,
            );
        }
        EntryExitState::Live => {}
    }

    let pgid = entry.pgid();

    // If the leader was ALREADY reaped earlier, POSIX no longer pins `pgid` in the kernel
    // process table: NEVER send `SIGKILL` to `-pgid`. Only confirm clean exit if `kill -0`
    // positively reports `ESRCH`, and fail closed otherwise.
    if let Some(status) = child.reaped_status() {
        return match signal_process_group(pgid, "0") {
            Some(false) => finalize_force_kill_group_exit(
                entry,
                pid,
                status,
                tombstone_ctx,
                clock,
                tombstone_label,
                natural_outcome,
                preserve_natural_outcome,
                "process exited before kill",
                "force_kill_already_exited",
                drain_timeout,
            ),
            Some(true) => ForceKillResult::Unknown {
                reason: format!(
                    "leader process for `{pid}` was already reaped while process group {pgid} still exists; refusing to signal potentially reused PGID"
                ),
            },
            None => ForceKillResult::Unknown {
                reason: format!("unable to verify process group {pgid} termination for `{pid}`"),
            },
        };
    }

    // Check without reaping whether the leader is already a zombie with NO remaining group
    // members so we can reap cleanly and preserve late completions without sending `SIGKILL`.
    // On Unix, when the leader or any descendant is still alive (or non-reaping inspection is
    // unavailable), send `SIGKILL` to `-pgid` BEFORE calling `try_wait()` so `pgid` remains
    // POSIX-pinned.
    if can_reap_unreaped_leader(entry.probe_unreaped_group_state()) {
        match child.try_wait() {
            Ok(Some(status)) => {
                return match signal_process_group(pgid, "0") {
                    Some(false) => finalize_force_kill_group_exit(
                        entry,
                        pid,
                        status,
                        tombstone_ctx,
                        clock,
                        tombstone_label,
                        natural_outcome,
                        preserve_natural_outcome,
                        "process exited before kill",
                        "force_kill_already_exited",
                        drain_timeout,
                    ),
                    Some(true) => ForceKillResult::Unknown {
                        reason: format!(
                            "leader process for `{pid}` was reaped while process group {pgid} still exists; refusing to signal potentially reused PGID"
                        ),
                    },
                    None => ForceKillResult::Unknown {
                        reason: format!(
                            "unable to verify process group {pgid} termination for `{pid}`"
                        ),
                    },
                };
            }
            Ok(None) => {}
            Err(err) => {
                return ForceKillResult::Unknown {
                    reason: format!("try_wait before kill failed for `{pid}`: {err}"),
                };
            }
        }
    }

    // When invoked as a cancellation escalation, mark `cancel_requested` while holding
    // `entry.child` immediately before signalling `SIGKILL` so a concurrent `probe_status` cannot
    // misclassify a force-killed child as a natural exit, while pre-`SIGKILL` already-exited paths
    // above preserve natural failures without poisoning `cancel_requested`. Post-turn natural
    // teardown passes `mark_cancel_requested = false` so natural outcomes are never clobbered.
    if mark_cancel_requested {
        entry.cancel_requested.store(true, Ordering::SeqCst);
    }

    // Leader is guaranteed un-reaped here (`!child.is_reaped()`), so POSIX pins `pgid` to our
    // process group and `SIGKILL` to `-pgid` cannot target a recycled PGID.
    let mut pgid_sigkill_confirmed = cfg!(not(unix)) || child.kill_process_group(pgid).is_some();
    let _ = child.kill();

    let deadline = Instant::now() + FORCE_KILL_REAP_TIMEOUT;
    let status = loop {
        let probe = entry.probe_unreaped_group_state();
        // Killing only the leader cannot reach descendants. If inspection fails, keep the
        // PGID pinned until group SIGKILL succeeds or reports that the group is gone.
        let can_reap = match probe {
            UnreapedGroupProbe::ReadyToReap => true,
            UnreapedGroupProbe::Unavailable => pgid_sigkill_confirmed,
            UnreapedGroupProbe::LeaderAlive | UnreapedGroupProbe::LeaderZombieGroupAlive => false,
        };
        if can_reap {
            match child.try_wait() {
                Ok(Some(status)) => break status,
                Ok(None) => {}
                Err(err) => {
                    return ForceKillResult::Unknown {
                        reason: format!("try_wait after kill failed for `{pid}`: {err}"),
                    };
                }
            }
        }

        if Instant::now() >= deadline {
            if probe == UnreapedGroupProbe::Unavailable && !pgid_sigkill_confirmed {
                return ForceKillResult::Unknown {
                    reason: format!(
                        "unable to confirm SIGKILL for process group {pgid} of `{pid}`; keeping leader unreaped for retry"
                    ),
                };
            }
            return ForceKillResult::StillAlive {
                detail: Some(format!(
                    "process `{pid}` (pgid {pgid}) or descendants still alive after bounded kill wait"
                )),
            };
        }

        pgid_sigkill_confirmed |= child.kill_process_group(pgid).is_some();
        let _ = child.kill();
        std::thread::sleep(FORCE_KILL_REAP_POLL);
    };

    // Leader is now reaped: NEVER issue `SIGKILL` to `-pgid` after this point.
    loop {
        let group_alive = match signal_process_group(pgid, "0") {
            Some(alive) => alive,
            None => {
                return ForceKillResult::Unknown {
                    reason: format!(
                        "unable to verify process group {pgid} termination for `{pid}`"
                    ),
                };
            }
        };

        if !group_alive {
            // Wait for bounded stdout drain (when `preserve_natural_outcome`) before snapshotting
            // `prompt_outcome`, cache `ConfirmedExit` (or `GroupExitedPendingDrain`), and persist
            // the exit tombstone under `entry.child -> state_file_lock`.
            return finalize_force_kill_group_exit(
                entry,
                pid,
                status,
                tombstone_ctx,
                clock,
                tombstone_label,
                natural_outcome,
                preserve_natural_outcome,
                "process group force-killed",
                "force_kill",
                drain_timeout,
            );
        }

        if Instant::now() >= deadline {
            return ForceKillResult::Unknown {
                reason: format!(
                    "leader process for `{pid}` was reaped while process group {pgid} still exists; refusing to signal potentially reused PGID"
                ),
            };
        }

        std::thread::sleep(FORCE_KILL_REAP_POLL);
    }
}

#[derive(Debug)]
pub(super) enum FinishedAcpShutdown {
    Confirmed(ConfirmedExitRecord),
    StillRunning,
    Failed(String),
}

/// Terminates a live ACP child cleanly after its `session/prompt` turn returned a terminal
/// response so persistent stdio ACP servers (`agy acp --stdio`) never linger as orphans once
/// locks are released.
pub(super) fn shutdown_finished_acp_entry(
    entry: &ManagedEntry,
    pid: &str,
    outcome: &PromptTurnOutcome,
    tombstone_ctx: Option<ForceKillTombstoneCtx<'_>>,
    clock: &Arc<dyn RuntimeClock>,
    drain_timeout: Duration,
) -> FinishedAcpShutdown {
    entry.close_stdin();
    let pgid = entry.pgid();
    {
        let mut child = entry.child.lock().unwrap_or_else(|e| e.into_inner());
        match entry.exit_state_snapshot() {
            EntryExitState::ConfirmedExit(cached) => {
                if let Some(ctx) = tombstone_ctx
                    && let Err(reason) = persist_confirmed_exit_tombstone(
                        ctx.state_file_lock,
                        Some(ctx.state_dir),
                        pid,
                        &cached,
                        "finished_acp_shutdown_retry",
                    )
                {
                    return FinishedAcpShutdown::Failed(reason);
                }
                return FinishedAcpShutdown::Confirmed(cached);
            }
            EntryExitState::GroupExitedPendingDrain { .. } => {
                let record = ConfirmedExitRecord::from_prompt_outcome(
                    outcome.clone(),
                    clock.now_utc(),
                    None,
                );
                *entry.exit_state.lock().unwrap_or_else(|e| e.into_inner()) =
                    EntryExitState::ConfirmedExit(record.clone());
                if let Some(ctx) = tombstone_ctx
                    && let Err(reason) = persist_confirmed_exit_tombstone(
                        ctx.state_file_lock,
                        Some(ctx.state_dir),
                        pid,
                        &record,
                        "finished_acp_shutdown_after_exit",
                    )
                {
                    return FinishedAcpShutdown::Failed(reason);
                }
                return FinishedAcpShutdown::Confirmed(record);
            }
            EntryExitState::Live => {
                // Keep `entry.child` locked across liveness probing and `SIGTERM` delivery so no
                // concurrent probe can reap the leader, confirm group exit, and expose the PGID
                // to OS reuse before `SIGTERM` is sent. NEVER send `SIGTERM` to `-pgid` once the
                // leader has been reaped.
                if child.is_reaped() {
                    match signal_process_group(pgid, "0") {
                        Some(false) => {
                            let record = ConfirmedExitRecord::from_prompt_outcome(
                                outcome.clone(),
                                clock.now_utc(),
                                None,
                            );
                            *entry.exit_state.lock().unwrap_or_else(|e| e.into_inner()) =
                                EntryExitState::ConfirmedExit(record.clone());
                            if let Some(ctx) = tombstone_ctx
                                && let Err(reason) = persist_confirmed_exit_tombstone(
                                    ctx.state_file_lock,
                                    Some(ctx.state_dir),
                                    pid,
                                    &record,
                                    "finished_acp_shutdown_already_exited",
                                )
                            {
                                return FinishedAcpShutdown::Failed(reason);
                            }
                            return FinishedAcpShutdown::Confirmed(record);
                        }
                        Some(true) => {
                            return FinishedAcpShutdown::Failed(format!(
                                "leader process for `{pid}` was already reaped while process group {pgid} still exists; refusing to signal potentially reused PGID"
                            ));
                        }
                        None => {
                            return FinishedAcpShutdown::Failed(format!(
                                "failed to verify process group {pgid} exit for `{pid}`"
                            ));
                        }
                    }
                }
                if can_reap_unreaped_leader(entry.probe_unreaped_group_state()) {
                    match child.try_wait() {
                        Ok(Some(_)) => match signal_process_group(pgid, "0") {
                            Some(false) => {
                                let record = ConfirmedExitRecord::from_prompt_outcome(
                                    outcome.clone(),
                                    clock.now_utc(),
                                    None,
                                );
                                *entry.exit_state.lock().unwrap_or_else(|e| e.into_inner()) =
                                    EntryExitState::ConfirmedExit(record.clone());
                                if let Some(ctx) = tombstone_ctx
                                    && let Err(reason) = persist_confirmed_exit_tombstone(
                                        ctx.state_file_lock,
                                        Some(ctx.state_dir),
                                        pid,
                                        &record,
                                        "finished_acp_shutdown_already_exited",
                                    )
                                {
                                    return FinishedAcpShutdown::Failed(reason);
                                }
                                return FinishedAcpShutdown::Confirmed(record);
                            }
                            Some(true) => {
                                return FinishedAcpShutdown::Failed(format!(
                                    "leader process for `{pid}` was reaped while process group {pgid} still exists; refusing to signal potentially reused PGID"
                                ));
                            }
                            None => {
                                return FinishedAcpShutdown::Failed(format!(
                                    "failed to verify process group {pgid} exit for `{pid}`"
                                ));
                            }
                        },
                        Ok(None) => {
                            let _ = signal_process_group(pgid, "TERM");
                        }
                        Err(err) => {
                            return FinishedAcpShutdown::Failed(format!(
                                "failed to probe process `{pid}` before shutdown: {err}"
                            ));
                        }
                    }
                } else {
                    // Leader is un-reaped (alive or zombie), so `pgid` is POSIX-pinned and
                    // sending `SIGTERM` to `-pgid` BEFORE reaping is safe.
                    let _ = signal_process_group(pgid, "TERM");
                }
            }
        }
    }

    let grace_deadline = Instant::now() + ACP_TURN_SHUTDOWN_GRACE;
    loop {
        let mut child = entry.child.lock().unwrap_or_else(|e| e.into_inner());
        match entry.exit_state_snapshot() {
            EntryExitState::ConfirmedExit(cached) => {
                if let Some(ctx) = tombstone_ctx
                    && let Err(reason) = persist_confirmed_exit_tombstone(
                        ctx.state_file_lock,
                        Some(ctx.state_dir),
                        pid,
                        &cached,
                        "finished_acp_shutdown_cached",
                    )
                {
                    return FinishedAcpShutdown::Failed(reason);
                }
                return FinishedAcpShutdown::Confirmed(cached);
            }
            EntryExitState::GroupExitedPendingDrain { .. } => {
                let record = ConfirmedExitRecord::from_prompt_outcome(
                    outcome.clone(),
                    clock.now_utc(),
                    None,
                );
                *entry.exit_state.lock().unwrap_or_else(|e| e.into_inner()) =
                    EntryExitState::ConfirmedExit(record.clone());
                if let Some(ctx) = tombstone_ctx
                    && let Err(reason) = persist_confirmed_exit_tombstone(
                        ctx.state_file_lock,
                        Some(ctx.state_dir),
                        pid,
                        &record,
                        "finished_acp_shutdown_pending_drain",
                    )
                {
                    return FinishedAcpShutdown::Failed(reason);
                }
                return FinishedAcpShutdown::Confirmed(record);
            }
            EntryExitState::Live => {}
        }
        let leader_reaped_now = if child.is_reaped() {
            true
        } else if can_reap_unreaped_leader(entry.probe_unreaped_group_state()) {
            match child.try_wait() {
                Ok(Some(_)) => true,
                Ok(None) => false,
                Err(err) => {
                    return FinishedAcpShutdown::Failed(format!(
                        "failed to probe process `{pid}` during shutdown: {err}"
                    ));
                }
            }
        } else {
            false
        };
        if leader_reaped_now {
            match signal_process_group(pgid, "0") {
                Some(false) => {
                    let record = ConfirmedExitRecord::from_prompt_outcome(
                        outcome.clone(),
                        clock.now_utc(),
                        None,
                    );
                    *entry.exit_state.lock().unwrap_or_else(|e| e.into_inner()) =
                        EntryExitState::ConfirmedExit(record.clone());
                    if let Some(ctx) = tombstone_ctx
                        && let Err(reason) = persist_confirmed_exit_tombstone(
                            ctx.state_file_lock,
                            Some(ctx.state_dir),
                            pid,
                            &record,
                            "finished_acp_shutdown",
                        )
                    {
                        return FinishedAcpShutdown::Failed(reason);
                    }
                    return FinishedAcpShutdown::Confirmed(record);
                }
                Some(true) => {}
                None => {
                    return FinishedAcpShutdown::Failed(format!(
                        "failed to verify process group {pgid} exit for `{pid}`"
                    ));
                }
            }
        }
        drop(child);
        if Instant::now() >= grace_deadline {
            break;
        }
        std::thread::sleep(FORCE_KILL_REAP_POLL);
    }

    // Escalate to force-kill WITHOUT setting `cancel_requested` so the natural ACP
    // `PromptTurnOutcome` is never clobbered to `Cancelled`, and persist the natural tombstone
    // atomically while holding `entry.child` (`entry.child -> state_file_lock` invariant).
    match force_kill_managed_entry(
        entry,
        pid,
        tombstone_ctx,
        clock,
        false,
        outcome.tombstone_label(),
        Some(outcome),
        false,
        drain_timeout,
    ) {
        ForceKillResult::ConfirmedKilled { .. } | ForceKillResult::AlreadyTerminal { .. } => {
            let record = match entry.exit_state_snapshot() {
                EntryExitState::ConfirmedExit(rec) => rec,
                _ => {
                    ConfirmedExitRecord::from_prompt_outcome(outcome.clone(), clock.now_utc(), None)
                }
            };
            FinishedAcpShutdown::Confirmed(record)
        }
        ForceKillResult::StillAlive { .. } => FinishedAcpShutdown::StillRunning,
        ForceKillResult::Unknown { reason } => FinishedAcpShutdown::Failed(reason),
    }
}
