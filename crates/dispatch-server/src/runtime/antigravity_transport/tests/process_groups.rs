//! Shutdown and cancellation tests for reaped leaders and reused process groups.

use std::process::{Child, Command, Stdio};
use std::sync::atomic::Ordering;
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use chrono::Utc;
use dispatch_core::TerminalOutcome;

use super::super::lifecycle::{FinishedAcpShutdown, shutdown_finished_acp_entry};
use super::super::managed::{ConfirmedExitRecord, EntryExitState};
use super::super::process::signal_process_group;
use super::super::protocol::PromptTurnOutcome;
use super::super::stdio::STDOUT_DRAIN_JOIN_TIMEOUT;
use super::super::transport::StdAcpProcessTransport;
use super::super::types::{AcpProcessTransport, ForceKillResult, GracefulCancelResult};
use super::helpers::test_acp_launch_spec;
use crate::runtime::types::{RuntimeClock, TokioClock};

#[cfg(unix)]
#[tokio::test]
async fn shutdown_finished_acp_entry_holds_child_lock_and_never_signals_reused_pgid() {
    use std::os::unix::process::CommandExt as _;

    struct KillDecoyGuard(Child);
    impl Drop for KillDecoyGuard {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    let transport = StdAcpProcessTransport::new();
    let spec = test_acp_launch_spec(
        "exec-shutdown-pgid-race",
        "printf '{\"jsonrpc\":\"2.0\",\"id\":3,\"result\":{\"stopReason\":\"end_turn\"}}\\n'; exec sleep 30",
    );
    let receipt = transport.spawn(spec).await.expect("spawn succeeds");
    let entry = transport
        .get_child(&receipt.process_id)
        .expect("live entry tracked");

    // Wait deterministically for the `end_turn` response to be recorded while the child is
    // still running.
    let outcome_deadline = Instant::now() + Duration::from_secs(2);
    loop {
        if entry.prompt_outcome.lock().unwrap().is_some() {
            break;
        }
        assert!(Instant::now() < outcome_deadline);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // Spawn an unrelated decoy process group whose PGID will simulate OS PGID reuse once our
    // real child exits.
    let mut decoy_cmd = Command::new("/bin/sh");
    decoy_cmd
        .args(["-c", "exec sleep 30"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .process_group(0);
    let mut decoy = KillDecoyGuard(decoy_cmd.spawn().expect("spawn decoy process"));
    let decoy_pgid = decoy.0.id();

    // Hold `entry.child` across simulating a concurrent probe confirming exit + OS PGID reuse,
    // while a concurrent `shutdown_finished_acp_entry` call attempts to shut down the entry.
    let child_guard = entry.child.lock().unwrap();
    let entry_bg = Arc::clone(&entry);
    let pid_bg = receipt.process_id.clone();
    let clock_bg: Arc<dyn RuntimeClock> = Arc::new(TokioClock::new());
    let outcome = PromptTurnOutcome::Completed {
        summary: Some("acp prompt finished (end_turn)".to_string()),
    };
    let (entered_tx, entered_rx) = mpsc::channel();
    let shutdown_thread = std::thread::spawn(move || {
        let _ = entered_tx.send(());
        shutdown_finished_acp_entry(
            &entry_bg,
            &pid_bg,
            &outcome,
            None,
            &clock_bg,
            STDOUT_DRAIN_JOIN_TIMEOUT,
        )
    });
    entered_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("shutdown thread started");

    // Reap the original child while still holding `entry.child`, transition `exit_state` to
    // `ConfirmedExit`, and point `entry.pgid` at `decoy_pgid`.
    let mut child_guard = child_guard;
    let orig_pgid = entry.pgid();
    let _ = signal_process_group(orig_pgid, "KILL");
    let _ = child_guard.kill();
    let _ = child_guard.wait();
    let cached = ConfirmedExitRecord::from_prompt_outcome(
        PromptTurnOutcome::Completed {
            summary: Some("acp prompt finished (end_turn)".to_string()),
        },
        Utc::now(),
        None,
    );
    *entry.exit_state.lock().unwrap() = EntryExitState::ConfirmedExit(cached);
    entry.pgid.store(decoy_pgid, Ordering::SeqCst);

    // Release `entry.child` so `shutdown_finished_acp_entry` proceeds: it MUST observe
    // `ConfirmedExit` and NEVER send `SIGTERM` to `decoy_pgid`.
    drop(child_guard);

    let res = shutdown_thread.join().expect("shutdown thread joined");
    assert!(
        matches!(
            res,
            FinishedAcpShutdown::Confirmed(ref rec)
                if rec.terminal_outcome == TerminalOutcome::Completed
        ),
        "expected Confirmed(Completed), got: {res:?}"
    );
    assert!(
        matches!(decoy.0.try_wait(), Ok(None)),
        "unrelated decoy process holding reused PGID MUST remain alive after shutdown_finished_acp_entry"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn reaped_leader_never_signals_pgid_in_shutdown_cancel_or_force_kill() {
    use std::os::unix::process::CommandExt as _;

    struct KillDecoyGuard(Child);
    impl Drop for KillDecoyGuard {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    let transport = StdAcpProcessTransport::new();
    let spec = test_acp_launch_spec("exec-reaped-leader-pgid-guard", "exec sleep 30");
    let receipt = transport.spawn(spec).await.expect("spawn succeeds");
    let entry = transport
        .get_child(&receipt.process_id)
        .expect("live entry tracked");

    // Spawn an unrelated decoy process group whose PGID simulates OS PGID reuse after our
    // original leader has already been reaped.
    let mut decoy_cmd = Command::new("/bin/sh");
    decoy_cmd
        .args(["-c", "exec sleep 30"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .process_group(0);
    let mut decoy = KillDecoyGuard(decoy_cmd.spawn().expect("spawn decoy process"));
    let decoy_pgid = decoy.0.id();

    // Terminate and reap the original leader while deliberately leaving `entry.exit_state`
    // as `EntryExitState::Live`, then redirect `entry.pgid` to `decoy_pgid`.
    {
        let mut child_guard = entry.child.lock().unwrap();
        let orig_pgid = entry.pgid();
        let _ = signal_process_group(orig_pgid, "KILL");
        let _ = child_guard.kill();
        let _ = child_guard.wait();
        assert!(
            child_guard.is_reaped(),
            "original leader must be marked reaped"
        );
    }
    assert!(matches!(entry.exit_state_snapshot(), EntryExitState::Live));
    entry.pgid.store(decoy_pgid, Ordering::SeqCst);

    // 1) `shutdown_finished_acp_entry` must fail closed and NEVER send SIGTERM to `-pgid`.
    let clock: Arc<dyn RuntimeClock> = Arc::new(TokioClock::new());
    let outcome = PromptTurnOutcome::Completed {
        summary: Some("acp prompt finished (end_turn)".to_string()),
    };
    let shutdown_res = shutdown_finished_acp_entry(
        &entry,
        &receipt.process_id,
        &outcome,
        None,
        &clock,
        STDOUT_DRAIN_JOIN_TIMEOUT,
    );
    assert!(
        matches!(shutdown_res, FinishedAcpShutdown::Failed(ref reason) if reason.contains("already reaped")),
        "expected shutdown_finished_acp_entry to refuse signalling reaped leader PGID, got: {shutdown_res:?}"
    );
    assert!(
        matches!(decoy.0.try_wait(), Ok(None)),
        "decoy holding reused PGID MUST remain alive after shutdown_finished_acp_entry"
    );

    // 2) `request_graceful_cancel` must fail closed and NEVER send SIGTERM to `-pgid`.
    let cancel_res = transport
        .request_graceful_cancel(&receipt.process_id, "cancel after leader reap")
        .await
        .expect("graceful cancel returns ProbeFailed");
    assert!(
        matches!(cancel_res, GracefulCancelResult::ProbeFailed { ref reason } if reason.contains("already reaped")),
        "expected request_graceful_cancel to refuse signalling reaped leader PGID, got: {cancel_res:?}"
    );
    assert!(
        matches!(decoy.0.try_wait(), Ok(None)),
        "decoy holding reused PGID MUST remain alive after request_graceful_cancel"
    );

    // 3) `force_kill_managed_entry` / `force_kill` must fail closed and NEVER send SIGKILL.
    let fk_res = transport
        .force_kill(&receipt.process_id)
        .await
        .expect("force_kill returns Unknown");
    assert!(
        matches!(fk_res, ForceKillResult::Unknown { ref reason } if reason.contains("already reaped")),
        "expected force_kill to refuse signalling reaped leader PGID, got: {fk_res:?}"
    );
    assert!(
        matches!(decoy.0.try_wait(), Ok(None)),
        "decoy holding reused PGID MUST remain alive after force_kill"
    );
}
