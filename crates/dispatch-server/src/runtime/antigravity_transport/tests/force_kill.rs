//! Forced shutdown tests for natural outcomes and delayed prompt responses.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use dispatch_core::TerminalOutcome;

use super::super::managed::EntryExitState;
use super::super::process::{UnreapedGroupProbe, signal_process_group};
use super::super::stdio::PostHandshakeStdoutGate;
use super::super::transport::StdAcpProcessTransport;
use super::super::types::{AcpProcessTransport, ForceKillResult, ProcessProbeState};
use super::helpers::test_acp_launch_spec;

#[cfg(unix)]
#[tokio::test]
async fn std_transport_force_kill_propagates_late_completed_outcome_instead_of_confirmed_killed() {
    struct ReleaseGateGuard(PostHandshakeStdoutGate);
    impl Drop for ReleaseGateGuard {
        fn drop(&mut self) {
            self.0.release();
        }
    }

    let state_dir = tempfile::tempdir().expect("temp state dir");
    let gate = PostHandshakeStdoutGate::new();
    let _gate_guard = ReleaseGateGuard(gate.clone());
    let transport = StdAcpProcessTransport::with_state_dir(state_dir.path())
        .with_post_handshake_stdout_gate(gate.clone())
        .with_stdout_drain_timeout(Duration::from_millis(50));

    // Child emits an unterminated `end_turn` response and exits 0 while the stdout reader is
    // blocked at the post-handshake gate.
    let spec = test_acp_launch_spec(
        "exec-fk-late-complete",
        "printf '%s' '{\"jsonrpc\":\"2.0\",\"id\":3,\"result\":{\"stopReason\":\"end_turn\"}}'; exit 0",
    );
    let receipt = transport.spawn(spec).await.expect("spawn succeeds");
    let gate_wait = gate.clone();
    let reached =
        tokio::task::spawn_blocking(move || gate_wait.wait_until_reached(Duration::from_secs(2)))
            .await
            .unwrap();
    assert!(reached);

    let entry = transport
        .get_child(&receipt.process_id)
        .expect("live entry tracked");
    let pgid = entry.pgid();
    let exit_deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let leader_exited = matches!(entry.child.lock().unwrap().try_wait(), Ok(Some(_)));
        if leader_exited && signal_process_group(pgid, "0") == Some(false) {
            break;
        }
        assert!(Instant::now() < exit_deadline);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // First force_kill while stdout drain is still blocked caches `GroupExitedPendingDrain`
    // and returns `Unknown` without persisting `exited_cancelled`.
    let blocked_fk = transport
        .force_kill(&receipt.process_id)
        .await
        .expect("force_kill succeeds with Unknown while drain is blocked");
    assert!(
        matches!(
            blocked_fk,
            ForceKillResult::Unknown { ref reason }
                if reason.contains("before stdout reader finished draining")
        ),
        "expected Unknown while stdout drain is blocked, got: {blocked_fk:?}"
    );

    // Once the stdout reader drains the delayed `end_turn`, `force_kill` MUST persist
    // `Completed` and propagate `ForceKillResult::AlreadyTerminal { outcome: Completed }`
    // instead of `ConfirmedKilled`!
    gate.release();
    let final_fk = transport
        .force_kill(&receipt.process_id)
        .await
        .expect("force_kill succeeds after stdout drains");
    assert!(
        matches!(
            final_fk,
            ForceKillResult::AlreadyTerminal {
                outcome: TerminalOutcome::Completed,
                ..
            }
        ),
        "expected ForceKillResult::AlreadyTerminal(Completed), got: {final_fk:?}"
    );
    assert!(
        transport.get_child(&receipt.process_id).is_none(),
        "live entry should be evicted once Completed tombstone persists"
    );
    let cached = transport
        .cached_terminal_outcome(&receipt.process_id)
        .await
        .expect("persisted tombstone present");
    assert_eq!(cached.0, TerminalOutcome::Completed);

    // A subsequent `force_kill` hitting the persisted tombstone path MUST also report
    // `AlreadyTerminal(Completed)` rather than `ConfirmedKilled`.
    let repeat_fk = transport
        .force_kill(&receipt.process_id)
        .await
        .expect("repeat force_kill succeeds");
    assert!(
        matches!(
            repeat_fk,
            ForceKillResult::AlreadyTerminal {
                outcome: TerminalOutcome::Completed,
                ..
            }
        ),
        "expected persisted tombstone force_kill to report AlreadyTerminal(Completed), got: {repeat_fk:?}"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn std_transport_force_kill_drains_late_end_turn_written_before_sigkill() {
    struct ReleaseGateGuard(PostHandshakeStdoutGate);
    impl Drop for ReleaseGateGuard {
        fn drop(&mut self) {
            self.0.release();
        }
    }

    let state_dir = tempfile::tempdir().expect("temp state dir");
    let marker_dir = tempfile::tempdir().expect("temp marker dir");
    let marker_path = marker_dir.path().join("end_turn_written");
    let gate = PostHandshakeStdoutGate::new();
    let _gate_guard = ReleaseGateGuard(gate.clone());
    let transport = Arc::new(
        StdAcpProcessTransport::with_state_dir(state_dir.path())
            .with_post_handshake_stdout_gate(gate.clone())
            .with_stdout_drain_timeout(Duration::from_secs(2)),
    );

    // Live child flushes `end_turn` in a subshell (so bytes are in the stdout pipe buffer),
    // writes a marker file, and stays alive (`exec sleep 30`) while stdout drain is gated.
    let post_prompt = format!(
        "(printf '{{\"jsonrpc\":\"2.0\",\"id\":3,\"result\":{{\"stopReason\":\"end_turn\"}}}}\\n'); \
         printf 'ready\\n' > '{}'; \
         exec sleep 30",
        marker_path.display()
    );
    let spec = test_acp_launch_spec("exec-fk-live-late-end-turn", &post_prompt);
    let receipt = transport.spawn(spec).await.expect("spawn succeeds");

    let gate_wait = gate.clone();
    let reached =
        tokio::task::spawn_blocking(move || gate_wait.wait_until_reached(Duration::from_secs(2)))
            .await
            .unwrap();
    assert!(reached, "stdout reader must pause at post-handshake gate");

    let marker_deadline = Instant::now() + Duration::from_secs(2);
    while !marker_path.exists() {
        assert!(
            Instant::now() < marker_deadline,
            "timed out waiting for live child to flush end_turn before SIGKILL"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let entry = transport
        .get_child(&receipt.process_id)
        .expect("live entry tracked");
    assert!(
        !entry.child.lock().unwrap().is_reaped(),
        "child must still be live and unreaped before force_kill runs"
    );
    assert!(
        entry.prompt_outcome.lock().unwrap().is_none(),
        "end_turn must still be unread while stdout drain gate is held"
    );

    // Run `force_kill` against the live child: it MUST send SIGKILL, reap the child, and
    // then wait on bounded `stdout_drain` before snapshotting `prompt_outcome`.
    let t_fk = Arc::clone(&transport);
    let pid_fk = receipt.process_id.clone();
    let fk_task = tokio::spawn(async move { t_fk.force_kill(&pid_fk).await });

    let drain_wait = Arc::clone(&entry.stdout_drain);
    let waiter_entered = tokio::task::spawn_blocking(move || {
        drain_wait.wait_until_waiter_entered(Duration::from_secs(2))
    })
    .await
    .unwrap();
    assert!(
        waiter_entered,
        "force_kill_managed_entry must wait on stdout_drain after SIGKILL before classifying outcome"
    );

    // Release the stdout gate DURING the post-SIGKILL drain wait so the unread `end_turn`
    // frame is parsed and preserved as `ForceKillResult::AlreadyTerminal(Completed)`.
    gate.release();

    let fk_result = tokio::time::timeout(Duration::from_secs(3), fk_task)
        .await
        .expect("force_kill completes once stdout drain finishes")
        .unwrap()
        .expect("force_kill succeeds");
    assert!(
        matches!(
            fk_result,
            ForceKillResult::AlreadyTerminal {
                outcome: TerminalOutcome::Completed,
                ..
            }
        ),
        "expected ForceKillResult::AlreadyTerminal(Completed) after post-SIGKILL drain, got: {fk_result:?}"
    );
    assert!(
        transport.get_child(&receipt.process_id).is_none(),
        "live entry should be evicted once Completed tombstone persists"
    );
    let cached = transport
        .cached_terminal_outcome(&receipt.process_id)
        .await
        .expect("persisted tombstone present");
    assert_eq!(cached.0, TerminalOutcome::Completed);
}

#[cfg(unix)]
#[tokio::test]
async fn std_transport_force_kill_preserves_natural_failed_outcome_and_does_not_poison_cancel_requested()
 {
    struct ReleaseGateGuard(PostHandshakeStdoutGate);
    impl Drop for ReleaseGateGuard {
        fn drop(&mut self) {
            self.0.release();
        }
    }

    // 1) Pre-SIGKILL `ReadyToReap` path: an already-exited natural `Failed` process hitting
    //    `force_kill` must report `AlreadyTerminal(Failed)` and leave `cancel_requested == false`.
    let state_dir_a = tempfile::tempdir().expect("temp state dir a");
    let transport_a = StdAcpProcessTransport::with_state_dir(state_dir_a.path());
    let receipt_a = transport_a
        .spawn(test_acp_launch_spec("exec-fk-natural-fail-ready", "exit 1"))
        .await
        .expect("spawn succeeds");
    let entry_a = transport_a
        .get_child(&receipt_a.process_id)
        .expect("live entry tracked");

    let ready_deadline = Instant::now() + Duration::from_secs(2);
    while entry_a.probe_unreaped_group_state() != UnreapedGroupProbe::ReadyToReap {
        assert!(
            Instant::now() < ready_deadline,
            "timed out waiting for failed child to reach ReadyToReap"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        !entry_a.child.lock().unwrap().is_reaped(),
        "leader must still be unreaped before force_kill runs"
    );
    assert!(!entry_a.cancel_requested.load(Ordering::SeqCst));

    let fk_a = transport_a
        .force_kill(&receipt_a.process_id)
        .await
        .expect("force_kill succeeds");
    assert!(
        matches!(
            fk_a,
            ForceKillResult::AlreadyTerminal {
                outcome: TerminalOutcome::Failed,
                ..
            }
        ),
        "expected AlreadyTerminal(Failed) on pre-SIGKILL ReadyToReap natural failure, got: {fk_a:?}"
    );
    assert!(
        !entry_a.cancel_requested.load(Ordering::SeqCst),
        "pre-SIGKILL force_kill on already-exited process must NOT set cancel_requested = true"
    );
    let cached_a = transport_a
        .cached_terminal_outcome(&receipt_a.process_id)
        .await
        .expect("persisted tombstone present");
    assert_eq!(cached_a.0, TerminalOutcome::Failed);

    // 2) `DrainIncomplete` -> `GroupExitedPendingDrain`: a drain timeout during pre-SIGKILL
    //    `force_kill` must NOT poison `cancel_requested`, and a retry once drained must
    //    preserve `AlreadyTerminal(Failed)`.
    let state_dir_b = tempfile::tempdir().expect("temp state dir b");
    let gate_b = PostHandshakeStdoutGate::new();
    let _gate_guard_b = ReleaseGateGuard(gate_b.clone());
    let transport_b = StdAcpProcessTransport::with_state_dir(state_dir_b.path())
        .with_post_handshake_stdout_gate(gate_b.clone())
        .with_stdout_drain_timeout(Duration::from_millis(50));

    let receipt_b = transport_b
        .spawn(test_acp_launch_spec(
            "exec-fk-natural-fail-drain",
            "printf '{\"jsonrpc\":\"2.0\",\"id\":3,\"result\":{\"stopReason\":\"refusal\"}}\\n'; exit 1",
        ))
        .await
        .expect("spawn succeeds");
    let gate_wait_b = gate_b.clone();
    assert!(
        tokio::task::spawn_blocking(move || {
            gate_wait_b.wait_until_reached(Duration::from_secs(2))
        })
        .await
        .unwrap()
    );
    let entry_b = transport_b
        .get_child(&receipt_b.process_id)
        .expect("live entry tracked");
    let ready_deadline_b = Instant::now() + Duration::from_secs(2);
    while entry_b.probe_unreaped_group_state() != UnreapedGroupProbe::ReadyToReap {
        assert!(Instant::now() < ready_deadline_b);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let blocked_fk_b = transport_b
        .force_kill(&receipt_b.process_id)
        .await
        .expect("force_kill returns Unknown while stdout drain is blocked");
    assert!(
        matches!(
            blocked_fk_b,
            ForceKillResult::Unknown { ref reason }
                if reason.contains("before stdout reader finished draining")
        ),
        "expected DrainIncomplete Unknown, got: {blocked_fk_b:?}"
    );
    assert!(
        !entry_b.cancel_requested.load(Ordering::SeqCst),
        "DrainIncomplete during force_kill must NOT poison cancel_requested"
    );
    assert!(
        matches!(
            entry_b.exit_state_snapshot(),
            EntryExitState::GroupExitedPendingDrain { .. }
        ),
        "expected GroupExitedPendingDrain after drain timeout"
    );

    gate_b.release();
    let final_fk_b = transport_b
        .force_kill(&receipt_b.process_id)
        .await
        .expect("retry force_kill succeeds after drain");
    assert!(
        matches!(
            final_fk_b,
            ForceKillResult::AlreadyTerminal {
                outcome: TerminalOutcome::Failed,
                ..
            }
        ),
        "expected AlreadyTerminal(Failed) on GroupExitedPendingDrain retry, got: {final_fk_b:?}"
    );
    assert!(
        !entry_b.cancel_requested.load(Ordering::SeqCst),
        "GroupExitedPendingDrain force_kill must NOT set cancel_requested = true"
    );
    let cached_b = transport_b
        .cached_terminal_outcome(&receipt_b.process_id)
        .await
        .expect("persisted tombstone present");
    assert_eq!(cached_b.0, TerminalOutcome::Failed);

    // 3) `DrainIncomplete` followed by `probe_status` must also observe `ExitedFailure`
    //    (not `ExitedCancelled`) because `cancel_requested` was never poisoned.
    let state_dir_c = tempfile::tempdir().expect("temp state dir c");
    let gate_c = PostHandshakeStdoutGate::new();
    let _gate_guard_c = ReleaseGateGuard(gate_c.clone());
    let transport_c = StdAcpProcessTransport::with_state_dir(state_dir_c.path())
        .with_post_handshake_stdout_gate(gate_c.clone())
        .with_stdout_drain_timeout(Duration::from_millis(50));

    let receipt_c = transport_c
        .spawn(test_acp_launch_spec("exec-fk-drain-then-probe", "exit 1"))
        .await
        .expect("spawn succeeds");
    let gate_wait_c = gate_c.clone();
    assert!(
        tokio::task::spawn_blocking(move || {
            gate_wait_c.wait_until_reached(Duration::from_secs(2))
        })
        .await
        .unwrap()
    );
    let entry_c = transport_c
        .get_child(&receipt_c.process_id)
        .expect("live entry tracked");
    let ready_deadline_c = Instant::now() + Duration::from_secs(2);
    while entry_c.probe_unreaped_group_state() != UnreapedGroupProbe::ReadyToReap {
        assert!(Instant::now() < ready_deadline_c);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let blocked_fk_c = transport_c
        .force_kill(&receipt_c.process_id)
        .await
        .expect("force_kill returns Unknown while drain is blocked");
    assert!(matches!(blocked_fk_c, ForceKillResult::Unknown { .. }));
    assert!(!entry_c.cancel_requested.load(Ordering::SeqCst));

    gate_c.release();
    let probe_c = transport_c
        .probe_status(&receipt_c.process_id)
        .await
        .expect("probe_status succeeds after drain");
    assert!(
        matches!(probe_c, ProcessProbeState::ExitedFailure { .. }),
        "expected ExitedFailure on subsequent probe_status after DrainIncomplete, got: {probe_c:?}"
    );
    assert!(!entry_c.cancel_requested.load(Ordering::SeqCst));
}
