//! Stdout framing, reader failures, and drain timing tests.

use std::sync::Arc;
#[cfg(unix)]
use std::sync::atomic::Ordering;
use std::time::Duration;
#[cfg(unix)]
use std::time::Instant;

#[cfg(unix)]
use dispatch_core::TerminalOutcome;

#[cfg(unix)]
use super::super::process::signal_process_group;
#[cfg(unix)]
use super::super::stdio::{MAX_DRAIN_LINE_BYTES, PostHandshakeStdoutGate};
use super::super::stdio::{StdoutDrainFinishGuard, StdoutDrainState, StdoutDrainWaitResult};
#[cfg(unix)]
use super::super::transport::StdAcpProcessTransport;
#[cfg(unix)]
use super::super::types::{
    AcpProcessTransport, ForceKillResult, GracefulCancelResult, ProcessProbeState,
};
#[cfg(unix)]
use super::helpers::test_acp_launch_spec;

#[cfg(unix)]
#[tokio::test]
async fn std_transport_waits_for_stdout_reader_on_delayed_final_error_frame() {
    struct ReleaseGateGuard(PostHandshakeStdoutGate);
    impl Drop for ReleaseGateGuard {
        fn drop(&mut self) {
            self.0.release();
        }
    }

    // Gate the stdout drain thread right after `session/new` so the child process emits a
    // final JSON-RPC error frame and exits 0 BEFORE the reader processes the pipe buffer.
    let gate = PostHandshakeStdoutGate::new();
    let _gate_guard = ReleaseGateGuard(gate.clone());
    let transport =
        Arc::new(StdAcpProcessTransport::new().with_post_handshake_stdout_gate(gate.clone()));
    let spec = test_acp_launch_spec(
        "exec-delayed-err",
        "printf '{\"jsonrpc\":\"2.0\",\"id\":3,\"error\":{\"code\":-32000,\"message\":\"delayed prompt failure\"}}\\n'; exit 0",
    );

    let receipt = transport.spawn(spec).await.expect("spawn succeeds");
    let gate_wait = gate.clone();
    let reached =
        tokio::task::spawn_blocking(move || gate_wait.wait_until_reached(Duration::from_secs(2)))
            .await
            .unwrap();
    assert!(
        reached,
        "stdout reader thread must reach post-handshake gate"
    );

    // Wait deterministically for the child process and its process group to exit while the
    // stdout reader thread is still paused at the gate.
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
        assert!(
            Instant::now() < exit_deadline,
            "timed out waiting for child process group to exit"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // Launch `probe_status` and wait deterministically (off the Tokio runtime thread so
    // `probe_task` is polled on `current_thread` tests) until it is blocked waiting on stdout
    // drain before releasing the gate.
    let t_probe = Arc::clone(&transport);
    let pid_probe = receipt.process_id.clone();
    let probe_task = tokio::spawn(async move { t_probe.probe_status(&pid_probe).await });
    let drain_wait = Arc::clone(&entry.stdout_drain);
    let waiter_entered = tokio::task::spawn_blocking(move || {
        drain_wait.wait_until_waiter_entered(Duration::from_secs(2))
    })
    .await
    .unwrap();
    assert!(
        waiter_entered,
        "probe_status must wait on stdout drain before classifying exited child"
    );
    gate.release();

    let state = tokio::time::timeout(Duration::from_secs(3), probe_task)
        .await
        .expect("probe_status completes once stdout reader is released")
        .unwrap()
        .expect("probe_status succeeds");
    match state {
        ProcessProbeState::ExitedFailure { reason } => {
            assert!(
                reason.contains("delayed prompt failure"),
                "expected delayed prompt error, got: {reason}"
            );
        }
        other => {
            panic!("expected ExitedFailure after joining delayed stdout reader, got {other:?}")
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn std_transport_processes_unterminated_final_eof_error_frame() {
    let transport = StdAcpProcessTransport::new();
    // Emit the final JSON-RPC error response WITHOUT a trailing newline and exit 0.
    let spec = test_acp_launch_spec(
        "exec-unterminated-eof",
        "printf '%s' '{\"jsonrpc\":\"2.0\",\"id\":3,\"error\":{\"code\":-32001,\"message\":\"unterminated eof failure\"}}'; exit 0",
    );

    let receipt = transport.spawn(spec).await.expect("spawn succeeds");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let terminal = loop {
        let state = transport
            .probe_status(&receipt.process_id)
            .await
            .expect("probe_status succeeds");
        if !matches!(state, ProcessProbeState::Running) {
            break state;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for child exit"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };

    match terminal {
        ProcessProbeState::ExitedFailure { reason } => {
            assert!(
                reason.contains("unterminated eof failure"),
                "expected unterminated EOF error, got: {reason}"
            );
        }
        other => panic!("expected ExitedFailure for unterminated EOF frame, got {other:?}"),
    }
}

#[cfg(unix)]
#[tokio::test]
async fn std_transport_records_failure_on_oversized_stdout_frame_instead_of_false_success() {
    let transport = StdAcpProcessTransport::new();
    // Emit > MAX_DRAIN_LINE_BYTES (2 MiB + 4 KiB) without a newline, then exit 0 without a
    // valid prompt response -> must fail closed instead of reporting ExitedSuccess.
    let oversize_kb = (MAX_DRAIN_LINE_BYTES / 1024) + 4;
    let post_prompt =
        format!("dd if=/dev/zero bs=1024 count={oversize_kb} 2>/dev/null | tr '\\0' 'A'; exit 0");
    let spec = test_acp_launch_spec("exec-oversized-frame", &post_prompt);

    let receipt = transport.spawn(spec).await.expect("spawn succeeds");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let terminal = loop {
        let state = transport
            .probe_status(&receipt.process_id)
            .await
            .expect("probe_status succeeds");
        if !matches!(state, ProcessProbeState::Running) {
            break state;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for oversized-frame child exit"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };

    match terminal {
        ProcessProbeState::ExitedFailure { reason } => {
            assert!(
                reason.contains("exceeded maximum size"),
                "expected oversized frame failure, got: {reason}"
            );
        }
        other => panic!("expected ExitedFailure on oversized frame, got {other:?}"),
    }
}

#[cfg(unix)]
#[tokio::test]
async fn std_transport_tolerates_oversized_intermediate_notification_when_prompt_succeeds() {
    let transport = StdAcpProcessTransport::new();
    // Emit an oversized (>2 MiB) newline-terminated notification line while the turn is
    // running, followed by a valid `session/prompt` `end_turn` response: must NOT kill the
    // healthy turn and must finish cleanly with `ExitedSuccess`.
    let oversize_kb = (MAX_DRAIN_LINE_BYTES / 1024) + 4;
    let post_prompt = format!(
        "dd if=/dev/zero bs=1024 count={oversize_kb} 2>/dev/null | tr '\\0' 'N'; \
         printf '\\n{{\"jsonrpc\":\"2.0\",\"id\":3,\"result\":{{\"stopReason\":\"end_turn\"}}}}\\n'; \
         exit 0"
    );
    let spec = test_acp_launch_spec("exec-oversized-nonfatal", &post_prompt);

    let receipt = transport.spawn(spec).await.expect("spawn succeeds");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let terminal = loop {
        let state = transport
            .probe_status(&receipt.process_id)
            .await
            .expect("probe_status succeeds");
        if !matches!(state, ProcessProbeState::Running) {
            break state;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for non-fatal oversized notification child"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    };

    assert!(
        matches!(terminal, ProcessProbeState::ExitedSuccess { .. }),
        "oversized intermediate notification must not fail a turn that returns end_turn, got: {terminal:?}"
    );
}

#[test]
fn stdout_drain_state_reports_panicked_reader_instead_of_clean_drain() {
    let drain = StdoutDrainState::new();
    let drain_bg = Arc::clone(&drain);
    let handle = std::thread::Builder::new()
        .name("test-panicking-stdout-reader".to_string())
        .spawn(move || {
            let _guard = StdoutDrainFinishGuard(drain_bg);
            panic!("simulated stdout reader panic");
        })
        .expect("spawn test thread");
    drain.set_handle(handle);

    assert_eq!(
        drain.wait_finished(Duration::from_secs(2)),
        StdoutDrainWaitResult::Panicked,
        "panicked stdout reader must NEVER report Clean drain"
    );
    // Subsequent checks after the handle has been joined must still report Panicked.
    assert_eq!(
        drain.wait_finished(Duration::from_millis(10)),
        StdoutDrainWaitResult::Panicked
    );
}

#[cfg(unix)]
#[tokio::test]
async fn std_transport_preserves_uncertainty_on_drain_timeout_during_cancel_until_end_turn_parsed()
{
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
    // blocked at the gate.
    let spec = test_acp_launch_spec(
        "exec-cancel-drain-timeout",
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

    // Simulate cancel already requested before exit drain completed: drain timeout MUST
    // preserve uncertainty (ProbeFailed / Unknown) and NOT persist `"exited_cancelled"`!
    entry.cancel_requested.store(true, Ordering::SeqCst);
    let cancel_res = transport
        .request_graceful_cancel(&receipt.process_id, "cancel during drain")
        .await
        .expect("graceful cancel returns ProbeFailed on drain timeout");
    assert!(
        matches!(cancel_res, GracefulCancelResult::ProbeFailed { ref reason } if reason.contains("before stdout reader finished draining")),
        "expected ProbeFailed on incomplete drain during cancel, got: {cancel_res:?}"
    );
    assert!(
        transport
            .cached_terminal_outcome(&receipt.process_id)
            .await
            .is_none(),
        "must NOT prematurely persist exited_cancelled before stdout drains"
    );
    let fk_res = transport
        .force_kill(&receipt.process_id)
        .await
        .expect("force_kill preserves uncertainty while drain is still blocked");
    assert!(
        matches!(fk_res, ForceKillResult::Unknown { ref reason } if reason.contains("before stdout reader finished draining")),
        "force_kill must not overwrite unread end_turn with cancelled, got: {fk_res:?}"
    );

    // Once the stdout reader finishes draining, the unterminated `end_turn` is parsed and
    // natural `Completed` is preserved!
    gate.release();
    let final_cancel = transport
        .request_graceful_cancel(&receipt.process_id, "retry after drain")
        .await
        .expect("cancel retry succeeds after drain");
    assert!(
        matches!(
            final_cancel,
            GracefulCancelResult::AlreadyExited {
                outcome: Some(TerminalOutcome::Completed),
                ..
            }
        ),
        "expected preserved Completed outcome after drain, got: {final_cancel:?}"
    );
    let cached = transport
        .cached_terminal_outcome(&receipt.process_id)
        .await
        .expect("persisted tombstone present");
    assert_eq!(cached.0, TerminalOutcome::Completed);
}
