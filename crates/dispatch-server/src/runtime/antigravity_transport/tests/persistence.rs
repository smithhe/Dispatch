//! Exit tombstone persistence and retry tests.

use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::Ordering;
use std::time::Duration;

use dispatch_core::TerminalOutcome;

use super::super::transport::StdAcpProcessTransport;
use super::super::types::{
    AcpProcessTransport, ForceKillResult, GracefulCancelResult, ProcessProbeState,
};
use super::helpers::test_acp_launch_spec;

#[cfg(unix)]
#[tokio::test]
async fn std_transport_preserves_live_entry_when_tombstone_persistence_fails() {
    use std::os::unix::fs::PermissionsExt as _;
    use std::os::unix::process::CommandExt as _;

    struct RestoreDirPermsGuard(PathBuf);
    impl Drop for RestoreDirPermsGuard {
        fn drop(&mut self) {
            let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o700));
        }
    }

    struct KillDecoyGuard(Child);
    impl Drop for KillDecoyGuard {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    let state_dir = tempfile::tempdir().expect("temp state dir");
    let _perm_guard = RestoreDirPermsGuard(state_dir.path().to_path_buf());
    let transport = StdAcpProcessTransport::with_state_dir(state_dir.path());
    let spec = test_acp_launch_spec(
        "exec-tombstone-err",
        "printf '{\"jsonrpc\":\"2.0\",\"id\":3,\"result\":{\"stopReason\":\"end_turn\"}}\\n'; exit 0",
    );

    let receipt = transport.spawn(spec).await.expect("spawn succeeds");
    let state_file = state_dir
        .path()
        .join(format!("{}.json", receipt.process_id));
    assert!(state_file.exists(), "spawn must persist initial state file");

    // Immediately corrupt the state file and revoke write permissions BEFORE polling so no
    // fixed sleep is needed regardless of how quickly the child exits.
    let original_bytes = std::fs::read(&state_file).expect("read original state file");
    std::fs::write(&state_file, b"{corrupt").expect("corrupt state file");
    let _ = std::fs::set_permissions(state_dir.path(), std::fs::Permissions::from_mode(0o500));

    // Poll boundedly until the child exits and triggers the tombstone persistence failure.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let failed_probe = loop {
        let st = transport
            .probe_status(&receipt.process_id)
            .await
            .expect("probe succeeds");
        if !matches!(st, ProcessProbeState::Running) {
            break st;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for child exit to hit tombstone persistence failure"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert!(
        matches!(failed_probe, ProcessProbeState::Unknown { ref reason } if reason.contains("failed to persist exit tombstone")),
        "expected Unknown reporting tombstone failure, got: {failed_probe:?}"
    );
    let retained_entry = transport
        .get_child(&receipt.process_id)
        .expect("live entry must be preserved when tombstone persistence fails");

    // Simulate OS PGID reuse by pointing the retained entry's PGID at an unrelated live
    // decoy process group. Subsequent retries of `probe_status`, `request_graceful_cancel`,
    // and `force_kill` MUST ONLY retry persistence and NEVER probe or signal the reused PGID!
    let mut decoy_cmd = Command::new("/bin/sh");
    decoy_cmd
        .args(["-c", "exec sleep 30"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .process_group(0);
    let mut decoy = KillDecoyGuard(decoy_cmd.spawn().expect("spawn decoy process"));
    let decoy_pgid = decoy.0.id();
    retained_entry.pgid.store(decoy_pgid, Ordering::SeqCst);

    let retry_probe = transport
        .probe_status(&receipt.process_id)
        .await
        .expect("retry probe returns Unknown while corrupted");
    assert!(
        matches!(retry_probe, ProcessProbeState::Unknown { ref reason } if reason.contains("failed to persist exit tombstone")),
        "retry probe must not observe decoy PGID as Running, got: {retry_probe:?}"
    );
    let retry_cancel = transport
        .request_graceful_cancel(&receipt.process_id, "retry during persistence error")
        .await
        .expect("retry cancel returns ProbeFailed while corrupted");
    assert!(
        matches!(retry_cancel, GracefulCancelResult::ProbeFailed { ref reason } if reason.contains("failed to persist exit tombstone")),
        "retry cancel must not signal decoy PGID, got: {retry_cancel:?}"
    );
    let retry_kill = transport
        .force_kill(&receipt.process_id)
        .await
        .expect("retry force_kill returns Unknown while corrupted");
    assert!(
        matches!(retry_kill, ForceKillResult::Unknown { ref reason } if reason.contains("failed to persist exit tombstone")),
        "retry force_kill must not SIGKILL decoy PGID, got: {retry_kill:?}"
    );
    assert!(
        matches!(decoy.0.try_wait(), Ok(None)),
        "unrelated decoy process holding reused PGID MUST still be alive!"
    );

    // Restore storage and valid pre-exit state record; the next probe must succeed, persist
    // `"exited_success"` with the cached timestamp, evict the live entry, and STILL leave the
    // decoy PGID completely untouched.
    std::fs::set_permissions(state_dir.path(), std::fs::Permissions::from_mode(0o700))
        .expect("restore state_dir permissions");
    std::fs::write(&state_file, &original_bytes).expect("restore state file");

    let recovered_probe = transport
        .probe_status(&receipt.process_id)
        .await
        .expect("recovered probe succeeds");
    assert!(
        matches!(recovered_probe, ProcessProbeState::ExitedSuccess { .. }),
        "expected ExitedSuccess after storage recovers, got: {recovered_probe:?}"
    );
    assert!(
        transport.get_child(&receipt.process_id).is_none(),
        "live entry should be evicted once tombstone persistence succeeds"
    );
    assert!(
        matches!(decoy.0.try_wait(), Ok(None)),
        "decoy process must remain alive after tombstone recovery"
    );

    // Simulate coordinator restart with a brand-new transport reading the persisted tombstone.
    let restarted = StdAcpProcessTransport::with_state_dir(state_dir.path());
    let cached = restarted
        .cached_terminal_outcome(&receipt.process_id)
        .await
        .expect("persisted tombstone must be readable after restart");
    assert_eq!(cached.0, TerminalOutcome::Completed);
}
