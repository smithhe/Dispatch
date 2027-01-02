//! Shutdown, cancellation, and status tests when group probes are unavailable.

use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use dispatch_core::{AgentId, ExecutionId, RuntimeKind, TerminalOutcome, TicketId};

use super::super::lifecycle::{FinishedAcpShutdown, shutdown_finished_acp_entry};
use super::super::process::UnreapedGroupProbe;
use super::super::protocol::PromptTurnOutcome;
use super::super::stdio::STDOUT_DRAIN_JOIN_TIMEOUT;
use super::super::transport::StdAcpProcessTransport;
use super::super::types::{
    AcpProcessTransport, ForceKillResult, GracefulCancelResult, ProcessProbeState,
};
use super::helpers::test_acp_launch_spec;
use crate::runtime::types::{RuntimeClock, TokioClock};

#[cfg(unix)]
#[tokio::test]
async fn shutdown_finished_acp_entry_under_unavailable_probe_escalates_to_sigkill_and_kills_descendant()
 {
    struct KillPidGuard(u32);
    impl Drop for KillPidGuard {
        fn drop(&mut self) {
            let _ = Command::new("/bin/sh")
                .args([
                    "-c",
                    "kill -KILL \"$1\" 2>/dev/null || true",
                    "_",
                    &self.0.to_string(),
                ])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
        }
    }

    let pid_dir = tempfile::tempdir().expect("temp pid dir");
    let desc_pid_file = pid_dir.path().join("descendant_unavailable.pid");
    let transport = StdAcpProcessTransport::new();

    // Emit `end_turn`, spawn a SIGTERM-ignoring background descendant in the same process
    // group, and let the leader exit immediately so the leader becomes an unreaped zombie.
    let post_prompt = format!(
        "printf '{{\"jsonrpc\":\"2.0\",\"id\":3,\"result\":{{\"stopReason\":\"end_turn\"}}}}\\n'; \
         sh -c 'trap \"\" TERM; echo $$ > \"{}\"; exec sleep 30' </dev/null >/dev/null 2>&1 & \
         exit 0",
        desc_pid_file.display()
    );
    let receipt = transport
        .spawn(test_acp_launch_spec(
            "exec-shutdown-unavailable-escalates",
            &post_prompt,
        ))
        .await
        .expect("spawn succeeds");
    let entry = transport
        .get_child(&receipt.process_id)
        .expect("live entry tracked");

    let ready_deadline = Instant::now() + Duration::from_secs(3);
    let desc_pid: u32 = loop {
        if let Ok(raw) = std::fs::read_to_string(&desc_pid_file)
            && let Ok(parsed) = raw.trim().parse::<u32>()
            && entry.prompt_outcome.lock().unwrap().is_some()
            && entry.probe_unreaped_group_state() == UnreapedGroupProbe::LeaderZombieGroupAlive
        {
            break parsed;
        }
        assert!(
            Instant::now() < ready_deadline,
            "timed out waiting for zombie leader with SIGTERM-ignoring descendant"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    let _desc_cleanup = KillPidGuard(desc_pid);

    // Simulate `/proc` / `ps` inspection being unavailable before invoking shutdown.
    entry
        .force_group_probe_unavailable
        .store(true, Ordering::SeqCst);
    assert_eq!(
        entry.probe_unreaped_group_state(),
        UnreapedGroupProbe::Unavailable
    );
    assert!(!entry.child.lock().unwrap().is_reaped());

    let clock: Arc<dyn RuntimeClock> = Arc::new(TokioClock::new());
    let outcome = PromptTurnOutcome::Completed {
        summary: Some("acp prompt finished (end_turn)".to_string()),
    };
    let entry_bg = Arc::clone(&entry);
    let pid_bg = receipt.process_id.clone();
    let shutdown_res = tokio::task::spawn_blocking(move || {
        shutdown_finished_acp_entry(
            &entry_bg,
            &pid_bg,
            &outcome,
            None,
            &clock,
            STDOUT_DRAIN_JOIN_TIMEOUT,
        )
    })
    .await
    .unwrap();

    assert!(
        matches!(
            shutdown_res,
            FinishedAcpShutdown::Confirmed(ref rec)
                if rec.terminal_outcome == TerminalOutcome::Completed
        ),
        "expected shutdown_finished_acp_entry under Unavailable to escalate to SIGKILL and confirm Completed, got: {shutdown_res:?}"
    );

    // Confirm the SIGTERM-ignoring descendant was actually terminated by SIGKILL.
    let probe_desc = Command::new("/bin/sh")
        .args(["-c", "kill -0 \"$1\"", "_", &desc_pid.to_string()])
        .env("LC_ALL", "C")
        .env("LANG", "C")
        .output()
        .expect("probe descendant PID");
    let desc_stderr = String::from_utf8_lossy(&probe_desc.stderr);
    assert!(
        probe_desc.status.code() == Some(1)
            && desc_stderr.to_ascii_lowercase().contains("no such process"),
        "descendant PID {desc_pid} must be dead after SIGKILL escalation under Unavailable: status={:?}, stderr={desc_stderr}",
        probe_desc.status
    );
}

#[cfg(unix)]
#[tokio::test]
async fn request_graceful_cancel_under_unavailable_keeps_pgid_pinned_when_leader_exits_during_grace()
 {
    struct KillPidGuard(u32);
    impl Drop for KillPidGuard {
        fn drop(&mut self) {
            let _ = Command::new("/bin/sh")
                .args([
                    "-c",
                    "kill -KILL \"$1\" 2>/dev/null || true",
                    "_",
                    &self.0.to_string(),
                ])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
        }
    }

    let pid_dir = tempfile::tempdir().expect("temp pid dir");
    let desc_pid_file = pid_dir.path().join("cancel_grace_desc.pid");
    let transport = StdAcpProcessTransport::new();

    // After receiving `session/prompt`, wait for `session/cancel`, spawn a SIGTERM-ignoring
    // descendant in the same process group, wait until its PID file exists, and exit
    // immediately so the leader becomes an unreaped zombie INSIDE the post-`session/cancel`
    // `ACP_CANCEL_NOTIFY_GRACE` loop and before the pre-`SIGTERM` check.
    let post_prompt = format!(
        "IFS= read -r _cancel; \
         sh -c 'trap \"\" TERM; echo $$ > \"{p}.tmp\" && mv \"{p}.tmp\" \"{p}\"; exec sleep 30' </dev/null >/dev/null 2>&1 & \
         while [ ! -f \"{p}\" ]; do sleep 0.01; done; \
         exit 0",
        p = desc_pid_file.display()
    );
    let receipt = transport
        .spawn(test_acp_launch_spec(
            "exec-cancel-grace-unavailable",
            &post_prompt,
        ))
        .await
        .expect("spawn succeeds");
    let entry = transport
        .get_child(&receipt.process_id)
        .expect("live entry tracked");

    entry
        .force_group_probe_unavailable
        .store(true, Ordering::SeqCst);
    assert_eq!(
        entry.probe_unreaped_group_state(),
        UnreapedGroupProbe::Unavailable
    );

    let cancel_res = transport
        .request_graceful_cancel(&receipt.process_id, "cancel while probe unavailable")
        .await
        .expect("graceful cancel succeeds");
    let desc_pid: u32 = std::fs::read_to_string(&desc_pid_file)
        .expect("descendant wrote PID file after session/cancel")
        .trim()
        .parse()
        .expect("valid descendant PID");
    let _desc_guard = KillPidGuard(desc_pid);

    assert!(
        matches!(cancel_res, GracefulCancelResult::Signalled),
        "expected Signalled (not ProbeFailed) when leader exits during post-session/cancel grace under Unavailable, got: {cancel_res:?}"
    );
    assert!(
        !entry.child.lock().unwrap().is_reaped(),
        "request_graceful_cancel must NOT reap the leader under Unavailable during grace loop or pre-SIGTERM check"
    );

    let fk_res = transport
        .force_kill(&receipt.process_id)
        .await
        .expect("force_kill succeeds");
    assert!(
        matches!(fk_res, ForceKillResult::ConfirmedKilled { .. }),
        "expected ConfirmedKilled after SIGKILL against pinned pgid, got: {fk_res:?}"
    );
    assert!(
        transport.get_child(&receipt.process_id).is_none(),
        "entry must be evicted after confirmed SIGKILL"
    );

    let probe_desc = Command::new("/bin/sh")
        .args(["-c", "kill -0 \"$1\"", "_", &desc_pid.to_string()])
        .env("LC_ALL", "C")
        .env("LANG", "C")
        .output()
        .expect("probe descendant PID");
    let desc_stderr = String::from_utf8_lossy(&probe_desc.stderr);
    assert!(
        probe_desc.status.code() == Some(1)
            && desc_stderr.to_ascii_lowercase().contains("no such process"),
        "SIGTERM-ignoring descendant PID {desc_pid} must be dead after SIGKILL escalation: status={:?}, stderr={desc_stderr}",
        probe_desc.status
    );
}

#[cfg(unix)]
#[tokio::test]
async fn probe_status_under_unavailable_keeps_pgid_pinned_and_allows_force_kill_teardown() {
    use crate::runtime::RuntimeAdapter as _;
    use crate::runtime::antigravity::{AntigravityAdapter, AntigravityAdapterConfig};
    use crate::runtime::types::{RuntimeLaunchRequest, RuntimeStopVerification};
    use dispatch_core::{OrgId, ProjectId};

    struct KillPidGuard(u32);
    impl Drop for KillPidGuard {
        fn drop(&mut self) {
            let _ = Command::new("/bin/sh")
                .args([
                    "-c",
                    "kill -KILL \"$1\" 2>/dev/null || true",
                    "_",
                    &self.0.to_string(),
                ])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
        }
    }

    // 1) Exited leader + SIGTERM-ignoring surviving descendant under `Unavailable`:
    //    `probe_status` MUST return `Unknown` without reaping (keeping `pgid` POSIX-pinned),
    //    and escalating via `AntigravityAdapter::cancel` -> `request_graceful_cancel` ->
    //    `force_kill_managed_entry` cleanly sends `SIGKILL -pgid`, kills the descendant,
    //    reaps the leader, and releases agent occupancy!
    let pid_dir = tempfile::tempdir().expect("temp pid dir");
    let desc_pid_file = pid_dir.path().join("probe_unavail_desc.pid");
    let desc_script = format!(
        "IFS= read -r _init; \
         printf '{{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{{\"protocolVersion\":1}}}}\\n'; \
         IFS= read -r _new; \
         printf '{{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{{\"sessionId\":\"acp-sess-1\"}}}}\\n'; \
         IFS= read -r _prompt; \
         sh -c 'trap \"\" TERM; echo $$ > \"{p}.tmp\" && mv \"{p}.tmp\" \"{p}\"; exec sleep 30' </dev/null >/dev/null 2>&1 & \
         while [ ! -f \"{p}\" ]; do sleep 0.01; done; \
         exit 0",
        p = desc_pid_file.display()
    );
    let state_dir_desc = tempfile::tempdir().expect("temp state dir desc");
    let transport_desc = Arc::new(StdAcpProcessTransport::with_state_dir(
        state_dir_desc.path(),
    ));
    let adapter_desc = AntigravityAdapter::new(
        AntigravityAdapterConfig {
            binary: "/bin/sh".to_string(),
            base_args: vec!["-c".to_string(), desc_script],
            cancel_grace_period: Duration::from_millis(80),
            cancel_poll_interval: Duration::from_millis(20),
            ..AntigravityAdapterConfig::default()
        },
        Arc::clone(&transport_desc) as Arc<dyn AcpProcessTransport>,
    )
    .expect("adapter valid");
    let agent_desc = AgentId::new("agent-probe-unavail-desc").unwrap();
    let launch_desc = adapter_desc
        .launch(RuntimeLaunchRequest::new(
            ExecutionId::new("exec-probe-unavail-desc").unwrap(),
            OrgId::new("org-test").unwrap(),
            ProjectId::new("proj-test").unwrap(),
            TicketId::new("ticket-probe-unavail-desc").unwrap(),
            agent_desc.clone(),
            None,
            RuntimeKind::Antigravity,
            "run probe unavailable descendant test",
        ))
        .await
        .expect("launch succeeds");
    let entry_desc = transport_desc
        .get_child(&launch_desc.handle.session_id)
        .expect("live entry tracked");

    let ready_deadline = Instant::now() + Duration::from_secs(3);
    let desc_pid: u32 = loop {
        if let Ok(raw) = std::fs::read_to_string(&desc_pid_file)
            && let Ok(parsed) = raw.trim().parse::<u32>()
            && entry_desc.probe_unreaped_group_state() == UnreapedGroupProbe::LeaderZombieGroupAlive
        {
            break parsed;
        }
        assert!(
            Instant::now() < ready_deadline,
            "timed out waiting for zombie leader with SIGTERM-ignoring descendant"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    let _desc_guard = KillPidGuard(desc_pid);

    entry_desc
        .force_group_probe_unavailable
        .store(true, Ordering::SeqCst);
    assert_eq!(
        entry_desc.probe_unreaped_group_state(),
        UnreapedGroupProbe::Unavailable
    );

    let probe_desc_state = transport_desc
        .probe_status(&launch_desc.handle.session_id)
        .await
        .expect("probe_status succeeds");
    assert!(
        matches!(probe_desc_state, ProcessProbeState::Unknown { .. }),
        "expected fail-closed Unknown under Unavailable probe, got: {probe_desc_state:?}"
    );
    assert!(
        !entry_desc.child.lock().unwrap().is_reaped(),
        "probe_status MUST NOT reap the leader under Unavailable"
    );
    assert!(
        transport_desc
            .get_child(&launch_desc.handle.session_id)
            .is_some(),
        "entry must remain tracked while leader is unreaped"
    );

    // Escalate through full `AntigravityAdapter::cancel` (`request_graceful_cancel` ->
    // `probe_status` grace loop -> `force_kill_managed_entry`) while `Unavailable` persists.
    let stop_ver = adapter_desc
        .cancel(
            &launch_desc.handle,
            "cancel exited leader + descendant under Unavailable",
        )
        .await
        .expect("cancel succeeds");
    assert!(
        matches!(stop_ver, RuntimeStopVerification::ConfirmedStopped { .. }),
        "expected ConfirmedStopped after SIGKILL against pinned pgid, got: {stop_ver:?}"
    );
    assert!(
        transport_desc
            .get_child(&launch_desc.handle.session_id)
            .is_none(),
        "entry must be evicted after confirmed force_kill"
    );
    assert!(
        adapter_desc
            .active_execution_for_agent(&agent_desc)
            .await
            .is_none(),
        "adapter must release agent occupancy once force_kill confirms termination"
    );
    let probe_desc_os = Command::new("/bin/sh")
        .args(["-c", "kill -0 \"$1\"", "_", &desc_pid.to_string()])
        .env("LC_ALL", "C")
        .env("LANG", "C")
        .output()
        .expect("probe descendant PID");
    let desc_os_stderr = String::from_utf8_lossy(&probe_desc_os.stderr);
    assert!(
        probe_desc_os.status.code() == Some(1)
            && desc_os_stderr
                .to_ascii_lowercase()
                .contains("no such process"),
        "descendant PID {desc_pid} must be dead after force_kill: status={:?}, stderr={desc_os_stderr}",
        probe_desc_os.status
    );

    // 2) Solo child exits cleanly (`exit 0`) without prompt outcome under `Unavailable`:
    //    `probe_status` reports `Unknown` without reaping (keeping `pgid` pinned and NOT
    //    claiming `Running`). If `/proc`/`ps` later recovers, a subsequent `probe_status`
    //    still cleanly reaps and resolves `ExitedSuccess` (not an irreversible one-way door).
    let state_dir_ok = tempfile::tempdir().expect("temp state dir ok");
    let transport_ok = StdAcpProcessTransport::with_state_dir(state_dir_ok.path());
    let receipt_ok = transport_ok
        .spawn(test_acp_launch_spec(
            "exec-unavailable-probe-exit-ok",
            "exit 0",
        ))
        .await
        .expect("spawn succeeds");
    let entry_ok = transport_ok
        .get_child(&receipt_ok.process_id)
        .expect("live entry tracked");

    let deadline_ok = Instant::now() + Duration::from_secs(2);
    while entry_ok.probe_unreaped_group_state() != UnreapedGroupProbe::ReadyToReap {
        assert!(
            Instant::now() < deadline_ok,
            "timed out waiting for clean-exiting child to become unreaped zombie"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(!entry_ok.child.lock().unwrap().is_reaped());
    assert!(entry_ok.prompt_outcome.lock().unwrap().is_none());

    entry_ok
        .force_group_probe_unavailable
        .store(true, Ordering::SeqCst);
    let probe_ok_unavail = transport_ok
        .probe_status(&receipt_ok.process_id)
        .await
        .expect("probe_status succeeds");
    assert!(
        matches!(probe_ok_unavail, ProcessProbeState::Unknown { .. }),
        "expected fail-closed Unknown under Unavailable probe instead of Running, got: {probe_ok_unavail:?}"
    );
    assert!(
        !entry_ok.child.lock().unwrap().is_reaped(),
        "probe_status under Unavailable must NOT reap solo leader"
    );
    assert!(transport_ok.get_child(&receipt_ok.process_id).is_some());

    // Simulate `/proc`/`ps` recovery: leader is still cleanly reapable as `ExitedSuccess`.
    entry_ok
        .force_group_probe_unavailable
        .store(false, Ordering::SeqCst);
    let probe_ok_recovered = transport_ok
        .probe_status(&receipt_ok.process_id)
        .await
        .expect("probe_status after recovery succeeds");
    assert!(
        matches!(probe_ok_recovered, ProcessProbeState::ExitedSuccess { .. }),
        "expected ExitedSuccess once non-reaping probe recovers, got: {probe_ok_recovered:?}"
    );
    assert!(transport_ok.get_child(&receipt_ok.process_id).is_none());
    let cached_ok = transport_ok
        .cached_terminal_outcome(&receipt_ok.process_id)
        .await
        .expect("persisted tombstone present");
    assert_eq!(cached_ok.0, TerminalOutcome::Completed);

    // 3) Solo child exits with failure (`exit 1`) without prompt outcome under persistent
    //    `Unavailable`: `probe_status` returns `Unknown` without reaping, pre-signal
    //    `request_graceful_cancel` keeps `pgid` pinned and returns `Signalled`, and
    //    subsequent `force_kill` cleanly reaps and tears down the entry.
    let state_dir_fail = tempfile::tempdir().expect("temp state dir fail");
    let transport_fail = StdAcpProcessTransport::with_state_dir(state_dir_fail.path());
    let receipt_fail = transport_fail
        .spawn(test_acp_launch_spec(
            "exec-unavailable-probe-exit-fail",
            "exit 1",
        ))
        .await
        .expect("spawn succeeds");
    let entry_fail = transport_fail
        .get_child(&receipt_fail.process_id)
        .expect("live entry tracked");

    let deadline_fail = Instant::now() + Duration::from_secs(2);
    while entry_fail.probe_unreaped_group_state() != UnreapedGroupProbe::ReadyToReap {
        assert!(
            Instant::now() < deadline_fail,
            "timed out waiting for failing child to become unreaped zombie"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    entry_fail
        .force_group_probe_unavailable
        .store(true, Ordering::SeqCst);

    let probe_fail = transport_fail
        .probe_status(&receipt_fail.process_id)
        .await
        .expect("probe_status succeeds");
    assert!(
        matches!(probe_fail, ProcessProbeState::Unknown { .. }),
        "expected fail-closed Unknown under Unavailable probe, got: {probe_fail:?}"
    );
    assert!(!entry_fail.child.lock().unwrap().is_reaped());

    let cancel_fail = transport_fail
        .request_graceful_cancel(&receipt_fail.process_id, "cancel exited solo child")
        .await
        .expect("graceful cancel succeeds");
    assert!(
        matches!(cancel_fail, GracefulCancelResult::Signalled),
        "expected pre-signal request_graceful_cancel under Unavailable to keep pgid pinned and return Signalled, got: {cancel_fail:?}"
    );
    assert!(
        !entry_fail.child.lock().unwrap().is_reaped(),
        "request_graceful_cancel under Unavailable must NOT reap before SIGTERM/SIGKILL"
    );

    let fk_fail = transport_fail
        .force_kill(&receipt_fail.process_id)
        .await
        .expect("force_kill succeeds");
    assert!(
        matches!(fk_fail, ForceKillResult::ConfirmedKilled { .. }),
        "expected clean force_kill ConfirmedKilled teardown for exited solo child under Unavailable, got: {fk_fail:?}"
    );
    assert!(
        transport_fail.get_child(&receipt_fail.process_id).is_none(),
        "live entry must be evicted after force_kill teardown"
    );
    let cached_fail = transport_fail
        .cached_terminal_outcome(&receipt_fail.process_id)
        .await
        .expect("persisted tombstone present");
    assert_eq!(cached_fail.0, TerminalOutcome::Cancelled);
}
