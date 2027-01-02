//! Linux zombie leader and descendant termination tests.

use std::process::Command;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use super::super::process::{
    RestartProbe, UnreapedGroupProbe, probe_live_group_members, probe_unreaped_group_state,
    read_linux_proc_stat, signal_process_group,
};
use super::super::transport::StdAcpProcessTransport;
use super::super::types::{
    AcpProcessTransport, ForceKillResult, GracefulCancelResult, ProcessProbeState,
};
use super::helpers::test_acp_launch_spec;

#[cfg(target_os = "linux")]
#[tokio::test]
async fn unreaped_zombie_leader_pins_pgid_until_force_kill_terminates_descendant() {
    let pid_dir = tempfile::tempdir().expect("temp pid dir");
    let desc_pid_file = pid_dir.path().join("descendant.pid");
    let transport = StdAcpProcessTransport::new();

    // Spawn a SIGTERM-ignoring background descendant in the same process group, write its PID,
    // and let the leader exit immediately so the leader becomes an unreaped zombie.
    let post_prompt = format!(
        "sh -c 'trap \"\" TERM; echo $$ > \"{}\"; exec sleep 30' </dev/null >/dev/null 2>&1 & \
         exit 0",
        desc_pid_file.display()
    );
    let spec = test_acp_launch_spec("exec-zombie-pins-pgid", &post_prompt);
    let receipt = transport.spawn(spec).await.expect("spawn succeeds");
    let entry = transport
        .get_child(&receipt.process_id)
        .expect("live entry tracked");
    let pgid = entry.pgid();

    let ready_deadline = Instant::now() + Duration::from_secs(3);
    let desc_pid: u32 = loop {
        if let Ok(raw) = std::fs::read_to_string(&desc_pid_file)
            && let Ok(parsed) = raw.trim().parse::<u32>()
            && matches!(read_linux_proc_stat(pgid), Some(('Z' | 'X', _, _)))
        {
            break parsed;
        }
        assert!(
            Instant::now() < ready_deadline,
            "timed out waiting for leader zombie and SIGTERM-ignoring descendant"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    };

    // Probing and graceful-cancelling MUST keep the zombie leader unreaped while the
    // descendant is alive so `pgid` remains POSIX-pinned for escalation to `SIGKILL`.
    let probe = transport
        .probe_status(&receipt.process_id)
        .await
        .expect("probe succeeds");
    assert!(
        matches!(probe, ProcessProbeState::Running),
        "expected Running while descendant is alive under zombie leader, got: {probe:?}"
    );
    assert!(
        !entry.child.lock().unwrap().is_reaped(),
        "probe_status must NOT reap leader while descendant remains alive"
    );

    let cancel = transport
        .request_graceful_cancel(&receipt.process_id, "cancel zombie group")
        .await
        .expect("graceful cancel succeeds");
    assert!(
        matches!(cancel, GracefulCancelResult::Signalled),
        "expected Signalled against pinned zombie group, got: {cancel:?}"
    );
    assert!(
        !entry.child.lock().unwrap().is_reaped(),
        "request_graceful_cancel must NOT reap leader while descendant remains alive"
    );

    let fk = transport
        .force_kill(&receipt.process_id)
        .await
        .expect("force_kill succeeds");
    assert!(
        matches!(fk, ForceKillResult::ConfirmedKilled { .. }),
        "expected ConfirmedKilled after SIGKILL against pinned group, got: {fk:?}"
    );
    assert!(transport.get_child(&receipt.process_id).is_none());

    // Confirm the SIGTERM-ignoring descendant actually exited.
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
        "descendant PID {desc_pid} must be dead after force_kill: status={:?}, stderr={desc_stderr}",
        probe_desc.status
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn unavailable_probe_keeps_zombie_pinned_until_group_sigkill_succeeds() {
    let transport = StdAcpProcessTransport::new();
    let receipt = transport
        .spawn(test_acp_launch_spec(
            "exec-retry-group-sigkill",
            "sleep 30 </dev/null >/dev/null 2>&1 & exit 0",
        ))
        .await
        .expect("spawn succeeds");
    let pid = &receipt.process_id;
    let entry = transport.get_child(pid).expect("live entry tracked");
    let pgid = entry.pgid();
    let ready_deadline = Instant::now() + Duration::from_secs(3);
    while entry.probe_unreaped_group_state() != UnreapedGroupProbe::LeaderZombieGroupAlive {
        assert!(
            Instant::now() < ready_deadline,
            "timed out waiting for zombie leader with surviving descendant"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    entry
        .force_group_probe_unavailable
        .store(true, Ordering::SeqCst);
    entry.child.lock().unwrap().group_sigkill_failures_remaining = u32::MAX;
    let first = transport.force_kill(pid).await.unwrap();
    assert!(
        matches!(first, ForceKillResult::Unknown { .. }),
        "{first:?}"
    );
    assert!(transport.get_child(pid).is_some());
    {
        let mut child = entry.child.lock().unwrap();
        assert!(
            !child.is_reaped(),
            "failed group SIGKILL must keep the PGID pinned"
        );
        assert!(
            child.group_sigkill_failures_remaining < u32::MAX - 1,
            "expected a retry"
        );
        // Fail once more, then let the next poll deliver a real group SIGKILL.
        child.group_sigkill_failures_remaining = 1;
    }
    assert_eq!(
        probe_unreaped_group_state(pgid, entry.start_ticks),
        UnreapedGroupProbe::LeaderZombieGroupAlive
    );
    assert!(matches!(
        probe_live_group_members(pgid, entry.start_ticks.unwrap()),
        RestartProbe::Running
    ));

    let retry = transport.force_kill(pid).await.unwrap();
    assert!(
        matches!(retry, ForceKillResult::ConfirmedKilled { .. }),
        "{retry:?}"
    );
    assert!(entry.child.lock().unwrap().is_reaped());
    assert_eq!(signal_process_group(pgid, "0"), Some(false));
    assert!(transport.get_child(pid).is_none());
}
