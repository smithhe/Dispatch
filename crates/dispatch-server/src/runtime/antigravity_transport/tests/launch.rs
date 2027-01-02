//! Launch failures and cleanup during an interrupted ACP handshake.

#[cfg(unix)]
use std::process::{Command, Stdio};
use std::sync::Arc;
#[cfg(unix)]
use std::time::Duration;

use dispatch_core::{AgentId, ExecutionId, RuntimeKind, TicketId};

use super::super::transport::StdAcpProcessTransport;
use super::super::types::{AcpProcessTransport, ProcessLaunchSpec};
use crate::runtime::types::RuntimeError;

#[tokio::test]
async fn std_transport_spawn_blocking_panic_returns_ambiguous_launch() {
    let transport = StdAcpProcessTransport::new()
        .with_spawn_blocking_hook(Arc::new(|| panic!("simulated spawn_blocking panic")));
    let spec = ProcessLaunchSpec {
        binary: "/bin/sh".to_string(),
        args: vec!["-c".to_string(), "exit 0".to_string()],
        working_directory: None,
        env: Vec::new(),
        execution_id: ExecutionId::new("exec-spawn-panic").unwrap(),
        ticket_id: TicketId::new("ticket-spawn-panic").unwrap(),
        agent_id: AgentId::new("agent-spawn-panic").unwrap(),
        idempotency_key: "idem-spawn-panic".to_string(),
        prompt: "panic test".to_string(),
    };

    let err = transport
        .spawn(spec)
        .await
        .expect_err("panicking spawn_blocking task must return error");
    assert!(
        matches!(
            err,
            RuntimeError::AmbiguousLaunch {
                runtime: RuntimeKind::Antigravity,
                ref message,
            } if message.contains("spawn task failed")
        ),
        "expected AmbiguousLaunch on spawn_blocking JoinError, got: {err:?}"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn wait_for_acp_response_under_unavailable_keeps_pgid_pinned_for_abort_spawn_kill() {
    use crate::runtime::RuntimeAdapter as _;
    use crate::runtime::antigravity::{AntigravityAdapter, AntigravityAdapterConfig};
    use crate::runtime::types::RuntimeLaunchRequest;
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

    let pid_dir = tempfile::tempdir().expect("temp pid dir");

    // 1) Disconnect path (`RecvTimeoutError::Disconnected`) under `Unavailable`:
    //    leader answers `initialize`, spawns a SIGTERM-ignoring descendant with stdout closed
    //    on `session/new`, waits for descendant PID file, then exits 1. `wait_for_acp_response`
    //    must NOT reap the leader under `Unavailable`, so `abort_spawn` ->
    //    `force_kill_managed_entry` sends `SIGKILL -pgid`, kills the descendant, reaps the
    //    leader, and `AntigravityAdapter::launch` releases occupancy cleanly.
    let disc_pid_file = pid_dir.path().join("handshake_disconnect_desc.pid");
    let disc_script = format!(
        "IFS= read -r _init; \
         printf '{{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{{\"protocolVersion\":1}}}}\\n'; \
         IFS= read -r _new; \
         sh -c 'trap \"\" TERM; echo $$ > \"{p}.tmp\" && mv \"{p}.tmp\" \"{p}\"; exec sleep 30' </dev/null >/dev/null 2>&1 & \
         while [ ! -f \"{p}\" ]; do sleep 0.01; done; \
         exit 1",
        p = disc_pid_file.display()
    );
    let disc_transport = Arc::new(
        StdAcpProcessTransport::new()
            .with_force_group_probe_unavailable(true)
            .with_handshake_timeout(Duration::from_secs(2)),
    );
    let disc_cfg = AntigravityAdapterConfig {
        binary: "/bin/sh".to_string(),
        base_args: vec!["-c".to_string(), disc_script],
        ..AntigravityAdapterConfig::default()
    };
    let disc_adapter = AntigravityAdapter::new(
        disc_cfg,
        Arc::clone(&disc_transport) as Arc<dyn AcpProcessTransport>,
    )
    .expect("adapter valid");
    let disc_agent = AgentId::new("agent-handshake-disc-unavail").unwrap();
    let disc_req = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-handshake-disc-unavail").unwrap(),
        OrgId::new("org-test").unwrap(),
        ProjectId::new("proj-test").unwrap(),
        TicketId::new("ticket-handshake-disc-unavail").unwrap(),
        disc_agent.clone(),
        None,
        RuntimeKind::Antigravity,
        "run disconnect test",
    );

    let disc_err = disc_adapter
        .launch(disc_req)
        .await
        .expect_err("handshake disconnect must fail launch");
    let disc_pid: u32 = std::fs::read_to_string(&disc_pid_file)
        .expect("disconnect descendant wrote PID file")
        .trim()
        .parse()
        .expect("valid disconnect descendant PID");
    let _disc_guard = KillPidGuard(disc_pid);

    assert!(
        matches!(disc_err, RuntimeError::Transport { .. }),
        "expected clean Transport error (not AmbiguousLaunch) after abort_spawn SIGKILL under Unavailable, got: {disc_err:?}"
    );
    assert!(
        disc_transport.children.lock().unwrap().is_empty(),
        "abort_spawn must evict tracked entry after confirmed SIGKILL"
    );
    assert!(
        disc_adapter
            .active_execution_for_agent(&disc_agent)
            .await
            .is_none(),
        "adapter must release agent occupancy once abort_spawn confirms termination"
    );
    let probe_disc = Command::new("/bin/sh")
        .args(["-c", "kill -0 \"$1\"", "_", &disc_pid.to_string()])
        .env("LC_ALL", "C")
        .env("LANG", "C")
        .output()
        .expect("probe disconnect descendant PID");
    let probe_disc_stderr = String::from_utf8_lossy(&probe_disc.stderr);
    assert!(
        probe_disc.status.code() == Some(1)
            && probe_disc_stderr
                .to_ascii_lowercase()
                .contains("no such process"),
        "disconnect descendant PID {disc_pid} must be dead after abort_spawn SIGKILL: status={:?}, stderr={probe_disc_stderr}",
        probe_disc.status
    );

    // 2) Timeout path (`RecvTimeoutError::Timeout`) under `Unavailable`:
    //    leader answers `initialize`, spawns a SIGTERM-ignoring descendant that INHERITS
    //    stdout (keeping `handshake_rx` open so `wait_for_acp_response` hits repeated 25ms
    //    poll timeouts after the leader exits), waits for PID file, then exits 1.
    //    `wait_for_acp_response` must NOT reap on `Timeout` under `Unavailable`, so
    //    `abort_spawn` -> `force_kill_managed_entry` sends `SIGKILL -pgid`, kills the
    //    descendant, reaps the leader, and releases occupancy cleanly.
    let to_pid_file = pid_dir.path().join("handshake_timeout_desc.pid");
    let to_script = format!(
        "IFS= read -r _init; \
         printf '{{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{{\"protocolVersion\":1}}}}\\n'; \
         IFS= read -r _new; \
         sh -c 'trap \"\" TERM; echo $$ > \"{p}.tmp\" && mv \"{p}.tmp\" \"{p}\"; exec sleep 30' </dev/null 2>/dev/null & \
         while [ ! -f \"{p}\" ]; do sleep 0.01; done; \
         exit 1",
        p = to_pid_file.display()
    );
    let to_transport = Arc::new(
        StdAcpProcessTransport::new()
            .with_force_group_probe_unavailable(true)
            .with_handshake_timeout(Duration::from_millis(1_500)),
    );
    let to_cfg = AntigravityAdapterConfig {
        binary: "/bin/sh".to_string(),
        base_args: vec!["-c".to_string(), to_script],
        ..AntigravityAdapterConfig::default()
    };
    let to_adapter = AntigravityAdapter::new(
        to_cfg,
        Arc::clone(&to_transport) as Arc<dyn AcpProcessTransport>,
    )
    .expect("adapter valid");
    let to_agent = AgentId::new("agent-handshake-timeout-unavail").unwrap();
    let to_req = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-handshake-timeout-unavail").unwrap(),
        OrgId::new("org-test").unwrap(),
        ProjectId::new("proj-test").unwrap(),
        TicketId::new("ticket-handshake-timeout-unavail").unwrap(),
        to_agent.clone(),
        None,
        RuntimeKind::Antigravity,
        "run timeout test",
    );

    let to_err = to_adapter
        .launch(to_req)
        .await
        .expect_err("handshake timeout must fail launch");
    let to_pid: u32 = std::fs::read_to_string(&to_pid_file)
        .expect("timeout descendant wrote PID file")
        .trim()
        .parse()
        .expect("valid timeout descendant PID");
    let _to_guard = KillPidGuard(to_pid);

    assert!(
        matches!(
            to_err,
            RuntimeError::Timeout {
                operation: "session/new",
                ..
            }
        ),
        "expected clean Timeout error (not AmbiguousLaunch) after abort_spawn SIGKILL under Unavailable, got: {to_err:?}"
    );
    assert!(
        to_transport.children.lock().unwrap().is_empty(),
        "abort_spawn must evict tracked entry after confirmed SIGKILL"
    );
    assert!(
        to_adapter
            .active_execution_for_agent(&to_agent)
            .await
            .is_none(),
        "adapter must release agent occupancy once abort_spawn confirms termination"
    );
    let probe_to = Command::new("/bin/sh")
        .args(["-c", "kill -0 \"$1\"", "_", &to_pid.to_string()])
        .env("LC_ALL", "C")
        .env("LANG", "C")
        .output()
        .expect("probe timeout descendant PID");
    let probe_to_stderr = String::from_utf8_lossy(&probe_to.stderr);
    assert!(
        probe_to.status.code() == Some(1)
            && probe_to_stderr
                .to_ascii_lowercase()
                .contains("no such process"),
        "timeout descendant PID {to_pid} must be dead after abort_spawn SIGKILL: status={:?}, stderr={probe_to_stderr}",
        probe_to.status
    );
}
