use std::sync::{Arc, Condvar, Mutex as StdMutex};
use std::time::{Duration, Instant};

#[cfg(unix)]
use dispatch_core::RuntimeKind;

#[cfg(unix)]
use crate::runtime::process_group_is_empty;

use super::super::acp_probe::{
    AcpProbeCancelState, MAX_ACP_PROBE_LINE_BYTES, MAX_ACP_PROBE_TOTAL_BYTES, SharedAcpProbeCancel,
    SignalFlightGuard, read_acp_jsonrpc_response,
};
#[cfg(unix)]
use super::super::probe_acp_available_models;

#[cfg(unix)]
#[tokio::test]
async fn probe_acp_available_models_reads_session_new_and_exits_cleanly() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().expect("tempdir");
    let script_path = dir.path().join("mock-acp.sh");
    let script = r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}\n'
      ;;
    *'"method":"session/new"'*)
      printf '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"s1","models":{"currentModelId":"gemini-2.5-pro","availableModels":[{"modelId":"gemini-2.5-pro","name":"Gemini 2.5 Pro"},{"modelId":"gemini-2.5-flash","name":"Gemini 2.5 Flash"}]}}}\n'
      ;;
  esac
done
"#;
    std::fs::write(&script_path, script).expect("write script");
    std::fs::set_permissions(&script_path, std::fs::Permissions::from_mode(0o700)).expect("chmod");

    let models = probe_acp_available_models(
        RuntimeKind::Antigravity,
        script_path.to_str().unwrap(),
        &[],
        dir.path(),
        Duration::from_secs(5),
    )
    .await
    .expect("acp probe should succeed");
    assert_eq!(models.len(), 2);
    assert_eq!(models[0].id, "gemini-2.5-pro");
    assert!(models[0].is_default);
    assert_eq!(models[1].id, "gemini-2.5-flash");
    assert!(!models[1].is_default);
    assert!(dir.path().join("config").is_dir());
    assert!(dir.path().join("cache").is_dir());
    assert!(dir.path().join("tmp").is_dir());
}

#[test]
fn read_acp_jsonrpc_response_rejects_oversized_line_and_total_budget() {
    let oversized = vec![b'a'; MAX_ACP_PROBE_LINE_BYTES + 64];
    let mut cursor = std::io::Cursor::new(oversized);
    let err = read_acp_jsonrpc_response(&mut cursor, 1, Instant::now() + Duration::from_secs(5))
        .expect_err("oversized ACP line must be rejected");
    assert!(err.contains("oversized"), "unexpected error: {err}");

    // Multiple skipped valid-length lines exceeding MAX_ACP_PROBE_TOTAL_BYTES must fail cleanly.
    let mut spam = Vec::with_capacity(MAX_ACP_PROBE_TOTAL_BYTES + 4096);
    let chunk = format!("{}\n", "x".repeat(64 * 1024));
    while spam.len() <= MAX_ACP_PROBE_TOTAL_BYTES + 1024 {
        spam.extend_from_slice(chunk.as_bytes());
    }
    let mut spam_cursor = std::io::Cursor::new(spam);
    let budget_err =
        read_acp_jsonrpc_response(&mut spam_cursor, 1, Instant::now() + Duration::from_secs(5))
            .expect_err("cumulative ACP output exceeding budget must be rejected");
    assert!(
        budget_err.contains("output budget"),
        "unexpected error: {budget_err}"
    );
}

#[test]
fn signal_flight_guard_drop_before_run_restores_pgid_and_wakes_condvar() {
    let shared: SharedAcpProbeCancel = Arc::new((
        StdMutex::new(AcpProbeCancelState {
            cancelled: true,
            pgid: None,
            in_flight_signals: 1,
        }),
        Condvar::new(),
    ));

    let waiter_shared = Arc::clone(&shared);
    let waiter = std::thread::spawn(move || {
        let (lock, cvar) = &*waiter_shared;
        let mut st = lock.lock().unwrap();
        let (guard, timeout_res) = cvar
            .wait_timeout_while(st, Duration::from_secs(3), |s| s.in_flight_signals > 0)
            .unwrap();
        st = guard;
        assert!(
            !timeout_res.timed_out(),
            "condvar waiter must wake when SignalFlightGuard drops"
        );
        assert_eq!(st.in_flight_signals, 0);
        assert_eq!(st.pgid, Some(424242));
    });

    // Drop without running `run_and_finish()` -> simulates cleanup closure dropped before exec.
    let guard = SignalFlightGuard {
        shared: Arc::clone(&shared),
        pgid: Some(424242),
    };
    drop(guard);

    waiter.join().expect("waiter thread completes cleanly");
}

#[cfg(unix)]
#[tokio::test]
async fn probe_acp_cancel_drop_terminates_stalled_probe_without_deadlock() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().expect("tempdir");
    let pid_file = dir.path().join("stalled.pid");
    let script_path = dir.path().join("stalled-acp.sh");
    let script = format!(
        "#!/bin/sh\nprintf '%s\\n' \"$$\" > \"{}\"\nexec sleep 30\n",
        pid_file.display()
    );
    std::fs::write(&script_path, script).expect("write script");
    std::fs::set_permissions(&script_path, std::fs::Permissions::from_mode(0o700)).expect("chmod");

    let binary = script_path.to_string_lossy().to_string();
    let home = dir.path().to_path_buf();
    let probe_handle = tokio::spawn(async move {
        probe_acp_available_models(
            RuntimeKind::Antigravity,
            &binary,
            &[],
            &home,
            Duration::from_secs(30),
        )
        .await
    });

    // Wait until the child actually spawns and writes its PID/PGID to disk.
    let pid: u32 = {
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            if let Ok(raw) = std::fs::read_to_string(&pid_file)
                && let Ok(parsed) = raw.trim().parse::<u32>()
            {
                break parsed;
            }
            assert!(
                Instant::now() < deadline,
                "stalled ACP child failed to spawn and write PID file"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };

    // Abort/drop the probe future mid-flight -> AcpProbeAsyncCancelGuard must terminate PGID.
    probe_handle.abort();
    let _ = probe_handle.await;

    let cleanup_deadline = Instant::now() + Duration::from_secs(3);
    while !process_group_is_empty(pid) {
        assert!(
            Instant::now() < cleanup_deadline,
            "cancelled ACP probe process group {pid} was not terminated promptly"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[cfg(unix)]
#[tokio::test]
async fn probe_acp_available_models_cursor_authenticates_with_cursor_login_before_session_new() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().expect("tempdir");
    let script_path = dir.path().join("mock-cursor-acp.sh");
    let script = r#"#!/bin/sh
authed=0
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"authMethods":[{"id":"cursor_login","name":"Cursor Login"}]}}\n'
      ;;
    *'"method":"authenticate"'*'"methodId":"cursor_login"'*)
      authed=1
      printf '{"jsonrpc":"2.0","id":2,"result":{"authenticated":true}}\n'
      ;;
    *'"method":"cursor/list_available_models"'*)
      printf '{"jsonrpc":"2.0","id":3,"error":{"code":-32601,"message":"Method not found"}}\n'
      ;;
    *'"method":"session/new"'*)
      if [ "$authed" -eq 1 ]; then
        printf '{"jsonrpc":"2.0","id":4,"result":{"sessionId":"s_cur","models":{"currentModelId":"claude-4-sonnet","availableModels":[{"modelId":"claude-4-sonnet","name":"Claude 4 Sonnet"},{"modelId":"gpt-5","name":"GPT-5"}]}}}\n'
      else
        printf '{"jsonrpc":"2.0","id":2,"error":{"code":-32000,"message":"Authentication required. Call authenticate(cursor_login) first."}}\n'
      fi
      ;;
  esac
done
"#;
    std::fs::write(&script_path, script).expect("write script");
    std::fs::set_permissions(&script_path, std::fs::Permissions::from_mode(0o700)).expect("chmod");

    let models = probe_acp_available_models(
        RuntimeKind::CursorCloud,
        script_path.to_str().unwrap(),
        &[],
        dir.path(),
        Duration::from_secs(5),
    )
    .await
    .expect("cursor ACP probe must call authenticate(cursor_login) before session/new");
    assert_eq!(models.len(), 2);
    assert_eq!(models[0].id, "claude-4-sonnet");
    assert!(models[0].is_default);
    assert_eq!(models[1].id, "gpt-5");
}

#[cfg(unix)]
#[tokio::test]
async fn probe_acp_available_models_cursor_uses_parameterized_model_picker_and_list_available_models()
 {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().expect("tempdir");
    let script_path = dir.path().join("mock-cursor-param-acp.sh");
    let script = r#"#!/bin/sh
saw_picker=0
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*'"parameterizedModelPicker":true'*)
      saw_picker=1
      printf '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"authMethods":[{"id":"cursor_login"}]}}\n'
      ;;
    *'"method":"authenticate"'*'"methodId":"cursor_login"'*)
      printf '{"jsonrpc":"2.0","id":2,"result":{"authenticated":true}}\n'
      ;;
    *'"method":"cursor/list_available_models"'*)
      if [ "$saw_picker" -eq 1 ]; then
        printf '{"jsonrpc":"2.0","id":3,"result":{"models":[{"value":"grok-4.7","name":"Grok 4.7","configOptions":[{"id":"reasoning_effort","name":"Effort","category":"thought_level","type":"select","currentValue":"high","options":[{"value":"medium","name":"Medium"},{"value":"high","name":"High"}]},{"id":"fast","name":"Fast","category":"model_config","type":"select","currentValue":"true","options":[{"value":"false","name":"Off"},{"value":"true","name":"Fast\u200b"}]}]}]}}\n'
      fi
      ;;
  esac
done
"#;
    std::fs::write(&script_path, script).expect("write script");
    std::fs::set_permissions(&script_path, std::fs::Permissions::from_mode(0o700)).expect("chmod");

    let models = probe_acp_available_models(
        RuntimeKind::CursorCloud,
        script_path.to_str().unwrap(),
        &[],
        dir.path(),
        Duration::from_secs(5),
    )
    .await
    .expect("cursor parameterized model probe should succeed");
    assert_eq!(models.len(), 1);
    assert_eq!(models[0].id, "grok-4.7");
    assert_eq!(models[0].options.len(), 2);
    assert_eq!(models[0].options[0].id, "reasoning_effort");
    assert_eq!(models[0].options[1].id, "fast");
    assert_eq!(models[0].options[1].values[1].label, "Fast");
}
