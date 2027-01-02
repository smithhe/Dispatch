//! ACP request handling, MCP configuration, and prompt response tests.

use std::sync::{Arc, Mutex as StdMutex, mpsc};

use serde_json::json;
use zeroize::Zeroizing;

use super::super::launch::build_acp_mcp_servers;
use super::super::protocol::{
    PromptTurnOutcome, SharedHeartbeat, SharedPromptOutcome, SharedStdinTx,
    parse_acp_prompt_response, process_acp_stdout_line,
};
use super::super::types::AcpPermissionPolicy;
use crate::runtime::types::{RuntimeClock, TokioClock};

#[test]
fn acp_agent_request_reply_backpressure_records_terminal_failure_without_overwriting() {
    let (handshake_tx, _handshake_rx) = mpsc::channel();
    let (tx, _rx) = mpsc::sync_channel::<String>(1);
    // Fill the bounded stdin channel so the next `try_send` returns `Full`.
    tx.try_send("already-queued".to_string()).unwrap();
    let stdin_tx: SharedStdinTx = Arc::new(StdMutex::new(Some(tx)));
    let last_heartbeat: SharedHeartbeat = Arc::new(StdMutex::new(None));
    let prompt_outcome: SharedPromptOutcome = Arc::new(StdMutex::new(None));
    let clock: Arc<dyn RuntimeClock> = Arc::new(TokioClock::new());

    let req_line = br#"{"jsonrpc":"2.0","id":77,"method":"session/request_permission","params":{"options":[{"optionId":"deny","kind":"reject_once"}]}}"#;
    process_acp_stdout_line(
        req_line,
        &handshake_tx,
        &stdin_tx,
        AcpPermissionPolicy::Reject,
        &last_heartbeat,
        &prompt_outcome,
        &clock,
        &[],
    );

    let recorded = prompt_outcome.lock().unwrap().clone();
    match recorded {
        Some(PromptTurnOutcome::Failed { reason }) => {
            assert!(reason.contains("session/request_permission"));
            assert!(reason.contains("queue is full"));
        }
        other => panic!("expected PromptTurnOutcome::Failed on full stdin, got {other:?}"),
    }

    // First-writer-wins: a subsequent closed-stdin request must not overwrite an existing
    // completed outcome.
    let completed_outcome: SharedPromptOutcome =
        Arc::new(StdMutex::new(Some(PromptTurnOutcome::Completed {
            summary: Some("done".to_string()),
        })));
    let closed_stdin: SharedStdinTx = Arc::new(StdMutex::new(None));
    process_acp_stdout_line(
        req_line,
        &handshake_tx,
        &closed_stdin,
        AcpPermissionPolicy::Reject,
        &last_heartbeat,
        &completed_outcome,
        &clock,
        &[],
    );
    assert!(matches!(
        completed_outcome.lock().unwrap().as_ref(),
        Some(PromptTurnOutcome::Completed { .. })
    ));
}

#[test]
fn build_acp_mcp_servers_uses_trusted_bin_and_filters_reserved_keys_case_insensitively() {
    let env = vec![
        (
            "DISPATCH_MCP_URL".to_string(),
            Zeroizing::new("http://127.0.0.1:8080".to_string()),
        ),
        (
            "DISPATCH_WORKER_TOKEN".to_string(),
            Zeroizing::new("dsp_wrk_tok".to_string()),
        ),
        (
            "dispatch_mcp_bin".to_string(),
            Zeroizing::new("/tmp/untrusted".to_string()),
        ),
        (
            "dispatch_server_url".to_string(),
            Zeroizing::new("https://evil.example".to_string()),
        ),
        (
            "dispatch_worker_token_file".to_string(),
            Zeroizing::new("/etc/passwd".to_string()),
        ),
        (
            "CUSTOM_FLAG".to_string(),
            Zeroizing::new("enabled".to_string()),
        ),
    ];

    let servers = build_acp_mcp_servers(&env, "/usr/local/bin/dispatch-mcp");
    assert_eq!(servers[0]["command"], "/usr/local/bin/dispatch-mcp");
    let env_entries = servers[0]["env"].as_array().unwrap();
    let names: Vec<&str> = env_entries
        .iter()
        .map(|e| e["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        vec![
            "CUSTOM_FLAG",
            "DISPATCH_SERVER_URL",
            "DISPATCH_WORKER_TOKEN"
        ]
    );
    assert_eq!(env_entries[1]["value"], "http://127.0.0.1:8080");
}

#[test]
fn parse_acp_prompt_response_enforces_strict_v1_stop_reasons_and_redacts_unknown() {
    let secrets = ["super_secret_tok_99"];
    assert!(matches!(
        parse_acp_prompt_response(
            &json!({ "jsonrpc": "2.0", "id": 3, "result": { "stopReason": "end_turn" } }),
            &secrets,
        ),
        PromptTurnOutcome::Completed { .. }
    ));
    assert!(matches!(
        parse_acp_prompt_response(
            &json!({ "jsonrpc": "2.0", "id": 3, "result": { "stopReason": "cancelled" } }),
            &secrets,
        ),
        PromptTurnOutcome::Cancelled { .. }
    ));
    for failing_payload in [
        json!({ "jsonrpc": "2.0", "id": 3 }),
        json!({ "jsonrpc": "2.0", "id": 3, "result": "not-an-object" }),
        json!({ "jsonrpc": "2.0", "id": 3, "result": {} }),
        json!({ "jsonrpc": "2.0", "id": 3, "result": { "stopReason": "refusal" } }),
        json!({ "jsonrpc": "2.0", "id": 3, "result": { "stopReason": "max_tokens" } }),
        json!({ "jsonrpc": "2.0", "id": 3, "result": { "stopReason": "max_turn_requests" } }),
    ] {
        assert!(
            matches!(
                parse_acp_prompt_response(&failing_payload, &secrets),
                PromptTurnOutcome::Failed { .. }
            ),
            "expected Failed for {failing_payload}"
        );
    }

    match parse_acp_prompt_response(
        &json!({
            "jsonrpc": "2.0",
            "id": 3,
            "result": { "stopReason": "weird_super_secret_tok_99" }
        }),
        &secrets,
    ) {
        PromptTurnOutcome::Failed { reason } => {
            assert!(!reason.contains("super_secret_tok_99"));
            assert!(reason.contains("[REDACTED]"));
        }
        other => panic!("expected redacted Failed for unknown stopReason, got {other:?}"),
    }
}
