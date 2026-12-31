//! Cross-crate Proof #2 & Proof #4 integration suite wiring the real `dispatch-server` Axum
//! router, `AuthService`, `WorkerService`, `ExecutionSupervisor`, all 3 first-class runtimes
//! (`Codex`, `CursorCloud`, `Antigravity`), and the real compiled `dispatch-mcp` stdio binary.

mod runtime_proof_helpers;

use std::sync::atomic::Ordering;
use std::time::Duration;

use dispatch_core::{
    ExecutionGuardrailStatus, ExecutionId, ExecutionOutcome, GitCommitSha, ProjectLimitExceeded,
    ProjectUsage, PullRequestRef, RepoIdentifier, RuntimeKind, TerminalOutcome, TicketId,
};
use dispatch_server::runtime::{
    AntigravityAdapter, AntigravityAdapterConfig, ExecutionRuntimeStore, ForceKillResult,
    McpBridgeConfig, MockProcessBehavior, ProcessProbeState, RuntimeAdapter, RuntimeSecret,
    RuntimeSessionStatus, RuntimeStopVerification, SupervisorError, SupervisorEvent,
};
use dispatch_server::worker::WorkerBackend;
use runtime_proof_helpers::{CrossCrateHarness, McpSubprocessClient};
use serde_json::{Value, json};

fn runtime_slug(runtime: RuntimeKind) -> &'static str {
    match runtime {
        RuntimeKind::Codex => "codex",
        RuntimeKind::CursorCloud => "cursor_cloud",
        RuntimeKind::Antigravity => "antigravity",
    }
}

async fn post_worker_progress(
    client: &reqwest::Client,
    server_url: &str,
    bearer_token: &str,
    ticket_id: &str,
    note: &str,
    elapsed_secs_delta: i64,
    idempotency_key: Option<&str>,
) -> Value {
    let mut body = json!({ "note": note, "elapsed_secs_delta": elapsed_secs_delta });
    if let Some(key) = idempotency_key {
        body["idempotency_key"] = Value::String(key.to_string());
    }
    let resp = client
        .post(format!(
            "{server_url}/api/v1/worker/tasks/{ticket_id}/progress"
        ))
        .bearer_auth(bearer_token)
        .json(&body)
        .send()
        .await
        .expect("POST /progress");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    resp.json::<Value>().await.expect("progress JSON")
}

// ---------------------------------------------------------------------------
// Proof #2: Cursor Cloud Bridge Injection + Real `dispatch-mcp` Subprocess E2E
// ---------------------------------------------------------------------------

#[tokio::test]
async fn proof2_cursor_cloud_bridge_and_real_dispatch_mcp_subprocess_e2e() {
    let harness = CrossCrateHarness::new(&[("ticket_cursor_p2", RuntimeKind::CursorCloud)]).await;
    let ticket_id = TicketId::new("ticket_cursor_p2").unwrap();
    let sub = harness.subtask("ticket_cursor_p2");
    let exec_id = ExecutionId::new("exec_cursor_p2").unwrap();

    // 1. Verify McpBridgeConfig never leaks bearer token in Debug, and CursorCloudAdapter
    //    fails closed on per-launch `mcp_bridge` rather than silently discarding credentials
    //    (since Cursor Cloud `/v0/agents` uses VM-side environment secrets + bootstrap script).
    let bridge = McpBridgeConfig::new(
        &harness.server_url,
        RuntimeSecret::new(&harness.token_cursor),
    );
    assert!(!format!("{bridge:?}").contains(&harness.token_cursor));
    assert!(format!("{bridge:?}").contains("[REDACTED]"));

    let rejected_bridge_req = harness
        .launch_req(
            ExecutionId::new("exec_cursor_p2_bridge_reject").unwrap(),
            ticket_id.clone(),
            RuntimeKind::CursorCloud,
            "Cursor /v0/agents must reject per-launch mcp_bridge",
        )
        .with_mcp_bridge(bridge);
    assert!(!format!("{rejected_bridge_req:?}").contains(&harness.token_cursor));
    let bridge_err = harness
        .supervisor
        .launch_execution(
            &sub,
            &harness.agent_cursor,
            &harness.roster,
            rejected_bridge_req,
        )
        .await
        .expect_err("CursorCloudAdapter must fail closed on per-launch mcp_bridge");
    assert!(
        matches!(
            bridge_err,
            SupervisorError::Runtime(dispatch_server::runtime::RuntimeError::InvalidRequest { .. })
        ),
        "expected InvalidRequest, got {bridge_err:?}"
    );

    // Confirm remote error echoing API key is strictly redacted before returning.
    *harness.cursor_state.echo_secret_on_error.lock().unwrap() =
        Some(harness.cursor_api_key.clone());
    let failed_req = harness.launch_req(
        ExecutionId::new("exec_cursor_p2_err").unwrap(),
        ticket_id.clone(),
        RuntimeKind::CursorCloud,
        "Trigger redacted error check",
    );
    let err_str = harness
        .supervisor
        .launch_execution(&sub, &harness.agent_cursor, &harness.roster, failed_req)
        .await
        .expect_err("expected mock 400 rejection")
        .to_string();
    assert!(!err_str.contains(&harness.cursor_api_key));
    *harness.cursor_state.echo_secret_on_error.lock().unwrap() = None;

    // 2. Launch Cursor Cloud execution via ExecutionSupervisor + CursorCloudAdapter (`/v0/agents`).
    let launch_req = harness.launch_req(
        exec_id.clone(),
        ticket_id.clone(),
        RuntimeKind::CursorCloud,
        "Verify Cursor Cloud MCP bridge end-to-end",
    );
    let receipt = harness
        .supervisor
        .launch_execution(&sub, &harness.agent_cursor, &harness.roster, launch_req)
        .await
        .expect("cursor cloud launch");
    assert!(!receipt.deduplicated);
    assert_eq!(harness.cursor_state.launch_count.load(Ordering::SeqCst), 1);

    // Verify real Cursor Cloud `/v0/agents` wire contract & Idempotency-Key header.
    let wire_body = harness
        .cursor_state
        .last_launch_body
        .lock()
        .await
        .clone()
        .expect("captured Cursor Cloud launch payload");
    assert_eq!(
        wire_body["prompt"]["text"],
        "Verify Cursor Cloud MCP bridge end-to-end"
    );
    assert_eq!(
        wire_body["source"]["repository"],
        "https://github.com/example-org/sample-repo"
    );
    assert!(wire_body["source"].get("ref").is_none());
    assert_eq!(wire_body["target"]["autoCreatePr"], Value::Bool(false));
    assert!(
        harness
            .cursor_state
            .last_idempotency_key
            .lock()
            .await
            .as_deref()
            .is_some_and(|k| !k.is_empty())
    );

    // 3. Spawn the REAL compiled `dispatch-mcp` stdio binary with tracing active on stderr
    //    using the exact Dispatch server URL & Cursor worker bearer token.
    let mut mcp = McpSubprocessClient::spawn(
        &harness.server_url,
        &harness.token_cursor,
        "debug,dispatch_mcp=trace",
    );

    let init = mcp.initialize().await;
    assert_eq!(init["result"]["serverInfo"]["name"], "dispatch-mcp");

    let tools_resp = mcp.list_tools().await;
    let tools = tools_resp["result"]["tools"].as_array().expect("tools");
    assert_eq!(tools.len(), 15);
    for tool in tools {
        assert_eq!(
            tool["inputSchema"]["additionalProperties"],
            Value::Bool(false)
        );
    }

    let status = mcp.call_tool("dispatch_status", json!({})).await;
    assert_eq!(status["bridge"]["service"], "dispatch-mcp");
    assert_eq!(status["worker"]["org_id"], harness.org_id.as_str());
    assert_eq!(status["worker"]["agent_id"], harness.agent_cursor.as_str());
    assert_eq!(status["server"]["service"], "dispatch-server");

    let ctx = mcp
        .call_tool(
            "dispatch_get_task_context",
            json!({ "ticket_id": ticket_id.as_str() }),
        )
        .await;
    assert_eq!(ctx["ticket"]["id"], ticket_id.as_str());
    assert_eq!(ctx["active_execution_id"], exec_id.as_str());
    assert_eq!(ctx["directives"]["should_stop"], false);

    // 4. dispatch_report_progress with idempotency_key replay (must not double-count active_secs).
    let prog_args = json!({
        "ticket_id": ticket_id.as_str(),
        "note": "Completed implementation pass",
        "elapsed_secs_delta": 45,
        "percent_complete": 60,
        "idempotency_key": "proof2-hb-001"
    });
    let prog1 = mcp
        .call_tool("dispatch_report_progress", prog_args.clone())
        .await;
    assert_eq!(prog1["project_usage"]["active_secs"], 45);
    assert_eq!(prog1["directives"]["should_stop"], false);
    let prog1_replay = mcp.call_tool("dispatch_report_progress", prog_args).await;
    assert_eq!(prog1_replay["project_usage"]["active_secs"], 45);

    // 5. dispatch_upload_artifact verifying mandatory server-side redaction.
    let synthetic_secret = "synthetic_proof2_bearer_secret_987654321";
    let artifact = mcp
        .call_tool(
            "dispatch_upload_artifact",
            json!({
                "ticket_id": ticket_id.as_str(),
                "category": "evidence",
                "file_name": "proof2-evidence.txt",
                "content_type": "text/plain",
                "body": format!("Authorization: Bearer {synthetic_secret}\nstatus=ok\n"),
                "label": "Proof #2 evidence"
            }),
        )
        .await;
    assert!(artifact["redaction_count"].as_u64().unwrap() >= 1);
    let stored = harness
        .artifacts
        .get_artifact(artifact["object_key"].as_str().unwrap(), None)
        .await
        .expect("read uploaded artifact");
    let stored_text = stored.as_utf8().expect("utf8 artifact");
    assert!(!stored_text.contains(synthetic_secret));
    assert!(stored_text.contains("[REDACTED]"));

    // 6. dispatch_report_pr verifying ReviewGate creation.
    let head_sha = GitCommitSha::parse("a".repeat(40)).unwrap();
    let pr = mcp
        .call_tool(
            "dispatch_report_pr",
            json!({
                "ticket_id": ticket_id.as_str(),
                "repository": "example-org/sample-repo",
                "pr_number": 42,
                "head_sha": head_sha.as_str(),
                "base_branch": "main",
                "pr_url": "https://github.com/example-org/sample-repo/pull/42"
            }),
        )
        .await;
    assert_eq!(pr["created"], true);
    assert_eq!(pr["head_generation"], 0);
    assert_eq!(pr["gate_status"], "blocked");
    let pr_ref = PullRequestRef::new(
        RepoIdentifier::parse("example-org/sample-repo").unwrap(),
        42,
    )
    .unwrap();
    let stored_gate = harness
        .worker_backend
        .get_review_gate(&harness.org_id, &pr_ref)
        .await
        .unwrap()
        .expect("ReviewGate must be persisted");
    assert_eq!(stored_gate.ticket_id.as_ref(), Some(&ticket_id));

    // 7. Trigger ExecutionSupervisor::stop_ticket while active -> very next dispatch_report_progress
    //    immediately surfaces `should_stop: true` / `stop_scope: "ticket"`.
    let stop_outcome = harness
        .supervisor
        .stop_ticket(&harness.org_id, &ticket_id, "operator stop during proof2")
        .await
        .expect("stop_ticket");
    assert_eq!(stop_outcome.confirmed_cancelled, vec![exec_id]);
    assert!(!harness.supervisor.is_ticket_locked(&ticket_id).await);

    let after_stop = mcp
        .call_tool(
            "dispatch_report_progress",
            json!({
                "ticket_id": ticket_id.as_str(),
                "note": "Polling directives after operator stop",
                "elapsed_secs_delta": 5,
                "idempotency_key": "proof2-hb-after-stop"
            }),
        )
        .await;
    assert_eq!(after_stop["directives"]["should_stop"], true);
    assert_eq!(after_stop["directives"]["stop_scope"], "ticket");
    assert!(
        after_stop["directives"]["stop_controls"]
            .as_array()
            .is_some_and(|ctrls| !ctrls.is_empty())
    );

    // 8. Clean EOF shutdown: exit 0, tracing on stderr, zero secret leak.
    let (exit_status, stderr) = mcp.shutdown().await;
    assert!(
        exit_status.success(),
        "dispatch-mcp must exit cleanly on EOF: {exit_status:?}, stderr={stderr}"
    );
    assert!(!stderr.trim().is_empty());
    assert!(!stderr.contains(&harness.token_cursor));
}

// ---------------------------------------------------------------------------
// Proof #4 Matrix Part A: 3-Runtime Isolation, Idempotency, Reattach, & Child Smoke
// ---------------------------------------------------------------------------

#[tokio::test]
async fn proof4_three_runtime_isolation_idempotency_reattach_and_antigravity_process_smoke() {
    let harness = CrossCrateHarness::new(&[
        ("ticket_m_codex", RuntimeKind::Codex),
        ("ticket_m_cursor", RuntimeKind::CursorCloud),
        ("ticket_m_agy", RuntimeKind::Antigravity),
    ])
    .await;
    let http = reqwest::Client::new();

    let matrix = [
        ("ticket_m_codex", "exec_m_codex", RuntimeKind::Codex),
        ("ticket_m_cursor", "exec_m_cursor", RuntimeKind::CursorCloud),
        ("ticket_m_agy", "exec_m_agy", RuntimeKind::Antigravity),
    ];

    let mut handles = Vec::new();
    let mut cumulative_worker_secs = 0_i64;

    for (ticket_str, exec_str, runtime) in matrix {
        let sub = harness.subtask(ticket_str);
        let exec_id = ExecutionId::new(exec_str).unwrap();
        let agent_id = harness.agent_for(runtime).clone();
        let req = harness.launch_req(
            exec_id.clone(),
            sub.ticket_id().clone(),
            runtime,
            format!("Run {runtime:?} task"),
        );

        // 1. Per-ticket session isolation & durable ownership (ExecutionLocks + RuntimeSession).
        let receipt = harness
            .supervisor
            .launch_execution(&sub, &agent_id, &harness.roster, req.clone())
            .await
            .unwrap();
        assert!(!receipt.deduplicated);
        assert!(harness.supervisor.is_ticket_locked(sub.ticket_id()).await);
        assert!(harness.supervisor.is_agent_locked(&agent_id).await);
        let persisted = harness
            .runtime_store
            .get_runtime_session(&exec_id)
            .await
            .unwrap()
            .expect("persisted runtime session");
        assert_eq!(persisted.handle.session_id, receipt.handle.session_id);
        assert_eq!(persisted.handle.runtime_kind, runtime);

        // Conflicting second execution on same ticket fails closed while active.
        let conflict = harness.launch_req(
            ExecutionId::new(format!("{exec_str}_conflict")).unwrap(),
            sub.ticket_id().clone(),
            runtime,
            "Conflicting launch",
        );
        assert!(
            harness
                .supervisor
                .launch_execution(&sub, &agent_id, &harness.roster, conflict)
                .await
                .is_err()
        );

        // 2. Duplicate-delivery idempotency (launch key + heartbeat + worker progress).
        let dup = harness
            .supervisor
            .launch_execution(&sub, &agent_id, &harness.roster, req)
            .await
            .unwrap();
        assert!(dup.deduplicated);
        assert_eq!(dup.handle.session_id, receipt.handle.session_id);

        let hb_key = format!("hb-{exec_str}-1");
        assert!(
            harness
                .supervisor
                .record_heartbeat(&exec_id, Some(&hb_key))
                .await
                .unwrap()
        );
        assert!(
            !harness
                .supervisor
                .record_heartbeat(&exec_id, Some(&hb_key))
                .await
                .unwrap()
        );

        let p1 = post_worker_progress(
            &http,
            &harness.server_url,
            harness.token_for(runtime),
            ticket_str,
            "Initial worker heartbeat",
            30,
            Some(&hb_key),
        )
        .await;
        cumulative_worker_secs += 30;
        assert_eq!(p1["project_usage"]["active_secs"], cumulative_worker_secs);
        let p1_replay = post_worker_progress(
            &http,
            &harness.server_url,
            harness.token_for(runtime),
            ticket_str,
            "Initial worker heartbeat",
            30,
            Some(&hb_key),
        )
        .await;
        assert_eq!(
            p1_replay["project_usage"]["active_secs"],
            cumulative_worker_secs
        );

        handles.push((exec_id, receipt.handle));
    }

    assert_eq!(harness.codex_state.launch_count.load(Ordering::SeqCst), 1);
    assert_eq!(harness.cursor_state.launch_count.load(Ordering::SeqCst), 1);
    assert_eq!(harness.agy_transport.launched_specs().len(), 1);

    // 3. Disconnect/reconnect recovery across ALL 3 runtimes without spurious cancellation.
    harness
        .codex_state
        .force_drop_next_status
        .store(true, Ordering::SeqCst);
    harness
        .cursor_state
        .fail_status_with_503
        .store(true, Ordering::SeqCst);
    harness.agy_transport.set_process_state(
        &handles[2].1.session_id,
        ProcessProbeState::Disconnected {
            reason: "pipe interrupted".to_string(),
        },
    );

    for (exec_id, _) in &handles {
        assert!(matches!(
            harness.supervisor.poll_execution(exec_id).await.unwrap(),
            RuntimeSessionStatus::Disconnected { .. }
        ));
        assert!(harness.supervisor.is_session_disconnected(exec_id).await);
        assert_eq!(
            harness
                .supervisor
                .execution_record(exec_id)
                .await
                .unwrap()
                .outcome(),
            ExecutionOutcome::Running
        );
    }

    harness
        .cursor_state
        .fail_status_with_503
        .store(false, Ordering::SeqCst);
    harness
        .agy_transport
        .set_process_state(&handles[2].1.session_id, ProcessProbeState::Running);

    for (exec_id, _) in &handles {
        assert_eq!(
            harness
                .supervisor
                .reattach_execution(exec_id)
                .await
                .unwrap(),
            RuntimeSessionStatus::Running
        );
        assert!(!harness.supervisor.is_session_disconnected(exec_id).await);
    }

    // 4. Real child-process smoke for Antigravity (`StdAcpProcessTransport`) speaking real ACP
    //    JSON-RPC 2.0 (`initialize` -> `session/new` -> `session/prompt` -> `session/cancel`).
    let state_dir = tempfile::tempdir().expect("temp state dir");
    let acp_smoke_script = "read -r _ && printf '{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"protocolVersion\":1}}\\n'; \
         read -r _ && printf '{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{\"sessionId\":\"acp-smoke-sess-1\"}}\\n'; \
         sleep 30";
    let std_adapter = AntigravityAdapter::with_std_process(AntigravityAdapterConfig {
        binary: "/bin/sh".to_string(),
        base_args: vec!["-c".to_string(), acp_smoke_script.to_string()],
        cancel_grace_period: Duration::from_millis(150),
        cancel_poll_interval: Duration::from_millis(25),
        state_dir: Some(state_dir.path().to_path_buf()),
        ..AntigravityAdapterConfig::default()
    })
    .expect("std antigravity adapter");
    let real_req = harness.launch_req(
        ExecutionId::new("exec_agy_std_smoke").unwrap(),
        TicketId::new("ticket_agy_std_smoke").unwrap(),
        RuntimeKind::Antigravity,
        "Smoke real OS child process lifecycle",
    );
    let real_receipt = std_adapter.launch(real_req).await.expect("spawn child");
    let poll_res = std_adapter.poll_status(&real_receipt.handle).await;
    // Always terminate the real OS child process even if `poll_status` fails.
    let stop_res = std_adapter.cancel(&real_receipt.handle, "smoke stop").await;
    assert_eq!(
        poll_res.expect("poll spawned child"),
        RuntimeSessionStatus::Running
    );
    let stop_ver = stop_res.expect("cancel child");
    assert!(stop_ver.is_confirmed_stopped());
    assert!(
        std_adapter
            .active_execution_for_agent(&harness.agent_antigravity)
            .await
            .is_none()
    );
}

// ---------------------------------------------------------------------------
// Proof #4 Matrix Part B: Guardrails (10m Stall, 45m Checkpoint w/ Final Attempt,
// 90m Hard Ceiling, and Project Caps 4h / 15 / 3) Across All 3 Runtimes
// ---------------------------------------------------------------------------

#[tokio::test]
async fn proof4_three_runtime_guardrails_and_project_caps() {
    for runtime in [
        RuntimeKind::Codex,
        RuntimeKind::CursorCloud,
        RuntimeKind::Antigravity,
    ] {
        let slug = runtime_slug(runtime);
        let stall_ticket = format!("ticket_stall_{slug}");
        let long_ticket = format!("ticket_long_{slug}");
        let cap_ticket = format!("ticket_cap_{slug}");
        let harness = CrossCrateHarness::new(&[
            (&stall_ticket, runtime),
            (&long_ticket, runtime),
            (&cap_ticket, runtime),
        ])
        .await;
        let agent = harness.agent_for(runtime).clone();

        // A. 10m (600s) stall cancel.
        let sub_stall = harness.subtask(&stall_ticket);
        let exec_stall = ExecutionId::new(format!("exec_stall_{slug}")).unwrap();
        let req_stall = harness.launch_req(
            exec_stall.clone(),
            sub_stall.ticket_id().clone(),
            runtime,
            "Stall test run",
        );
        harness
            .supervisor
            .launch_execution(&sub_stall, &agent, &harness.roster, req_stall)
            .await
            .unwrap();
        harness.clock.advance(Duration::from_secs(300));
        assert_eq!(
            harness
                .supervisor
                .poll_execution(&exec_stall)
                .await
                .unwrap(),
            RuntimeSessionStatus::Running
        );
        assert_eq!(
            harness
                .supervisor
                .tick_execution(&exec_stall)
                .await
                .unwrap(),
            ExecutionGuardrailStatus::Healthy
        );
        harness.clock.advance(Duration::from_secs(300));
        assert_eq!(
            harness
                .supervisor
                .tick_execution(&exec_stall)
                .await
                .unwrap(),
            ExecutionGuardrailStatus::Stalled
        );
        assert_eq!(
            harness
                .supervisor
                .execution_record(&exec_stall)
                .await
                .unwrap()
                .outcome(),
            ExecutionOutcome::Cancelled
        );
        assert!(!harness.supervisor.is_agent_locked(&agent).await);

        // B. 45m soft checkpoint + auto-continue ON FINAL ALLOWED ATTEMPT (`attempts == 15/15`)
        //    followed by 90m hard ceiling cancel.
        harness.supervisor.clear_events().await;
        harness.runtime_store.seed_project_usage(
            harness.org_id.clone(),
            harness.project_id.clone(),
            ProjectUsage {
                active_secs: 0,
                attempts: 14,
                review_rounds: 0,
            },
        );
        let sub_long = harness.subtask(&long_ticket);
        let exec_long = ExecutionId::new(format!("exec_long_{slug}")).unwrap();
        let req_long = harness.launch_req(
            exec_long.clone(),
            sub_long.ticket_id().clone(),
            runtime,
            "Long run on attempt 15/15",
        );
        harness
            .supervisor
            .launch_execution(&sub_long, &agent, &harness.roster, req_long)
            .await
            .unwrap();
        assert_eq!(
            harness
                .runtime_store
                .project_usage_snapshot(&harness.org_id, &harness.project_id)
                .unwrap()
                .attempts,
            15
        );

        for step in 1..=9 {
            harness.clock.advance(Duration::from_secs(300));
            harness
                .supervisor
                .record_heartbeat(&exec_long, Some(&format!("hb-{step}")))
                .await
                .unwrap();
            let st = harness.supervisor.tick_execution(&exec_long).await.unwrap();
            assert_eq!(
                st,
                if step < 9 {
                    ExecutionGuardrailStatus::Healthy
                } else {
                    ExecutionGuardrailStatus::SoftCheckpointReached
                }
            );
        }
        assert_eq!(
            harness
                .supervisor
                .execution_record(&exec_long)
                .await
                .unwrap()
                .outcome(),
            ExecutionOutcome::Running,
            "{runtime:?}: final allowed attempt (15/15) must auto-continue at 45m checkpoint"
        );
        assert!(harness.supervisor.events().await.iter().any(|ev| matches!(
            ev,
            SupervisorEvent::CheckpointYielded {
                execution_id,
                active_secs: 2700,
                continued: true,
                ..
            } if execution_id == &exec_long
        )));

        for step in 10..=18 {
            harness.clock.advance(Duration::from_secs(300));
            harness
                .supervisor
                .record_heartbeat(&exec_long, Some(&format!("hb-{step}")))
                .await
                .unwrap();
            let st = harness.supervisor.tick_execution(&exec_long).await.unwrap();
            assert_eq!(
                st,
                if step < 18 {
                    ExecutionGuardrailStatus::Healthy
                } else {
                    ExecutionGuardrailStatus::HardCeilingReached
                }
            );
        }
        assert_eq!(
            harness
                .supervisor
                .execution_record(&exec_long)
                .await
                .unwrap()
                .outcome(),
            ExecutionOutcome::Cancelled
        );
        assert!(harness.supervisor.events().await.iter().any(|ev| matches!(
            ev,
            SupervisorEvent::HardCeilingReached {
                execution_id,
                active_secs: 5400,
                verification: RuntimeStopVerification::ConfirmedStopped { .. }
            } if execution_id == &exec_long
        )));

        // C. Project caps (4h active = 14400s / 15 attempts / 3 review rounds) fail closed.
        let sub_cap = harness.subtask(&cap_ticket);
        for (idx, (usage, expected)) in [
            (
                ProjectUsage {
                    active_secs: 14_400,
                    attempts: 1,
                    review_rounds: 0,
                },
                ProjectLimitExceeded::MaxActiveSecs,
            ),
            (
                ProjectUsage {
                    active_secs: 600,
                    attempts: 15,
                    review_rounds: 0,
                },
                ProjectLimitExceeded::MaxAttempts,
            ),
            (
                ProjectUsage {
                    active_secs: 600,
                    attempts: 3,
                    review_rounds: 3,
                },
                ProjectLimitExceeded::MaxReviewRounds,
            ),
        ]
        .into_iter()
        .enumerate()
        {
            harness.runtime_store.seed_project_usage(
                harness.org_id.clone(),
                harness.project_id.clone(),
                usage,
            );
            let req = harness.launch_req(
                ExecutionId::new(format!("exec_cap_{slug}_{idx}")).unwrap(),
                sub_cap.ticket_id().clone(),
                runtime,
                "Should fail project cap",
            );
            let err = harness
                .supervisor
                .launch_execution(&sub_cap, &agent, &harness.roster, req)
                .await
                .expect_err("must fail project guardrail cap");
            assert!(
                matches!(err, SupervisorError::ProjectBudgetExhausted { ref reasons, .. } if reasons.contains(&expected))
            );
            assert!(
                !harness
                    .supervisor
                    .is_ticket_locked(sub_cap.ticket_id())
                    .await
            );
            assert!(!harness.supervisor.is_agent_locked(&agent).await);
        }
    }
}

// ---------------------------------------------------------------------------
// Proof #4 Matrix Part C: Honest Stop Ticket & Stop Project, UnknownHold Retention,
// Worker POST /progress Directive Observation, and reconcile_unknown_holds()
// ---------------------------------------------------------------------------

#[tokio::test]
async fn proof4_honest_stop_ticket_stop_project_unknown_hold_reconcile_and_worker_directives() {
    let harness = CrossCrateHarness::new(&[
        ("ticket_confirmed_stop_agy", RuntimeKind::Antigravity),
        ("ticket_stop_codex", RuntimeKind::Codex),
        ("ticket_stop_cursor", RuntimeKind::CursorCloud),
        ("ticket_stop_agy", RuntimeKind::Antigravity),
    ])
    .await;
    let http = reqwest::Client::new();

    // 1. Confirmed Stop Ticket on Antigravity: releases locks immediately & worker POST /progress
    //    immediately observes `should_stop: true` (`stop_scope: "ticket"`).
    let confirmed_agy_ticket = TicketId::new("ticket_confirmed_stop_agy").unwrap();
    let exec_confirmed_agy = ExecutionId::new("exec_confirmed_stop_agy").unwrap();
    let req_confirmed = harness.launch_req(
        exec_confirmed_agy.clone(),
        confirmed_agy_ticket.clone(),
        RuntimeKind::Antigravity,
        "Confirmed stop ticket run",
    );
    harness
        .supervisor
        .launch_execution(
            &harness.subtask("ticket_confirmed_stop_agy"),
            &harness.agent_antigravity,
            &harness.roster,
            req_confirmed,
        )
        .await
        .unwrap();

    let stop_agy = harness
        .supervisor
        .stop_ticket(
            &harness.org_id,
            &confirmed_agy_ticket,
            "stop antigravity ticket",
        )
        .await
        .unwrap();
    assert_eq!(stop_agy.confirmed_cancelled, vec![exec_confirmed_agy]);
    assert!(stop_agy.entered_unknown_hold.is_empty());
    assert!(
        !harness
            .supervisor
            .is_ticket_locked(&confirmed_agy_ticket)
            .await
    );
    assert!(
        !harness
            .supervisor
            .is_agent_locked(&harness.agent_antigravity)
            .await
    );

    let agy_confirmed_prog = post_worker_progress(
        &http,
        &harness.server_url,
        &harness.token_antigravity,
        "ticket_confirmed_stop_agy",
        "Checking stop directive",
        5,
        Some("stop-agy-confirmed-hb"),
    )
    .await;
    assert_eq!(agy_confirmed_prog["directives"]["should_stop"], true);
    assert_eq!(agy_confirmed_prog["directives"]["stop_scope"], "ticket");

    // 2. Launch active runs across ALL 3 runtimes (Codex, CursorCloud, Antigravity), inject
    //    unconfirmed stop/probe failures on all 3, and verify Stop Project places ALL 3 in
    //    `UnknownHold` retaining every ticket & agent lock until `reconcile_unknown_holds()`.
    let exec_codex = ExecutionId::new("exec_stop_codex").unwrap();
    let exec_cursor = ExecutionId::new("exec_stop_cursor").unwrap();
    let exec_agy = ExecutionId::new("exec_stop_agy").unwrap();

    let mut agy_session_id = String::new();
    for (ticket_str, exec_id, runtime) in [
        ("ticket_stop_codex", &exec_codex, RuntimeKind::Codex),
        ("ticket_stop_cursor", &exec_cursor, RuntimeKind::CursorCloud),
        ("ticket_stop_agy", &exec_agy, RuntimeKind::Antigravity),
    ] {
        let sub = harness.subtask(ticket_str);
        let agent = harness.agent_for(runtime).clone();
        let req = harness.launch_req(
            exec_id.clone(),
            sub.ticket_id().clone(),
            runtime,
            format!("Active run for {runtime:?}"),
        );
        let receipt = harness
            .supervisor
            .launch_execution(&sub, &agent, &harness.roster, req)
            .await
            .unwrap();
        if runtime == RuntimeKind::Antigravity {
            agy_session_id = receipt.handle.session_id;
        }
    }
    assert!(!agy_session_id.is_empty());

    // Partition all 3 runtimes so cancellation cannot be honestly confirmed:
    harness
        .codex_state
        .cancel_returns_unknown
        .store(true, Ordering::SeqCst);
    harness
        .cursor_state
        .fail_stop_with_503
        .store(true, Ordering::SeqCst);
    harness
        .cursor_state
        .fail_status_with_503
        .store(true, Ordering::SeqCst);
    harness.agy_transport.set_process_behavior(
        &agy_session_id,
        MockProcessBehavior {
            state: ProcessProbeState::Running,
            exits_gracefully_on_cancel: false,
            force_kill_result: ForceKillResult::Unknown {
                reason: "mock process probe lost during force kill".to_string(),
            },
            fail_probe_with: Some("mock host process probe unavailable".to_string()),
            reattach_state: None,
        },
    );

    let stop_project = harness
        .supervisor
        .stop_project(
            &harness.org_id,
            &harness.project_id,
            "operator stop project",
        )
        .await
        .unwrap();
    assert!(stop_project.confirmed_cancelled.is_empty());
    assert_eq!(stop_project.entered_unknown_hold.len(), 3);
    for exec_id in [&exec_codex, &exec_cursor, &exec_agy] {
        assert!(
            stop_project.entered_unknown_hold.contains(exec_id),
            "expected {exec_id} in entered_unknown_hold: {:?}",
            stop_project.entered_unknown_hold
        );
        assert_eq!(
            harness
                .supervisor
                .execution_record(exec_id)
                .await
                .unwrap()
                .outcome(),
            ExecutionOutcome::UnknownHold
        );
    }

    let codex_ticket = TicketId::new("ticket_stop_codex").unwrap();
    let cursor_ticket = TicketId::new("ticket_stop_cursor").unwrap();
    let agy_ticket = TicketId::new("ticket_stop_agy").unwrap();
    for (ticket_id, runtime) in [
        (&codex_ticket, RuntimeKind::Codex),
        (&cursor_ticket, RuntimeKind::CursorCloud),
        (&agy_ticket, RuntimeKind::Antigravity),
    ] {
        assert!(harness.supervisor.is_ticket_locked(ticket_id).await);
        assert!(
            harness
                .supervisor
                .is_agent_locked(harness.agent_for(runtime))
                .await
        );
    }

    // All 3 workers IMMEDIATELY observe Stop Project / UnknownHold on POST /progress.
    for (ticket_str, runtime, hb_key) in [
        ("ticket_stop_codex", RuntimeKind::Codex, "hold-codex-hb"),
        (
            "ticket_stop_cursor",
            RuntimeKind::CursorCloud,
            "hold-cursor-hb",
        ),
        ("ticket_stop_agy", RuntimeKind::Antigravity, "hold-agy-hb"),
    ] {
        let prog = post_worker_progress(
            &http,
            &harness.server_url,
            harness.token_for(runtime),
            ticket_str,
            "Checking hold directive",
            5,
            Some(hb_key),
        )
        .await;
        assert_eq!(prog["directives"]["should_stop"], true);
        assert_eq!(prog["directives"]["stop_scope"], "project");
        assert!(
            prog["directives"]["hold_reason"]
                .as_str()
                .is_some_and(|r| !r.is_empty()),
            "expected non-empty hold_reason for {runtime:?}: {prog}"
        );
    }

    // 3. While all 3 runtimes remain unconfirmable, reconcile_unknown_holds() retains all locks.
    let rec1 = harness.supervisor.reconcile_unknown_holds().await.unwrap();
    assert!(rec1.reconciled.is_empty());
    assert_eq!(rec1.still_held.len(), 3);
    for exec_id in [&exec_codex, &exec_cursor, &exec_agy] {
        assert!(rec1.still_held.contains(exec_id));
    }
    for (ticket_id, runtime) in [
        (&codex_ticket, RuntimeKind::Codex),
        (&cursor_ticket, RuntimeKind::CursorCloud),
        (&agy_ticket, RuntimeKind::Antigravity),
    ] {
        assert!(harness.supervisor.is_ticket_locked(ticket_id).await);
        assert!(
            harness
                .supervisor
                .is_agent_locked(harness.agent_for(runtime))
                .await
        );
    }

    // 4. Heal all 3 runtimes -> reconcile_unknown_holds() confirms cancellation & releases locks.
    harness
        .codex_state
        .cancel_returns_unknown
        .store(false, Ordering::SeqCst);
    harness
        .cursor_state
        .fail_status_with_503
        .store(false, Ordering::SeqCst);
    harness
        .cursor_state
        .fail_stop_with_503
        .store(false, Ordering::SeqCst);
    harness
        .agy_transport
        .set_process_behavior(&agy_session_id, MockProcessBehavior::default());

    let rec2 = harness.supervisor.reconcile_unknown_holds().await.unwrap();
    assert!(rec2.still_held.is_empty());
    assert_eq!(rec2.reconciled.len(), 3);
    for exec_id in [&exec_codex, &exec_cursor, &exec_agy] {
        assert!(
            rec2.reconciled
                .contains(&(exec_id.clone(), TerminalOutcome::Cancelled)),
            "expected {exec_id} reconciled as Cancelled: {:?}",
            rec2.reconciled
        );
        assert_eq!(
            harness
                .runtime_store
                .get_execution(exec_id)
                .unwrap()
                .outcome(),
            ExecutionOutcome::Cancelled
        );
    }
    for (ticket_id, runtime) in [
        (&codex_ticket, RuntimeKind::Codex),
        (&cursor_ticket, RuntimeKind::CursorCloud),
        (&agy_ticket, RuntimeKind::Antigravity),
    ] {
        assert!(!harness.supervisor.is_ticket_locked(ticket_id).await);
        assert!(
            !harness
                .supervisor
                .is_agent_locked(harness.agent_for(runtime))
                .await
        );
    }

    // 5. Confirmed Stop Project across all 3 healthy runtimes releases all locks immediately.
    let clean_harness = CrossCrateHarness::new(&[
        ("ticket_clean_project_codex", RuntimeKind::Codex),
        ("ticket_clean_project_cursor", RuntimeKind::CursorCloud),
        ("ticket_clean_project_agy", RuntimeKind::Antigravity),
    ])
    .await;
    let clean_exec_codex = ExecutionId::new("exec_clean_project_codex").unwrap();
    let clean_exec_cursor = ExecutionId::new("exec_clean_project_cursor").unwrap();
    let clean_exec_agy = ExecutionId::new("exec_clean_project_agy").unwrap();
    for (ticket_str, exec_id, runtime) in [
        (
            "ticket_clean_project_codex",
            &clean_exec_codex,
            RuntimeKind::Codex,
        ),
        (
            "ticket_clean_project_cursor",
            &clean_exec_cursor,
            RuntimeKind::CursorCloud,
        ),
        (
            "ticket_clean_project_agy",
            &clean_exec_agy,
            RuntimeKind::Antigravity,
        ),
    ] {
        let sub = clean_harness.subtask(ticket_str);
        let agent = clean_harness.agent_for(runtime).clone();
        let req = clean_harness.launch_req(
            exec_id.clone(),
            sub.ticket_id().clone(),
            runtime,
            format!("Healthy run for {runtime:?}"),
        );
        clean_harness
            .supervisor
            .launch_execution(&sub, &agent, &clean_harness.roster, req)
            .await
            .unwrap();
    }

    let clean_stop = clean_harness
        .supervisor
        .stop_project(
            &clean_harness.org_id,
            &clean_harness.project_id,
            "operator clean stop project",
        )
        .await
        .unwrap();
    assert!(clean_stop.entered_unknown_hold.is_empty());
    assert_eq!(clean_stop.confirmed_cancelled.len(), 3);
    for (ticket_str, exec_id, runtime) in [
        (
            "ticket_clean_project_codex",
            &clean_exec_codex,
            RuntimeKind::Codex,
        ),
        (
            "ticket_clean_project_cursor",
            &clean_exec_cursor,
            RuntimeKind::CursorCloud,
        ),
        (
            "ticket_clean_project_agy",
            &clean_exec_agy,
            RuntimeKind::Antigravity,
        ),
    ] {
        assert!(clean_stop.confirmed_cancelled.contains(exec_id));
        let tid = TicketId::new(ticket_str).unwrap();
        assert!(!clean_harness.supervisor.is_ticket_locked(&tid).await);
        assert!(
            !clean_harness
                .supervisor
                .is_agent_locked(clean_harness.agent_for(runtime))
                .await
        );
        let prog = post_worker_progress(
            &http,
            &clean_harness.server_url,
            clean_harness.token_for(runtime),
            ticket_str,
            "Checking clean stop project directive",
            5,
            Some(&format!("clean-project-{ticket_str}")),
        )
        .await;
        assert_eq!(prog["directives"]["should_stop"], true);
        assert_eq!(prog["directives"]["stop_scope"], "project");
    }
}
