//! `local-mcp` proof mode: ephemeral loopback `dispatch-server` + real `dispatch-mcp` stdio E2E.

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use anyhow::{Context, bail};
use chrono::Utc;
use dispatch_core::{
    ActionType, Agent, AgentId, ExecutionId, ExecutionOutcome, ExecutionRecord, GitCommitSha,
    GoalId, GoalScope, GoalUsage, OrgId, Organization, PolicyScope, ProjectId, ProjectPolicy,
    RepoIdentifier, RuntimeKind, ServerConfig, StopControl, StopScope, SubtaskScope,
    TargetEnvironment, Team, TeamId, TicketId, TicketKind, TicketStage, TicketWorkflow,
};
use dispatch_server::db::{GoalRecord, GoalStatus, TicketRecord};
use dispatch_server::storage::ArtifactStore;
use dispatch_server::worker::InMemoryWorkerBackend;
use dispatch_server::{AppState, build_router};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use zeroize::Zeroizing;

use super::{
    CliArgs, ProofMode, ProofReport, finalize_report, redact_all_secrets, step_err, step_ok,
};

struct StdioMcpDriver {
    child: Option<Child>,
    stdin: Arc<StdMutex<Option<ChildStdin>>>,
    stdout: Arc<StdMutex<BufReader<ChildStdout>>>,
    stderr_buf: Arc<StdMutex<String>>,
    stderr_thread: Option<std::thread::JoinHandle<()>>,
    next_id: u64,
    timeout: Duration,
}

impl StdioMcpDriver {
    fn spawn(
        bin: &Path,
        server_url: &str,
        worker_token: &str,
        timeout: Duration,
    ) -> anyhow::Result<Self> {
        let mut child = Command::new(bin)
            .env_clear()
            .env("PATH", std::env::var("PATH").unwrap_or_default())
            .env("DISPATCH_SERVER_URL", server_url)
            .env("DISPATCH_WORKER_TOKEN", worker_token)
            .env("RUST_LOG", "info,dispatch_mcp=debug")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .with_context(|| format!("failed to spawn dispatch-mcp binary at {}", bin.display()))?;

        let stdin = child.stdin.take().context("missing child stdin")?;
        let stdout = child.stdout.take().context("missing child stdout")?;
        let mut stderr = child.stderr.take().context("missing child stderr")?;
        let stderr_buf = Arc::new(StdMutex::new(String::new()));
        let bg_buf = Arc::clone(&stderr_buf);
        let stderr_thread = std::thread::spawn(move || {
            let mut raw = Vec::new();
            let _ = stderr.read_to_end(&mut raw);
            bg_buf
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push_str(&String::from_utf8_lossy(&raw));
        });

        Ok(Self {
            child: Some(child),
            stdin: Arc::new(StdMutex::new(Some(stdin))),
            stdout: Arc::new(StdMutex::new(BufReader::new(stdout))),
            stderr_buf,
            stderr_thread: Some(stderr_thread),
            next_id: 1,
            timeout,
        })
    }

    async fn write_frame(&self, frame: &Value) -> anyhow::Result<()> {
        let encoded = format!("{}\n", serde_json::to_string(frame)?);
        let stdin = Arc::clone(&self.stdin);
        tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
            let mut guard = stdin.lock().unwrap_or_else(|e| e.into_inner());
            let writer = guard
                .as_mut()
                .context("dispatch-mcp stdin already closed")?;
            writer.write_all(encoded.as_bytes())?;
            writer.flush()?;
            Ok(())
        })
        .await
        .context("stdin writer panicked")?
    }

    async fn read_frame(&self) -> anyhow::Result<Value> {
        let stdout = Arc::clone(&self.stdout);
        let line = tokio::time::timeout(
            self.timeout,
            tokio::task::spawn_blocking(move || -> anyhow::Result<String> {
                let mut reader = stdout.lock().unwrap_or_else(|e| e.into_inner());
                let mut buf = String::new();
                let n = reader.read_line(&mut buf)?;
                if n == 0 {
                    bail!("unexpected EOF from dispatch-mcp stdout");
                }
                Ok(buf)
            }),
        )
        .await
        .context("timed out waiting for dispatch-mcp stdout JSON-RPC frame")?
        .context("stdout reader panicked")??;

        let parsed: Value = serde_json::from_str(&line)
            .with_context(|| "dispatch-mcp stdout contained non-JSON-RPC output".to_string())?;
        if parsed.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
            bail!("stdout JSON frame missing jsonrpc=2.0");
        }
        Ok(parsed)
    }

    async fn request(&mut self, method: &str, params: Value) -> anyhow::Result<Value> {
        let id = self.next_id;
        self.next_id += 1;
        self.write_frame(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        }))
        .await?;
        let resp = self.read_frame().await?;
        if let Some(err) = resp.get("error") {
            bail!("MCP `{method}` returned JSON-RPC error: {err}");
        }
        Ok(resp)
    }

    async fn call_tool(&mut self, name: &str, arguments: Value) -> anyhow::Result<Value> {
        let resp = self
            .request(
                "tools/call",
                json!({ "name": name, "arguments": arguments }),
            )
            .await?;
        if resp["result"].get("isError").and_then(Value::as_bool) == Some(true) {
            bail!("MCP tool `{name}` returned isError=true");
        }
        let text = resp["result"]["content"][0]["text"]
            .as_str()
            .context("MCP tool response missing content[0].text")?;
        serde_json::from_str(text).context("MCP tool content text was not valid JSON")
    }

    async fn shutdown(mut self) -> anyhow::Result<(std::process::ExitStatus, String)> {
        let _ = self.stdin.lock().unwrap_or_else(|e| e.into_inner()).take();
        let mut child = self.child.take().context("child already reaped")?;
        let status = tokio::time::timeout(
            self.timeout,
            tokio::task::spawn_blocking(move || child.wait()),
        )
        .await
        .context("timed out waiting for dispatch-mcp EOF exit")?
        .context("wait task panicked")??;
        if let Some(handle) = self.stderr_thread.take() {
            let _ = handle.join();
        }
        let stderr = self
            .stderr_buf
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        Ok((status, stderr))
    }
}

impl Drop for StdioMcpDriver {
    fn drop(&mut self) {
        let _ = self.stdin.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        if let Some(handle) = self.stderr_thread.take() {
            let _ = handle.join();
        }
    }
}

fn resolve_mcp_binary(explicit: Option<&Path>) -> PathBuf {
    if let Some(path) = explicit {
        return path.to_path_buf();
    }
    if let Ok(exe) = std::env::current_exe()
        && let Some(dir) = exe.parent()
    {
        let sibling = dir.join("dispatch-mcp");
        if sibling.is_file() {
            return sibling;
        }
    }
    PathBuf::from("dispatch-mcp")
}

pub(super) async fn run_local_mcp(cli: &CliArgs) -> (ProofReport, Vec<Zeroizing<String>>) {
    let total_started = Instant::now();
    let mut steps = Vec::new();
    let mut secrets: Vec<Zeroizing<String>> = Vec::new();

    // 1. Provision ephemeral loopback dispatch-server + real worker bearer token.
    let prov_started = Instant::now();
    let provisioned = async {
        let mut env = HashMap::new();
        env.insert("OBJECT_STORE_BACKEND".into(), "memory".into());
        env.insert("OBJECT_STORE_PREFIX".into(), "runtime-proof".into());
        let config = ServerConfig::from_map(&env)?;
        let artifacts = Arc::new(ArtifactStore::from_config(&config.object_store)?);
        let backend = Arc::new(InMemoryWorkerBackend::new());

        let org_id = OrgId::new("org_proof")?;
        let team_id = TeamId::new("team_eng")?;
        let project_id = ProjectId::new("proj_proof")?;
        let goal_id = GoalId::new("goal_proof")?;
        let ticket_id = TicketId::new("ticket_proof")?;
        let worker_id = AgentId::new("agent_worker")?;
        let execution_id = ExecutionId::new("exec_proof")?;

        backend
            .seed_organization(Organization::new(
                org_id.clone(),
                "Example Org",
                "example-org",
            )?)
            .await?;
        backend
            .seed_team(Team::new(
                team_id.clone(),
                org_id.clone(),
                "Engineering",
                "ENG",
            )?)
            .await?;
        let perms = [
            ActionType::ReadRepo,
            ActionType::PushCode,
            ActionType::OpenPullRequest,
            ActionType::RunTests,
        ];
        backend
            .seed_agent(
                Agent::new(
                    worker_id.clone(),
                    org_id.clone(),
                    team_id,
                    "Proof Worker",
                    "engineer",
                    RuntimeKind::CursorCloud,
                )?
                .with_permissions(perms),
            )
            .await?;

        let repo = RepoIdentifier::parse("example-org/sample-repo")?;
        let scope = PolicyScope::new([repo], [TargetEnvironment::development()], perms)?;
        let policy = ProjectPolicy::new(org_id.clone(), project_id.clone(), scope.clone());
        let goal_scope = GoalScope::derive(goal_id.clone(), &policy, scope.clone())?;
        let sub_scope = SubtaskScope::derive(ticket_id.clone(), &goal_scope, scope)?;
        let now = Utc::now();

        backend.seed_project_policy(policy).await;
        backend
            .seed_goal(GoalRecord {
                id: goal_id.clone(),
                org_id: org_id.clone(),
                project_id: project_id.clone(),
                title: "Local MCP Proof".to_string(),
                description: "Verify stdio MCP bridge end-to-end".to_string(),
                status: GoalStatus::Active,
                usage: GoalUsage::default(),
                created_at: now,
                updated_at: now,
            })
            .await;
        backend.seed_goal_scope(goal_scope).await;
        backend.seed_subtask_scope(sub_scope).await;
        backend
            .seed_ticket(TicketRecord {
                id: ticket_id.clone(),
                org_id: org_id.clone(),
                project_id,
                goal_id: goal_id.clone(),
                parent_ticket_id: None,
                assigned_agent_id: Some(worker_id.clone()),
                linear_issue_id: None,
                title: "Verify MCP bridge".to_string(),
                description: "Local loopback proof task".to_string(),
                workflow: TicketWorkflow::new_with_kind(TicketStage::InProgress, TicketKind::Code)?,
                created_at: now,
                updated_at: now,
            })
            .await;
        backend
            .seed_execution(
                ExecutionRecord::from_persisted(
                    execution_id,
                    org_id.clone(),
                    goal_id,
                    ticket_id.clone(),
                    Vec::new(),
                    worker_id.clone(),
                    None,
                    ExecutionOutcome::Running,
                    None,
                    None,
                    None,
                )?,
                now,
            )
            .await;

        let state = AppState::new(config)
            .with_worker_backend(backend.clone())
            .with_artifact_store(artifacts.clone());
        let issued = state
            .auth
            .issue_worker_token(
                org_id.clone(),
                worker_id,
                Some("runtime-proof".into()),
                None,
            )
            .await?;
        let token = Zeroizing::new(issued.bearer_token.expose().to_string());

        let router = build_router(state)?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

        Ok::<_, anyhow::Error>((
            format!("http://{addr}"),
            org_id,
            ticket_id,
            token,
            backend,
            artifacts,
            task,
        ))
    }
    .await;

    let (server_url, org_id, ticket_id, worker_token, backend, artifacts, _server_task) =
        match provisioned {
            Ok(v) => {
                steps.push(step_ok(
                    "provision_loopback_server",
                    prov_started,
                    Some(json!({ "server_url": v.0 })),
                ));
                v
            }
            Err(err) => {
                steps.push(step_err(
                    "provision_loopback_server",
                    prov_started,
                    err.to_string(),
                ));
                return (
                    finalize_report(ProofMode::LocalMcp, total_started, steps, None),
                    secrets,
                );
            }
        };
    secrets.push(worker_token.clone());

    let mcp_bin = resolve_mcp_binary(cli.mcp_bin.as_deref());
    let spawn_started = Instant::now();
    let mut driver =
        match StdioMcpDriver::spawn(&mcp_bin, &server_url, worker_token.as_str(), cli.timeout) {
            Ok(d) => {
                steps.push(step_ok(
                    "spawn_dispatch_mcp",
                    spawn_started,
                    Some(json!({ "mcp_bin": mcp_bin.display().to_string() })),
                ));
                d
            }
            Err(err) => {
                steps.push(step_err(
                    "spawn_dispatch_mcp",
                    spawn_started,
                    redact_all_secrets(&err.to_string(), &secrets),
                ));
                return (
                    finalize_report(ProofMode::LocalMcp, total_started, steps, None),
                    secrets,
                );
            }
        };

    // 2. Initialize + tools/list
    let t = Instant::now();
    match async {
        let init = driver
            .request(
                "initialize",
                json!({
                    "protocolVersion": "2025-03-26",
                    "capabilities": {},
                    "clientInfo": { "name": "runtime-proof", "version": env!("CARGO_PKG_VERSION") }
                }),
            )
            .await?;
        driver
            .write_frame(&json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }))
            .await?;
        let listed = driver.request("tools/list", json!({})).await?;
        let tools = listed["result"]["tools"]
            .as_array()
            .context("tools/list missing tools array")?;
        if tools.len() != 8 {
            bail!("expected 8 MCP tools, got {}", tools.len());
        }
        Ok::<_, anyhow::Error>(json!({
            "server_name": init["result"]["serverInfo"]["name"],
            "tool_count": tools.len(),
        }))
    }
    .await
    {
        Ok(detail) => steps.push(step_ok("mcp_initialize_and_tools_list", t, Some(detail))),
        Err(err) => steps.push(step_err(
            "mcp_initialize_and_tools_list",
            t,
            redact_all_secrets(&err.to_string(), &secrets),
        )),
    }

    // 3. dispatch_status + dispatch_get_task_context
    let t = Instant::now();
    match async {
        let st = driver.call_tool("dispatch_status", json!({})).await?;
        let ctx = driver
            .call_tool(
                "dispatch_get_task_context",
                json!({ "ticket_id": ticket_id.as_str() }),
            )
            .await?;
        if ctx["directives"]["should_stop"] != Value::Bool(false) {
            bail!("expected should_stop=false before stop directive");
        }
        Ok::<_, anyhow::Error>(json!({
            "bridge_service": st["bridge"]["service"],
            "ticket_id": ctx["ticket"]["id"],
            "active_execution_id": ctx["active_execution_id"],
        }))
    }
    .await
    {
        Ok(detail) => steps.push(step_ok("mcp_status_and_task_context", t, Some(detail))),
        Err(err) => steps.push(step_err(
            "mcp_status_and_task_context",
            t,
            redact_all_secrets(&err.to_string(), &secrets),
        )),
    }

    // 4. dispatch_report_progress + idempotency replay
    let t = Instant::now();
    match async {
        let args = json!({
            "ticket_id": ticket_id.as_str(),
            "note": "Initial proof progress",
            "elapsed_secs_delta": 30,
            "percent_complete": 50,
            "idempotency_key": "local-mcp-hb-1"
        });
        let p1 = driver
            .call_tool("dispatch_report_progress", args.clone())
            .await?;
        let p2 = driver.call_tool("dispatch_report_progress", args).await?;
        if p1["goal_usage"]["active_secs"] != json!(30)
            || p2["goal_usage"]["active_secs"] != json!(30)
        {
            bail!("idempotency replay double-counted active_secs");
        }
        Ok::<_, anyhow::Error>(json!({ "active_secs": p2["goal_usage"]["active_secs"] }))
    }
    .await
    {
        Ok(detail) => steps.push(step_ok("mcp_progress_idempotency", t, Some(detail))),
        Err(err) => steps.push(step_err(
            "mcp_progress_idempotency",
            t,
            redact_all_secrets(&err.to_string(), &secrets),
        )),
    }

    // 5. dispatch_upload_artifact (verifies server-side redaction) + dispatch_report_pr
    let t = Instant::now();
    let synthetic_artifact_secret = Zeroizing::new("synthetic_local_mcp_secret_888777".to_string());
    secrets.push(synthetic_artifact_secret.clone());
    match async {
        let art = driver
            .call_tool(
                "dispatch_upload_artifact",
                json!({
                    "ticket_id": ticket_id.as_str(),
                    "category": "evidence",
                    "file_name": "local-proof.txt",
                    "content_type": "text/plain",
                    "body": format!("Authorization: Bearer {}\nok=true\n", synthetic_artifact_secret.as_str()),
                    "label": "Local proof evidence"
                }),
            )
            .await?;
        let obj_key = art["object_key"]
            .as_str()
            .context("artifact response missing object_key")?;
        let stored = artifacts.get_artifact(obj_key, None).await?;
        let body = stored.as_utf8()?;
        if body.contains(synthetic_artifact_secret.as_str()) {
            bail!("artifact readback leaked synthetic secret");
        }

        let sha = GitCommitSha::parse("b".repeat(40))?;
        let pr = driver
            .call_tool(
                "dispatch_report_pr",
                json!({
                    "ticket_id": ticket_id.as_str(),
                    "repository": "example-org/sample-repo",
                    "pr_number": 7,
                    "head_sha": sha.as_str(),
                    "base_branch": "main",
                    "pr_url": "https://github.com/example-org/sample-repo/pull/7"
                }),
            )
            .await?;
        if pr["created"] != Value::Bool(true) {
            bail!("expected new ReviewGate creation");
        }
        Ok::<_, anyhow::Error>(json!({
            "artifact_redaction_count": art["redaction_count"],
            "review_gate_status": pr["gate_status"],
        }))
    }
    .await
    {
        Ok(detail) => steps.push(step_ok("mcp_artifact_redaction_and_report_pr", t, Some(detail))),
        Err(err) => steps.push(step_err(
            "mcp_artifact_redaction_and_report_pr",
            t,
            redact_all_secrets(&err.to_string(), &secrets),
        )),
    }

    // 6. Live Stop Ticket directive check
    let t = Instant::now();
    match async {
        backend
            .set_ticket_stop(
                org_id,
                ticket_id.clone(),
                StopControl::new(StopScope::Ticket, "runtime-proof stop check")?,
            )
            .await?;
        let stopped = driver
            .call_tool(
                "dispatch_report_progress",
                json!({
                    "ticket_id": ticket_id.as_str(),
                    "note": "Post-stop check",
                    "elapsed_secs_delta": 5,
                    "idempotency_key": "local-mcp-hb-stop"
                }),
            )
            .await?;
        if stopped["directives"]["should_stop"] != Value::Bool(true)
            || stopped["directives"]["stop_scope"] != json!("ticket")
        {
            bail!("Stop Ticket directive did not surface immediately via MCP progress");
        }
        Ok::<_, anyhow::Error>(json!({
            "should_stop": stopped["directives"]["should_stop"],
            "stop_scope": stopped["directives"]["stop_scope"],
        }))
    }
    .await
    {
        Ok(detail) => steps.push(step_ok("mcp_stop_ticket_directive", t, Some(detail))),
        Err(err) => steps.push(step_err(
            "mcp_stop_ticket_directive",
            t,
            redact_all_secrets(&err.to_string(), &secrets),
        )),
    }

    // 7. Clean EOF shutdown + stderr leak check
    let t = Instant::now();
    match driver.shutdown().await {
        Ok((status, stderr)) => {
            if !status.success() {
                steps.push(step_err(
                    "mcp_eof_shutdown",
                    t,
                    format!("dispatch-mcp exited non-zero: {status}"),
                ));
            } else if stderr.contains(worker_token.as_str()) {
                steps.push(step_err(
                    "mcp_eof_shutdown",
                    t,
                    "dispatch-mcp stderr leaked worker token".to_string(),
                ));
            } else {
                steps.push(step_ok(
                    "mcp_eof_shutdown",
                    t,
                    Some(json!({ "exit_code": status.code(), "stderr_bytes": stderr.len() })),
                ));
            }
        }
        Err(err) => steps.push(step_err(
            "mcp_eof_shutdown",
            t,
            redact_all_secrets(&err.to_string(), &secrets),
        )),
    }

    (
        finalize_report(ProofMode::LocalMcp, total_started, steps, None),
        secrets,
    )
}
