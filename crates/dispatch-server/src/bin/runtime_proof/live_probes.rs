//! Opt-in live runtime probes (`agy-live`, `codex-live`, and `cursor-proof2`).

use std::fs;
use std::io::Read;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use anyhow::{Context, bail};
use dispatch_core::{
    AgentId, ExecutionId, GoalId, OrgId, RepoIdentifier, RuntimeKind, TerminalOutcome, TicketId,
};
use dispatch_server::auth::crypto::generate_public_id;
use dispatch_server::runtime::{
    AntigravityAdapter, AntigravityAdapterConfig, CodexAdapter, CodexAdapterConfig,
    CursorCloudAdapter, CursorCloudAdapterConfig, RuntimeAdapter, RuntimeLaunchRequest,
    RuntimeSecret, RuntimeSessionStatus, RuntimeStopVerification,
};
use serde_json::{Value, json};
use url::Url;
use zeroize::Zeroizing;

use super::{
    CliArgs, DEFAULT_CURSOR_API_URL, ProofMode, ProofReport, finalize_report, load_secret,
    non_empty_env, redact_all_secrets, step_err, step_ok, validate_http_url, validate_ws_url,
};

/// Explicit allowlist of non-secret environment variables forwarded when probing `agy --version`
/// after `Command::env_clear()`.
const SAFE_VERSION_PROBE_ENV_ALLOWLIST: &[&str] = &["PATH", "HOME", "LANG", "LC_ALL", "TMPDIR"];
const MAX_VERSION_STDOUT_BYTES: u64 = 8 * 1024;

/// Formats a [`RuntimeSessionStatus`] without Rust `{:?}` escaping so embedded remote strings
/// stay raw for reliable secret redaction.
fn describe_session_status(status: &RuntimeSessionStatus) -> String {
    match status {
        RuntimeSessionStatus::Running => "running".to_string(),
        RuntimeSessionStatus::Heartbeat { at, detail } => match detail {
            Some(d) => format!("heartbeat at {at}: {d}"),
            None => format!("heartbeat at {at}"),
        },
        RuntimeSessionStatus::CheckpointReached {
            checkpoint_id,
            detail,
        } => match detail {
            Some(d) => format!("checkpoint_reached ({checkpoint_id}): {d}"),
            None => format!("checkpoint_reached ({checkpoint_id})"),
        },
        RuntimeSessionStatus::Succeeded { summary } => match summary {
            Some(s) => format!("succeeded: {s}"),
            None => "succeeded".to_string(),
        },
        RuntimeSessionStatus::Failed { reason } => format!("failed: {reason}"),
        RuntimeSessionStatus::Cancelled { reason } => match reason {
            Some(r) => format!("cancelled: {r}"),
            None => "cancelled".to_string(),
        },
        RuntimeSessionStatus::Disconnected { reason } => format!("disconnected: {reason}"),
        RuntimeSessionStatus::Unknown { reason } => format!("unknown: {reason}"),
    }
}

/// Formats a [`RuntimeStopVerification`] without Rust `{:?}` escaping so embedded remote strings
/// stay raw for reliable secret redaction.
fn describe_stop_verification(ver: &RuntimeStopVerification) -> String {
    match ver {
        RuntimeStopVerification::ConfirmedStopped { detail } => match detail {
            Some(d) => format!("confirmed_stopped: {d}"),
            None => "confirmed_stopped".to_string(),
        },
        RuntimeStopVerification::AlreadyTerminal { outcome, detail } => match detail {
            Some(d) => format!("already_terminal ({outcome:?}): {d}"),
            None => format!("already_terminal ({outcome:?})"),
        },
        RuntimeStopVerification::StillRunning { detail } => match detail {
            Some(d) => format!("still_running: {d}"),
            None => "still_running".to_string(),
        },
        RuntimeStopVerification::Unknown { reason } => format!("unknown: {reason}"),
    }
}

/// Returns `true` only for healthy active/completed session states; explicitly rejects `Failed`,
/// `Disconnected`, `Unknown`, and `Cancelled` so crashed runs or 5xx/transport errors never
/// produce false-positive `step_ok` results.
pub(super) fn is_healthy_session_status(status: &RuntimeSessionStatus) -> bool {
    matches!(
        status,
        RuntimeSessionStatus::Running
            | RuntimeSessionStatus::Heartbeat { .. }
            | RuntimeSessionStatus::CheckpointReached { .. }
            | RuntimeSessionStatus::Succeeded { .. }
    )
}

/// Returns `true` when a stop verification confirms cancellation or natural completion, explicitly
/// rejecting `AlreadyTerminal { outcome: Failed }`, `StillRunning`, and `Unknown`.
pub(super) fn is_acceptable_stop(ver: &RuntimeStopVerification) -> bool {
    matches!(
        ver,
        RuntimeStopVerification::ConfirmedStopped { .. }
            | RuntimeStopVerification::AlreadyTerminal {
                outcome: TerminalOutcome::Completed | TerminalOutcome::Cancelled,
                ..
            }
    )
}

struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    fn create() -> anyhow::Result<Self> {
        let id = generate_public_id("agy_proof_", 8)?;
        let path = std::env::temp_dir().join(id);
        fs::create_dir_all(&path)?;
        Ok(Self { path })
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

pub(super) async fn run_agy_live(cli: &CliArgs) -> (ProofReport, Vec<Zeroizing<String>>) {
    let total_started = Instant::now();
    let mut steps = Vec::new();
    let secrets = Vec::new();
    let agy_bin = cli
        .agy_bin
        .clone()
        .or_else(|| non_empty_env("AGY_BIN"))
        .unwrap_or_else(|| "agy".to_string());
    let base_args = if cli.agy_args.is_empty() {
        vec!["acp".to_string(), "--stdio".to_string()]
    } else {
        cli.agy_args.clone()
    };

    // 1. Verify binary availability with bounded `--version` probe (clean env + process group +
    //    bounded stdout channel so lingering descendants can never block `join()`).
    let t = Instant::now();
    let bin_for_ver = agy_bin.clone();
    let version_timeout = cli.timeout.min(Duration::from_secs(10));
    let ver_res = tokio::task::spawn_blocking(move || -> anyhow::Result<String> {
        let mut cmd = Command::new(&bin_for_ver);
        cmd.env_clear();
        for key in SAFE_VERSION_PROBE_ENV_ALLOWLIST {
            if let Ok(val) = std::env::var(key) {
                cmd.env(key, val);
            }
        }
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt as _;
            cmd.process_group(0);
        }
        let mut child = cmd
            .arg("--version")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .with_context(|| format!("failed to execute `{bin_for_ver} --version`"))?;
        let pgid = child.id();
        let (out_tx, out_rx) = std::sync::mpsc::channel::<String>();
        if let Some(stdout) = child.stdout.take() {
            let _ = std::thread::Builder::new()
                .name("runtime-proof-agy-version".to_string())
                .spawn(move || {
                    let mut raw = Vec::new();
                    let _ = stdout.take(MAX_VERSION_STDOUT_BYTES).read_to_end(&mut raw);
                    let _ = out_tx.send(String::from_utf8_lossy(&raw).into_owned());
                });
        }
        let kill_probe_group = |pid: u32| {
            #[cfg(unix)]
            {
                let _ = Command::new("/bin/sh")
                    .args([
                        "-c",
                        "kill -KILL \"-$1\" 2>/dev/null || true",
                        "_",
                        &pid.to_string(),
                    ])
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .status();
            }
            #[cfg(not(unix))]
            let _ = pid;
        };
        let deadline = Instant::now() + version_timeout;
        loop {
            if let Some(status) = child.try_wait()? {
                let remaining = deadline.saturating_duration_since(Instant::now());
                let out = match out_rx.recv_timeout(remaining.min(Duration::from_millis(250))) {
                    Ok(s) => s,
                    Err(_) => {
                        // A descendant may still be holding stdout open after the leader exited;
                        // tear down the probe process group so nothing leaks.
                        kill_probe_group(pgid);
                        String::new()
                    }
                };
                if !status.success() {
                    kill_probe_group(pgid);
                    bail!("`{bin_for_ver} --version` exited with {status}");
                }
                return Ok(out.lines().next().unwrap_or("").trim().to_string());
            }
            if Instant::now() >= deadline {
                kill_probe_group(pgid);
                let _ = child.kill();
                let _ = child.wait();
                bail!("`{bin_for_ver} --version` timed out after {version_timeout:?}");
            }
            std::thread::sleep(Duration::from_millis(25));
        }
    })
    .await
    .map_err(|err| anyhow::anyhow!("version check task failed: {err}"))
    .and_then(|r| r);

    match ver_res {
        Ok(ver_line) => steps.push(step_ok(
            "agy_binary_available",
            t,
            Some(json!({ "binary": agy_bin, "version": ver_line })),
        )),
        Err(err) => {
            steps.push(step_err("agy_binary_available", t, err.to_string()));
            return (
                finalize_report(ProofMode::AgyLive, total_started, steps, None),
                secrets,
            );
        }
    }

    // 2. Controlled isolated launch via AntigravityAdapter::with_std_process -> probe -> stop.
    let state_guard = match TempDirGuard::create() {
        Ok(g) => g,
        Err(err) => {
            return (
                finalize_report(
                    ProofMode::AgyLive,
                    total_started,
                    steps,
                    Some(format!("failed to create temp state_dir: {err}")),
                ),
                secrets,
            );
        }
    };

    let adapter = match AntigravityAdapter::with_std_process(AntigravityAdapterConfig {
        binary: agy_bin,
        base_args,
        cancel_grace_period: Duration::from_secs(2),
        cancel_poll_interval: Duration::from_millis(100),
        state_dir: Some(state_guard.path.clone()),
        ..AntigravityAdapterConfig::default()
    }) {
        Ok(a) => a,
        Err(err) => {
            return (
                finalize_report(
                    ProofMode::AgyLive,
                    total_started,
                    steps,
                    Some(err.to_string()),
                ),
                secrets,
            );
        }
    };

    let run_suffix = generate_public_id("agy_", 6).unwrap_or_else(|_| "agy_probe".to_string());
    let exec_id = ExecutionId::new(format!("exec_{run_suffix}")).expect("valid exec id");
    let agent_id = AgentId::new("agent_agy_probe").expect("valid agent id");
    let req = RuntimeLaunchRequest::new(
        exec_id.clone(),
        OrgId::new("org_probe").expect("org"),
        GoalId::new("goal_probe").expect("goal"),
        TicketId::new(format!("ticket_{run_suffix}")).expect("ticket"),
        agent_id.clone(),
        None,
        RuntimeKind::Antigravity,
        cli.prompt
            .clone()
            .unwrap_or_else(|| "Controlled runtime probe; await cancellation.".to_string()),
    );

    let t = Instant::now();
    let receipt = match adapter.launch(req).await {
        Ok(r) => {
            if is_healthy_session_status(&r.initial_status) {
                steps.push(step_ok(
                    "agy_controlled_launch",
                    t,
                    Some(json!({
                        "session_id": r.handle.session_id,
                        "initial_status": r.initial_status,
                    })),
                ));
            } else {
                steps.push(step_err(
                    "agy_controlled_launch",
                    t,
                    redact_all_secrets(
                        &format!(
                            "launch returned unhealthy initial status: {}",
                            describe_session_status(&r.initial_status)
                        ),
                        &secrets,
                    ),
                ));
            }
            r
        }
        Err(err) => {
            steps.push(step_err("agy_controlled_launch", t, err.to_string()));
            return (
                finalize_report(ProofMode::AgyLive, total_started, steps, None),
                secrets,
            );
        }
    };

    let t = Instant::now();
    match adapter.poll_status(&receipt.handle).await {
        Ok(status) if is_healthy_session_status(&status) => steps.push(step_ok(
            "agy_probe_status",
            t,
            Some(json!({ "status": status })),
        )),
        Ok(unhealthy) => steps.push(step_err(
            "agy_probe_status",
            t,
            redact_all_secrets(
                &format!(
                    "poll_status returned unhealthy status: {}",
                    describe_session_status(&unhealthy)
                ),
                &secrets,
            ),
        )),
        Err(err) => steps.push(step_err("agy_probe_status", t, err.to_string())),
    }

    // Always terminate the spawned process group and verify zero lingering children.
    let t = Instant::now();
    match adapter
        .cancel(&receipt.handle, "runtime-proof agy-live cleanup")
        .await
    {
        Ok(ver) if is_acceptable_stop(&ver) => {
            adapter
                .release_reconciled_slot(&exec_id, &agent_id, None)
                .await;
            if adapter
                .active_execution_for_agent(&agent_id)
                .await
                .is_some()
            {
                steps.push(step_err(
                    "agy_verified_stop_zero_orphans",
                    t,
                    "agent occupancy slot remained held after confirmed stop".to_string(),
                ));
            } else {
                steps.push(step_ok(
                    "agy_verified_stop_zero_orphans",
                    t,
                    Some(json!({ "verification": ver, "slot_released": true })),
                ));
            }
        }
        Ok(other) => {
            if other.is_confirmed_stopped() {
                adapter
                    .release_reconciled_slot(&exec_id, &agent_id, None)
                    .await;
            }
            steps.push(step_err(
                "agy_verified_stop_zero_orphans",
                t,
                redact_all_secrets(
                    &format!(
                        "stop was not cleanly confirmed: {}",
                        describe_stop_verification(&other)
                    ),
                    &secrets,
                ),
            ));
        }
        Err(err) => steps.push(step_err(
            "agy_verified_stop_zero_orphans",
            t,
            err.to_string(),
        )),
    }

    (
        finalize_report(ProofMode::AgyLive, total_started, steps, None),
        secrets,
    )
}

pub(super) async fn run_codex_live(cli: &CliArgs) -> (ProofReport, Vec<Zeroizing<String>>) {
    let total_started = Instant::now();
    let mut steps = Vec::new();
    let mut secrets: Vec<Zeroizing<String>> = Vec::new();

    let raw_ws = match cli
        .ws_url
        .clone()
        .or_else(|| non_empty_env("CODEX_APP_SERVER_WS_URL"))
    {
        Some(url) => url,
        None => {
            return (
                finalize_report(
                    ProofMode::CodexLive,
                    total_started,
                    steps,
                    Some("CODEX_APP_SERVER_WS_URL or --ws-url is required".to_string()),
                ),
                secrets,
            );
        }
    };
    let ws_url = match validate_ws_url(&raw_ws, "CODEX_APP_SERVER_WS_URL") {
        Ok(u) => u,
        Err(err) => {
            return (
                finalize_report(
                    ProofMode::CodexLive,
                    total_started,
                    steps,
                    Some(err.to_string()),
                ),
                secrets,
            );
        }
    };

    let auth_token = match load_secret(
        cli.token_file.as_deref(),
        &["CODEX_APP_SERVER_TOKEN", "CODEX_AUTH_TOKEN"],
        "CODEX_APP_SERVER_TOKEN",
        false,
    ) {
        Ok(tok) => tok,
        Err(err) => {
            return (
                finalize_report(
                    ProofMode::CodexLive,
                    total_started,
                    steps,
                    Some(err.to_string()),
                ),
                secrets,
            );
        }
    };
    if let Some(ref tok) = auth_token {
        secrets.push(tok.clone());
    }

    let mut cfg = CodexAdapterConfig::new(&ws_url);
    cfg.connect_timeout = cli.timeout;
    cfg.request_timeout = cli.timeout;
    if let Some(ref tok) = auth_token {
        cfg = cfg.with_auth_token(RuntimeSecret::new(tok.as_str()));
    }
    let adapter = match CodexAdapter::new(cfg) {
        Ok(a) => a,
        Err(err) => {
            return (
                finalize_report(
                    ProofMode::CodexLive,
                    total_started,
                    steps,
                    Some(redact_all_secrets(&err.to_string(), &secrets)),
                ),
                secrets,
            );
        }
    };

    let suffix = generate_public_id("cdx_", 6).unwrap_or_else(|_| "cdx_probe".to_string());
    let req = RuntimeLaunchRequest::new(
        ExecutionId::new(format!("exec_{suffix}")).expect("exec"),
        OrgId::new("org_probe").expect("org"),
        GoalId::new("goal_probe").expect("goal"),
        TicketId::new(format!("ticket_{suffix}")).expect("ticket"),
        AgentId::new("agent_codex_probe").expect("agent"),
        None,
        RuntimeKind::Codex,
        cli.prompt
            .clone()
            .unwrap_or_else(|| "Runtime proof verification session.".to_string()),
    );

    let t = Instant::now();
    let receipt = match adapter.launch(req).await {
        Ok(r) => {
            if is_healthy_session_status(&r.initial_status) {
                steps.push(step_ok(
                    "codex_launch",
                    t,
                    Some(json!({
                        "session_id": r.handle.session_id,
                        "deduplicated": r.deduplicated,
                        "initial_status": r.initial_status,
                    })),
                ));
            } else {
                steps.push(step_err(
                    "codex_launch",
                    t,
                    redact_all_secrets(
                        &format!(
                            "launch returned unhealthy initial status: {}",
                            describe_session_status(&r.initial_status)
                        ),
                        &secrets,
                    ),
                ));
            }
            r
        }
        Err(err) => {
            steps.push(step_err(
                "codex_launch",
                t,
                redact_all_secrets(&err.to_string(), &secrets),
            ));
            return (
                finalize_report(ProofMode::CodexLive, total_started, steps, None),
                secrets,
            );
        }
    };

    let t = Instant::now();
    match adapter.poll_status(&receipt.handle).await {
        Ok(status) if is_healthy_session_status(&status) => steps.push(step_ok(
            "codex_poll_status",
            t,
            Some(json!({ "status": status })),
        )),
        Ok(unhealthy) => steps.push(step_err(
            "codex_poll_status",
            t,
            redact_all_secrets(
                &format!(
                    "poll_status returned unhealthy status: {}",
                    describe_session_status(&unhealthy)
                ),
                &secrets,
            ),
        )),
        Err(err) => steps.push(step_err(
            "codex_poll_status",
            t,
            redact_all_secrets(&err.to_string(), &secrets),
        )),
    }

    let t = Instant::now();
    adapter.drop_connection().await;
    match adapter.reattach(&receipt.handle).await {
        Ok(status) if is_healthy_session_status(&status) => steps.push(step_ok(
            "codex_reconnect_reattach",
            t,
            Some(json!({ "status": status })),
        )),
        Ok(unhealthy) => steps.push(step_err(
            "codex_reconnect_reattach",
            t,
            redact_all_secrets(
                &format!(
                    "reattach returned non-healthy status: {}",
                    describe_session_status(&unhealthy)
                ),
                &secrets,
            ),
        )),
        Err(err) => steps.push(step_err(
            "codex_reconnect_reattach",
            t,
            redact_all_secrets(&err.to_string(), &secrets),
        )),
    }

    let t = Instant::now();
    match adapter
        .cancel(&receipt.handle, "runtime-proof codex-live verification")
        .await
    {
        Ok(ver) if is_acceptable_stop(&ver) => steps.push(step_ok(
            "codex_verified_cancel",
            t,
            Some(json!({ "verification": ver })),
        )),
        Ok(other) => steps.push(step_err(
            "codex_verified_cancel",
            t,
            redact_all_secrets(
                &format!(
                    "cancel was not cleanly confirmed: {}",
                    describe_stop_verification(&other)
                ),
                &secrets,
            ),
        )),
        Err(err) => steps.push(step_err(
            "codex_verified_cancel",
            t,
            redact_all_secrets(&err.to_string(), &secrets),
        )),
    }

    (
        finalize_report(ProofMode::CodexLive, total_started, steps, None),
        secrets,
    )
}

async fn verify_dispatch_tailnet_preflight(
    dispatch_url: &str,
    worker_token: &str,
    timeout: Duration,
    secrets: &[Zeroizing<String>],
) -> anyhow::Result<Value> {
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(timeout)
        .user_agent(concat!(
            "dispatch-runtime-proof/",
            env!("CARGO_PKG_VERSION")
        ))
        .build()
        .context("failed to build preflight HTTP client")?;

    let health_resp = client
        .get(format!("{dispatch_url}/healthz"))
        .send()
        .await
        .map_err(|err| anyhow::anyhow!(redact_all_secrets(&err.to_string(), secrets)))?;
    if !health_resp.status().is_success() {
        bail!("/healthz returned HTTP {}", health_resp.status().as_u16());
    }
    let health_json: Value = health_resp
        .json()
        .await
        .context("invalid /healthz JSON payload")?;
    if health_json.get("status").and_then(Value::as_str) != Some("ok") {
        bail!("/healthz did not report status=ok");
    }

    let me_resp = client
        .get(format!("{dispatch_url}/api/v1/worker/me"))
        .bearer_auth(worker_token)
        .send()
        .await
        .map_err(|err| anyhow::anyhow!(redact_all_secrets(&err.to_string(), secrets)))?;
    if !me_resp.status().is_success() {
        bail!(
            "/api/v1/worker/me rejected worker token with HTTP {}",
            me_resp.status().as_u16()
        );
    }
    let me_json: Value = me_resp
        .json()
        .await
        .context("invalid /api/v1/worker/me JSON payload")?;
    let agent_id = me_json
        .get("agent_id")
        .and_then(Value::as_str)
        .context("/api/v1/worker/me missing agent_id")?;
    Ok(json!({
        "dispatch_url": dispatch_url,
        "health_status": "ok",
        "authenticated_agent_id": agent_id,
    }))
}

pub(super) async fn run_cursor_proof2(cli: &CliArgs) -> (ProofReport, Vec<Zeroizing<String>>) {
    let total_started = Instant::now();
    let mut steps = Vec::new();
    let mut secrets: Vec<Zeroizing<String>> = Vec::new();

    let api_key = match load_secret(
        cli.cursor_key_file.as_deref(),
        &["CURSOR_API_KEY"],
        "CURSOR_API_KEY",
        true,
    ) {
        Ok(Some(k)) => k,
        Ok(None) => unreachable!("required secret"),
        Err(err) => {
            return (
                finalize_report(
                    ProofMode::CursorProof2,
                    total_started,
                    steps,
                    Some(err.to_string()),
                ),
                secrets,
            );
        }
    };
    secrets.push(api_key.clone());

    let worker_token = match load_secret(
        cli.token_file.as_deref(),
        &["DISPATCH_WORKER_TOKEN"],
        "DISPATCH_WORKER_TOKEN",
        true,
    ) {
        Ok(Some(t)) => t,
        Ok(None) => unreachable!("required secret"),
        Err(err) => {
            return (
                finalize_report(
                    ProofMode::CursorProof2,
                    total_started,
                    steps,
                    Some(redact_all_secrets(&err.to_string(), &secrets)),
                ),
                secrets,
            );
        }
    };
    secrets.push(worker_token.clone());

    let raw_dispatch_url = match cli
        .dispatch_url
        .clone()
        .or_else(|| non_empty_env("DISPATCH_TAILNET_URL"))
    {
        Some(u) => u,
        None => {
            return (
                finalize_report(
                    ProofMode::CursorProof2,
                    total_started,
                    steps,
                    Some("DISPATCH_TAILNET_URL or --dispatch-url is required".to_string()),
                ),
                secrets,
            );
        }
    };
    let dispatch_url = match validate_http_url(&raw_dispatch_url, "DISPATCH_TAILNET_URL") {
        Ok(u) => u,
        Err(err) => {
            return (
                finalize_report(
                    ProofMode::CursorProof2,
                    total_started,
                    steps,
                    Some(err.to_string()),
                ),
                secrets,
            );
        }
    };

    let raw_api_url = cli
        .cursor_api_url
        .clone()
        .or_else(|| non_empty_env("CURSOR_API_URL"))
        .unwrap_or_else(|| DEFAULT_CURSOR_API_URL.to_string());
    let cursor_api_url = match validate_http_url(&raw_api_url, "CURSOR_API_URL") {
        Ok(u) => u,
        Err(err) => {
            return (
                finalize_report(
                    ProofMode::CursorProof2,
                    total_started,
                    steps,
                    Some(err.to_string()),
                ),
                secrets,
            );
        }
    };

    let repository = match cli
        .repository
        .clone()
        .or_else(|| non_empty_env("CURSOR_REPOSITORY"))
    {
        Some(r) => match normalize_cursor_probe_repository(&r) {
            Ok(valid) => valid,
            Err(err) => {
                return (
                    finalize_report(
                        ProofMode::CursorProof2,
                        total_started,
                        steps,
                        Some(format!("invalid CURSOR_REPOSITORY: {err}")),
                    ),
                    secrets,
                );
            }
        },
        None => {
            return (
                finalize_report(
                    ProofMode::CursorProof2,
                    total_started,
                    steps,
                    Some("CURSOR_REPOSITORY or --repository is required".to_string()),
                ),
                secrets,
            );
        }
    };

    // 1. Fail fast if DISPATCH_TAILNET_URL is unreachable or DISPATCH_WORKER_TOKEN is invalid.
    let t = Instant::now();
    match verify_dispatch_tailnet_preflight(
        &dispatch_url,
        worker_token.as_str(),
        cli.timeout,
        &secrets,
    )
    .await
    {
        Ok(detail) => steps.push(step_ok("dispatch_tailnet_preflight", t, Some(detail))),
        Err(err) => {
            steps.push(step_err(
                "dispatch_tailnet_preflight",
                t,
                redact_all_secrets(&err.to_string(), &secrets),
            ));
            return (
                finalize_report(ProofMode::CursorProof2, total_started, steps, None),
                secrets,
            );
        }
    }

    let mut cfg =
        CursorCloudAdapterConfig::new(&cursor_api_url, RuntimeSecret::new(api_key.as_str()));
    cfg.request_timeout = cli.timeout;
    cfg.private_network_hint = Some(
        cli.network_hint
            .clone()
            .unwrap_or_else(|| "tailnet-private".to_string()),
    );
    let adapter = match CursorCloudAdapter::new(cfg) {
        Ok(a) => a,
        Err(err) => {
            return (
                finalize_report(
                    ProofMode::CursorProof2,
                    total_started,
                    steps,
                    Some(redact_all_secrets(&err.to_string(), &secrets)),
                ),
                secrets,
            );
        }
    };

    let suffix = generate_public_id("cur_", 6).unwrap_or_else(|_| "cur_probe".to_string());
    // Cursor Cloud `/v0/agents` does not accept per-launch MCP bridge credentials on the wire;
    // VM-side MCP wiring is provisioned via Cursor Cloud environment secrets and
    // `scripts/cursor-tailnet-bootstrap.sh` / `.cursor/environment.json`.
    let mut req = RuntimeLaunchRequest::new(
        ExecutionId::new(format!("exec_{suffix}")).expect("exec"),
        OrgId::new("org_probe").expect("org"),
        GoalId::new("goal_probe").expect("goal"),
        TicketId::new(format!("ticket_{suffix}")).expect("ticket"),
        AgentId::new("agent_cursor_probe").expect("agent"),
        None,
        RuntimeKind::CursorCloud,
        cli.prompt.clone().unwrap_or_else(|| {
            "Verify repository checkout readiness and report current environment status."
                .to_string()
        }),
    );
    req.repository = Some(repository.clone());
    req.branch = cli.branch.clone();

    // 2. Launch Cursor Cloud agent via `/v0/agents`.
    let t = Instant::now();
    let receipt = match adapter.launch(req).await {
        Ok(r) => {
            if is_healthy_session_status(&r.initial_status) {
                steps.push(step_ok(
                    "cursor_launch_agent",
                    t,
                    Some(json!({
                        "agent_id": r.handle.session_id,
                        "repository": repository,
                        "dispatch_url": dispatch_url,
                        "initial_status": r.initial_status,
                        "mcp_provisioning": "vm_environment_secrets_and_bootstrap",
                    })),
                ));
            } else {
                steps.push(step_err(
                    "cursor_launch_agent",
                    t,
                    redact_all_secrets(
                        &format!(
                            "launch returned unhealthy initial status: {}",
                            describe_session_status(&r.initial_status)
                        ),
                        &secrets,
                    ),
                ));
            }
            r
        }
        Err(err) => {
            steps.push(step_err(
                "cursor_launch_agent",
                t,
                redact_all_secrets(&err.to_string(), &secrets),
            ));
            return (
                finalize_report(ProofMode::CursorProof2, total_started, steps, None),
                secrets,
            );
        }
    };

    // 3. Poll Cursor Cloud task lifecycle status (honestly scoping this step to Cursor's task API;
    //    remote VM MCP callback correlation is verified separately on the Dispatch server).
    let t = Instant::now();
    match adapter.poll_status(&receipt.handle).await {
        Ok(status) if is_healthy_session_status(&status) => steps.push(step_ok(
            "cursor_poll_task_lifecycle",
            t,
            Some(json!({
                "status": status,
                "remote_mcp_callback_verified": false,
                "note": "Cursor Cloud task API confirmed healthy task lifecycle; verify remote VM MCP calls via Dispatch server audit/worker logs.",
            })),
        )),
        Ok(unhealthy) => steps.push(step_err(
            "cursor_poll_task_lifecycle",
            t,
            redact_all_secrets(
                &format!(
                    "poll_status returned unhealthy status: {}",
                    describe_session_status(&unhealthy)
                ),
                &secrets,
            ),
        )),
        Err(err) => steps.push(step_err(
            "cursor_poll_task_lifecycle",
            t,
            redact_all_secrets(&err.to_string(), &secrets),
        )),
    }

    // 4. Always cancel the remote task and verify acceptable stop confirmation.
    let t = Instant::now();
    match adapter
        .cancel(&receipt.handle, "runtime-proof cursor-proof2 verification")
        .await
    {
        Ok(ver) if is_acceptable_stop(&ver) => steps.push(step_ok(
            "cursor_verified_stop",
            t,
            Some(json!({ "verification": ver })),
        )),
        Ok(other) => steps.push(step_err(
            "cursor_verified_stop",
            t,
            redact_all_secrets(
                &format!(
                    "stop was not cleanly confirmed: {}",
                    describe_stop_verification(&other)
                ),
                &secrets,
            ),
        )),
        Err(err) => steps.push(step_err(
            "cursor_verified_stop",
            t,
            redact_all_secrets(&err.to_string(), &secrets),
        )),
    }

    (
        finalize_report(ProofMode::CursorProof2, total_started, steps, None),
        secrets,
    )
}

fn normalize_cursor_probe_repository(raw: &str) -> anyhow::Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("repository must not be empty");
    }
    if trimmed.contains("://") {
        let parsed = Url::parse(trimmed).context("invalid repository URL")?;
        if parsed.scheme() != "https" {
            bail!("repository URL must use https://");
        }
        if !parsed.username().is_empty() || parsed.password().is_some() {
            bail!("repository URL must not embed credentials");
        }
        if parsed.query().is_some() || parsed.fragment().is_some() {
            bail!("repository URL must not include query parameters or fragments");
        }
        if parsed.host_str().is_none_or(str::is_empty) {
            bail!("repository URL missing host");
        }
        let segments: Vec<&str> = parsed
            .path_segments()
            .map(|it| it.filter(|s| !s.is_empty()).collect())
            .unwrap_or_default();
        if segments.len() < 2 {
            bail!("repository URL must include owner and repository path");
        }
        return Ok(trimmed.trim_end_matches('/').to_string());
    }
    let slug = RepoIdentifier::parse(trimmed)?;
    Ok(format!("https://github.com/{slug}"))
}
