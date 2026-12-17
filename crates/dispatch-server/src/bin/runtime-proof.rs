//! Opt-in live Proof #2 & Proof #4 runtime verification CLI.
//!
//! Emits structured, strictly secret-redacted JSON reports to stdout while sending tracing
//! diagnostics exclusively to stderr.
//!
//! Supported modes (`--mode <mode>` or positional `<mode>`):
//! - `local-mcp`: Starts an ephemeral loopback `dispatch-server`, provisions an organization,
//!   agent, project, ticket, execution, and real revocable worker bearer token, spawns `dispatch-mcp`
//!   over stdio, exercises the full MCP tool lifecycle + live `Stop Ticket` directive check, and
//!   verifies clean EOF shutdown.
//! - `agy-live`: Opt-in live probe against a local `agy` CLI (`--agy-bin` / `AGY_BIN`), verifying
//!   binary availability, controlled isolated launch, status probe, verified stop/kill, and zero
//!   lingering child processes.
//! - `codex-live`: Opt-in live probe against a `codex app-server` WebSocket endpoint
//!   (`CODEX_APP_SERVER_WS_URL` + optional `--token-file` / `CODEX_APP_SERVER_TOKEN` /
//!   `CODEX_AUTH_TOKEN`), verifying session launch, status poll, disconnect/reattach, and verified
//!   interrupt/cancel.
//! - `cursor-proof2`: Opt-in live Proof #2 runner (`CURSOR_API_KEY` / `--cursor-key-file`,
//!   `DISPATCH_TAILNET_URL`, `DISPATCH_WORKER_TOKEN` / `--token-file`, `CURSOR_REPOSITORY`),
//!   preflighting `DISPATCH_TAILNET_URL` + `DISPATCH_WORKER_TOKEN` and launching a Cursor Cloud
//!   agent (whose VM-side MCP bridge is provisioned via Cursor Cloud environment secrets and
//!   `scripts/cursor-tailnet-bootstrap.sh`) to verify task lifecycle and stop confirmation.

#[path = "runtime_proof/live_probes.rs"]
mod live_probes;
#[path = "runtime_proof/local_mcp.rs"]
mod local_mcp;

use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Context, bail};
use chrono::{DateTime, Utc};
use dispatch_server::linear_subscriptions::{build_safe_env_filter, redact_secret_occurrences};
use serde::Serialize;
use serde_json::Value;
use url::{Host, Url};
use zeroize::Zeroizing;

const MAX_SECRET_FILE_BYTES: u64 = 16 * 1024;
const DEFAULT_CURSOR_API_URL: &str = "https://api.cursor.com";
const DEFAULT_TIMEOUT_SECS: u64 = 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
enum ProofMode {
    LocalMcp,
    AgyLive,
    CodexLive,
    CursorProof2,
}

impl ProofMode {
    fn parse(raw: &str) -> anyhow::Result<Self> {
        match raw.trim() {
            "local-mcp" => Ok(Self::LocalMcp),
            "agy-live" => Ok(Self::AgyLive),
            "codex-live" => Ok(Self::CodexLive),
            "cursor-proof2" => Ok(Self::CursorProof2),
            other => bail!(
                "unsupported mode `{other}`; expected one of: local-mcp, agy-live, codex-live, cursor-proof2"
            ),
        }
    }
}

#[derive(Debug, Clone)]
struct CliArgs {
    mode: ProofMode,
    mcp_bin: Option<PathBuf>,
    agy_bin: Option<String>,
    agy_args: Vec<String>,
    ws_url: Option<String>,
    token_file: Option<PathBuf>,
    cursor_key_file: Option<PathBuf>,
    cursor_api_url: Option<String>,
    dispatch_url: Option<String>,
    repository: Option<String>,
    branch: Option<String>,
    network_hint: Option<String>,
    prompt: Option<String>,
    timeout: Duration,
}

impl CliArgs {
    fn parse() -> anyhow::Result<Self> {
        Self::parse_from(std::env::args().skip(1))
    }

    fn parse_from<I, S>(iter: I) -> anyhow::Result<Self>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let mut args = iter.into_iter().map(Into::into).peekable();
        let mut mode: Option<ProofMode> = None;
        let mut mcp_bin = None;
        let mut agy_bin = None;
        let mut agy_args = Vec::new();
        let mut ws_url = None;
        let mut token_file = None;
        let mut cursor_key_file = None;
        let mut cursor_api_url = None;
        let mut dispatch_url = None;
        let mut repository = None;
        let mut branch = None;
        let mut network_hint = None;
        let mut prompt = None;
        let mut timeout = Duration::from_secs(DEFAULT_TIMEOUT_SECS);

        if let Some(first) = args.peek()
            && !first.starts_with('-')
        {
            let first_val = args.next().expect("peeked arg");
            mode = Some(ProofMode::parse(&first_val)?);
        }

        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--mode" => {
                    let val = args.next().context("--mode requires a value")?;
                    mode = Some(ProofMode::parse(&val)?);
                }
                "--mcp-bin" => {
                    mcp_bin = Some(PathBuf::from(
                        args.next().context("--mcp-bin requires a path")?,
                    ));
                }
                "--agy-bin" => {
                    agy_bin = Some(args.next().context("--agy-bin requires a binary path")?);
                }
                "--agy-arg" => {
                    agy_args.push(args.next().context("--agy-arg requires a value")?);
                }
                "--ws-url" => {
                    ws_url = Some(args.next().context("--ws-url requires a URL")?);
                }
                "--token-file" => {
                    token_file = Some(PathBuf::from(
                        args.next().context("--token-file requires a path")?,
                    ));
                }
                "--cursor-key-file" => {
                    cursor_key_file = Some(PathBuf::from(
                        args.next().context("--cursor-key-file requires a path")?,
                    ));
                }
                "--cursor-api-url" => {
                    cursor_api_url = Some(args.next().context("--cursor-api-url requires a URL")?);
                }
                "--dispatch-url" => {
                    dispatch_url = Some(args.next().context("--dispatch-url requires a URL")?);
                }
                "--repository" => {
                    repository = Some(
                        args.next()
                            .context("--repository requires <owner>/<repo>")?,
                    );
                }
                "--branch" => {
                    branch = Some(args.next().context("--branch requires a branch name")?);
                }
                "--network-hint" => {
                    network_hint = Some(args.next().context("--network-hint requires a value")?);
                }
                "--prompt" => {
                    prompt = Some(args.next().context("--prompt requires text")?);
                }
                "--timeout-secs" => {
                    let raw = args.next().context("--timeout-secs requires seconds")?;
                    let secs: u64 = raw
                        .parse()
                        .context("--timeout-secs must be a positive integer")?;
                    if secs == 0 || secs > 300 {
                        bail!("--timeout-secs must be between 1 and 300");
                    }
                    timeout = Duration::from_secs(secs);
                }
                "-h" | "--help" => {
                    print_usage();
                    std::process::exit(0);
                }
                other => bail!("unrecognized argument: {other}"),
            }
        }

        let mode = mode.context(
            "mode is required (use --mode <local-mcp|agy-live|codex-live|cursor-proof2> or pass it as the first argument)",
        )?;

        Ok(Self {
            mode,
            mcp_bin,
            agy_bin,
            agy_args,
            ws_url,
            token_file,
            cursor_key_file,
            cursor_api_url,
            dispatch_url,
            repository,
            branch,
            network_hint,
            prompt,
            timeout,
        })
    }
}

fn print_usage() {
    println!(
        "runtime-proof --mode <local-mcp|agy-live|codex-live|cursor-proof2> [options]\n\
         \n\
         Modes:\n\
           local-mcp      Run ephemeral loopback dispatch-server + real dispatch-mcp stdio E2E\n\
           agy-live       Opt-in probe against local agy CLI with verified stop and zero orphans\n\
           codex-live     Opt-in probe against codex app-server WS (launch/poll/reattach/cancel)\n\
           cursor-proof2  Opt-in live Proof #2 runner against Cursor Cloud API + tailnet MCP URL\n\
         \n\
         Options:\n\
           --timeout-secs <1..300>     Per-operation timeout in seconds (default: 20)\n\
           --token-file <path>         Read bearer token from file (worker or codex token)\n\
           --mcp-bin <path>            Path to dispatch-mcp binary (local-mcp)\n\
           --agy-bin <path>            Path/name of agy binary (default: AGY_BIN or `agy`)\n\
           --agy-arg <arg>             Repeatable base arg for agy launch (default: `acp`)\n\
           --ws-url <url>              Codex WS URL (env: CODEX_APP_SERVER_WS_URL)\n\
           --cursor-key-file <path>    Read CURSOR_API_KEY from file (cursor-proof2)\n\
           --cursor-api-url <url>      Cursor API base URL (default: {DEFAULT_CURSOR_API_URL})\n\
           --dispatch-url <url>        Dispatch tailnet URL (env: DISPATCH_TAILNET_URL)\n\
           --repository <owner/repo>   Repository for cursor-proof2 (env: CURSOR_REPOSITORY)\n\
           --branch <name>             Optional git branch (cursor-proof2)\n\
           --network-hint <hint>       Private network hint (default: tailnet-private)\n\
           --prompt <text>             Custom synthetic prompt"
    );
}

#[derive(Debug, Clone, Serialize)]
struct StepResult {
    name: String,
    passed: bool,
    latency_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    detail: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
struct ProofReport {
    mode: ProofMode,
    checked_at: DateTime<Utc>,
    passed: bool,
    total_latency_ms: u64,
    steps: Vec<StepResult>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

fn non_empty_env(key: &str) -> Option<String> {
    std::env::var(key)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

fn redact_all_secrets(input: &str, secrets: &[Zeroizing<String>]) -> String {
    let mut out = input.to_string();
    // Replace Rust Debug-escaped and JSON-escaped secret variants BEFORE raw secret strings and
    // generic Bearer/prefix scrubbing so secrets containing `"`, `\`, or control chars are scrubbed
    // even when formatted inside `{:?}` diagnostics or embedded JSON error payloads.
    for secret in secrets {
        if !secret.is_empty() {
            let debug_quoted = Zeroizing::new(format!("{:?}", secret.as_str()));
            if let Some(debug_escaped) = debug_quoted
                .strip_prefix('"')
                .and_then(|s| s.strip_suffix('"'))
                && !debug_escaped.is_empty()
                && debug_escaped != secret.as_str()
            {
                out = out.replace(debug_escaped, "[REDACTED]");
            }
            if let Ok(json_quoted) = serde_json::to_string(secret.as_str()).map(Zeroizing::new)
                && let Some(escaped) = json_quoted
                    .strip_prefix('"')
                    .and_then(|s| s.strip_suffix('"'))
                && !escaped.is_empty()
                && escaped != secret.as_str()
            {
                out = out.replace(escaped, "[REDACTED]");
            }
            out = out.replace(secret.as_str(), "[REDACTED]");
        }
    }
    // Always run generic Bearer/prefix scrubbing at the end (covers empty `secrets` as well).
    redact_secret_occurrences(&out, "")
}

/// Recursively redacts every string leaf (and object key) in a serialized JSON tree BEFORE final
/// JSON encoding so redaction can never corrupt JSON string quoting or escaping.
fn redact_json_value(value: &mut Value, secrets: &[Zeroizing<String>]) {
    match value {
        Value::String(s) => {
            *s = redact_all_secrets(s, secrets);
        }
        Value::Array(items) => {
            for item in items {
                redact_json_value(item, secrets);
            }
        }
        Value::Object(map) => {
            let original = std::mem::take(map);
            for (k, mut v) in original {
                let redacted_key = redact_all_secrets(&k, secrets);
                redact_json_value(&mut v, secrets);
                map.insert(redacted_key, v);
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) => {}
    }
}

fn render_redacted_report(
    report: &ProofReport,
    secrets: &[Zeroizing<String>],
) -> anyhow::Result<String> {
    let mut value = serde_json::to_value(report)?;
    redact_json_value(&mut value, secrets);
    Ok(serde_json::to_string_pretty(&value)?)
}

fn read_secret_file(path: &Path, label: &str) -> anyhow::Result<Zeroizing<String>> {
    let file = fs::File::open(path)
        .with_context(|| format!("failed to open {label} file {}", path.display()))?;
    let mut buf = Zeroizing::new(Vec::new());
    file.take(MAX_SECRET_FILE_BYTES + 1)
        .read_to_end(&mut buf)
        .with_context(|| format!("failed to read {label} file {}", path.display()))?;
    if buf.len() as u64 > MAX_SECRET_FILE_BYTES {
        bail!("{label} file exceeds maximum allowed size of {MAX_SECRET_FILE_BYTES} bytes");
    }
    let raw = Zeroizing::new(
        String::from_utf8(std::mem::take(&mut *buf))
            .with_context(|| format!("{label} file is not valid UTF-8"))?,
    );
    validate_secret_value(&raw, label)
}

fn validate_secret_value(raw: &str, label: &str) -> anyhow::Result<Zeroizing<String>> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("{label} must not be empty");
    }
    if !trimmed.bytes().all(|b| b.is_ascii_graphic()) {
        bail!("{label} contains invalid whitespace or control characters");
    }
    Ok(Zeroizing::new(trimmed.to_string()))
}

fn load_secret(
    file_path: Option<&Path>,
    env_keys: &[&str],
    label: &str,
    required: bool,
) -> anyhow::Result<Option<Zeroizing<String>>> {
    if let Some(path) = file_path {
        return Ok(Some(read_secret_file(path, label)?));
    }
    for key in env_keys {
        if let Ok(raw) = std::env::var(key) {
            let zeroized = Zeroizing::new(raw);
            if !zeroized.trim().is_empty() {
                return Ok(Some(validate_secret_value(&zeroized, key)?));
            }
        }
    }
    if required {
        bail!(
            "{label} is required (set {} or pass secret file flag)",
            env_keys.join(" / ")
        );
    }
    Ok(None)
}

fn is_loopback(host: &Host<&str>) -> bool {
    match host {
        Host::Domain(d) => d.trim_end_matches('.').eq_ignore_ascii_case("localhost"),
        Host::Ipv4(ip) => ip.is_loopback(),
        Host::Ipv6(ip) => ip.is_loopback(),
    }
}

fn validate_http_url(raw: &str, field: &str) -> anyhow::Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || !trimmed.bytes().all(|b| b.is_ascii_graphic()) {
        bail!("{field} must contain only printable ASCII characters");
    }
    let parsed = Url::parse(trimmed).with_context(|| format!("{field} is not a valid URL"))?;
    if !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
        || parsed.port() == Some(0)
    {
        bail!("{field} must not include credentials, query, fragment, or port 0");
    }
    let Some(host) = parsed.host() else {
        bail!("{field} must include a host");
    };
    match parsed.scheme() {
        "https" => {}
        "http" if is_loopback(&host) => {}
        "http" => bail!("{field} must use https:// for non-loopback hosts"),
        _ => bail!("{field} scheme must be https (or http for loopback hosts)"),
    }
    Ok(parsed.as_str().trim_end_matches('/').to_string())
}

fn validate_ws_url(raw: &str, field: &str) -> anyhow::Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || !trimmed.bytes().all(|b| b.is_ascii_graphic()) {
        bail!("{field} must contain only printable ASCII characters");
    }
    let parsed = Url::parse(trimmed).with_context(|| format!("{field} is not a valid WS URL"))?;
    if !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
        || parsed.port() == Some(0)
    {
        bail!("{field} must not include credentials, query, fragment, or port 0");
    }
    let Some(host) = parsed.host() else {
        bail!("{field} must include a host");
    };
    match parsed.scheme() {
        "wss" => {}
        "ws" if is_loopback(&host) => {}
        "ws" => bail!("{field} must use wss:// for non-loopback hosts"),
        _ => bail!("{field} scheme must be wss (or ws for loopback hosts)"),
    }
    Ok(parsed.as_str().to_string())
}

fn elapsed_ms(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}

fn step_ok(name: &str, started: Instant, detail: Option<Value>) -> StepResult {
    StepResult {
        name: name.to_string(),
        passed: true,
        latency_ms: elapsed_ms(started),
        detail,
        error: None,
    }
}

fn step_err(name: &str, started: Instant, err: String) -> StepResult {
    StepResult {
        name: name.to_string(),
        passed: false,
        latency_ms: elapsed_ms(started),
        detail: None,
        error: Some(err),
    }
}

fn finalize_report(
    mode: ProofMode,
    total_started: Instant,
    steps: Vec<StepResult>,
    extra_error: Option<String>,
) -> ProofReport {
    let mut all_errors: Vec<String> = steps
        .iter()
        .filter_map(|s| s.error.as_ref().map(|e| format!("{}: {e}", s.name)))
        .collect();
    let passed = !steps.is_empty() && steps.iter().all(|s| s.passed) && extra_error.is_none();
    if let Some(err) = extra_error {
        all_errors.push(err);
    }
    ProofReport {
        mode,
        checked_at: Utc::now(),
        passed,
        total_latency_ms: elapsed_ms(total_started),
        steps,
        error: (!all_errors.is_empty()).then(|| all_errors.join("; ")),
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();

    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(build_safe_env_filter(
            std::env::var("RUST_LOG").ok().as_deref(),
            "info,dispatch_server=info",
        ))
        .init();

    let cli = CliArgs::parse()?;
    let (report, secrets) = match cli.mode {
        ProofMode::LocalMcp => local_mcp::run_local_mcp(&cli).await,
        ProofMode::AgyLive => live_probes::run_agy_live(&cli).await,
        ProofMode::CodexLive => live_probes::run_codex_live(&cli).await,
        ProofMode::CursorProof2 => live_probes::run_cursor_proof2(&cli).await,
    };

    let redacted = render_redacted_report(&report, &secrets)?;
    println!("{redacted}");

    if !report.passed {
        let msg = report
            .error
            .unwrap_or_else(|| "runtime-proof failed".to_string());
        bail!("{}", redact_all_secrets(&msg, &secrets));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn cli_args_parse_all_modes_and_reject_invalid_flags() {
        let m1 = CliArgs::parse_from(["--mode", "local-mcp", "--mcp-bin", "/tmp/dispatch-mcp"])
            .expect("local-mcp");
        assert_eq!(m1.mode, ProofMode::LocalMcp);
        assert_eq!(m1.mcp_bin.as_deref(), Some(Path::new("/tmp/dispatch-mcp")));

        let m2 = CliArgs::parse_from([
            "agy-live",
            "--agy-bin",
            "/usr/local/bin/agy",
            "--agy-arg",
            "acp",
            "--timeout-secs",
            "15",
        ])
        .expect("agy-live positional");
        assert_eq!(m2.mode, ProofMode::AgyLive);
        assert_eq!(m2.agy_bin.as_deref(), Some("/usr/local/bin/agy"));
        assert_eq!(m2.agy_args, vec!["acp".to_string()]);
        assert_eq!(m2.timeout, Duration::from_secs(15));

        let m3 = CliArgs::parse_from([
            "--mode",
            "codex-live",
            "--ws-url",
            "wss://codex.example.invalid/ws",
            "--token-file",
            "/tmp/codex.tok",
        ])
        .expect("codex-live");
        assert_eq!(m3.mode, ProofMode::CodexLive);
        assert_eq!(m3.ws_url.as_deref(), Some("wss://codex.example.invalid/ws"));

        let m4 = CliArgs::parse_from([
            "--mode",
            "cursor-proof2",
            "--cursor-key-file",
            "/tmp/cursor.key",
            "--token-file",
            "/tmp/worker.tok",
            "--dispatch-url",
            "https://dispatch.example.invalid",
            "--repository",
            "example-org/sample-repo",
            "--branch",
            "main",
        ])
        .expect("cursor-proof2");
        assert_eq!(m4.mode, ProofMode::CursorProof2);
        assert_eq!(m4.repository.as_deref(), Some("example-org/sample-repo"));

        assert!(CliArgs::parse_from(["--mode", "unknown"]).is_err());
        assert!(CliArgs::parse_from(["--timeout-secs", "0"]).is_err());
        assert!(CliArgs::parse_from(["--mode", "local-mcp", "--timeout-secs", "999"]).is_err());
        assert!(CliArgs::parse_from(["--mode", "local-mcp", "--bogus"]).is_err());
        assert!(CliArgs::parse_from(Vec::<String>::new()).is_err());
    }

    #[test]
    fn url_validation_enforces_tls_for_remote_and_permits_loopback() {
        assert_eq!(
            validate_http_url("https://dispatch.example.invalid/", "DISPATCH_TAILNET_URL").unwrap(),
            "https://dispatch.example.invalid"
        );
        assert_eq!(
            validate_http_url("http://127.0.0.1:8080/", "DISPATCH_TAILNET_URL").unwrap(),
            "http://127.0.0.1:8080"
        );
        assert_eq!(
            validate_http_url("http://[::1]:8080", "DISPATCH_TAILNET_URL").unwrap(),
            "http://[::1]:8080"
        );
        assert!(
            validate_http_url("http://dispatch.example.invalid", "DISPATCH_TAILNET_URL").is_err()
        );
        assert!(
            validate_http_url(
                "https://user:pass@dispatch.example.invalid",
                "DISPATCH_TAILNET_URL"
            )
            .is_err()
        );
        assert!(
            validate_http_url(
                "https://dispatch.example.invalid?a=1",
                "DISPATCH_TAILNET_URL"
            )
            .is_err()
        );

        assert!(validate_ws_url("wss://codex.example.invalid/ws", "WS").is_ok());
        assert!(validate_ws_url("ws://127.0.0.1:9001/ws", "WS").is_ok());
        assert!(validate_ws_url("ws://codex.example.invalid/ws", "WS").is_err());
        assert!(validate_ws_url("https://codex.example.invalid/ws", "WS").is_err());
    }

    #[test]
    fn secret_file_loading_and_redaction_scrub_all_sensitive_tokens() {
        let dir = tempfile::tempdir().unwrap();
        let tok_path = dir.path().join("token.txt");
        fs::write(&tok_path, "  dsp_wrk_synthetic_secret_12345 \n").unwrap();

        let loaded = read_secret_file(&tok_path, "DISPATCH_WORKER_TOKEN").unwrap();
        assert_eq!(loaded.as_str(), "dsp_wrk_synthetic_secret_12345");

        let bad_path = dir.path().join("empty.txt");
        fs::write(&bad_path, "   \n").unwrap();
        assert!(read_secret_file(&bad_path, "DISPATCH_WORKER_TOKEN").is_err());

        let secrets = vec![
            Zeroizing::new("cur_synthetic_api_key_abc".to_string()),
            Zeroizing::new("dsp_wrk_synthetic_secret_12345".to_string()),
            Zeroizing::new("codex_synthetic_auth_xyz".to_string()),
            Zeroizing::new("escaped\"secret\\value".to_string()),
            Zeroizing::new("trailing_quote\"".to_string()),
            Zeroizing::new("\"leading_quote".to_string()),
            Zeroizing::new("trailing_slash\\".to_string()),
            Zeroizing::new("foo\"bar".to_string()),
        ];
        let raw = "failed with cur_synthetic_api_key_abc and dsp_wrk_synthetic_secret_12345 and codex_synthetic_auth_xyz";
        let scrubbed = redact_all_secrets(raw, &secrets);
        assert!(!scrubbed.contains("cur_synthetic_api_key_abc"));
        assert!(!scrubbed.contains("dsp_wrk_synthetic_secret_12345"));
        assert!(!scrubbed.contains("codex_synthetic_auth_xyz"));
        assert!(scrubbed.contains("[REDACTED]"));

        // Generic Bearer/prefix scrubbing runs even when `secrets` is empty.
        let empty_scrubbed = redact_all_secrets("Authorization: Bearer raw_bearer_secret_999", &[]);
        assert!(!empty_scrubbed.contains("raw_bearer_secret_999"));
        assert!(empty_scrubbed.contains("[REDACTED]"));

        // JSON-escaped secret variants (leading/trailing quotes, trailing backslashes, and
        // embedded quotes inside Bearer headers) are scrubbed while preserving valid JSON.
        let json_payload = serde_json::to_string(&json!({
            "err": "escaped\"secret\\value",
            "trailing": "trailing_quote\"",
            "leading": "\"leading_quote",
            "slash": "trailing_slash\\",
            "bearer": "Authorization: Bearer foo\"bar",
        }))
        .expect("serialize json");
        let json_scrubbed = redact_all_secrets(&json_payload, &secrets);
        for leaked in [
            "escaped",
            "trailing_quote",
            "leading_quote",
            "trailing_slash",
            "foo",
            "bar",
        ] {
            assert!(
                !json_scrubbed.contains(leaked),
                "leaked `{leaked}` in {json_scrubbed}"
            );
        }
        let reparsed: Value =
            serde_json::from_str(&json_scrubbed).expect("redacted JSON must remain valid JSON");
        assert_eq!(reparsed["err"], "[REDACTED]");
        assert_eq!(reparsed["trailing"], "[REDACTED]");
        assert_eq!(reparsed["leading"], "[REDACTED]");
        assert_eq!(reparsed["slash"], "[REDACTED]");
        assert_eq!(reparsed["bearer"], "Authorization: Bearer [REDACTED]");
    }

    #[test]
    fn render_redacted_report_preserves_valid_json_for_debug_secrets_and_quoted_bearers() {
        let quote_slash_secret = "tok\"sec_frag_q\\sec_frag_s";
        let secrets = vec![Zeroizing::new(quote_slash_secret.to_string())];
        let debug_error = format!(
            "remote status failed: {:?}",
            format!("rejected secret {quote_slash_secret}")
        );
        // Untracked Bearer token containing an embedded double quote (not in `secrets`).
        let untracked_bearer_error =
            "upstream echoed Authorization: Bearer untracked_foo\"bar_tail in body".to_string();

        let report = finalize_report(
            ProofMode::CursorProof2,
            Instant::now(),
            vec![
                step_err("debug_formatted_secret", Instant::now(), debug_error),
                step_err(
                    "untracked_quoted_bearer",
                    Instant::now(),
                    untracked_bearer_error,
                ),
            ],
            None,
        );

        let rendered = render_redacted_report(&report, &secrets).expect("render redacted report");
        let parsed: Value = serde_json::from_str(&rendered)
            .expect("rendered report must ALWAYS remain syntactically valid JSON");
        assert_eq!(parsed["passed"], false);

        for leaked in ["sec_frag_q", "sec_frag_s", "untracked_foo"] {
            assert!(
                !rendered.contains(leaked),
                "secret fragment `{leaked}` leaked in rendered report: {rendered}"
            );
        }
        assert!(
            parsed["steps"][0]["error"]
                .as_str()
                .is_some_and(|s| s.contains("[REDACTED]"))
        );
        assert!(
            parsed["steps"][1]["error"]
                .as_str()
                .is_some_and(|s| s.contains("Bearer [REDACTED]"))
        );
    }

    #[test]
    fn live_probe_status_and_stop_validators_reject_failures_and_disconnects() {
        use dispatch_core::TerminalOutcome;
        use dispatch_server::runtime::{RuntimeSessionStatus, RuntimeStopVerification};

        assert!(live_probes::is_healthy_session_status(
            &RuntimeSessionStatus::Running
        ));
        assert!(live_probes::is_healthy_session_status(
            &RuntimeSessionStatus::Succeeded { summary: None }
        ));
        assert!(!live_probes::is_healthy_session_status(
            &RuntimeSessionStatus::Failed {
                reason: "crash".to_string(),
            }
        ));
        assert!(!live_probes::is_healthy_session_status(
            &RuntimeSessionStatus::Disconnected {
                reason: "503".to_string(),
            }
        ));
        assert!(!live_probes::is_healthy_session_status(
            &RuntimeSessionStatus::Unknown {
                reason: "unknown".to_string(),
            }
        ));

        assert!(live_probes::is_acceptable_stop(
            &RuntimeStopVerification::ConfirmedStopped { detail: None }
        ));
        assert!(live_probes::is_acceptable_stop(
            &RuntimeStopVerification::AlreadyTerminal {
                outcome: TerminalOutcome::Completed,
                detail: None,
            }
        ));
        assert!(!live_probes::is_acceptable_stop(
            &RuntimeStopVerification::AlreadyTerminal {
                outcome: TerminalOutcome::Failed,
                detail: Some("crashed".to_string()),
            }
        ));
        assert!(!live_probes::is_acceptable_stop(
            &RuntimeStopVerification::Unknown {
                reason: "timeout".to_string(),
            }
        ));
    }

    #[test]
    fn local_mcp_json_summary_schema_matches_contract() {
        let report = finalize_report(
            ProofMode::LocalMcp,
            Instant::now(),
            vec![
                step_ok(
                    "provision_loopback_server",
                    Instant::now(),
                    Some(json!({ "server_url": "http://127.0.0.1:12345" })),
                ),
                step_ok(
                    "mcp_stop_ticket_directive",
                    Instant::now(),
                    Some(json!({ "should_stop": true, "stop_scope": "ticket" })),
                ),
            ],
            None,
        );
        let value: Value = serde_json::to_value(&report).expect("serialize report");
        assert_eq!(value["mode"], "local-mcp");
        assert_eq!(value["passed"], true);
        assert!(value["checked_at"].is_string());
        assert!(value["total_latency_ms"].is_u64());
        assert_eq!(value["steps"].as_array().map(Vec::len), Some(2));
        assert!(value.get("error").is_none());
    }
}
