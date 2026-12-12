//! Opt-in live verification CLI for native Linear `actor=app` OAuth agent identities,
//! attributed comment posting (preserving human assignee), and `<2s` `AgentSession` acks.
//!
//! Environment variables:
//! - `LINEAR_AGENT_ACCESS_TOKEN` (required unless `--token-file` is passed): `actor=app` OAuth bearer token.
//! - `LINEAR_GRAPHQL_URL` (optional): overrides `https://api.linear.app/graphql`.
//! - `LINEAR_TEST_ISSUE_ID` (optional): when set, posts a synthetic attributed comment and verifies
//!   that the issue's human `assignee` remained unchanged.
//! - `LINEAR_TEST_SESSION_ID` (optional): when set, sends an immediate `agentActivityCreate`
//!   acknowledgement and asserts RPC latency `<2000ms`.
//! - `LINEAR_TEST_COMMENT_BODY` (optional): custom comment body when `LINEAR_TEST_ISSUE_ID` is set.
//! - `LINEAR_ACK_TIMEOUT_MS` (optional): bounded ack timeout in milliseconds (default `1400`).
//!
//! Usage:
//! ```text
//! cargo run -p dispatch-server --bin linear-identity-proof [-- --token-file PATH] [--graphql-url URL]
//! ```

use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Context, bail};
use chrono::{DateTime, Utc};
use dispatch_server::linear_identities::{
    AgentActivityKind, CreateAgentActivityInput, DEFAULT_ACK_HTTP_TIMEOUT, DEFAULT_ACK_SLA,
    DEFAULT_LINEAR_GRAPHQL_URL, LinearAgentGraphqlClient, LinearIdentitiesConfig,
    LinearViewerIdentity, OAuthSecret, ReqwestLinearAgentGraphqlClient,
};
use dispatch_server::linear_subscriptions::{build_safe_env_filter, redact_secret_occurrences};
use serde::Serialize;

const MAX_SECRET_FILE_BYTES: u64 = 16 * 1024;
const DEFAULT_COMMENT_BODY: &str =
    "Dispatch native actor=app identity verification comment (automated check).";
const DEFAULT_ACK_BODY: &str = "Request received — verifying immediate AgentSession ack latency.";

struct CliArgs {
    token_file: Option<PathBuf>,
    graphql_url: String,
    test_issue_id: Option<String>,
    test_session_id: Option<String>,
    comment_body: String,
    ack_timeout: Duration,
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
        let mut args = iter.into_iter().map(Into::into);
        let mut token_file = None;
        let mut graphql_url = std::env::var("LINEAR_GRAPHQL_URL")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| DEFAULT_LINEAR_GRAPHQL_URL.to_string());
        let mut test_issue_id = non_empty_env("LINEAR_TEST_ISSUE_ID");
        let mut test_session_id = non_empty_env("LINEAR_TEST_SESSION_ID");
        let mut comment_body = non_empty_env("LINEAR_TEST_COMMENT_BODY")
            .unwrap_or_else(|| DEFAULT_COMMENT_BODY.to_string());
        let mut ack_timeout = match non_empty_env("LINEAR_ACK_TIMEOUT_MS") {
            Some(raw) => {
                let ms: u64 = raw
                    .parse()
                    .context("LINEAR_ACK_TIMEOUT_MS must be a valid unsigned integer")?;
                Duration::from_millis(ms)
            }
            None => DEFAULT_ACK_HTTP_TIMEOUT,
        };

        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--token-file" => {
                    let val = args.next().context("--token-file requires a path")?;
                    token_file = Some(PathBuf::from(val));
                }
                "--graphql-url" => {
                    graphql_url = args.next().context("--graphql-url requires a URL")?;
                }
                "--issue-id" => {
                    test_issue_id = Some(args.next().context("--issue-id requires an ID")?);
                }
                "--session-id" => {
                    test_session_id = Some(args.next().context("--session-id requires an ID")?);
                }
                "--comment-body" => {
                    comment_body = args
                        .next()
                        .context("--comment-body requires a non-empty string")?;
                }
                "--ack-timeout-ms" => {
                    let raw = args
                        .next()
                        .context("--ack-timeout-ms requires milliseconds")?;
                    let ms: u64 = raw
                        .parse()
                        .context("--ack-timeout-ms must be a valid unsigned integer")?;
                    ack_timeout = Duration::from_millis(ms);
                }
                "-h" | "--help" => {
                    println!(
                        "linear-identity-proof [options]\n\
                         \n\
                         Verifies live Linear `actor=app` OAuth agent identity, optional attributed\n\
                         comment posting (confirming human assignee is preserved), and optional\n\
                         <2s AgentSession activity acknowledgement.\n\
                         \n\
                         Options:\n\
                           --token-file <path>      Read bearer token from file (fallback: LINEAR_AGENT_ACCESS_TOKEN)\n\
                           --graphql-url <url>      Linear GraphQL endpoint (default: {DEFAULT_LINEAR_GRAPHQL_URL})\n\
                           --issue-id <id>          Optional issue ID for attributed comment check (env: LINEAR_TEST_ISSUE_ID)\n\
                           --session-id <id>        Optional AgentSession ID for <2s ack check (env: LINEAR_TEST_SESSION_ID)\n\
                           --comment-body <text>    Optional comment body (env: LINEAR_TEST_COMMENT_BODY)\n\
                           --ack-timeout-ms <ms>    Bounded ack HTTP timeout in ms (default: 1400, env: LINEAR_ACK_TIMEOUT_MS)"
                    );
                    std::process::exit(0);
                }
                other => bail!("unrecognized argument: {other}"),
            }
        }

        if ack_timeout.is_zero() || ack_timeout > DEFAULT_ACK_SLA {
            bail!(
                "ack timeout ({ack_timeout:?}) must be > 0 and <= {:?}",
                DEFAULT_ACK_SLA
            );
        }

        Ok(Self {
            token_file,
            graphql_url,
            test_issue_id,
            test_session_id,
            comment_body,
            ack_timeout,
        })
    }
}

fn non_empty_env(key: &str) -> Option<String> {
    std::env::var(key)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

fn read_secret_file(path: &Path) -> anyhow::Result<OAuthSecret> {
    let file = fs::File::open(path)
        .with_context(|| format!("failed to open OAuth token file {}", path.display()))?;
    let mut buf = Vec::new();
    file.take(MAX_SECRET_FILE_BYTES + 1)
        .read_to_end(&mut buf)
        .with_context(|| format!("failed to read OAuth token file {}", path.display()))?;
    if buf.len() as u64 > MAX_SECRET_FILE_BYTES {
        bail!(
            "OAuth token file {} exceeds maximum allowed size of {MAX_SECRET_FILE_BYTES} bytes",
            path.display()
        );
    }
    let raw = String::from_utf8(buf)
        .with_context(|| format!("OAuth token file {} is not valid UTF-8", path.display()))?;
    let secret = OAuthSecret::new_bearer_token(raw);
    secret
        .validate_non_empty("LINEAR_AGENT_ACCESS_TOKEN")
        .context("OAuth token file is empty or contains invalid characters")?;
    Ok(secret)
}

fn load_token(cli: &CliArgs) -> anyhow::Result<OAuthSecret> {
    if let Some(ref path) = cli.token_file {
        return read_secret_file(path);
    }
    let raw = std::env::var("LINEAR_AGENT_ACCESS_TOKEN")
        .context("LINEAR_AGENT_ACCESS_TOKEN is not set and --token-file was not provided")?;
    let secret = OAuthSecret::new_bearer_token(raw);
    secret
        .validate_non_empty("LINEAR_AGENT_ACCESS_TOKEN")
        .context("LINEAR_AGENT_ACCESS_TOKEN is empty or contains invalid characters")?;
    Ok(secret)
}

#[derive(Debug, Serialize)]
struct ViewerCheckSummary {
    passed: bool,
    latency_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    viewer: Option<LinearViewerIdentity>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

#[derive(Debug, Serialize)]
struct CommentCheckSummary {
    passed: bool,
    latency_ms: u64,
    issue_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    comment_id: Option<String>,
    human_assignee_preserved: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    author_matches_viewer: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

#[derive(Debug, Serialize)]
struct AckCheckSummary {
    passed: bool,
    session_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    activity_id: Option<String>,
    rpc_latency_ms: u64,
    within_sla_2000ms: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

#[derive(Debug, Serialize)]
struct ProofReport {
    checked_at: DateTime<Utc>,
    graphql_url: String,
    viewer_check: ViewerCheckSummary,
    #[serde(skip_serializing_if = "Option::is_none")]
    comment_check: Option<CommentCheckSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ack_check: Option<AckCheckSummary>,
    passed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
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
    let token = load_token(&cli)?;

    let config = LinearIdentitiesConfig {
        graphql_url: cli.graphql_url.clone(),
        ack_http_timeout: cli.ack_timeout,
        ..LinearIdentitiesConfig::default()
    };
    config
        .validate()
        .context("invalid Linear identities configuration")?;

    let client = ReqwestLinearAgentGraphqlClient::new(config)
        .context("failed to initialize Linear GraphQL client")?;

    let report = run_proof(&client, &cli, &token).await;
    let rendered = serde_json::to_string_pretty(&report)?;
    // Defense-in-depth redaction pass before printing stdout JSON.
    let redacted = redact_secret_occurrences(&rendered, token.expose());
    println!("{redacted}");

    if !report.passed {
        bail!(
            "{}",
            report
                .error
                .unwrap_or_else(|| "linear-identity-proof failed".to_string())
        );
    }

    Ok(())
}

async fn run_proof(
    client: &dyn LinearAgentGraphqlClient,
    cli: &CliArgs,
    token: &OAuthSecret,
) -> ProofReport {
    let mut errors = Vec::new();

    // 1. Verify `viewer` returns native `actor=app` identity metadata.
    let viewer_started = Instant::now();
    let viewer_check = match client.query_viewer(token).await {
        Ok(viewer) => {
            let latency_ms =
                u64::try_from(viewer_started.elapsed().as_millis()).unwrap_or(u64::MAX);
            let is_app_ok = viewer.is_app == Some(true);
            let is_me_ok = viewer.is_me.unwrap_or(true);
            let passed = is_app_ok && is_me_ok;
            let error = if !is_app_ok {
                let msg = format!(
                    "authenticated viewer is not an `actor=app` identity (`viewer.app` = {:?})",
                    viewer.is_app
                );
                errors.push(msg.clone());
                Some(msg)
            } else if !is_me_ok {
                let msg = "authenticated viewer reported `isMe = false`".to_string();
                errors.push(msg.clone());
                Some(msg)
            } else {
                None
            };
            ViewerCheckSummary {
                passed,
                latency_ms,
                viewer: Some(viewer),
                error,
            }
        }
        Err(err) => {
            let msg = redact_secret_occurrences(&err.to_string(), token.expose());
            errors.push(format!("viewer check failed: {msg}"));
            ViewerCheckSummary {
                passed: false,
                latency_ms: u64::try_from(viewer_started.elapsed().as_millis()).unwrap_or(u64::MAX),
                viewer: None,
                error: Some(msg),
            }
        }
    };

    let viewer_id = viewer_check.viewer.as_ref().map(|v| v.id.clone());

    // 2. Optional attributed comment posting while verifying human assignee stays untouched.
    let comment_check = if let Some(issue_id) = cli.test_issue_id.as_deref() {
        let started = Instant::now();
        let before = client.get_issue_assignment(token, issue_id).await;
        match before {
            Ok(before_snap) => {
                match client
                    .post_attributed_comment_raw(token, issue_id, &cli.comment_body)
                    .await
                {
                    Ok(comment) => {
                        let after = client.get_issue_assignment(token, issue_id).await;
                        let latency_ms =
                            u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
                        match after {
                            Ok(after_snap) => {
                                let human_assignee_preserved =
                                    before_snap.assignee_id == after_snap.assignee_id;
                                let author_matches_viewer =
                                    match (comment.author_id.as_deref(), viewer_id.as_deref()) {
                                        (Some(author), Some(viewer)) => Some(author == viewer),
                                        _ => None,
                                    };
                                let passed = comment.success
                                    && human_assignee_preserved
                                    && author_matches_viewer.unwrap_or(true);
                                let error = if !human_assignee_preserved {
                                    let msg =
                                        "human assignee changed unexpectedly after posting comment"
                                            .to_string();
                                    errors.push(msg.clone());
                                    Some(msg)
                                } else if author_matches_viewer == Some(false) {
                                    let msg = "posted comment author did not match authenticated app viewer"
                                        .to_string();
                                    errors.push(msg.clone());
                                    Some(msg)
                                } else {
                                    None
                                };
                                Some(CommentCheckSummary {
                                    passed,
                                    latency_ms,
                                    issue_id: issue_id.to_string(),
                                    comment_id: Some(comment.comment_id),
                                    human_assignee_preserved,
                                    author_matches_viewer,
                                    error,
                                })
                            }
                            Err(err) => {
                                let msg =
                                    redact_secret_occurrences(&err.to_string(), token.expose());
                                errors
                                    .push(format!("post-comment issue verification failed: {msg}"));
                                Some(CommentCheckSummary {
                                    passed: false,
                                    latency_ms,
                                    issue_id: issue_id.to_string(),
                                    comment_id: Some(comment.comment_id),
                                    human_assignee_preserved: false,
                                    author_matches_viewer: None,
                                    error: Some(msg),
                                })
                            }
                        }
                    }
                    Err(err) => {
                        let msg = redact_secret_occurrences(&err.to_string(), token.expose());
                        errors.push(format!("commentCreate failed: {msg}"));
                        Some(CommentCheckSummary {
                            passed: false,
                            latency_ms: u64::try_from(started.elapsed().as_millis())
                                .unwrap_or(u64::MAX),
                            issue_id: issue_id.to_string(),
                            comment_id: None,
                            human_assignee_preserved: false,
                            author_matches_viewer: None,
                            error: Some(msg),
                        })
                    }
                }
            }
            Err(err) => {
                let msg = redact_secret_occurrences(&err.to_string(), token.expose());
                errors.push(format!("pre-comment issue query failed: {msg}"));
                Some(CommentCheckSummary {
                    passed: false,
                    latency_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                    issue_id: issue_id.to_string(),
                    comment_id: None,
                    human_assignee_preserved: false,
                    author_matches_viewer: None,
                    error: Some(msg),
                })
            }
        }
    } else {
        None
    };

    // 3. Optional `<2s` `agentActivityCreate` ack latency check.
    let ack_check = if let Some(session_id) = cli.test_session_id.as_deref() {
        let started = Instant::now();
        let input = CreateAgentActivityInput {
            agent_session_id: session_id.to_string(),
            kind: AgentActivityKind::Thought,
            body: DEFAULT_ACK_BODY.to_string(),
            ephemeral: true,
        };
        match client
            .create_agent_activity_raw(token, &input, Some(cli.ack_timeout))
            .await
        {
            Ok(created) => {
                let within_sla_2000ms = created.success
                    && created.rpc_latency_ms
                        <= u64::try_from(DEFAULT_ACK_SLA.as_millis()).unwrap_or(2_000);
                let error = if !within_sla_2000ms {
                    let msg = format!(
                        "agentActivityCreate ack latency {}ms exceeded 2000ms SLA",
                        created.rpc_latency_ms
                    );
                    errors.push(msg.clone());
                    Some(msg)
                } else {
                    None
                };
                Some(AckCheckSummary {
                    passed: within_sla_2000ms,
                    session_id: session_id.to_string(),
                    activity_id: Some(created.activity_id),
                    rpc_latency_ms: created.rpc_latency_ms,
                    within_sla_2000ms,
                    error,
                })
            }
            Err(err) => {
                let msg = redact_secret_occurrences(&err.to_string(), token.expose());
                errors.push(format!("agentActivityCreate failed: {msg}"));
                Some(AckCheckSummary {
                    passed: false,
                    session_id: session_id.to_string(),
                    activity_id: None,
                    rpc_latency_ms: u64::try_from(started.elapsed().as_millis())
                        .unwrap_or(u64::MAX),
                    within_sla_2000ms: false,
                    error: Some(msg),
                })
            }
        }
    } else {
        None
    };

    let passed = viewer_check.passed
        && comment_check.as_ref().is_none_or(|c| c.passed)
        && ack_check.as_ref().is_none_or(|a| a.passed);

    ProofReport {
        checked_at: Utc::now(),
        graphql_url: cli.graphql_url.clone(),
        viewer_check,
        comment_check,
        ack_check,
        passed,
        error: (!errors.is_empty()).then(|| errors.join("; ")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_args_parse_flags_and_reject_excessive_ack_timeout() {
        let parsed = CliArgs::parse_from([
            "--graphql-url",
            "http://127.0.0.1:18080/graphql",
            "--issue-id",
            "issue-1",
            "--session-id",
            "session-1",
            "--ack-timeout-ms",
            "1200",
        ])
        .expect("valid cli args");
        assert_eq!(parsed.graphql_url, "http://127.0.0.1:18080/graphql");
        assert_eq!(parsed.test_issue_id.as_deref(), Some("issue-1"));
        assert_eq!(parsed.test_session_id.as_deref(), Some("session-1"));
        assert_eq!(parsed.ack_timeout, Duration::from_millis(1200));

        assert!(CliArgs::parse_from(["--ack-timeout-ms", "2500"]).is_err());
        assert!(CliArgs::parse_from(["--ack-timeout-ms", "0"]).is_err());
    }
}
