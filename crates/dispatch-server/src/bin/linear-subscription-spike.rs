//! Focused CLI binary for validating private outbound Linear GraphQL subscriptions
//! (`graphql-transport-ws` over `tokio-tungstenite`) and watermark catch-up (`reqwest`).
//!
//! Usage:
//!   cargo run -p dispatch-server --bin linear-subscription-spike -- probe [--api-key-file PATH | --oauth-token-file PATH] [--agent-session] [--report PATH]
//!   cargo run -p dispatch-server --bin linear-subscription-spike -- watch [--oauth-token-file PATH] [--profile core|agent-session|all] [--ack-thought] [--duration-secs 60] [--simulate-disconnect-after-secs 20]

use std::collections::HashSet;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, bail};
use chrono::{Duration as ChronoDuration, Utc};
use dispatch_server::linear_subscriptions::{
    AgentSessionLatencyMeasurement, DEFAULT_LINEAR_HTTP_URL, DEFAULT_LINEAR_WS_URL, EventSource,
    LINEAR_AGENT_SESSION_SLA_MS, LinearAuth, LinearHttpClient, LinearSubscriptionClient,
    LinearSubscriptionConfig, LiveProbeReport, NormalizedLinearEvent, ResourceKind,
    ResourceWatermarks, SessionCommand, SubscriptionOperation, TARGET_IMMEDIATE_ACK_MS,
    build_agent_subscription_probe_operations, build_safe_env_filter,
    default_agent_session_subscription_for_field, default_agent_session_subscriptions,
    default_linear_subscription_for_field, default_linear_subscriptions,
    evaluate_agent_session_gate, evaluate_private_subscription_gate, is_create_action,
    redact_secret_occurrences,
};
use tokio::sync::{Semaphore, mpsc};
use tokio::task::JoinSet;

const MAX_CONCURRENT_ACK_REQUESTS: usize = 8;
const MAX_SECRET_FILE_BYTES: u64 = 16 * 1024;
const MAX_CATCHUP_LOOKBACK_MINS: i64 = 525_600;

fn is_live_agent_session_creation(event: &NormalizedLinearEvent) -> bool {
    event.resource == ResourceKind::AgentSession
        && event.source == EventSource::Subscription
        && is_create_action(&event.action)
}

fn should_send_immediate_thought_ack(event: &NormalizedLinearEvent, ack_thought: bool) -> bool {
    ack_thought && is_live_agent_session_creation(event)
}

#[derive(Debug, PartialEq, Eq)]
enum Command {
    Probe,
    Watch,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AuthModeArg {
    Auto,
    ApiKey,
    OAuth,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SubscriptionProfile {
    Core,
    AgentSession,
    All,
}

struct CliArgs {
    command: Command,
    auth_mode: AuthModeArg,
    api_key_file: Option<PathBuf>,
    oauth_token_file: Option<PathBuf>,
    http_url: String,
    ws_url: String,
    report_path: Option<PathBuf>,
    subscription_query: Option<String>,
    profile: SubscriptionProfile,
    agent_session_probe: bool,
    ack_thought: bool,
    enable_agent_catchup: bool,
    duration_secs: u64,
    keepalive_interval_secs: Option<u64>,
    reconnect_backoff_ms: Option<u64>,
    simulate_disconnect_after_secs: Option<u64>,
    catchup_lookback_mins: i64,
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
        let mut command = Command::Probe;
        let mut auth_mode = AuthModeArg::Auto;
        let mut api_key_file = None;
        let mut oauth_token_file = None;
        let mut http_url =
            std::env::var("LINEAR_GRAPHQL_URL").unwrap_or_else(|_| DEFAULT_LINEAR_HTTP_URL.into());
        let mut ws_url =
            std::env::var("LINEAR_WS_URL").unwrap_or_else(|_| DEFAULT_LINEAR_WS_URL.into());
        let mut report_path = None;
        let mut subscription_query = None;
        let mut profile = SubscriptionProfile::Core;
        let mut profile_explicit = false;
        let mut agent_session_probe = false;
        let mut ack_thought = false;
        let mut enable_agent_catchup = false;
        let mut duration_secs = 60_u64;
        let mut keepalive_interval_secs = None;
        let mut reconnect_backoff_ms = None;
        let mut simulate_disconnect_after_secs = None;
        let mut catchup_lookback_mins = 60_i64;

        while let Some(arg) = args.next() {
            match arg.as_str() {
                "probe" => command = Command::Probe,
                "watch" => command = Command::Watch,
                "--auth-mode" => {
                    let raw = args
                        .next()
                        .context("--auth-mode requires auto, api-key, or oauth")?;
                    auth_mode = match raw.as_str() {
                        "auto" => AuthModeArg::Auto,
                        "api-key" => AuthModeArg::ApiKey,
                        "oauth" => AuthModeArg::OAuth,
                        other => {
                            bail!("invalid --auth-mode `{other}` (expected auto|api-key|oauth)")
                        }
                    };
                }
                "--api-key-file" => {
                    let val = args.next().context("--api-key-file requires a path")?;
                    api_key_file = Some(PathBuf::from(val));
                }
                "--oauth-token-file" => {
                    let val = args.next().context("--oauth-token-file requires a path")?;
                    oauth_token_file = Some(PathBuf::from(val));
                }
                "--profile" => {
                    let raw = args
                        .next()
                        .context("--profile requires core, agent-session, or all")?;
                    profile = match raw.as_str() {
                        "core" => SubscriptionProfile::Core,
                        "agent-session" => SubscriptionProfile::AgentSession,
                        "all" => SubscriptionProfile::All,
                        other => {
                            bail!("invalid --profile `{other}` (expected core|agent-session|all)")
                        }
                    };
                    profile_explicit = true;
                }
                "--agent-session" => agent_session_probe = true,
                "--ack-thought" => ack_thought = true,
                "--enable-agent-catchup" => enable_agent_catchup = true,
                "--http-url" => {
                    http_url = args.next().context("--http-url requires a URL")?;
                }
                "--ws-url" => {
                    ws_url = args.next().context("--ws-url requires a URL")?;
                }
                "--report" => {
                    let val = args.next().context("--report requires a file path")?;
                    report_path = Some(PathBuf::from(val));
                }
                "--subscription-query" => {
                    subscription_query = Some(
                        args.next()
                            .context("--subscription-query requires a query")?,
                    );
                }
                "--duration-secs" => {
                    let raw = args.next().context("--duration-secs requires seconds")?;
                    duration_secs = raw.parse().context("invalid --duration-secs")?;
                }
                "--keepalive-interval-secs" => {
                    let raw = args
                        .next()
                        .context("--keepalive-interval-secs requires seconds")?;
                    keepalive_interval_secs =
                        Some(raw.parse().context("invalid --keepalive-interval-secs")?);
                }
                "--reconnect-backoff-ms" => {
                    let raw = args
                        .next()
                        .context("--reconnect-backoff-ms requires milliseconds")?;
                    reconnect_backoff_ms =
                        Some(raw.parse().context("invalid --reconnect-backoff-ms")?);
                }
                "--simulate-disconnect-after-secs" => {
                    let raw = args
                        .next()
                        .context("--simulate-disconnect-after-secs requires seconds")?;
                    simulate_disconnect_after_secs = Some(
                        raw.parse()
                            .context("invalid --simulate-disconnect-after-secs")?,
                    );
                }
                "--catchup-lookback-mins" => {
                    let raw = args
                        .next()
                        .context("--catchup-lookback-mins requires minutes")?;
                    catchup_lookback_mins =
                        raw.parse().context("invalid --catchup-lookback-mins")?;
                }
                "-h" | "--help" => {
                    println!(
                        "linear-subscription-spike <probe|watch> [options]\n\
                         \n\
                         Options:\n\
                           --auth-mode <auto|api-key|oauth>        Credential mode (default: auto)\n\
                           --api-key-file <path>                   Read Linear Personal API key from file (fallback: LINEAR_API_KEY env)\n\
                           --oauth-token-file <path>               Read Linear OAuth Bearer token from file (fallback: LINEAR_OAUTH_TOKEN env)\n\
                           --agent-session                         Include AgentSession/AgentActivity schema & subscription probe\n\
                           --profile <core|agent-session|all>      Subscription set for `watch` (default: core, or agent-session with --ack-thought)\n\
                           --ack-thought                           Send immediate ephemeral AgentActivity thought ack on live AgentSession creation events\n\
                           --enable-agent-catchup                  Include agentSessions in HTTP watermark catch-up\n\
                           --http-url <url>                        GraphQL HTTP endpoint (default: {DEFAULT_LINEAR_HTTP_URL})\n\
                           --ws-url <url>                          GraphQL WS endpoint (default: {DEFAULT_LINEAR_WS_URL})\n\
                           --report <path>                         Write redacted JSON report to file\n\
                           --subscription-query <graphql>          Custom GraphQL subscription query (overrides --profile)\n\
                           --duration-secs <secs>                  Watch duration before graceful shutdown (default: 60)\n\
                           --keepalive-interval-secs <secs>        Client keepalive ping interval in seconds (default: 25)\n\
                           --simulate-disconnect-after-secs <secs> Trigger a simulated disconnect during `watch`\n\
                           --catchup-lookback-mins <mins>          Lookback window for HTTP catch-up probe (1..={MAX_CATCHUP_LOOKBACK_MINS}, default: 60)"
                    );
                    std::process::exit(0);
                }
                other => bail!("unrecognized argument: {other}"),
            }
        }

        if api_key_file.is_some() && oauth_token_file.is_some() {
            bail!("cannot pass both --api-key-file and --oauth-token-file");
        }
        if !(1..=MAX_CATCHUP_LOOKBACK_MINS).contains(&catchup_lookback_mins) {
            bail!("--catchup-lookback-mins must be between 1 and {MAX_CATCHUP_LOOKBACK_MINS}");
        }
        if ack_thought && subscription_query.is_none() {
            if !profile_explicit {
                profile = SubscriptionProfile::AgentSession;
            } else if profile == SubscriptionProfile::Core {
                bail!(
                    "--ack-thought cannot be used with --profile core unless --subscription-query is provided (use --profile agent-session or --profile all)"
                );
            }
        }

        Ok(Self {
            command,
            auth_mode,
            api_key_file,
            oauth_token_file,
            http_url,
            ws_url,
            report_path,
            subscription_query,
            profile,
            agent_session_probe,
            ack_thought,
            enable_agent_catchup,
            duration_secs,
            keepalive_interval_secs,
            reconnect_backoff_ms,
            simulate_disconnect_after_secs,
            catchup_lookback_mins,
        })
    }
}

fn read_secret_file(path: &Path, label: &str) -> anyhow::Result<String> {
    let file = fs::File::open(path)
        .with_context(|| format!("failed to open {label} file {}", path.display()))?;
    let mut buf = Vec::new();
    file.take(MAX_SECRET_FILE_BYTES + 1)
        .read_to_end(&mut buf)
        .with_context(|| format!("failed to read {label} file {}", path.display()))?;
    if buf.len() as u64 > MAX_SECRET_FILE_BYTES {
        bail!(
            "{label} file {} exceeds maximum allowed size of {MAX_SECRET_FILE_BYTES} bytes",
            path.display()
        );
    }
    let raw = String::from_utf8(buf)
        .with_context(|| format!("{label} file {} is not valid UTF-8", path.display()))?;
    let trimmed = raw.trim().to_string();
    if trimmed.is_empty() {
        bail!("{label} file {} is empty", path.display());
    }
    Ok(trimmed)
}

fn load_auth(cli: &CliArgs) -> anyhow::Result<LinearAuth> {
    if let Some(path) = cli.oauth_token_file.as_ref() {
        if cli.auth_mode == AuthModeArg::ApiKey {
            bail!("--oauth-token-file conflicts with --auth-mode api-key");
        }
        return Ok(LinearAuth::oauth_bearer(read_secret_file(
            path,
            "OAuth token",
        )?));
    }
    if let Some(path) = cli.api_key_file.as_ref() {
        if cli.auth_mode == AuthModeArg::OAuth {
            bail!("--api-key-file conflicts with --auth-mode oauth");
        }
        return Ok(LinearAuth::personal_api_key(read_secret_file(
            path, "API key",
        )?));
    }

    match cli.auth_mode {
        AuthModeArg::OAuth => {
            let raw = std::env::var("LINEAR_OAUTH_TOKEN")
                .context("LINEAR_OAUTH_TOKEN is not set and --oauth-token-file was not provided")?;
            let trimmed = raw.trim().to_string();
            if trimmed.is_empty() {
                bail!("LINEAR_OAUTH_TOKEN is empty");
            }
            Ok(LinearAuth::oauth_bearer(trimmed))
        }
        AuthModeArg::ApiKey => {
            let raw = std::env::var("LINEAR_API_KEY")
                .context("LINEAR_API_KEY is not set and --api-key-file was not provided")?;
            let trimmed = raw.trim().to_string();
            if trimmed.is_empty() {
                bail!("LINEAR_API_KEY is empty");
            }
            Ok(LinearAuth::personal_api_key(trimmed))
        }
        AuthModeArg::Auto => {
            if let Ok(raw) = std::env::var("LINEAR_OAUTH_TOKEN") {
                let trimmed = raw.trim().to_string();
                if !trimmed.is_empty() {
                    return Ok(LinearAuth::oauth_bearer(trimmed));
                }
            }
            let raw = std::env::var("LINEAR_API_KEY").context(
                "neither LINEAR_OAUTH_TOKEN nor LINEAR_API_KEY is set and no credential file was provided",
            )?;
            let trimmed = raw.trim().to_string();
            if trimmed.is_empty() {
                bail!("LINEAR_API_KEY is empty");
            }
            Ok(LinearAuth::personal_api_key(trimmed))
        }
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
    let auth = load_auth(&cli)?;
    let include_agent_probe = cli.agent_session_probe || matches!(auth, LinearAuth::OAuthBearer(_));

    let mut config = LinearSubscriptionConfig::new(auth)?;
    config.http_url = cli.http_url;
    config.ws_url = cli.ws_url;
    config.enable_agent_session_catchup = cli.enable_agent_catchup;
    if let Some(interval_secs) = cli.keepalive_interval_secs {
        config.keepalive_interval = Duration::from_secs(interval_secs.max(1));
    }
    if let Some(backoff_ms) = cli.reconnect_backoff_ms {
        let initial = Duration::from_millis(backoff_ms.max(1));
        config.backoff.initial = initial;
        if config.backoff.max < initial {
            config.backoff.max = initial;
        }
    }
    config.validate()?;

    match cli.command {
        Command::Probe => {
            run_probe(
                config,
                cli.catchup_lookback_mins,
                include_agent_probe,
                cli.report_path,
            )
            .await
        }
        Command::Watch => {
            let operations =
                resolve_watch_operations(&config, cli.profile, cli.subscription_query).await?;
            run_watch(
                config,
                operations,
                cli.duration_secs,
                cli.simulate_disconnect_after_secs,
                cli.ack_thought,
                cli.report_path,
            )
            .await
        }
    }
}

async fn resolve_watch_operations(
    config: &LinearSubscriptionConfig,
    profile: SubscriptionProfile,
    subscription_query: Option<String>,
) -> anyhow::Result<Vec<SubscriptionOperation>> {
    if let Some(query) = subscription_query {
        return Ok(vec![SubscriptionOperation::new("sub-1", query)]);
    }
    if profile == SubscriptionProfile::Core {
        return Ok(default_linear_subscriptions());
    }

    // Derive `AgentSession` / `AgentActivity` watch subscriptions from the same schema-aware
    // builder used by `probe` under a single bounded `http_timeout` deadline. Object-field
    // lookups run concurrently inside `introspect_agent_watch_schema` so a partial failure or
    // timeout preserves already-discovered subscription roots and falls back per-field to rich
    // defaults (never subscribing with timestamp-less `{ id }`).
    let discovery_result = async {
        let http_client = LinearHttpClient::new(
            config.http_url.clone(),
            config.auth.clone(),
            config.http_timeout,
        )?
        .with_max_response_bytes(config.max_http_response_bytes)?;
        let agent_schema = http_client
            .introspect_agent_watch_schema(config.http_timeout)
            .await?;
        Ok::<_, anyhow::Error>(agent_schema)
    }
    .await;

    let agent_ops = match discovery_result {
        Ok(agent_schema) => {
            if !agent_schema.graphql_errors.is_empty() {
                tracing::warn!(
                    errors = %agent_schema.graphql_errors.join("; "),
                    "partial GraphQL errors during watch schema discovery; using default selection fallback where object fields are missing"
                );
            }
            let built = build_agent_subscription_probe_operations(&agent_schema);
            let mut ops = Vec::new();
            for (field_name, op) in built {
                if !matches!(
                    field_name.as_str(),
                    "agentSessionCreated"
                        | "agentSessionUpdated"
                        | "agentSessionPrompted"
                        | "agentActivityCreated"
                ) {
                    continue;
                }
                let return_type = agent_schema
                    .agent_subscription_fields
                    .iter()
                    .find(|f| f.name == field_name)
                    .map(|f| {
                        f.return_type
                            .trim_matches(|c| c == '!' || c == '[' || c == ']')
                    });
                let missing_object_fields = match return_type {
                    Some("AgentSession") => agent_schema.agent_session_type_fields.is_empty(),
                    Some("AgentActivity") => agent_schema.agent_activity_type_fields.is_empty(),
                    _ => false,
                };
                if missing_object_fields {
                    if let Some(default_op) =
                        default_agent_session_subscription_for_field(&field_name)
                    {
                        tracing::warn!(
                            field = %field_name,
                            "watch schema discovery returned no object fields for subscription type; falling back to default selection"
                        );
                        ops.push(default_op);
                    } else {
                        ops.push(op);
                    }
                } else {
                    ops.push(op);
                }
            }
            ops
        }
        Err(err) => {
            tracing::warn!(
                error = %redact_secret_occurrences(&err.to_string(), config.auth.raw_secret()),
                "schema introspection for watch profile failed; falling back to default AgentSession subscriptions"
            );
            Vec::new()
        }
    };

    let agent_ops = if agent_ops.is_empty() {
        default_agent_session_subscriptions()
    } else {
        agent_ops
    };

    match profile {
        SubscriptionProfile::Core => Ok(default_linear_subscriptions()),
        SubscriptionProfile::AgentSession => Ok(agent_ops),
        SubscriptionProfile::All => {
            let mut ops = default_linear_subscriptions();
            ops.extend(agent_ops);
            Ok(ops)
        }
    }
}

async fn run_probe(
    config: LinearSubscriptionConfig,
    catchup_lookback_mins: i64,
    include_agent_probe: bool,
    report_path: Option<PathBuf>,
) -> anyhow::Result<()> {
    let http_client = LinearHttpClient::new(
        config.http_url.clone(),
        config.auth.clone(),
        config.http_timeout,
    )?
    .with_max_response_bytes(config.max_http_response_bytes)?;
    let ws_client = LinearSubscriptionClient::new(config.clone())?;

    let schema = http_client
        .introspect_schema()
        .await
        .context("failed to introspect Linear GraphQL schema")?;
    let probe_operation =
        if schema.subscription_type_name.is_some() && !schema.subscription_fields.is_empty() {
            schema
                .subscription_fields
                .iter()
                .find_map(|f| default_linear_subscription_for_field(&f.name))
                .or_else(|| {
                    schema.subscription_fields.first().map(|f| {
                        SubscriptionOperation::new(
                            "probe-sub",
                            format!("subscription DispatchProbe {{ {} {{ id }} }}", f.name),
                        )
                    })
                })
        } else {
            None
        };
    let websocket = ws_client
        .probe_websocket_endpoint_with_subscription(probe_operation.as_ref())
        .await;
    let since = Utc::now() - ChronoDuration::minutes(catchup_lookback_mins.max(1));
    let catchup = http_client
        .probe_catchup(since, config.catchup_limit_per_resource)
        .await;
    let agent_session_catchup = if config.enable_agent_session_catchup {
        let agent_windows = ResourceWatermarks {
            agent_sessions: Some(since),
            ..Default::default()
        };
        Some(
            http_client
                .probe_catchup_windows(&agent_windows, config.catchup_limit_per_resource)
                .await,
        )
    } else {
        None
    };

    let (passes_private_subscription_gate, gap_summary) =
        evaluate_private_subscription_gate(&schema, &websocket, &catchup);

    let (
        agent_session_schema,
        agent_subscription_probes,
        agent_session_prompted_probe_accepted,
        passes_agent_session_gate,
        agent_session_gap_summary,
    ) = if include_agent_probe {
        let agent_schema = http_client
            .introspect_agent_session_schema(&schema)
            .await
            .context("failed to introspect AgentSession/AgentActivity GraphQL schema")?;
        let candidate_ops = build_agent_subscription_probe_operations(&agent_schema);
        let probes = if websocket.upgrade_succeeded && websocket.connection_ack_received {
            ws_client
                .probe_subscription_operations(&candidate_ops)
                .await
        } else {
            Vec::new()
        };
        let prompted_probe_accepted = probes
            .iter()
            .find(|p| p.field_name == "agentSessionPrompted")
            .map(|p| p.accepted);
        let (passes, summary) = evaluate_agent_session_gate(
            &schema,
            &agent_schema,
            &websocket,
            &probes,
            agent_session_catchup.as_ref(),
        );
        (
            Some(agent_schema),
            probes,
            prompted_probe_accepted,
            Some(passes),
            summary,
        )
    } else {
        (None, Vec::new(), None, None, None)
    };

    let report = LiveProbeReport {
        probed_at: Utc::now(),
        auth_mode: config.auth.auth_mode().to_string(),
        http_url: config.http_url,
        ws_url: config.ws_url,
        schema,
        websocket,
        catchup,
        passes_private_subscription_gate,
        gap_summary,
        agent_session_schema,
        agent_session_catchup,
        agent_subscription_probes,
        agent_session_prompted_probe_accepted,
        passes_agent_session_gate,
        agent_session_gap_summary,
    };

    let rendered = serde_json::to_string_pretty(&report)?;
    if let Some(path) = report_path {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        fs::write(&path, &rendered)?;
        tracing::info!(path = %path.display(), "wrote redacted probe report");
    }
    println!("{rendered}");
    Ok(())
}

async fn run_watch(
    config: LinearSubscriptionConfig,
    operations: Vec<SubscriptionOperation>,
    duration_secs: u64,
    simulate_disconnect_after_secs: Option<u64>,
    ack_thought: bool,
    report_path: Option<PathBuf>,
) -> anyhow::Result<()> {
    let auth_mode = config.auth.auth_mode().to_string();
    let raw_secret = config.auth.raw_secret().to_string();
    let http_client = LinearHttpClient::new(
        config.http_url.clone(),
        config.auth.clone(),
        config.http_timeout,
    )?
    .with_max_response_bytes(config.max_http_response_bytes)?;
    let ack_http_client = http_client.clone();
    let ack_timeout = config.http_timeout;
    let (event_tx, event_rx) = mpsc::channel::<NormalizedLinearEvent>(256);
    let (suppressed_live_tx, suppressed_live_rx) = mpsc::channel::<NormalizedLinearEvent>(256);
    let ws_client = LinearSubscriptionClient::new(config)?
        .with_suppressed_live_creation_observer(suppressed_live_tx);
    let (cmd_tx, cmd_rx) = mpsc::channel(16);

    let collector = tokio::spawn(collect_watch_events(
        event_rx,
        suppressed_live_rx,
        ack_http_client,
        raw_secret,
        ack_thought,
        ack_timeout,
    ));

    let disconnect_task = simulate_disconnect_after_secs.map(|after_secs| {
        let tx = cmd_tx.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(after_secs)).await;
            let _ = tx.send(SessionCommand::SimulateDisconnect).await;
        })
    });

    let shutdown_tx = cmd_tx.clone();
    let shutdown_task = tokio::spawn(async move {
        let timer = tokio::time::sleep(Duration::from_secs(duration_secs));
        tokio::pin!(timer);
        tokio::select! {
            () = &mut timer => {}
            res = tokio::signal::ctrl_c() => {
                match res {
                    Ok(()) => tracing::info!("received Ctrl-C; initiating graceful watch shutdown"),
                    Err(err) => {
                        tracing::warn!(
                            error = %err,
                            "failed to listen for Ctrl-C; continuing watch until duration elapses"
                        );
                        timer.await;
                    }
                }
            }
        }
        let _ = shutdown_tx.send(SessionCommand::Shutdown).await;
    });

    let metrics = ws_client
        .run_with_reconnect(operations, event_tx, cmd_rx, None, Some(http_client), None)
        .await?;
    shutdown_task.abort();
    if let Some(task) = disconnect_task {
        task.abort();
    }
    // Drop `ws_client` so its `suppressed_live_observer` sender closes before awaiting collector.
    drop(ws_client);
    let (events, agent_measurements) = collector
        .await
        .context("watch event collector task failed")?;

    let sla_summary = summarize_agent_session_sla(
        &agent_measurements,
        metrics.suppressed_observer_dropped,
        ack_thought,
    );

    let output = serde_json::json!({
        "watched_at": Utc::now(),
        "auth_mode": auth_mode,
        "metrics": metrics,
        "redacted_events": events,
        "agent_session_sla_ms": LINEAR_AGENT_SESSION_SLA_MS,
        "immediate_ack_target_ms": TARGET_IMMEDIATE_ACK_MS,
        "agent_session_measurements": agent_measurements,
        "agent_session_sla_summary": sla_summary,
    });
    let rendered = serde_json::to_string_pretty(&output)?;
    if let Some(path) = report_path {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        fs::write(&path, &rendered)?;
    }
    println!("{rendered}");
    Ok(())
}

fn summarize_agent_session_sla(
    agent_measurements: &[AgentSessionLatencyMeasurement],
    suppressed_observer_dropped: u64,
    ack_thought: bool,
) -> serde_json::Value {
    let live_creations: Vec<&AgentSessionLatencyMeasurement> = agent_measurements
        .iter()
        .filter(|m| m.is_live_agent_session_creation())
        .collect();
    let live_prompted: Vec<&AgentSessionLatencyMeasurement> = agent_measurements
        .iter()
        .filter(|m| m.is_live_agent_session_prompted())
        .collect();
    let max_delivery_latency_ms = live_creations
        .iter()
        .filter(|m| m.has_authoritative_timestamp)
        .map(|m| m.delivery_latency_ms)
        .max();
    let all_within_10s_sla = if suppressed_observer_dropped > 0 {
        Some(false)
    } else if live_creations.is_empty() {
        None
    } else {
        Some(live_creations.iter().all(|m| m.within_10s_sla))
    };
    let max_prompted_delivery_latency_ms = live_prompted
        .iter()
        .filter(|m| m.has_authoritative_timestamp)
        .map(|m| m.delivery_latency_ms)
        .max();
    let all_prompted_within_10s_sla = if live_prompted.is_empty() {
        None
    } else {
        Some(live_prompted.iter().all(|m| m.within_10s_sla))
    };
    let max_end_to_end_ack_ms = live_creations
        .iter()
        .filter(|m| m.has_authoritative_timestamp && m.ack_succeeded == Some(true))
        .filter_map(|m| m.end_to_end_ack_ms)
        .max();
    let clock_skew_negative_count = live_creations
        .iter()
        .chain(live_prompted.iter())
        .filter(|m| m.delivery_clock_skew_negative || m.ack_clock_skew_negative)
        .count();
    let acked_measurements: Vec<&AgentSessionLatencyMeasurement> = live_creations
        .iter()
        .copied()
        .filter(|m| m.ack_attempted)
        .collect();
    let all_acks_within_2s_target = if ack_thought && suppressed_observer_dropped > 0 {
        Some(false)
    } else if acked_measurements.is_empty() {
        None
    } else {
        Some(
            acked_measurements
                .iter()
                .all(|m| m.ack_within_2s_target == Some(true)),
        )
    };
    let all_acks_within_10s_sla = if ack_thought && suppressed_observer_dropped > 0 {
        Some(false)
    } else if acked_measurements.is_empty() {
        None
    } else {
        Some(
            acked_measurements
                .iter()
                .all(|m| m.ack_within_10s_sla == Some(true)),
        )
    };

    serde_json::json!({
        "observed_count": agent_measurements.len(),
        "live_creations_observed": live_creations.len(),
        "live_prompted_observed": live_prompted.len(),
        "suppressed_observer_dropped": suppressed_observer_dropped,
        "clock_skew_negative_count": clock_skew_negative_count,
        "max_delivery_latency_ms": max_delivery_latency_ms,
        "all_within_10s_sla": all_within_10s_sla,
        "max_prompted_delivery_latency_ms": max_prompted_delivery_latency_ms,
        "all_prompted_within_10s_sla": all_prompted_within_10s_sla,
        "acks_attempted": acked_measurements.len(),
        "max_end_to_end_ack_ms": max_end_to_end_ack_ms,
        "all_acks_within_2s_target": all_acks_within_2s_target,
        "all_acks_within_10s_sla": all_acks_within_10s_sla,
    })
}

async fn collect_watch_events(
    event_rx: mpsc::Receiver<NormalizedLinearEvent>,
    suppressed_live_rx: mpsc::Receiver<NormalizedLinearEvent>,
    ack_http_client: LinearHttpClient,
    raw_secret: String,
    ack_thought: bool,
    ack_timeout: Duration,
) -> (
    Vec<dispatch_server::linear_subscriptions::RedactedEventSummary>,
    Vec<AgentSessionLatencyMeasurement>,
) {
    collect_watch_events_with_drain_timeout(
        event_rx,
        suppressed_live_rx,
        ack_http_client,
        raw_secret,
        ack_thought,
        ack_timeout,
        ack_timeout,
    )
    .await
}

async fn collect_watch_events_with_drain_timeout(
    mut event_rx: mpsc::Receiver<NormalizedLinearEvent>,
    mut suppressed_live_rx: mpsc::Receiver<NormalizedLinearEvent>,
    ack_http_client: LinearHttpClient,
    raw_secret: String,
    ack_thought: bool,
    ack_timeout: Duration,
    shutdown_drain_timeout: Duration,
) -> (
    Vec<dispatch_server::linear_subscriptions::RedactedEventSummary>,
    Vec<AgentSessionLatencyMeasurement>,
) {
    let mut summaries = Vec::new();
    let mut agent_measurements = Vec::new();
    let mut observed_live_creations = HashSet::new();
    let mut acked_sessions = HashSet::new();
    let mut pending_ack_indices = HashSet::new();
    let ack_semaphore = Arc::new(Semaphore::new(MAX_CONCURRENT_ACK_REQUESTS));
    let mut ack_tasks = JoinSet::new();
    let mut event_closed = false;
    let mut suppressed_closed = false;

    while !(event_closed && suppressed_closed) {
        tokio::select! {
            maybe_event = event_rx.recv(), if !event_closed => {
                match maybe_event {
                    Some(event) => {
                        let summary = event.redacted_summary();
                        tracing::info!(
                            resource = ?summary.resource,
                            action = %summary.action,
                            source = ?summary.source,
                            latency_ms = summary.delivery_latency_ms,
                            field_count = summary.field_shape.len(),
                            "observed redacted Linear event"
                        );
                        summaries.push(summary);

                        if matches!(
                            event.resource,
                            ResourceKind::AgentSession | ResourceKind::AgentActivity
                        ) {
                            let is_live_session_create = is_live_agent_session_creation(&event);
                            if !is_live_session_create
                                || observed_live_creations.insert(event.entity_id.clone())
                            {
                                let measurement_idx = agent_measurements.len();
                                agent_measurements
                                    .push(AgentSessionLatencyMeasurement::from_event(&event));
                                maybe_spawn_thought_ack(
                                    &event,
                                    measurement_idx,
                                    ack_thought,
                                    ack_timeout,
                                    &mut agent_measurements,
                                    &mut acked_sessions,
                                    &mut pending_ack_indices,
                                    &ack_http_client,
                                    &raw_secret,
                                    &ack_semaphore,
                                    &mut ack_tasks,
                                );
                            }
                        }
                    }
                    None => event_closed = true,
                }
            }
            maybe_suppressed = suppressed_live_rx.recv(), if !suppressed_closed => {
                match maybe_suppressed {
                    Some(event) => {
                        // Record live `AgentSession` creation delivery latency once even if HTTP
                        // catch-up arrived first and deduplicated the normal stream, regardless of
                        // whether `--ack-thought` is enabled; gate only the mutation on `ack_thought`.
                        if is_live_agent_session_creation(&event)
                            && observed_live_creations.insert(event.entity_id.clone())
                        {
                            let measurement_idx = agent_measurements.len();
                            agent_measurements
                                .push(AgentSessionLatencyMeasurement::from_event(&event));
                            maybe_spawn_thought_ack(
                                &event,
                                measurement_idx,
                                ack_thought,
                                ack_timeout,
                                &mut agent_measurements,
                                &mut acked_sessions,
                                &mut pending_ack_indices,
                                &ack_http_client,
                                &raw_secret,
                                &ack_semaphore,
                                &mut ack_tasks,
                            );
                        }
                    }
                    None => suppressed_closed = true,
                }
            }
            Some(joined) = ack_tasks.join_next(), if !ack_tasks.is_empty() => {
                apply_ack_join_result(joined, &mut agent_measurements, &mut pending_ack_indices);
            }
        }
    }

    if !ack_tasks.is_empty() {
        let drain_completed = tokio::time::timeout(shutdown_drain_timeout, async {
            while let Some(joined) = ack_tasks.join_next().await {
                apply_ack_join_result(joined, &mut agent_measurements, &mut pending_ack_indices);
            }
        })
        .await
        .is_ok();
        if !drain_completed {
            tracing::warn!(
                remaining = ack_tasks.len(),
                timeout = ?shutdown_drain_timeout,
                "timed out draining pending AgentActivity thought acks at watch shutdown; aborting remaining tasks"
            );
            ack_tasks.abort_all();
            while let Some(joined) = ack_tasks.try_join_next() {
                apply_ack_join_result(joined, &mut agent_measurements, &mut pending_ack_indices);
            }
        }
    }

    for idx in pending_ack_indices {
        if let Some(measurement) = agent_measurements.get_mut(idx) {
            measurement.record_ack_failure(format!(
                "thought acknowledgement did not complete before shutdown drain timeout ({shutdown_drain_timeout:?})"
            ));
        }
    }

    (summaries, agent_measurements)
}

fn apply_ack_join_result(
    joined: Result<
        (
            usize,
            Result<dispatch_server::linear_subscriptions::AgentActivityAckResult, String>,
        ),
        tokio::task::JoinError,
    >,
    agent_measurements: &mut [AgentSessionLatencyMeasurement],
    pending_ack_indices: &mut HashSet<usize>,
) {
    match joined {
        Ok((idx, outcome)) => {
            pending_ack_indices.remove(&idx);
            if let Some(measurement) = agent_measurements.get_mut(idx) {
                match outcome {
                    Ok(ack) => {
                        measurement.record_ack_success(&ack);
                        if ack.success {
                            tracing::info!(
                                action = %measurement.action,
                                success = ack.success,
                                delivery_latency_ms = measurement.delivery_latency_ms,
                                ack_rpc_latency_ms = ack.rpc_latency_ms,
                                end_to_end_ack_ms = measurement.end_to_end_ack_ms,
                                within_2s_target = measurement.ack_within_2s_target,
                                within_10s_sla = measurement.ack_within_10s_sla,
                                "sent ephemeral AgentActivity thought ack"
                            );
                        } else {
                            tracing::warn!(
                                action = %measurement.action,
                                success = ack.success,
                                ack_rpc_latency_ms = ack.rpc_latency_ms,
                                "agentActivityCreate returned success=false for thought ack"
                            );
                        }
                    }
                    Err(redacted) => {
                        tracing::warn!(
                            error = %redacted,
                            "failed to send ephemeral AgentActivity thought ack"
                        );
                        measurement.record_ack_failure(redacted);
                    }
                }
            }
        }
        Err(join_err) => {
            tracing::warn!(
                error = %join_err,
                "AgentActivity thought ack task terminated abnormally"
            );
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn maybe_spawn_thought_ack(
    event: &NormalizedLinearEvent,
    measurement_idx: usize,
    ack_thought: bool,
    ack_timeout: Duration,
    agent_measurements: &mut [AgentSessionLatencyMeasurement],
    acked_sessions: &mut HashSet<String>,
    pending_ack_indices: &mut HashSet<usize>,
    ack_http_client: &LinearHttpClient,
    raw_secret: &str,
    ack_semaphore: &Arc<Semaphore>,
    ack_tasks: &mut JoinSet<(
        usize,
        Result<dispatch_server::linear_subscriptions::AgentActivityAckResult, String>,
    )>,
) {
    if should_send_immediate_thought_ack(event, ack_thought)
        && acked_sessions.insert(event.entity_id.clone())
    {
        if let Some(measurement) = agent_measurements.get_mut(measurement_idx) {
            measurement.ack_attempted = true;
        }
        pending_ack_indices.insert(measurement_idx);
        let client = ack_http_client.clone();
        let session_id = event.entity_id.clone();
        let secret = raw_secret.to_string();
        let sem = Arc::clone(ack_semaphore);
        let deadline = tokio::time::Instant::now() + ack_timeout;
        ack_tasks.spawn(async move {
            let result = match tokio::time::timeout_at(deadline, async {
                let permit = sem
                    .acquire_owned()
                    .await
                    .map_err(|_| "ack concurrency limiter closed".to_string())?;
                let res = client
                    .create_agent_thought_activity(
                        &session_id,
                        "Dispatch received the AgentSession event over outbound GraphQL subscriptions.",
                        true,
                    )
                    .await
                    .map_err(|err| redact_secret_occurrences(&err.to_string(), &secret));
                drop(permit);
                res
            })
            .await
            {
                Ok(inner) => inner,
                Err(_) => Err(format!(
                    "thought acknowledgement exceeded shared deadline ({ack_timeout:?})"
                )),
            };
            (measurement_idx, result)
        });
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::routing::post;
    use axum::{Json, Router};
    use serde_json::{Value, json};
    use tokio::net::TcpListener;
    use tokio::sync::Notify;

    use super::*;

    fn sample_event(
        resource: ResourceKind,
        entity_id: &str,
        action: &str,
        source: EventSource,
    ) -> NormalizedLinearEvent {
        let now = Utc::now();
        NormalizedLinearEvent {
            dedupe_key: NormalizedLinearEvent::build_dedupe_key(resource, entity_id, now),
            resource,
            action: action.to_string(),
            entity_id: entity_id.to_string(),
            created_at: Some(now),
            updated_at: now,
            has_server_timestamp: true,
            has_updated_at: true,
            observed_at: now,
            source,
            field_shape: vec!["id".to_string()],
            issue: None,
            comment: None,
            agent_session: None,
        }
    }

    #[tokio::test]
    async fn collector_acks_only_live_creations_and_runs_acks_concurrently() {
        let ack_calls = Arc::new(AtomicUsize::new(0));
        let ack_calls_router = Arc::clone(&ack_calls);
        let reversed_ack_seen = Arc::new(Notify::new());
        let reversed_ack_seen_router = Arc::clone(&reversed_ack_seen);
        let router = Router::new().route(
            "/graphql",
            post(move |Json(body): Json<Value>| {
                let calls = Arc::clone(&ack_calls_router);
                let reversed_notify = Arc::clone(&reversed_ack_seen_router);
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    let session_id = body
                        .pointer("/variables/input/agentSessionId")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    if session_id == "as-reversed-order" {
                        reversed_notify.notify_one();
                    }
                    if session_id == "as-slow-1" {
                        tokio::time::sleep(Duration::from_millis(250)).await;
                    }
                    Json(json!({
                        "data": {
                            "agentActivityCreate": {
                                "success": true,
                                "agentActivity": {
                                    "id": format!("aa-{session_id}"),
                                    "createdAt": Utc::now().to_rfc3339(),
                                    "ephemeral": true
                                }
                            }
                        }
                    }))
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

        let http_client = LinearHttpClient::new(
            format!("http://{addr}/graphql"),
            LinearAuth::oauth_bearer("lin_oauth_test_token"),
            Duration::from_secs(5),
        )
        .expect("http");

        let (tx, rx) = mpsc::channel(8);
        let (suppressed_tx, suppressed_rx) = mpsc::channel(8);
        // Live update and historical catch-up create must NOT trigger ack mutations.
        tx.send(sample_event(
            ResourceKind::AgentSession,
            "as-update-only",
            "update",
            EventSource::Subscription,
        ))
        .await
        .unwrap();
        tx.send(sample_event(
            ResourceKind::AgentSession,
            "as-historical",
            "create",
            EventSource::CatchUpQuery,
        ))
        .await
        .unwrap();
        // Two live creations: slow first ack must not block the fast second ack.
        tx.send(sample_event(
            ResourceKind::AgentSession,
            "as-slow-1",
            "create",
            EventSource::Subscription,
        ))
        .await
        .unwrap();
        tx.send(sample_event(
            ResourceKind::AgentSession,
            "as-fast-2",
            "create",
            EventSource::Subscription,
        ))
        .await
        .unwrap();
        // Catch-up-first ordering: catch-up delivered `as-catchup-first`, then the matching live
        // creation arrives via the suppressed observer and must still trigger exactly one ack.
        tx.send(sample_event(
            ResourceKind::AgentSession,
            "as-catchup-first",
            "create",
            EventSource::CatchUpQuery,
        ))
        .await
        .unwrap();
        suppressed_tx
            .send(sample_event(
                ResourceKind::AgentSession,
                "as-catchup-first",
                "create",
                EventSource::Subscription,
            ))
            .await
            .unwrap();
        // Duplicate suppressed live creation for the same session must NOT trigger a second ack.
        suppressed_tx
            .send(sample_event(
                ResourceKind::AgentSession,
                "as-catchup-first",
                "create",
                EventSource::Subscription,
            ))
            .await
            .unwrap();
        drop(tx);
        drop(suppressed_tx);

        let (_summaries, measurements) = collect_watch_events(
            rx,
            suppressed_rx,
            http_client.clone(),
            "lin_oauth_test_token".into(),
            true,
            Duration::from_secs(5),
        )
        .await;

        assert_eq!(ack_calls.load(Ordering::SeqCst), 3);
        let acked_count = measurements
            .iter()
            .filter(|m| m.ack_succeeded == Some(true))
            .count();
        assert_eq!(acked_count, 3);
        let slow_ack = measurements
            .iter()
            .find(|m| m.ack_succeeded == Some(true) && m.ack_rpc_latency_ms.unwrap_or(0) >= 200)
            .expect("slow ack measurement");
        let fast_ack = measurements
            .iter()
            .find(|m| {
                m.ack_succeeded == Some(true) && m.ack_rpc_latency_ms.unwrap_or(u64::MAX) < 200
            })
            .expect("fast ack measurement");
        assert!(
            fast_ack.end_to_end_ack_ms.unwrap_or(i64::MAX)
                < slow_ack.end_to_end_ack_ms.unwrap_or(0),
            "fast session ack should complete concurrently before the slow ack: {:?}",
            (slow_ack, fast_ack)
        );

        // With `ack_thought = false`, suppressed live creation latency is still recorded once
        // without issuing any `agentActivityCreate` mutation.
        let calls_before = ack_calls.load(Ordering::SeqCst);
        let (tx2, rx2) = mpsc::channel(8);
        let (sup_tx2, sup_rx2) = mpsc::channel(8);
        tx2.send(sample_event(
            ResourceKind::AgentSession,
            "as-observe-only",
            "create",
            EventSource::CatchUpQuery,
        ))
        .await
        .unwrap();
        sup_tx2
            .send(sample_event(
                ResourceKind::AgentSession,
                "as-observe-only",
                "create",
                EventSource::Subscription,
            ))
            .await
            .unwrap();
        sup_tx2
            .send(sample_event(
                ResourceKind::AgentSession,
                "as-observe-only",
                "create",
                EventSource::Subscription,
            ))
            .await
            .unwrap();
        drop(tx2);
        drop(sup_tx2);

        let (_summaries2, mut measurements2) = collect_watch_events(
            rx2,
            sup_rx2,
            http_client.clone(),
            "lin_oauth_test_token".into(),
            false,
            Duration::from_secs(5),
        )
        .await;
        assert_eq!(ack_calls.load(Ordering::SeqCst), calls_before);
        // 1 catch-up measurement + 1 live creation measurement (duplicate suppressed live ignored).
        assert_eq!(measurements2.len(), 2);
        assert!(measurements2.iter().all(|m| !m.ack_attempted));
        // Even if the historical catch-up row is 60s old (> 10s SLA), SLA summary evaluates only
        // live `AgentSession` creation deliveries.
        for m in &mut measurements2 {
            if m.source == EventSource::CatchUpQuery {
                m.delivery_latency_ms = 60_000;
                m.within_10s_sla = false;
            }
        }
        let sla2 = summarize_agent_session_sla(&measurements2, 0, false);
        assert_eq!(sla2["observed_count"], 2);
        assert_eq!(sla2["live_creations_observed"], 1);
        assert_eq!(sla2["all_within_10s_sla"], true);
        assert!(sla2["max_delivery_latency_ms"].as_i64().unwrap() < 10_000);

        // Dropped suppressed-live observer notifications must fail closed on delivery SLA
        // (and on ack SLAs when `--ack-thought` is enabled), even if all observed rows passed
        // or no live creations were recorded.
        let sla2_dropped_no_ack = summarize_agent_session_sla(&measurements2, 2, false);
        assert_eq!(sla2_dropped_no_ack["suppressed_observer_dropped"], 2);
        assert_eq!(sla2_dropped_no_ack["all_within_10s_sla"], false);
        assert!(sla2_dropped_no_ack["all_acks_within_2s_target"].is_null());
        assert!(sla2_dropped_no_ack["all_acks_within_10s_sla"].is_null());

        let sla_dropped_empty_ack = summarize_agent_session_sla(&[], 1, true);
        assert_eq!(sla_dropped_empty_ack["all_within_10s_sla"], false);
        assert_eq!(sla_dropped_empty_ack["all_acks_within_2s_target"], false);
        assert_eq!(sla_dropped_empty_ack["all_acks_within_10s_sla"], false);

        // Live creations missing `created_at` fail closed on SLA booleans and are excluded from
        // `max_delivery_latency_ms` / `max_end_to_end_ack_ms` so maxima reflect server timestamps.
        let mut unanchored_evt = sample_event(
            ResourceKind::AgentSession,
            "as-no-created-at",
            "create",
            EventSource::Subscription,
        );
        unanchored_evt.created_at = None;
        let mut unanchored_measurement =
            AgentSessionLatencyMeasurement::from_event(&unanchored_evt);
        unanchored_measurement.record_ack_success(
            &dispatch_server::linear_subscriptions::AgentActivityAckResult {
                success: true,
                rpc_latency_ms: 25,
                completed_at: unanchored_evt.observed_at + chrono::Duration::milliseconds(25),
                created_at: None,
            },
        );
        let sla_unanchored = summarize_agent_session_sla(&[unanchored_measurement], 0, true);
        assert!(sla_unanchored["max_delivery_latency_ms"].is_null());
        assert!(sla_unanchored["max_end_to_end_ack_ms"].is_null());
        assert_eq!(sla_unanchored["all_within_10s_sla"], false);
        assert_eq!(sla_unanchored["all_acks_within_2s_target"], false);
        assert_eq!(sla_unanchored["all_acks_within_10s_sla"], false);

        // If a suppressed replay arrives on `suppressed_live_rx` before the original live creation
        // on `event_rx`, wait until the suppressed ack request hits the server before sending the
        // normal event so the reversed arrival order is deterministic, and verify only one
        // measurement and one ack are recorded.
        let calls_before_race = ack_calls.load(Ordering::SeqCst);
        let (tx3, rx3) = mpsc::channel(8);
        let (sup_tx3, sup_rx3) = mpsc::channel(8);
        let collector3 = tokio::spawn(collect_watch_events(
            rx3,
            sup_rx3,
            http_client.clone(),
            "lin_oauth_test_token".into(),
            true,
            Duration::from_secs(5),
        ));
        sup_tx3
            .send(sample_event(
                ResourceKind::AgentSession,
                "as-reversed-order",
                "create",
                EventSource::Subscription,
            ))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), reversed_ack_seen.notified())
            .await
            .expect("suppressed creation ack observed before sending normal event");
        tx3.send(sample_event(
            ResourceKind::AgentSession,
            "as-reversed-order",
            "create",
            EventSource::Subscription,
        ))
        .await
        .unwrap();
        drop(tx3);
        drop(sup_tx3);

        let (_summaries3, measurements3) = collector3.await.expect("collector3 joined");
        assert_eq!(ack_calls.load(Ordering::SeqCst), calls_before_race + 1);
        assert_eq!(measurements3.len(), 1);

        // When a slow ack is aborted by the shutdown drain timeout (shorter than the per-task
        // `ack_timeout`), `ack_tasks.abort_all()` + `pending_ack_indices` must record
        // `ack_attempted: true`, `ack_succeeded: Some(false)`, a shutdown-drain `ack_error`,
        // and fail the SLA summary rather than being silently omitted.
        let (tx4, rx4) = mpsc::channel(4);
        let (sup_tx4, sup_rx4) = mpsc::channel(4);
        tx4.send(sample_event(
            ResourceKind::AgentSession,
            "as-slow-1",
            "create",
            EventSource::Subscription,
        ))
        .await
        .unwrap();
        drop(tx4);
        drop(sup_tx4);

        let (_summaries4, measurements4) = collect_watch_events_with_drain_timeout(
            rx4,
            sup_rx4,
            http_client,
            "lin_oauth_test_token".into(),
            true,
            Duration::from_secs(5),
            Duration::from_millis(50),
        )
        .await;
        assert_eq!(measurements4.len(), 1);
        assert!(measurements4[0].ack_attempted);
        assert_eq!(measurements4[0].ack_succeeded, Some(false));
        assert!(
            measurements4[0]
                .ack_error
                .as_deref()
                .is_some_and(|err| err.contains("shutdown drain timeout")),
            "expected shutdown drain abort error, got {:?}",
            measurements4[0].ack_error
        );
        let sla4 = summarize_agent_session_sla(&measurements4, 0, true);
        assert_eq!(sla4["acks_attempted"], 1);
        assert_eq!(sla4["all_acks_within_10s_sla"], false);
        assert!(sla4["max_end_to_end_ack_ms"].is_null());
    }

    #[test]
    fn cli_args_validate_ack_thought_profile_lookback_and_secret_file_cap() {
        // `--ack-thought` without explicit `--profile` defaults to `agent-session`.
        let auto_agent = CliArgs::parse_from(["watch", "--ack-thought"]).expect("parse");
        assert_eq!(auto_agent.profile, SubscriptionProfile::AgentSession);

        // Explicit `--profile core --ack-thought` without `--subscription-query` fails fast.
        assert!(CliArgs::parse_from(["watch", "--profile", "core", "--ack-thought"]).is_err());

        // Custom `--subscription-query` overrides `--profile core`.
        let custom = CliArgs::parse_from([
            "watch",
            "--profile",
            "core",
            "--ack-thought",
            "--subscription-query",
            "subscription { agentSessionCreated { id createdAt } }",
        ])
        .expect("custom query allowed");
        assert!(custom.ack_thought);

        // `--catchup-lookback-mins` is bounded to `1..=525_600`.
        assert!(CliArgs::parse_from(["probe", "--catchup-lookback-mins", "0"]).is_err());
        assert!(CliArgs::parse_from(["probe", "--catchup-lookback-mins", "525601"]).is_err());
        assert!(CliArgs::parse_from(["probe", "--catchup-lookback-mins", "525600"]).is_ok());

        // `read_secret_file` enforces the 16 KiB size cap.
        let oversized = std::env::temp_dir().join(format!(
            "dispatch-oversized-secret-{}.txt",
            std::process::id()
        ));
        fs::write(&oversized, vec![b'a'; (MAX_SECRET_FILE_BYTES as usize) + 1]).expect("write");
        let err = read_secret_file(&oversized, "OAuth token").unwrap_err();
        let _ = fs::remove_file(&oversized);
        assert!(err.to_string().contains("exceeds maximum allowed size"));

        // `success: false` ack populates `ack_error` and is excluded from `max_end_to_end_ack_ms`,
        // while live `prompted` events are surfaced in the SLA summary.
        let evt = sample_event(
            ResourceKind::AgentSession,
            "as-failed-ack",
            "create",
            EventSource::Subscription,
        );
        let mut failed_ack = AgentSessionLatencyMeasurement::from_event(&evt);
        failed_ack.record_ack_success(
            &dispatch_server::linear_subscriptions::AgentActivityAckResult {
                success: false,
                rpc_latency_ms: 40,
                completed_at: evt.observed_at + chrono::Duration::milliseconds(40),
                created_at: Some(evt.observed_at + chrono::Duration::milliseconds(30)),
            },
        );
        assert!(failed_ack.ack_error.is_some());
        let prompted_evt = sample_event(
            ResourceKind::AgentSession,
            "as-prompted-1",
            "prompted",
            EventSource::Subscription,
        );
        let prompted_measurement = AgentSessionLatencyMeasurement::from_event(&prompted_evt);
        let sla = summarize_agent_session_sla(&[failed_ack, prompted_measurement], 0, true);
        assert_eq!(sla["live_creations_observed"], 1);
        assert_eq!(sla["live_prompted_observed"], 1);
        assert_eq!(sla["all_prompted_within_10s_sla"], true);
        assert!(sla["max_end_to_end_ack_ms"].is_null());
        assert_eq!(sla["all_acks_within_10s_sla"], false);
    }

    #[tokio::test]
    async fn resolve_watch_operations_falls_back_per_field_when_object_fields_fail() {
        let router = Router::new().route(
            "/graphql",
            post(|Json(body): Json<Value>| async move {
                let query = body.get("query").and_then(Value::as_str).unwrap_or("");
                if query.contains("DispatchRootTypesProbe") {
                    Json(json!({
                        "data": {
                            "viewer": { "id": "v-1" },
                            "__schema": {
                                "queryType": { "name": "Query" },
                                "mutationType": { "name": "Mutation" },
                                "subscriptionType": { "name": "Subscription" }
                            }
                        }
                    }))
                } else if query.contains("DispatchRootTypeSlimFieldsProbe") {
                    Json(json!({
                        "data": {
                            "__type": {
                                "kind": "OBJECT",
                                "name": "Subscription",
                                "fields": [
                                    {
                                        "name": "agentSessionCreated",
                                        "type": { "name": "AgentSession", "kind": "OBJECT" }
                                    },
                                    {
                                        "name": "agentSessionPrompted",
                                        "type": { "name": "AgentSession", "kind": "OBJECT" }
                                    },
                                    {
                                        "name": "agentActivityCreated",
                                        "type": { "name": "AgentActivity", "kind": "OBJECT" }
                                    }
                                ]
                            }
                        }
                    }))
                } else {
                    // Simulate transient type-field introspection failure on AgentSession while
                    // AgentActivity succeeds.
                    let type_name = body
                        .pointer("/variables/typeName")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    if type_name == "AgentSession" {
                        Json(json!({ "errors": [{ "message": "transient error" }], "data": { "__type": null } }))
                    } else {
                        Json(json!({
                            "data": {
                                "__type": {
                                    "kind": "OBJECT",
                                    "name": "AgentActivity",
                                    "fields": [
                                        { "name": "id" },
                                        { "name": "createdAt" },
                                        { "name": "ephemeral" }
                                    ]
                                }
                            }
                        }))
                    }
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

        let mut cfg =
            LinearSubscriptionConfig::new(LinearAuth::oauth_bearer("lin_oauth_test")).expect("cfg");
        cfg.http_url = format!("http://{addr}/graphql");
        cfg.ws_url = "ws://127.0.0.1:1/graphql".into();
        let ops = resolve_watch_operations(&cfg, SubscriptionProfile::AgentSession, None)
            .await
            .expect("resolve");
        assert_eq!(ops.len(), 3);
        // Both `agentSessionCreated` and `agentSessionPrompted` fell back to rich default
        // selections with `createdAt updatedAt` instead of `{ id }`.
        for id in ["agent-session-created", "agent-session-prompted"] {
            let session_op = ops.iter().find(|o| o.id == id).expect("session op");
            assert!(session_op.payload.query.contains("createdAt"));
            assert!(session_op.payload.query.contains("updatedAt"));
        }
        // AgentActivity kept its schema-validated selection.
        let activity_op = ops
            .iter()
            .find(|o| o.id == "agent-activity-created")
            .expect("activity op");
        assert!(activity_op.payload.query.contains("ephemeral"));
        assert!(!activity_op.payload.query.contains("updatedAt"));
    }
}
