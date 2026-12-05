//! Focused CLI binary for validating private outbound Linear GraphQL subscriptions
//! (`graphql-transport-ws` over `tokio-tungstenite`) and watermark catch-up (`reqwest`).
//!
//! Usage:
//!   cargo run -p dispatch-server --bin linear-subscription-spike -- probe [--api-key-file PATH] [--report PATH]
//!   cargo run -p dispatch-server --bin linear-subscription-spike -- watch --subscription-query "subscription { ... }" [--duration-secs 60] [--simulate-disconnect-after-secs 20]

use std::fs;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, bail};
use chrono::{Duration as ChronoDuration, Utc};
use dispatch_server::linear_subscriptions::{
    DEFAULT_LINEAR_HTTP_URL, DEFAULT_LINEAR_WS_URL, LinearAuth, LinearHttpClient,
    LinearSubscriptionClient, LinearSubscriptionConfig, LiveProbeReport, NormalizedLinearEvent,
    SessionCommand, SubscriptionOperation, build_safe_env_filter, default_linear_subscriptions,
    evaluate_private_subscription_gate,
};
use tokio::sync::mpsc;

#[derive(Debug, PartialEq, Eq)]
enum Command {
    Probe,
    Watch,
}

struct CliArgs {
    command: Command,
    api_key_file: Option<PathBuf>,
    http_url: String,
    ws_url: String,
    report_path: Option<PathBuf>,
    subscription_query: Option<String>,
    duration_secs: u64,
    keepalive_interval_secs: Option<u64>,
    reconnect_backoff_ms: Option<u64>,
    simulate_disconnect_after_secs: Option<u64>,
    catchup_lookback_mins: i64,
}

impl CliArgs {
    fn parse() -> anyhow::Result<Self> {
        let mut args = std::env::args().skip(1);
        let mut command = Command::Probe;
        let mut api_key_file = None;
        let mut http_url =
            std::env::var("LINEAR_GRAPHQL_URL").unwrap_or_else(|_| DEFAULT_LINEAR_HTTP_URL.into());
        let mut ws_url =
            std::env::var("LINEAR_WS_URL").unwrap_or_else(|_| DEFAULT_LINEAR_WS_URL.into());
        let mut report_path = None;
        let mut subscription_query = None;
        let mut duration_secs = 60_u64;
        let mut keepalive_interval_secs = None;
        let mut reconnect_backoff_ms = None;
        let mut simulate_disconnect_after_secs = None;
        let mut catchup_lookback_mins = 60_i64;

        while let Some(arg) = args.next() {
            match arg.as_str() {
                "probe" => command = Command::Probe,
                "watch" => command = Command::Watch,
                "--api-key-file" => {
                    let val = args.next().context("--api-key-file requires a path")?;
                    api_key_file = Some(PathBuf::from(val));
                }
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
                           --api-key-file <path>                   Read Linear Personal API key from file (fallback: LINEAR_API_KEY env)\n\
                           --http-url <url>                        GraphQL HTTP endpoint (default: {DEFAULT_LINEAR_HTTP_URL})\n\
                           --ws-url <url>                          GraphQL WS endpoint (default: {DEFAULT_LINEAR_WS_URL})\n\
                           --report <path>                         Write redacted JSON report to file\n\
                           --subscription-query <graphql>          Custom GraphQL subscription query (defaults to issue/comment/project subscriptions)\n\
                           --duration-secs <secs>                  Watch duration before graceful shutdown (default: 60)\n\
                           --keepalive-interval-secs <secs>        Client keepalive ping interval in seconds (default: 25)\n\
                           --simulate-disconnect-after-secs <secs> Trigger a simulated disconnect during `watch`\n\
                           --catchup-lookback-mins <mins>          Lookback window for HTTP catch-up probe (default: 60)"
                    );
                    std::process::exit(0);
                }
                other => bail!("unrecognized argument: {other}"),
            }
        }

        Ok(Self {
            command,
            api_key_file,
            http_url,
            ws_url,
            report_path,
            subscription_query,
            duration_secs,
            keepalive_interval_secs,
            reconnect_backoff_ms,
            simulate_disconnect_after_secs,
            catchup_lookback_mins,
        })
    }
}

fn load_api_key(file: Option<&PathBuf>) -> anyhow::Result<String> {
    if let Some(path) = file {
        let raw = fs::read_to_string(path)
            .with_context(|| format!("failed to read API key file {}", path.display()))?;
        let trimmed = raw.trim().to_string();
        if trimmed.is_empty() {
            bail!("API key file {} is empty", path.display());
        }
        return Ok(trimmed);
    }

    let raw = std::env::var("LINEAR_API_KEY")
        .context("LINEAR_API_KEY is not set and --api-key-file was not provided")?;
    let trimmed = raw.trim().to_string();
    if trimmed.is_empty() {
        bail!("LINEAR_API_KEY is empty");
    }
    Ok(trimmed)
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
    let api_key = load_api_key(cli.api_key_file.as_ref())?;

    let mut config = LinearSubscriptionConfig::new(LinearAuth::personal_api_key(api_key))?;
    config.http_url = cli.http_url;
    config.ws_url = cli.ws_url;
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
        Command::Probe => run_probe(config, cli.catchup_lookback_mins, cli.report_path).await,
        Command::Watch => {
            let operations = match cli.subscription_query {
                Some(query) => vec![SubscriptionOperation::new("sub-1", query)],
                None => default_linear_subscriptions(),
            };
            run_watch(
                config,
                operations,
                cli.duration_secs,
                cli.simulate_disconnect_after_secs,
                cli.report_path,
            )
            .await
        }
    }
}

async fn run_probe(
    config: LinearSubscriptionConfig,
    catchup_lookback_mins: i64,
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
            default_linear_subscriptions()
                .into_iter()
                .find(|op| {
                    schema
                        .subscription_fields
                        .iter()
                        .any(|f| op.payload.query.contains(&f.name))
                })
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

    let (passes_private_subscription_gate, gap_summary) =
        evaluate_private_subscription_gate(&schema, &websocket, &catchup);

    let report = LiveProbeReport {
        probed_at: Utc::now(),
        http_url: config.http_url,
        ws_url: config.ws_url,
        schema,
        websocket,
        catchup,
        passes_private_subscription_gate,
        gap_summary,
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
    report_path: Option<PathBuf>,
) -> anyhow::Result<()> {
    let http_client = LinearHttpClient::new(
        config.http_url.clone(),
        config.auth.clone(),
        config.http_timeout,
    )?
    .with_max_response_bytes(config.max_http_response_bytes)?;
    let ws_client = LinearSubscriptionClient::new(config)?;
    let (event_tx, mut event_rx) = mpsc::channel::<NormalizedLinearEvent>(256);
    let (cmd_tx, cmd_rx) = mpsc::channel(16);

    let collector = tokio::spawn(async move {
        let mut summaries = Vec::new();
        while let Some(event) = event_rx.recv().await {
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
        }
        summaries
    });

    if let Some(after_secs) = simulate_disconnect_after_secs {
        let tx = cmd_tx.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(after_secs)).await;
            let _ = tx.send(SessionCommand::SimulateDisconnect).await;
        });
    }

    let shutdown_tx = cmd_tx.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(duration_secs)).await;
        let _ = shutdown_tx.send(SessionCommand::Shutdown).await;
    });

    let metrics = ws_client
        .run_with_reconnect(operations, event_tx, cmd_rx, None, Some(http_client), None)
        .await?;
    let events = collector.await.unwrap_or_default();

    let output = serde_json::json!({
        "watched_at": Utc::now(),
        "metrics": metrics,
        "redacted_events": events,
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
