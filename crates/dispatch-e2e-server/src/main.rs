//! CLI entrypoint for `dispatch-e2e-server`.
//!
//! Usage:
//!   dispatch-e2e-server [--web-origin <url>] [--app-port <port>] [--oidc-redirect-uri <url>] [--allowed-subject <sub>]
//!
//! Prints a single JSON readiness line to stdout and flushes it immediately:
//!   {"app_url":"http://127.0.0.1:...","idp_url":"http://127.0.0.1:...","control_url":"http://127.0.0.1:..."}

use std::io::Write as _;

use anyhow::bail;
use dispatch_e2e_server::oidc_idp::DEFAULT_OIDC_SUBJECT;
use dispatch_e2e_server::{DEFAULT_WEB_ORIGIN, E2eServerConfig, start_e2e_server};
use dispatch_server::linear_subscriptions::build_safe_env_filter;

fn parse_args<I, S>(args: I) -> anyhow::Result<E2eServerConfig>
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
{
    let mut cfg = E2eServerConfig {
        web_origin: std::env::var("DISPATCH_E2E_WEB_ORIGIN")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_WEB_ORIGIN.to_string()),
        app_port: std::env::var("DISPATCH_E2E_APP_PORT")
            .ok()
            .and_then(|s| s.trim().parse::<u16>().ok())
            .unwrap_or(0),
        oidc_redirect_uri: std::env::var("DISPATCH_E2E_OIDC_REDIRECT_URI")
            .ok()
            .filter(|s| !s.trim().is_empty()),
        allowed_subject: std::env::var("DISPATCH_E2E_ALLOWED_SUBJECT")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_OIDC_SUBJECT.to_string()),
    };

    let mut iter = args.into_iter().map(Into::into);
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--web-origin" => {
                cfg.web_origin = next_val(&mut iter, "--web-origin")?;
            }
            "--app-port" => {
                let raw = next_val(&mut iter, "--app-port")?;
                cfg.app_port = raw
                    .parse::<u16>()
                    .map_err(|_| anyhow::anyhow!("invalid --app-port value: {raw}"))?;
            }
            "--oidc-redirect-uri" => {
                cfg.oidc_redirect_uri = Some(next_val(&mut iter, "--oidc-redirect-uri")?);
            }
            "--allowed-subject" => {
                cfg.allowed_subject = next_val(&mut iter, "--allowed-subject")?;
            }
            other => {
                if let Some(v) = other.strip_prefix("--web-origin=") {
                    cfg.web_origin = non_empty("--web-origin=", v)?;
                } else if let Some(v) = other.strip_prefix("--app-port=") {
                    cfg.app_port = non_empty("--app-port=", v)?
                        .parse::<u16>()
                        .map_err(|_| anyhow::anyhow!("invalid --app-port value: {v}"))?;
                } else if let Some(v) = other.strip_prefix("--oidc-redirect-uri=") {
                    cfg.oidc_redirect_uri = Some(non_empty("--oidc-redirect-uri=", v)?);
                } else if let Some(v) = other.strip_prefix("--allowed-subject=") {
                    cfg.allowed_subject = non_empty("--allowed-subject=", v)?;
                } else {
                    bail!("unknown argument: {other}");
                }
            }
        }
    }

    Ok(cfg)
}

fn next_val(iter: &mut impl Iterator<Item = String>, flag: &str) -> anyhow::Result<String> {
    let Some(val) = iter.next() else {
        bail!("{flag} requires a value");
    };
    non_empty(flag, &val)
}

fn non_empty(flag: &str, raw: &str) -> anyhow::Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("{flag} requires a non-empty value");
    }
    Ok(trimmed.to_string())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(build_safe_env_filter(
            std::env::var("RUST_LOG").ok().as_deref(),
            "warn,dispatch_e2e_server=info",
        ))
        .init();

    let cfg = parse_args(std::env::args().skip(1))?;
    // Install SIGINT/SIGTERM listeners BEFORE starting listeners or emitting the readiness line
    // so an immediate post-readiness SIGTERM is always caught and exits cleanly.
    let signals = ShutdownSignals::install()?;
    let handle = start_e2e_server(cfg).await?;

    let ready_line = serde_json::to_string(handle.readiness())?;
    let mut stdout = std::io::stdout().lock();
    writeln!(stdout, "{ready_line}")?;
    stdout.flush()?;
    drop(stdout);

    signals.wait().await;
    handle.shutdown().await;
    Ok(())
}

struct ShutdownSignals {
    #[cfg(unix)]
    sigint: tokio::signal::unix::Signal,
    #[cfg(unix)]
    sigterm: tokio::signal::unix::Signal,
}

impl ShutdownSignals {
    fn install() -> anyhow::Result<Self> {
        #[cfg(unix)]
        {
            let sigint = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
            let sigterm =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
            Ok(Self { sigint, sigterm })
        }
        #[cfg(not(unix))]
        {
            Ok(Self {})
        }
    }

    async fn wait(mut self) {
        #[cfg(unix)]
        {
            tokio::select! {
                _ = self.sigint.recv() => {
                    tracing::info!("SIGINT received, shutting down dispatch-e2e-server");
                }
                _ = self.sigterm.recv() => {
                    tracing::info!("SIGTERM received, shutting down dispatch-e2e-server");
                }
            }
        }
        #[cfg(not(unix))]
        {
            if let Err(err) = tokio::signal::ctrl_c().await {
                tracing::error!(error = %err, "failed to listen for SIGINT");
                std::future::pending::<()>().await;
            }
            tracing::info!("SIGINT received, shutting down dispatch-e2e-server");
        }
    }
}
