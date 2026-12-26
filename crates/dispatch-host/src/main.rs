//! `dispatch-host` CLI daemon binary.
//!
//! Subcommands:
//!   dispatch-host link --server <https://...> --token <dpair_...> [--name <label>] [--data-dir <path>] [--ca-cert <path>] [--no-run]
//!   dispatch-host run [--data-dir <path>] [--ca-cert <path>]

use std::fmt;
use std::path::PathBuf;

use anyhow::bail;
use dispatch_host::{
    HostConnectOptions, HostRuntimeExecutor, default_host_data_dir, link_to_server_with_options,
    load_host_credentials, run_tunnel_loop_with_options,
};
use dispatch_server::linear_subscriptions::build_safe_env_filter;
use tokio::sync::watch;

#[derive(PartialEq, Eq)]
enum CliCommand {
    Help,
    Version,
    Link {
        server: String,
        token: String,
        name: Option<String>,
        data_dir: PathBuf,
        ca_cert: Option<PathBuf>,
        no_run: bool,
        allow_insecure_http: bool,
        allow_custom_binaries: bool,
    },
    Run {
        data_dir: PathBuf,
        ca_cert: Option<PathBuf>,
        allow_insecure_http: bool,
        allow_custom_binaries: bool,
    },
}

impl fmt::Debug for CliCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Help => write!(f, "CliCommand::Help"),
            Self::Version => write!(f, "CliCommand::Version"),
            Self::Link {
                server,
                token: _,
                name,
                data_dir,
                ca_cert,
                no_run,
                allow_insecure_http,
                allow_custom_binaries,
            } => f
                .debug_struct("CliCommand::Link")
                .field("server", server)
                .field("token", &"[REDACTED]")
                .field("name", name)
                .field("data_dir", data_dir)
                .field("ca_cert", ca_cert)
                .field("no_run", no_run)
                .field("allow_insecure_http", allow_insecure_http)
                .field("allow_custom_binaries", allow_custom_binaries)
                .finish(),
            Self::Run {
                data_dir,
                ca_cert,
                allow_insecure_http,
                allow_custom_binaries,
            } => f
                .debug_struct("CliCommand::Run")
                .field("data_dir", data_dir)
                .field("ca_cert", ca_cert)
                .field("allow_insecure_http", allow_insecure_http)
                .field("allow_custom_binaries", allow_custom_binaries)
                .finish(),
        }
    }
}

fn usage() -> &'static str {
    "Usage:\n\
     \n\
     \tdispatch-host link --server <https://...> --token <dpair_...> [--name <label>] [--data-dir <path>] [--ca-cert <path>] [--no-run] [--allow-insecure-http] [--allow-custom-binaries]\n\
     \tdispatch-host run [--data-dir <path>] [--ca-cert <path>] [--allow-insecure-http] [--allow-custom-binaries]\n\
     \tdispatch-host --version | --help\n"
}

fn parse_cli<I, S>(args: I) -> anyhow::Result<CliCommand>
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
{
    let mut iter = args.into_iter().map(Into::into);
    let Some(sub) = iter.next() else {
        return Ok(CliCommand::Help);
    };

    match sub.as_str() {
        "-h" | "--help" | "help" => Ok(CliCommand::Help),
        "-V" | "--version" => Ok(CliCommand::Version),
        "link" => {
            let mut server: Option<String> = None;
            let mut token: Option<String> = None;
            let mut name: Option<String> = None;
            let mut data_dir: Option<PathBuf> = None;
            let mut ca_cert: Option<PathBuf> = None;
            let mut no_run = false;
            let mut allow_insecure_http = false;
            let mut allow_custom_binaries = false;

            while let Some(arg) = iter.next() {
                match arg.as_str() {
                    "-h" | "--help" => return Ok(CliCommand::Help),
                    "--server" => {
                        server = Some(next_value(&mut iter, "--server")?);
                    }
                    "--token" => {
                        token = Some(next_value(&mut iter, "--token")?);
                    }
                    "--name" => {
                        name = Some(next_value(&mut iter, "--name")?);
                    }
                    "--data-dir" => {
                        data_dir = Some(PathBuf::from(next_value(&mut iter, "--data-dir")?));
                    }
                    "--ca-cert" => {
                        ca_cert = Some(PathBuf::from(next_value(&mut iter, "--ca-cert")?));
                    }
                    "--no-run" => {
                        no_run = true;
                    }
                    "--allow-insecure-http" => {
                        allow_insecure_http = true;
                    }
                    "--allow-custom-binaries" => {
                        allow_custom_binaries = true;
                    }
                    other => {
                        if let Some(v) = other.strip_prefix("--server=") {
                            server = Some(non_empty("--server=", v)?);
                        } else if let Some(v) = other.strip_prefix("--token=") {
                            token = Some(non_empty("--token=", v)?);
                        } else if let Some(v) = other.strip_prefix("--name=") {
                            name = Some(non_empty("--name=", v)?);
                        } else if let Some(v) = other.strip_prefix("--data-dir=") {
                            data_dir = Some(PathBuf::from(non_empty("--data-dir=", v)?));
                        } else if let Some(v) = other.strip_prefix("--ca-cert=") {
                            ca_cert = Some(PathBuf::from(non_empty("--ca-cert=", v)?));
                        } else {
                            bail!("unexpected argument for `link`: {other}\n\n{}", usage());
                        }
                    }
                }
            }

            let Some(server) = server else {
                bail!(
                    "`dispatch-host link` requires --server <url>\n\n{}",
                    usage()
                );
            };
            let Some(token) = token else {
                bail!(
                    "`dispatch-host link` requires --token <dpair_...>\n\n{}",
                    usage()
                );
            };

            Ok(CliCommand::Link {
                server,
                token,
                name,
                data_dir: data_dir.unwrap_or_else(default_host_data_dir),
                ca_cert,
                no_run,
                allow_insecure_http,
                allow_custom_binaries,
            })
        }
        "run" => {
            let mut data_dir: Option<PathBuf> = None;
            let mut ca_cert: Option<PathBuf> = None;
            let mut allow_insecure_http = false;
            let mut allow_custom_binaries = false;

            while let Some(arg) = iter.next() {
                match arg.as_str() {
                    "-h" | "--help" => return Ok(CliCommand::Help),
                    "--data-dir" => {
                        data_dir = Some(PathBuf::from(next_value(&mut iter, "--data-dir")?));
                    }
                    "--ca-cert" => {
                        ca_cert = Some(PathBuf::from(next_value(&mut iter, "--ca-cert")?));
                    }
                    "--allow-insecure-http" => {
                        allow_insecure_http = true;
                    }
                    "--allow-custom-binaries" => {
                        allow_custom_binaries = true;
                    }
                    other => {
                        if let Some(v) = other.strip_prefix("--data-dir=") {
                            data_dir = Some(PathBuf::from(non_empty("--data-dir=", v)?));
                        } else if let Some(v) = other.strip_prefix("--ca-cert=") {
                            ca_cert = Some(PathBuf::from(non_empty("--ca-cert=", v)?));
                        } else {
                            bail!("unexpected argument for `run`: {other}\n\n{}", usage());
                        }
                    }
                }
            }

            Ok(CliCommand::Run {
                data_dir: data_dir.unwrap_or_else(default_host_data_dir),
                ca_cert,
                allow_insecure_http,
                allow_custom_binaries,
            })
        }
        other => bail!("unknown subcommand `{other}`\n\n{}", usage()),
    }
}

fn next_value(iter: &mut impl Iterator<Item = String>, flag: &str) -> anyhow::Result<String> {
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
        .with_env_filter(build_safe_env_filter(
            std::env::var("RUST_LOG").ok().as_deref(),
            "info,dispatch_host=debug",
        ))
        .init();

    let cmd = parse_cli(std::env::args().skip(1))?;
    match cmd {
        CliCommand::Help => {
            print!("{}", usage());
            Ok(())
        }
        CliCommand::Version => {
            println!("dispatch-host {}", env!("CARGO_PKG_VERSION"));
            Ok(())
        }
        CliCommand::Link {
            server,
            token,
            name,
            data_dir,
            ca_cert,
            no_run,
            allow_insecure_http,
            allow_custom_binaries,
        } => {
            let options = HostConnectOptions {
                allow_insecure_http,
            };
            let executor = HostRuntimeExecutor::new(data_dir.clone())
                .with_allow_custom_binaries(allow_custom_binaries)
                .with_allow_insecure_local_urls(allow_insecure_http);
            let creds = link_to_server_with_options(
                &server,
                &token,
                name,
                &data_dir,
                ca_cert.as_deref(),
                &executor,
                options,
            )
            .await?;
            tracing::info!(
                host_id = %creds.host_id,
                org_id = %creds.org_id,
                name = %creds.name,
                data_dir = %data_dir.display(),
                "linked remote host successfully"
            );
            if no_run {
                return Ok(());
            }
            let shutdown_rx = spawn_signal_watcher();
            run_tunnel_loop_with_options(creds, executor, ca_cert, options, shutdown_rx).await
        }
        CliCommand::Run {
            data_dir,
            ca_cert,
            allow_insecure_http,
            allow_custom_binaries,
        } => {
            let options = HostConnectOptions {
                allow_insecure_http,
            };
            let creds = load_host_credentials(&data_dir)?;
            let executor = HostRuntimeExecutor::new(data_dir)
                .with_allow_custom_binaries(allow_custom_binaries)
                .with_allow_insecure_local_urls(allow_insecure_http);
            let shutdown_rx = spawn_signal_watcher();
            run_tunnel_loop_with_options(creds, executor, ca_cert, options, shutdown_rx).await
        }
    }
}

fn spawn_signal_watcher() -> watch::Receiver<bool> {
    let (tx, rx) = watch::channel(false);
    tokio::spawn(async move {
        let ctrl_c = async {
            let _ = tokio::signal::ctrl_c().await;
        };
        #[cfg(unix)]
        let terminate = async {
            if let Ok(mut stream) =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            {
                let _ = stream.recv().await;
            } else {
                std::future::pending::<()>().await;
            }
        };
        #[cfg(not(unix))]
        let terminate = std::future::pending::<()>();

        tokio::select! {
            () = ctrl_c => tracing::info!("SIGINT received, shutting down dispatch-host"),
            () = terminate => tracing::info!("SIGTERM received, shutting down dispatch-host"),
        }
        let _ = tx.send(true);
    });
    rx
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_link_and_run_cli_flags() {
        let link = parse_cli([
            "link",
            "--server",
            "https://dispatch.example.com",
            "--token",
            "dpair_abc123",
            "--name",
            "Worker Node A",
            "--data-dir",
            "/tmp/dh",
            "--ca-cert",
            "/tmp/ca.pem",
            "--no-run",
        ])
        .expect("parse link");
        assert_eq!(
            link,
            CliCommand::Link {
                server: "https://dispatch.example.com".to_string(),
                token: "dpair_abc123".to_string(),
                name: Some("Worker Node A".to_string()),
                data_dir: PathBuf::from("/tmp/dh"),
                ca_cert: Some(PathBuf::from("/tmp/ca.pem")),
                no_run: true,
                allow_insecure_http: false,
                allow_custom_binaries: false,
            }
        );
        let debug_str = format!("{link:?}");
        assert!(
            !debug_str.contains("dpair_abc123"),
            "CliCommand::Link Debug must redact pairing token"
        );
        assert!(debug_str.contains("[REDACTED]"));

        let run = parse_cli([
            "run",
            "--data-dir=/tmp/dh",
            "--ca-cert=/tmp/ca.pem",
            "--allow-insecure-http",
            "--allow-custom-binaries",
        ])
        .expect("parse run");
        assert_eq!(
            run,
            CliCommand::Run {
                data_dir: PathBuf::from("/tmp/dh"),
                ca_cert: Some(PathBuf::from("/tmp/ca.pem")),
                allow_insecure_http: true,
                allow_custom_binaries: true,
            }
        );
    }

    #[test]
    fn rejects_missing_required_link_args() {
        assert!(parse_cli(["link", "--server", "https://example.com"]).is_err());
        assert!(parse_cli(["link", "--token", "dpair_123"]).is_err());
        assert!(parse_cli(["unknown"]).is_err());
    }
}
