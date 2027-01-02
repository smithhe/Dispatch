//! `dispatch-host` CLI daemon binary.
//!
//! Subcommands:
//!   dispatch-host link --server <https://...> (--token-file <path> | --token-stdin | --token <dpair_...> | env DISPATCH_HOST_PAIRING_TOKEN) [--name <label>] [--data-dir <path>] [--ca-cert <path>] [--no-run]
//!   dispatch-host run [--data-dir <path>] [--ca-cert <path>]

use std::fmt;
use std::io::Read as _;
use std::path::{Path, PathBuf};

use anyhow::{Context as _, bail};
use dispatch_host::{
    HostConnectOptions, HostRuntimeExecutor, default_host_data_dir, link_to_server_with_options,
    load_host_credentials, run_tunnel_loop_with_options,
};
use dispatch_server::linear_subscriptions::build_safe_env_filter;
use tokio::sync::watch;
use zeroize::Zeroizing;

const PAIRING_TOKEN_ENV: &str = "DISPATCH_HOST_PAIRING_TOKEN";
const MAX_PAIRING_TOKEN_FILE_BYTES: usize = 4096;
const MAX_PAIRING_TOKEN_LEN: usize = 256;

#[derive(PartialEq, Eq)]
enum PairingTokenSource {
    CliArg(Zeroizing<String>),
    File(PathBuf),
    Stdin,
    Env(Zeroizing<String>),
}

impl fmt::Debug for PairingTokenSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CliArg(_) => f.write_str("CliArg([REDACTED])"),
            Self::File(path) => f.debug_tuple("File").field(path).finish(),
            Self::Stdin => f.write_str("Stdin"),
            Self::Env(_) => f.write_str("Env([REDACTED])"),
        }
    }
}

#[derive(PartialEq, Eq)]
enum CliCommand {
    Help,
    Version,
    Link {
        server: String,
        token_source: PairingTokenSource,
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
                token_source,
                name,
                data_dir,
                ca_cert,
                no_run,
                allow_insecure_http,
                allow_custom_binaries,
            } => f
                .debug_struct("CliCommand::Link")
                .field("server", server)
                .field("token_source", token_source)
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
     \tdispatch-host link --server <https://...> (--token-file <path> | --token-stdin | --token <dpair_...>) [--name <label>] [--data-dir <path>] [--ca-cert <path>] [--no-run] [--allow-insecure-http] [--allow-custom-binaries]\n\
     \t  (Or set DISPATCH_HOST_PAIRING_TOKEN in the environment; explicit CLI token flags take precedence.)\n\
     \tdispatch-host run [--data-dir <path>] [--ca-cert <path>] [--allow-insecure-http] [--allow-custom-binaries]\n\
     \tdispatch-host --version | --help\n"
}

fn parse_cli<I, S>(args: I) -> anyhow::Result<CliCommand>
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
{
    let env_token = std::env::var(PAIRING_TOKEN_ENV).ok().map(Zeroizing::new);
    parse_cli_with_env(args, env_token)
}

fn parse_cli_with_env<I, S>(
    args: I,
    env_token: Option<Zeroizing<String>>,
) -> anyhow::Result<CliCommand>
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
{
    let mut iter = args.into_iter().map(|s| Zeroizing::new(s.into()));
    let Some(sub) = iter.next() else {
        return Ok(CliCommand::Help);
    };

    match sub.as_str() {
        "-h" | "--help" | "help" => Ok(CliCommand::Help),
        "-V" | "--version" => Ok(CliCommand::Version),
        "link" => {
            let mut server: Option<String> = None;
            let mut cli_token: Option<Zeroizing<String>> = None;
            let mut token_file: Option<PathBuf> = None;
            let mut token_stdin = false;
            let mut cli_token_sources: usize = 0;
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
                        cli_token_sources += 1;
                        cli_token = Some(next_secret_value(&mut iter, "--token")?);
                    }
                    "--token-file" => {
                        cli_token_sources += 1;
                        token_file = Some(PathBuf::from(next_value(&mut iter, "--token-file")?));
                    }
                    "--token-stdin" => {
                        cli_token_sources += 1;
                        token_stdin = true;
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
                            cli_token_sources += 1;
                            cli_token = Some(non_empty_secret("--token=", v)?);
                        } else if let Some(v) = other.strip_prefix("--token-file=") {
                            cli_token_sources += 1;
                            token_file = Some(PathBuf::from(non_empty("--token-file=", v)?));
                        } else if let Some(v) = other.strip_prefix("--name=") {
                            name = Some(non_empty("--name=", v)?);
                        } else if let Some(v) = other.strip_prefix("--data-dir=") {
                            data_dir = Some(PathBuf::from(non_empty("--data-dir=", v)?));
                        } else if let Some(v) = other.strip_prefix("--ca-cert=") {
                            ca_cert = Some(PathBuf::from(non_empty("--ca-cert=", v)?));
                        } else {
                            let label = describe_unexpected_arg(other);
                            bail!("unexpected argument for `link`: {label}\n\n{}", usage());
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
            if cli_token_sources > 1 {
                bail!(
                    "--token, --token-file, and --token-stdin are mutually exclusive; specify at most one\n\n{}",
                    usage()
                );
            }

            let token_source = if let Some(token) = cli_token {
                PairingTokenSource::CliArg(token)
            } else if let Some(path) = token_file {
                PairingTokenSource::File(path)
            } else if token_stdin {
                PairingTokenSource::Stdin
            } else if let Some(raw_env) = env_token {
                let trimmed = raw_env.trim();
                if trimmed.is_empty() {
                    bail!(
                        "`dispatch-host link` requires a pairing token via --token-file <path>, --token-stdin, {PAIRING_TOKEN_ENV}, or --token <dpair_...>\n\n{}",
                        usage()
                    );
                }
                PairingTokenSource::Env(Zeroizing::new(trimmed.to_string()))
            } else {
                bail!(
                    "`dispatch-host link` requires a pairing token via --token-file <path>, --token-stdin, {PAIRING_TOKEN_ENV}, or --token <dpair_...>\n\n{}",
                    usage()
                );
            };

            Ok(CliCommand::Link {
                server,
                token_source,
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
                            let label = describe_unexpected_arg(other);
                            bail!("unexpected argument for `run`: {label}\n\n{}", usage());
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
        other => {
            let label = describe_unexpected_arg(other);
            bail!("unknown subcommand `{label}`\n\n{}", usage());
        }
    }
}

fn contains_secret_token_prefix(raw: &str) -> bool {
    const PREFIXES: &[&str] = &[
        "dpair_",
        "dhost_",
        "dsp_wrk_",
        "dsp_sess_",
        "dsp_own_",
        "dsp_csrf_",
        "dsp_tx_",
        "dsp_fv_",
    ];
    PREFIXES.iter().any(|p| raw.contains(p))
}

/// Formats an unexpected CLI argument for error output without ever echoing raw token values or
/// `--flag=<value>` payloads.
fn describe_unexpected_arg(arg: &str) -> String {
    if contains_secret_token_prefix(arg) {
        return "[REDACTED]".to_string();
    }
    if arg.starts_with('-') {
        if let Some((flag, _value)) = arg.split_once('=') {
            return format!("{flag}=[REDACTED]");
        }
        return arg.to_string();
    }
    "[REDACTED]".to_string()
}

#[cfg(unix)]
fn is_token_file_mode_permissive(mode: u32) -> bool {
    mode & 0o077 != 0
}

fn should_warn_cli_token_exposure(source: &PairingTokenSource, no_run: bool) -> bool {
    matches!(source, PairingTokenSource::CliArg(_)) && !no_run
}

fn validate_loaded_pairing_token(
    raw: Zeroizing<String>,
    source_label: &str,
) -> anyhow::Result<Zeroizing<String>> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("pairing token from {source_label} must not be empty");
    }
    if trimmed.len() > MAX_PAIRING_TOKEN_LEN {
        bail!(
            "pairing token from {source_label} exceeds maximum allowed length ({MAX_PAIRING_TOKEN_LEN} bytes)"
        );
    }
    if trimmed.chars().any(|c| !c.is_ascii_graphic()) {
        bail!(
            "pairing token from {source_label} must contain only printable ASCII characters without whitespace or control chars"
        );
    }
    Ok(Zeroizing::new(trimmed.to_string()))
}

fn read_pairing_token_file(path: &Path) -> anyhow::Result<Zeroizing<String>> {
    // Deliberately omit the raw path from error messages so accidentally passing a pairing token
    // directly to `--token-file` never echoes secret material in logs or stderr.
    let meta = std::fs::symlink_metadata(path)
        .context("failed inspecting pairing token file passed via --token-file")?;
    if meta.file_type().is_symlink() {
        bail!("pairing token file passed via --token-file must not be a symlink");
    }
    if !meta.file_type().is_file() {
        bail!("pairing token file passed via --token-file must be a regular file");
    }

    let mut opts = std::fs::OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        opts.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let file = opts
        .open(path)
        .context("failed opening pairing token file passed via --token-file")?;
    let opened_meta = file
        .metadata()
        .context("failed inspecting pairing token file passed via --token-file")?;
    if !opened_meta.file_type().is_file() {
        bail!("pairing token file passed via --token-file must be a regular file");
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let mode = opened_meta.permissions().mode() & 0o777;
        if is_token_file_mode_permissive(mode) {
            tracing::warn!(
                mode = format_args!("{mode:04o}"),
                "pairing token file passed via --token-file has group/other permissions; restrict it with `chmod 0600`"
            );
        }
    }

    let mut buf = Zeroizing::new(Vec::new());
    file.take((MAX_PAIRING_TOKEN_FILE_BYTES as u64) + 1)
        .read_to_end(&mut buf)
        .context("failed reading pairing token file passed via --token-file")?;
    if buf.len() > MAX_PAIRING_TOKEN_FILE_BYTES {
        bail!(
            "pairing token file passed via --token-file exceeds maximum allowed size ({MAX_PAIRING_TOKEN_FILE_BYTES} bytes)"
        );
    }
    let raw = match String::from_utf8(std::mem::take(&mut *buf)) {
        Ok(s) => Zeroizing::new(s),
        Err(err) => {
            let _zeroized = Zeroizing::new(err.into_bytes());
            bail!("pairing token file passed via --token-file is not valid UTF-8");
        }
    };
    validate_loaded_pairing_token(raw, "pairing token file")
}

fn read_pairing_token_from_reader<R: std::io::Read>(
    reader: R,
) -> anyhow::Result<Zeroizing<String>> {
    let mut buf = Zeroizing::new(Vec::new());
    reader
        .take((MAX_PAIRING_TOKEN_FILE_BYTES as u64) + 1)
        .read_to_end(&mut buf)
        .context("failed reading pairing token from stdin")?;
    if buf.len() > MAX_PAIRING_TOKEN_FILE_BYTES {
        bail!(
            "pairing token from stdin exceeds maximum allowed size ({MAX_PAIRING_TOKEN_FILE_BYTES} bytes)"
        );
    }
    let raw = match String::from_utf8(std::mem::take(&mut *buf)) {
        Ok(s) => Zeroizing::new(s),
        Err(err) => {
            let _zeroized = Zeroizing::new(err.into_bytes());
            bail!("pairing token from stdin is not valid UTF-8");
        }
    };
    validate_loaded_pairing_token(raw, "stdin")
}

fn load_pairing_token(source: PairingTokenSource) -> anyhow::Result<Zeroizing<String>> {
    match source {
        PairingTokenSource::CliArg(raw) => validate_loaded_pairing_token(raw, "--token"),
        PairingTokenSource::Env(raw) => validate_loaded_pairing_token(raw, PAIRING_TOKEN_ENV),
        PairingTokenSource::File(path) => read_pairing_token_file(&path),
        PairingTokenSource::Stdin => read_pairing_token_from_reader(std::io::stdin().lock()),
    }
}

fn next_value(
    iter: &mut impl Iterator<Item = Zeroizing<String>>,
    flag: &str,
) -> anyhow::Result<String> {
    let Some(val) = iter.next() else {
        bail!("{flag} requires a value");
    };
    non_empty(flag, val.as_str())
}

fn next_secret_value(
    iter: &mut impl Iterator<Item = Zeroizing<String>>,
    flag: &str,
) -> anyhow::Result<Zeroizing<String>> {
    let Some(val) = iter.next() else {
        bail!("{flag} requires a value");
    };
    non_empty_secret(flag, val.as_str())
}

fn non_empty(flag: &str, raw: &str) -> anyhow::Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("{flag} requires a non-empty value");
    }
    Ok(trimmed.to_string())
}

fn non_empty_secret(flag: &str, raw: &str) -> anyhow::Result<Zeroizing<String>> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("{flag} requires a non-empty value");
    }
    Ok(Zeroizing::new(trimmed.to_string()))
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
            token_source,
            name,
            data_dir,
            ca_cert,
            no_run,
            allow_insecure_http,
            allow_custom_binaries,
        } => {
            if should_warn_cli_token_exposure(&token_source, no_run) {
                tracing::warn!(
                    "passing the pairing token via --token exposes it in process listings for the lifetime of the daemon; prefer --token-file, --token-stdin, or {PAIRING_TOKEN_ENV} (or pass --no-run followed by `dispatch-host run`)"
                );
            }
            let token = load_pairing_token(token_source)?;
            let options = HostConnectOptions {
                allow_insecure_http,
            };
            let executor = HostRuntimeExecutor::new(data_dir.clone())
                .with_allow_custom_binaries(allow_custom_binaries)
                .with_allow_insecure_local_urls(allow_insecure_http);
            let creds = link_to_server_with_options(
                &server,
                token.as_str(),
                name,
                &data_dir,
                ca_cert.as_deref(),
                &executor,
                options,
            )
            .await?;
            drop(token);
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
        let link = parse_cli_with_env(
            [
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
            ],
            None,
        )
        .expect("parse link");
        assert_eq!(
            link,
            CliCommand::Link {
                server: "https://dispatch.example.com".to_string(),
                token_source: PairingTokenSource::CliArg(Zeroizing::new(
                    "dpair_abc123".to_string()
                )),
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

        let run = parse_cli_with_env(
            [
                "run",
                "--data-dir=/tmp/dh",
                "--ca-cert=/tmp/ca.pem",
                "--allow-insecure-http",
                "--allow-custom-binaries",
            ],
            None,
        )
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
    fn parses_token_file_stdin_and_env_var_with_mutual_exclusion_and_precedence() {
        let from_file = parse_cli_with_env(
            [
                "link",
                "--server",
                "https://dispatch.example.com",
                "--token-file",
                "/tmp/pair.tok",
            ],
            Some(Zeroizing::new("dpair_from_env".to_string())),
        )
        .expect("parse --token-file");
        assert!(matches!(
            from_file,
            CliCommand::Link {
                token_source: PairingTokenSource::File(ref p),
                ..
            } if p == Path::new("/tmp/pair.tok")
        ));

        let from_file_eq = parse_cli_with_env(
            [
                "link",
                "--server=https://dispatch.example.com",
                "--token-file=/tmp/pair2.tok",
            ],
            None,
        )
        .expect("parse --token-file=");
        assert!(matches!(
            from_file_eq,
            CliCommand::Link {
                token_source: PairingTokenSource::File(ref p),
                ..
            } if p == Path::new("/tmp/pair2.tok")
        ));

        let from_stdin = parse_cli_with_env(
            [
                "link",
                "--server",
                "https://dispatch.example.com",
                "--token-stdin",
            ],
            Some(Zeroizing::new("dpair_from_env".to_string())),
        )
        .expect("parse --token-stdin");
        assert!(matches!(
            from_stdin,
            CliCommand::Link {
                token_source: PairingTokenSource::Stdin,
                ..
            }
        ));

        let from_env = parse_cli_with_env(
            ["link", "--server", "https://dispatch.example.com"],
            Some(Zeroizing::new("  dpair_env_secret  \n".to_string())),
        )
        .expect("parse DISPATCH_HOST_PAIRING_TOKEN");
        assert!(matches!(
            from_env,
            CliCommand::Link {
                token_source: PairingTokenSource::Env(ref tok),
                ..
            } if tok.as_str() == "dpair_env_secret"
        ));
        assert!(!format!("{from_env:?}").contains("dpair_env_secret"));

        // Mutual exclusion of CLI token flags.
        for conflicting in [
            vec![
                "link",
                "--server",
                "https://example.com",
                "--token",
                "dpair_a",
                "--token-file",
                "/tmp/a",
            ],
            vec![
                "link",
                "--server",
                "https://example.com",
                "--token",
                "dpair_a",
                "--token-stdin",
            ],
            vec![
                "link",
                "--server",
                "https://example.com",
                "--token-file",
                "/tmp/a",
                "--token-stdin",
            ],
            vec![
                "link",
                "--server",
                "https://example.com",
                "--token",
                "dpair_a",
                "--token=dpair_b",
            ],
        ] {
            let err = parse_cli_with_env(conflicting, None).unwrap_err();
            assert!(
                err.to_string().contains("mutually exclusive"),
                "expected mutual exclusion error, got: {err}"
            );
        }

        // Warning policy: warn only when `--token` is passed without `--no-run`.
        let cli_source = PairingTokenSource::CliArg(Zeroizing::new("dpair_123".to_string()));
        assert!(should_warn_cli_token_exposure(&cli_source, false));
        assert!(!should_warn_cli_token_exposure(&cli_source, true));
        assert!(!should_warn_cli_token_exposure(
            &PairingTokenSource::File(PathBuf::from("/tmp/p")),
            false
        ));
        assert!(!should_warn_cli_token_exposure(
            &PairingTokenSource::Stdin,
            false
        ));
        assert!(!should_warn_cli_token_exposure(
            &PairingTokenSource::Env(Zeroizing::new("dpair_123".to_string())),
            false
        ));
    }

    #[test]
    fn reads_pairing_token_from_file_and_stdin_and_rejects_symlinks_or_oversized() {
        let dir = tempfile::tempdir().expect("tempdir");
        let token_path = dir.path().join("pairing.token");
        std::fs::write(&token_path, "  dpair_file_secret_001\n").expect("write token file");

        let loaded = read_pairing_token_file(&token_path).expect("read regular token file");
        assert_eq!(loaded.as_str(), "dpair_file_secret_001");

        // Directory is rejected.
        assert!(read_pairing_token_file(dir.path()).is_err());

        // Empty / oversized files are rejected.
        let empty_path = dir.path().join("empty.token");
        std::fs::write(&empty_path, "   \n").expect("write empty");
        assert!(read_pairing_token_file(&empty_path).is_err());

        let huge_path = dir.path().join("huge.token");
        std::fs::write(&huge_path, "a".repeat(MAX_PAIRING_TOKEN_FILE_BYTES + 16))
            .expect("write huge");
        assert!(read_pairing_token_file(&huge_path).is_err());

        // Symlinked token file is rejected on Unix.
        #[cfg(unix)]
        {
            let link_path = dir.path().join("pairing.link");
            std::os::unix::fs::symlink(&token_path, &link_path).expect("symlink");
            let err = read_pairing_token_file(&link_path).unwrap_err();
            assert!(
                err.to_string().contains("symlink"),
                "expected symlink rejection, got: {err}"
            );
        }

        // Stdin reader trims newline and rejects empty/oversized inputs.
        let from_stdin = read_pairing_token_from_reader(b"dpair_stdin_secret_002\n".as_slice())
            .expect("read stdin token");
        assert_eq!(from_stdin.as_str(), "dpair_stdin_secret_002");
        assert!(read_pairing_token_from_reader(b"   \n".as_slice()).is_err());
        let oversized = vec![b'x'; MAX_PAIRING_TOKEN_FILE_BYTES + 8];
        assert!(read_pairing_token_from_reader(oversized.as_slice()).is_err());
    }

    #[test]
    fn rejects_missing_required_link_args_and_never_echoes_tokens_in_errors() {
        assert!(parse_cli_with_env(["link", "--server", "https://example.com"], None).is_err());
        assert!(
            parse_cli_with_env(
                ["link", "--server", "https://example.com"],
                Some(Zeroizing::new("   ".to_string()))
            )
            .is_err()
        );
        assert!(parse_cli_with_env(["link", "--token", "dpair_123"], None).is_err());
        assert!(parse_cli_with_env(["unknown"], None).is_err());

        // Unexpected CLI arguments, mistyped flags with `=`, and missing `--token-file` paths
        // must never echo raw token values back into error output.
        let secret = "dpair_never_echo_this_secret_value_0123456789";
        for bad_args in [
            vec!["link", "--server", "https://example.com", secret],
            vec![
                "link",
                "--server",
                "https://example.com",
                "--toke=dpair_never_echo_this_secret_value_0123456789",
            ],
            vec![
                "run",
                "--token=dpair_never_echo_this_secret_value_0123456789",
            ],
            vec![secret],
        ] {
            let err = parse_cli_with_env(bad_args, None).unwrap_err();
            let rendered = format!("{err:#}");
            let first_line = rendered.lines().next().unwrap_or("");
            assert!(
                !rendered.contains(secret)
                    && !rendered.contains("never_echo_this_secret")
                    && !first_line.contains("dpair_"),
                "CLI parse error echoed raw token: {rendered}"
            );
        }

        let file_err = read_pairing_token_file(Path::new(secret)).unwrap_err();
        let file_rendered = format!("{file_err:#}");
        assert!(
            !file_rendered.contains(secret) && !file_rendered.contains("dpair_"),
            "--token-file error echoed raw token: {file_rendered}"
        );

        #[cfg(unix)]
        {
            assert!(!is_token_file_mode_permissive(0o600));
            assert!(!is_token_file_mode_permissive(0o400));
            assert!(is_token_file_mode_permissive(0o644));
            assert!(is_token_file_mode_permissive(0o640));
            assert!(is_token_file_mode_permissive(0o604));
            assert!(is_token_file_mode_permissive(0o660));
        }
    }
}
