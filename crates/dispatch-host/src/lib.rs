//! `dispatch-host` library: credential storage (`0600` in `0700` dir), strict TLS configuration
//! (with explicit `--ca-cert <path>` support), `link` pairing client, and persistent outbound
//! WebSocket tunnel loop with exponential backoff + jitter and clean `401/403` exit on revocation.

pub mod executor;

use std::fmt;
use std::fs;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, bail};
use dispatch_core::{HostId, OrgId};
use dispatch_server::auth::crypto::generate_public_id;
use dispatch_server::hosts::{
    DEFAULT_HEARTBEAT_INTERVAL_SECS, HostRpcErrorCode, HostRpcRequest, HostRpcResult,
    LinkHostRequest, LinkHostResponse, MAX_TUNNEL_MESSAGE_BYTES, TunnelFrame, decode_tunnel_frame,
    detect_machine_hostname, encode_tunnel_frame,
};
use dispatch_server::runtime::ensure_persistent_restricted_dir_under;
use futures_util::{Sink, SinkExt, StreamExt};
use http::header::{AUTHORIZATION, HeaderValue};
use rand::Rng as _;
use serde::{Deserialize, Serialize};
use tokio::sync::{Semaphore, mpsc, oneshot, watch};
use tokio::task::JoinSet;
use tokio_tungstenite::Connector;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::{Error as WsError, Message as WsMessage};
use url::{Host, Url};
use zeroize::{Zeroize as _, Zeroizing};

pub use executor::{CustomHarnessFactory, HostRuntimeExecutor};

const MAX_LINK_RESPONSE_BYTES: usize = 64 * 1024;
const MAX_CONCURRENT_HOST_TURNS: usize = 32;
const MAX_CONCURRENT_HOST_CONTROL_RPCS: usize = 64;
const WS_WRITE_TIMEOUT: Duration = Duration::from_secs(10);
const WS_CLOSE_TIMEOUT: Duration = Duration::from_secs(1);
const OUTBOUND_CAPACITY: usize = 256;
const CONTROL_CAPACITY: usize = 64;
const MIN_HEARTBEAT_INTERVAL_SECS: u64 = 5;
const MAX_HEARTBEAT_INTERVAL_SECS: u64 = 120;

/// Durable host credentials persisted to `<data_dir>/host.json` with `0600` permissions.
#[derive(Serialize, Deserialize)]
pub struct HostCredentials {
    pub host_id: HostId,
    pub org_id: OrgId,
    pub name: String,
    pub server_url: String,
    pub host_token: String,
}

impl Clone for HostCredentials {
    fn clone(&self) -> Self {
        Self {
            host_id: self.host_id.clone(),
            org_id: self.org_id.clone(),
            name: self.name.clone(),
            server_url: self.server_url.clone(),
            host_token: self.host_token.clone(),
        }
    }
}

impl Drop for HostCredentials {
    fn drop(&mut self) {
        self.host_token.zeroize();
    }
}

impl fmt::Debug for HostCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HostCredentials")
            .field("host_id", &self.host_id)
            .field("org_id", &self.org_id)
            .field("name", &self.name)
            .field("server_url", &self.server_url)
            .field("host_token", &"[REDACTED]")
            .finish()
    }
}

/// Optional security overrides for `dispatch-host` connections (strict defaults).
#[derive(Debug, Clone, Copy, Default)]
pub struct HostConnectOptions {
    /// Permit plaintext `http://`/`ws://` for non-loopback `--server` URLs.
    pub allow_insecure_http: bool,
}

/// Returns whether `parsed` targets a loopback address (`localhost`, `127.0.0.0/8`, `::1`).
fn is_loopback_url(parsed: &Url) -> bool {
    match parsed.host() {
        Some(Host::Domain(d)) => {
            let lower = d.trim_end_matches('.').to_ascii_lowercase();
            lower == "localhost" || lower.ends_with(".localhost")
        }
        Some(Host::Ipv4(v4)) => IpAddr::V4(v4).is_loopback(),
        Some(Host::Ipv6(v6)) => IpAddr::V6(v6).is_loopback(),
        None => false,
    }
}

/// Validates `--server` URL: rejects userinfo, query, and fragment, and requires `https://`
/// (or `wss://`) for non-loopback hosts unless `allow_insecure_http` is explicitly enabled.
pub fn validate_server_url(raw: &str, allow_insecure_http: bool) -> anyhow::Result<Url> {
    let trimmed = raw.trim().trim_end_matches('/');
    let parsed =
        Url::parse(trimmed).with_context(|| format!("invalid --server URL `{trimmed}`"))?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        bail!("--server URL must not contain userinfo credentials");
    }
    if parsed.query().is_some() || parsed.fragment().is_some() {
        bail!("--server URL must not contain a query string or fragment");
    }
    if parsed.host().is_none() {
        bail!("--server URL must include a host");
    }
    match parsed.scheme() {
        "https" => {}
        "http" => {
            if !allow_insecure_http && !is_loopback_url(&parsed) {
                bail!(
                    "non-loopback --server URL must use https:// (pass --allow-insecure-http only for explicit development networks)"
                );
            }
        }
        other => bail!("--server URL must use https:// (or loopback http://), got `{other}`"),
    }
    Ok(parsed)
}

/// Returns the default `dispatch-host` data directory (`$DISPATCH_HOST_DATA_DIR` or
/// `$HOME/.dispatch-host` or `./.dispatch-host`).
pub fn default_host_data_dir() -> PathBuf {
    if let Ok(raw) = std::env::var("DISPATCH_HOST_DATA_DIR")
        && !raw.trim().is_empty()
    {
        return PathBuf::from(raw.trim());
    }
    if let Some(home) = std::env::var_os("HOME") {
        return PathBuf::from(home).join(".dispatch-host");
    }
    PathBuf::from("./.dispatch-host")
}

/// Persists `creds` to `<data_dir>/host.json` with strict `0600` permissions inside a `0700` dir.
///
/// Validates `data_dir` with [`ensure_persistent_restricted_dir_under`] BEFORE creating or
/// chmodding files, uses a random temp filename opened with `create_new(true)` + `0600` +
/// `O_NOFOLLOW`, and zeroizes the serialized JSON buffer before returning.
pub fn save_host_credentials(data_dir: &Path, creds: &HostCredentials) -> anyhow::Result<PathBuf> {
    let agents_dir = data_dir.join("agents");
    ensure_persistent_restricted_dir_under(data_dir, &agents_dir).with_context(|| {
        format!(
            "failed securing dispatch-host data directory `{}`",
            data_dir.display()
        )
    })?;

    let path = data_dir.join("host.json");
    let mut body = serde_json::to_string_pretty(creds)?;

    let write_res: anyhow::Result<()> = (|| {
        #[cfg(unix)]
        {
            use std::io::Write as _;
            use std::os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _};

            let suffix = generate_public_id("", 12)
                .map_err(|_| anyhow::anyhow!("CSPRNG unavailable for temp credentials file"))?;
            let tmp_path = data_dir.join(format!("host.json.tmp.{suffix}"));
            let mut file = fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .custom_flags(libc::O_NOFOLLOW)
                .open(&tmp_path)
                .with_context(|| format!("failed opening `{}`", tmp_path.display()))?;
            file.set_permissions(fs::Permissions::from_mode(0o600))
                .with_context(|| format!("failed restricting `{}` to 0600", tmp_path.display()))?;
            if let Err(err) = file
                .write_all(body.as_bytes())
                .and_then(|()| file.sync_all())
            {
                drop(file);
                let _ = fs::remove_file(&tmp_path);
                return Err(err).context("failed writing temporary host credentials file");
            }
            drop(file);
            if let Err(err) = fs::rename(&tmp_path, &path) {
                let _ = fs::remove_file(&tmp_path);
                return Err(err).with_context(|| {
                    format!("failed persisting host credentials to `{}`", path.display())
                });
            }
        }
        #[cfg(not(unix))]
        {
            fs::write(&path, body.as_bytes()).with_context(|| {
                format!("failed persisting host credentials to `{}`", path.display())
            })?;
        }
        Ok(())
    })();

    body.zeroize();
    write_res?;
    Ok(path)
}

/// Loads persisted host credentials from `<data_dir>/host.json`, verifying on Unix that the file
/// is a regular non-symlink file with no group/world access (`mode & 0o077 == 0`).
pub fn load_host_credentials(data_dir: &Path) -> anyhow::Result<HostCredentials> {
    let path = data_dir.join("host.json");
    let mut raw = {
        #[cfg(unix)]
        {
            use std::io::Read as _;
            use std::os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _};

            let meta = fs::symlink_metadata(&path).with_context(|| {
                format!(
                    "failed inspecting host credentials `{}` (run `dispatch-host link` first)",
                    path.display()
                )
            })?;
            if !meta.file_type().is_file() {
                bail!(
                    "host credentials `{}` must be a regular non-symlink file",
                    path.display()
                );
            }
            if meta.permissions().mode() & 0o077 != 0 {
                bail!(
                    "host credentials `{}` has overly permissive mode {:o}; expected 0600",
                    path.display(),
                    meta.permissions().mode() & 0o777
                );
            }
            let file = fs::OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_NOFOLLOW)
                .open(&path)
                .with_context(|| format!("failed opening host credentials `{}`", path.display()))?;
            let fmeta = file.metadata()?;
            if !fmeta.file_type().is_file() || fmeta.permissions().mode() & 0o077 != 0 {
                bail!(
                    "host credentials `{}` failed regular-file/0600 verification",
                    path.display()
                );
            }
            let mut buf = String::new();
            file.take(64 * 1024).read_to_string(&mut buf)?;
            buf
        }
        #[cfg(not(unix))]
        {
            fs::read_to_string(&path).with_context(|| {
                format!(
                    "failed reading host credentials from `{}` (run `dispatch-host link` first)",
                    path.display()
                )
            })?
        }
    };
    let parsed = serde_json::from_str::<HostCredentials>(&raw)
        .with_context(|| format!("invalid JSON in `{}`", path.display()));
    raw.zeroize();
    parsed
}

/// Builds a strict TLS `reqwest::Client`, optionally trusting an explicit PEM CA certificate
/// or multi-certificate PEM bundle.
pub fn build_http_client(ca_cert_path: Option<&Path>) -> anyhow::Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(30))
        .user_agent(format!("dispatch-host/{}", env!("CARGO_PKG_VERSION")));
    if let Some(ca_path) = ca_cert_path {
        let pem = fs::read(ca_path)
            .with_context(|| format!("failed reading CA certificate `{}`", ca_path.display()))?;
        let certs = reqwest::Certificate::from_pem_bundle(&pem)
            .with_context(|| format!("failed parsing PEM CA bundle `{}`", ca_path.display()))?;
        if certs.is_empty() {
            bail!("no valid PEM certificates found in `{}`", ca_path.display());
        }
        for cert in certs {
            builder = builder.add_root_certificate(cert);
        }
    }
    builder
        .build()
        .context("failed to build HTTP client for dispatch-host")
}

/// Builds a strict `rustls::ClientConfig` WebSocket TLS connector, optionally adding custom PEM
/// CA certificate(s) from `--ca-cert`. Never disables certificate verification.
pub fn build_ws_tls_connector(ca_cert_path: Option<&Path>) -> anyhow::Result<Connector> {
    use rustls_pki_types::CertificateDer;
    use rustls_pki_types::pem::PemObject as _;

    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let native = rustls_native_certs::load_native_certs();
    for cert in native.certs {
        let _ = roots.add(cert);
    }
    if let Some(ca_path) = ca_cert_path {
        let pem_bytes = fs::read(ca_path)
            .with_context(|| format!("failed reading CA certificate `{}`", ca_path.display()))?;
        let mut added = 0usize;
        for cert_res in CertificateDer::pem_slice_iter(&pem_bytes) {
            let cert = cert_res
                .with_context(|| format!("invalid PEM certificate in `{}`", ca_path.display()))?;
            roots.add(cert).with_context(|| {
                format!("failed adding CA certificate from `{}`", ca_path.display())
            })?;
            added += 1;
        }
        if added == 0 {
            bail!("no valid PEM certificates found in `{}`", ca_path.display());
        }
    }

    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let tls_config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .context("failed configuring rustls protocol versions")?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(Connector::Rustls(Arc::new(tls_config)))
}

/// Exchanges a one-time `dpair_...` pairing token via `POST <server>/api/v1/hosts/link` and
/// writes durable `host.json` credentials to `data_dir`.
pub async fn link_to_server(
    server_url: &str,
    pairing_token: &str,
    name: Option<String>,
    data_dir: &Path,
    ca_cert_path: Option<&Path>,
    executor: &HostRuntimeExecutor,
) -> anyhow::Result<HostCredentials> {
    link_to_server_with_options(
        server_url,
        pairing_token,
        name,
        data_dir,
        ca_cert_path,
        executor,
        HostConnectOptions::default(),
    )
    .await
}

/// Exchanges a one-time `dpair_...` pairing token via `POST <server>/api/v1/hosts/link` with
/// explicit [`HostConnectOptions`].
pub async fn link_to_server_with_options(
    server_url: &str,
    pairing_token: &str,
    name: Option<String>,
    data_dir: &Path,
    ca_cert_path: Option<&Path>,
    executor: &HostRuntimeExecutor,
    options: HostConnectOptions,
) -> anyhow::Result<HostCredentials> {
    let mut parsed = validate_server_url(server_url, options.allow_insecure_http)?;
    let normalized_server = parsed.as_str().trim_end_matches('/').to_string();
    {
        let mut segs = parsed
            .path_segments_mut()
            .map_err(|_| anyhow::anyhow!("server URL cannot be a base URL"))?;
        segs.pop_if_empty();
        segs.push("api");
        segs.push("v1");
        segs.push("hosts");
        segs.push("link");
    }
    let link_url = parsed.to_string();

    let client = build_http_client(ca_cert_path)?;
    let req_body = Zeroizing::new(LinkHostRequest {
        token: pairing_token.trim().to_string(),
        name,
        hostname: detect_machine_hostname(),
        os: Some(std::env::consts::OS.to_string()),
        arch: Some(std::env::consts::ARCH.to_string()),
        daemon_version: Some(env!("CARGO_PKG_VERSION").to_string()),
        installed_runtimes: executor.detect_installed_runtimes(),
    });

    let request = client.post(&link_url).json(&*req_body);
    drop(req_body);
    let mut resp = request
        .send()
        .await
        .with_context(|| format!("failed connecting to `{link_url}`"))?;

    let status = resp.status();
    if !status.is_success() {
        // An error page may echo pairing credentials or contain arbitrary proxy diagnostics.
        bail!("host pairing failed (HTTP {status})");
    }
    let mut body_bytes = Zeroizing::new(Vec::with_capacity(MAX_LINK_RESPONSE_BYTES));
    while let Some(chunk) = resp
        .chunk()
        .await
        .context("failed reading link response body from dispatch-server")?
    {
        if body_bytes.len().saturating_add(chunk.len()) > MAX_LINK_RESPONSE_BYTES {
            bail!(
                "link response from dispatch-server exceeded maximum allowed size ({MAX_LINK_RESPONSE_BYTES} bytes)"
            );
        }
        body_bytes.extend_from_slice(&chunk);
    }

    let linked: LinkHostResponse = serde_json::from_slice(&body_bytes)
        .map_err(|_| anyhow::anyhow!("failed parsing link response from dispatch-server"))?;
    drop(body_bytes);

    let creds = HostCredentials {
        host_id: linked.host_id,
        org_id: linked.org_id,
        name: linked.name,
        server_url: normalized_server,
        host_token: linked.host_token,
    };
    save_host_credentials(data_dir, &creds)?;
    Ok(creds)
}

/// Converts an `http(s)://...` server URL into the authenticated host tunnel `ws(s)://.../api/v1/hosts/ws` URL.
pub fn build_host_ws_url(server_url: &str) -> anyhow::Result<String> {
    build_host_ws_url_with_options(server_url, HostConnectOptions::default())
}

/// Converts an `http(s)://...` server URL into the authenticated host tunnel `ws(s)://.../api/v1/hosts/ws` URL,
/// enforcing `wss://` for non-loopback hosts unless `options.allow_insecure_http` is set.
pub fn build_host_ws_url_with_options(
    server_url: &str,
    options: HostConnectOptions,
) -> anyhow::Result<String> {
    let mut parsed = validate_server_url(server_url, options.allow_insecure_http)?;
    let ws_scheme = match parsed.scheme() {
        "https" => "wss",
        "http" => "ws",
        other => bail!("unsupported server URL scheme `{other}`"),
    };
    parsed
        .set_scheme(ws_scheme)
        .map_err(|_| anyhow::anyhow!("failed setting WebSocket scheme"))?;
    {
        let mut segs = parsed
            .path_segments_mut()
            .map_err(|_| anyhow::anyhow!("server URL cannot be a base URL"))?;
        segs.pop_if_empty();
        segs.push("api");
        segs.push("v1");
        segs.push("hosts");
        segs.push("ws");
    }
    Ok(parsed.to_string())
}

/// Persistent outbound WebSocket tunnel loop with exponential backoff + jitter, clean exit on
/// `401/403` (revoked host), and graceful shutdown cancelling active auth & turns.
pub async fn run_tunnel_loop(
    creds: HostCredentials,
    executor: HostRuntimeExecutor,
    ca_cert_path: Option<PathBuf>,
    shutdown_rx: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    run_tunnel_loop_with_options(
        creds,
        executor,
        ca_cert_path,
        HostConnectOptions::default(),
        shutdown_rx,
    )
    .await
}

/// Persistent outbound WebSocket tunnel loop with explicit [`HostConnectOptions`].
pub async fn run_tunnel_loop_with_options(
    creds: HostCredentials,
    executor: HostRuntimeExecutor,
    ca_cert_path: Option<PathBuf>,
    options: HostConnectOptions,
    mut shutdown_rx: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let ws_url = build_host_ws_url_with_options(&creds.server_url, options)?;
    let connector = if ws_url.starts_with("wss://") {
        Some(build_ws_tls_connector(ca_cert_path.as_deref())?)
    } else {
        None
    };

    let mut backoff_ms: u64 = 500;
    const MAX_BACKOFF_MS: u64 = 30_000;

    loop {
        if *shutdown_rx.borrow() {
            break;
        }

        let mut req = ws_url
            .as_str()
            .into_client_request()
            .with_context(|| format!("failed creating WS request for `{ws_url}`"))?;
        let bearer = Zeroizing::new(format!("Bearer {}", creds.host_token));
        let mut auth_val =
            HeaderValue::from_str(&bearer).context("invalid host_token header value")?;
        drop(bearer);
        auth_val.set_sensitive(true);
        req.headers_mut().insert(AUTHORIZATION, auth_val);

        let mut ws_cfg = WebSocketConfig::default();
        ws_cfg.max_message_size = Some(MAX_TUNNEL_MESSAGE_BYTES);
        ws_cfg.max_frame_size = Some(MAX_TUNNEL_MESSAGE_BYTES);

        tracing::info!(
            host_id = %creds.host_id,
            server = %creds.server_url,
            "connecting outbound tunnel to dispatch-server"
        );

        let connect_res = tokio::select! {
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    break;
                }
                continue;
            }
            res = tokio_tungstenite::connect_async_tls_with_config(
                req,
                Some(ws_cfg),
                false,
                connector.clone(),
            ) => res,
        };

        match connect_res {
            Ok((ws_stream, _resp)) => {
                backoff_ms = 500;
                tracing::info!(host_id = %creds.host_id, "outbound host tunnel connected");
                let stop =
                    run_single_connection(&creds, &executor, ws_stream, &mut shutdown_rx).await;
                executor.handle_tunnel_disconnect().await;
                if stop || *shutdown_rx.borrow() {
                    break;
                }
            }
            Err(WsError::Http(resp))
                if matches!(
                    resp.status(),
                    http::StatusCode::UNAUTHORIZED | http::StatusCode::FORBIDDEN
                ) =>
            {
                executor.shutdown().await;
                bail!(
                    "dispatch-server rejected host credentials (HTTP {}); this host has been revoked or unlinked. Re-link with `dispatch-host link`.",
                    resp.status().as_u16()
                );
            }
            Err(err) => {
                tracing::warn!(
                    host_id = %creds.host_id,
                    error = %err,
                    "host tunnel connection failed; retrying with backoff"
                );
            }
        }

        let jitter: u64 = rand::rng().random_range(0..=(backoff_ms / 4).max(50));
        let sleep_dur = Duration::from_millis(backoff_ms.saturating_add(jitter));
        backoff_ms = (backoff_ms.saturating_mul(2)).min(MAX_BACKOFF_MS);

        tokio::select! {
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    break;
                }
            }
            _ = tokio::time::sleep(sleep_dur) => {}
        }
    }

    executor.shutdown().await;
    Ok(())
}

// The reader must never wait on the writer. If even the dedicated control queue fills,
// fail the connection explicitly so the server can release all pending RPCs.
fn queue_control(tx: &mpsc::Sender<WsMessage>, frame: &TunnelFrame) -> bool {
    match encode_tunnel_frame(frame) {
        Ok(text) => queue_control_message(tx, WsMessage::Text(text.into())),
        Err(err) => {
            tracing::warn!(error = %err, "cannot encode tunnel control frame; reconnecting");
            false
        }
    }
}

fn queue_control_message(tx: &mpsc::Sender<WsMessage>, message: WsMessage) -> bool {
    if let Err(err) = tx.try_send(message) {
        tracing::warn!(error = %err, "tunnel control queue unavailable; reconnecting");
        return false;
    }
    true
}

fn encode_outbound(frame: TunnelFrame) -> Option<WsMessage> {
    let text = match encode_tunnel_frame(&frame) {
        Ok(text) => text,
        Err(err) => {
            let TunnelFrame::RpcResponse { request_id, .. } = frame else {
                tracing::warn!(error = %err, "dropping oversized outbound host frame");
                return None;
            };
            let fallback = TunnelFrame::RpcResponse {
                request_id,
                result: HostRpcResult::Err {
                    code: HostRpcErrorCode::Internal,
                    message: format!(
                        "RPC response exceeded maximum tunnel frame size ({MAX_TUNNEL_MESSAGE_BYTES} bytes)"
                    ),
                    partial_text: None,
                    retryable: false,
                },
            };
            encode_tunnel_frame(&fallback).ok()?
        }
    };
    Some(WsMessage::Text(text.into()))
}

async fn tunnel_writer(
    mut sink: impl Sink<WsMessage, Error = WsError> + Unpin,
    mut control: mpsc::Receiver<WsMessage>,
    mut outbound: mpsc::Receiver<TunnelFrame>,
    stop: oneshot::Receiver<()>,
) -> anyhow::Result<()> {
    let write = async {
        loop {
            let message = tokio::select! {
                biased;
                Some(message) = control.recv() => message,
                Some(frame) = outbound.recv() => {
                    let Some(message) = encode_outbound(frame) else { continue };
                    message
                }
                else => return Ok(()),
            };
            tokio::time::timeout(WS_WRITE_TIMEOUT, sink.send(message))
                .await
                .context("host tunnel WebSocket write timed out")??;
        }
    };
    tokio::select! {
        biased;
        _ = stop => {}
        result = write => return result,
    }
    // Wake RPCs before attempting a close handshake, even if the socket is half-open.
    drop(outbound);
    let _ = tokio::time::timeout(WS_CLOSE_TIMEOUT, sink.send(WsMessage::Close(None))).await;
    Ok(())
}

async fn run_single_connection<S>(
    creds: &HostCredentials,
    executor: &HostRuntimeExecutor,
    ws_stream: tokio_tungstenite::WebSocketStream<S>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> bool
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let (ws_tx, ws_rx) = ws_stream.split();
    let (outbound_tx, outbound_rx) = mpsc::channel(OUTBOUND_CAPACITY);
    let (control_tx, control_rx) = mpsc::channel(CONTROL_CAPACITY);
    let (stop_tx, stop_rx) = oneshot::channel();
    let hello = TunnelFrame::Hello {
        host_id: creds.host_id.clone(),
        hostname: detect_machine_hostname(),
        os: Some(std::env::consts::OS.to_string()),
        arch: Some(std::env::consts::ARCH.to_string()),
        daemon_version: Some(env!("CARGO_PKG_VERSION").to_string()),
        installed_runtimes: executor.detect_installed_runtimes(),
        supports_native_compact_rpc: true,
    };
    if !queue_control(&control_tx, &hello) {
        return false;
    }
    // JoinSet also aborts the writer if this connection future is cancelled.
    let mut writer = JoinSet::new();
    writer.spawn(tunnel_writer(ws_tx, control_rx, outbound_rx, stop_rx));

    let (conn_closed_tx, conn_closed_rx) = watch::channel(false);
    let stop = tokio::select! {
        result = writer.join_next() => {
            conn_closed_tx.send_replace(true);
            match result {
                Some(Ok(Err(err))) => tracing::warn!(error = %err, "host tunnel writer failed; reconnecting"),
                Some(Err(err)) => tracing::warn!(error = %err, "host tunnel writer task failed; reconnecting"),
                _ => {}
            }
            return false;
        }
        stop = read_tunnel(&creds.host_id, executor, ws_rx, shutdown_rx, &outbound_tx, &control_tx, conn_closed_rx) => stop,
    };
    // The writer may still be blocked on a send or the close handshake. Fence all
    // dispatched work synchronously, including tasks that have not yet been polled.
    conn_closed_tx.send_replace(true);
    let _ = stop_tx.send(());
    let _ = writer.join_next().await;
    stop
}

async fn read_tunnel(
    host_id: &HostId,
    executor: &HostRuntimeExecutor,
    mut ws_rx: impl futures_util::Stream<Item = Result<WsMessage, WsError>> + Unpin,
    shutdown_rx: &mut watch::Receiver<bool>,
    outbound_tx: &mpsc::Sender<TunnelFrame>,
    control_tx: &mpsc::Sender<WsMessage>,
    conn_closed_rx: watch::Receiver<bool>,
) -> bool {
    // Dedicated semaphores prevent full concurrency of long-running `TurnStart` RPCs from
    // starving control RPCs (`TurnInterrupt`, `TurnSteer`, `SessionCompact`,
    // `SessionNativeCompact`, `Auth*`, `SkillsList`, `ModelsList`).
    let turn_semaphore = Arc::new(Semaphore::new(MAX_CONCURRENT_HOST_TURNS));
    let control_rpc_semaphore = Arc::new(Semaphore::new(MAX_CONCURRENT_HOST_CONTROL_RPCS));

    let mut heartbeat_secs = DEFAULT_HEARTBEAT_INTERVAL_SECS;
    let mut heartbeat = tokio::time::interval(Duration::from_secs(heartbeat_secs));
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut last_inbound_at = tokio::time::Instant::now();

    loop {
        let liveness_limit =
            Duration::from_secs(heartbeat_secs.saturating_mul(5) / 2).max(Duration::from_secs(15));
        let liveness_deadline = last_inbound_at + liveness_limit;

        tokio::select! {
            biased;
            _ = shutdown_rx.wait_for(|stop| *stop) => break true,
            _ = tokio::time::sleep_until(liveness_deadline) => {
                tracing::warn!(
                    %host_id,
                    liveness_secs = liveness_limit.as_secs(),
                    "dispatch-server tunnel liveness timeout exceeded; reconnecting"
                );
                break false;
            }
            _ = heartbeat.tick() => {
                let ping = TunnelFrame::Ping {
                    ts_ms: chrono::Utc::now().timestamp_millis(),
                };
                if !queue_control(control_tx, &ping) {
                    break false;
                }
            }
            maybe_in = ws_rx.next() => {
                last_inbound_at = tokio::time::Instant::now();
                match maybe_in {
                    Some(Ok(WsMessage::Text(txt))) => {
                        match decode_tunnel_frame(txt.as_str()) {
                            Ok(TunnelFrame::HelloAck { server_version, heartbeat_interval_secs }) => {
                                let clamped = heartbeat_interval_secs
                                    .clamp(MIN_HEARTBEAT_INTERVAL_SECS, MAX_HEARTBEAT_INTERVAL_SECS);
                                if clamped != heartbeat_secs {
                                    heartbeat_secs = clamped;
                                    heartbeat = tokio::time::interval(Duration::from_secs(heartbeat_secs));
                                    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                                }
                                tracing::info!(
                                    %server_version,
                                    heartbeat_interval_secs = heartbeat_secs,
                                    "host tunnel HelloAck received"
                                );
                            }
                            Ok(TunnelFrame::Ping { ts_ms }) => {
                                if !queue_control(control_tx, &TunnelFrame::Pong { ts_ms }) {
                                    break false;
                                }
                            }
                            Ok(TunnelFrame::Pong { .. }) => {}
                            Ok(TunnelFrame::RpcRequest { request_id, payload }) => {
                                let sem = if matches!(payload, HostRpcRequest::TurnStart { .. }) {
                                    Arc::clone(&turn_semaphore)
                                } else {
                                    Arc::clone(&control_rpc_semaphore)
                                };
                                let Ok(permit) = sem.try_acquire_owned() else {
                                    let unavailable = TunnelFrame::RpcResponse {
                                        request_id,
                                        result: HostRpcResult::Err {
                                            code: HostRpcErrorCode::Unavailable,
                                            message: "dispatch-host concurrent RPC limit reached".to_string(),
                                            partial_text: None,
                                            retryable: true,
                                        },
                                    };
                                    if !queue_control(control_tx, &unavailable) {
                                        break false;
                                    }
                                    continue;
                                };
                                let rpc = executor.clone().prepare_rpc(payload, outbound_tx.clone(), conn_closed_rx.clone());
                                let out_tx = outbound_tx.clone();
                                tokio::spawn(async move {
                                    let _permit = permit;
                                    let result = rpc.await;
                                    let _ = out_tx
                                        .send(TunnelFrame::RpcResponse { request_id, result })
                                        .await;
                                });
                            }
                            Ok(TunnelFrame::TurnApprovalRegistered {
                                approval_id,
                                decision_card_id,
                            }) => {
                                executor.deliver_approval_registered(&approval_id, decision_card_id);
                            }
                            Ok(TunnelFrame::TurnApprovalResponse {
                                approval_id,
                                approved,
                                decision_card_id,
                                resolution,
                                reason,
                            }) => {
                                executor.deliver_approval_response(
                                    &approval_id,
                                    approved,
                                    decision_card_id,
                                    resolution,
                                    reason,
                                );
                            }
                            Ok(TunnelFrame::TurnApprovalCancelAck {
                                approval_id,
                                outcome,
                            }) => {
                                executor.deliver_approval_cancel_ack(&approval_id, outcome.into());
                            }
                            Ok(_) => {}
                            Err(err) => {
                                tracing::warn!(error = %err, "ignoring invalid frame from dispatch-server");
                            }
                        }
                    }
                    Some(Ok(WsMessage::Ping(payload))) => {
                        if !queue_control_message(control_tx, WsMessage::Pong(payload)) {
                            break false;
                        }
                    }
                    Some(Ok(WsMessage::Pong(_))) => {}
                    Some(Ok(WsMessage::Close(_))) | None | Some(Err(_)) => {
                        break false;
                    }
                    Some(Ok(WsMessage::Binary(_))) | Some(Ok(WsMessage::Frame(_))) => {}
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dispatch_core::{ChatSessionId, ChatTurnId};
    use dispatch_server::runtime::ChatTurnEvent;
    use tokio_tungstenite::{WebSocketStream, tungstenite::protocol::Role};

    #[tokio::test]
    async fn pong_and_overload_response_precede_a_full_turn_queue() {
        let tmp = tempfile::tempdir().unwrap();
        let executor = HostRuntimeExecutor::new(tmp.path().into());
        let (out_tx, out_rx) = mpsc::channel(OUTBOUND_CAPACITY);
        let (control_tx, control_rx) = mpsc::channel(CONTROL_CAPACITY);
        let turn_id = ChatTurnId::new("cturn_busy").unwrap();
        for _ in 0..OUTBOUND_CAPACITY {
            out_tx
                .try_send(TunnelFrame::TurnEvent {
                    turn_id: turn_id.clone(),
                    event: ChatTurnEvent::DeltaText {
                        delta: "busy".into(),
                    },
                })
                .unwrap();
        }

        // Until the writer starts, admitted RPCs cannot enqueue their responses and
        // therefore retain their permits. The final request must be rejected.
        let requests = (0..=MAX_CONCURRENT_HOST_CONTROL_RPCS).map(|i| TunnelFrame::RpcRequest {
            request_id: format!("req_{i}"),
            payload: HostRpcRequest::TurnInterrupt {
                session_id: ChatSessionId::new("cses_busy").unwrap(),
                turn_id: turn_id.clone(),
                reason: "stop".into(),
            },
        });
        let frames = std::iter::once(TunnelFrame::Ping { ts_ms: 42 })
            .chain(requests)
            .map(|frame| Ok(WsMessage::Text(encode_tunnel_frame(&frame).unwrap().into())));
        let (_shutdown, mut shutdown_rx) = watch::channel(false);
        assert!(
            !read_tunnel(
                &HostId::new("host_busy").unwrap(),
                &executor,
                futures_util::stream::iter(frames),
                &mut shutdown_rx,
                &out_tx,
                &control_tx,
                watch::Sender::new(false).subscribe(),
            )
            .await
        );
        assert_eq!(out_tx.capacity(), 0);
        let (client, server) = tokio::io::duplex(4096);
        let client = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
        let mut peer = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
        let (stop_tx, stop_rx) = oneshot::channel();
        let writer = tokio::spawn(tunnel_writer(client, control_rx, out_rx, stop_rx));

        let mut replies = Vec::new();
        loop {
            let message = tokio::time::timeout(Duration::from_secs(2), peer.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let frame = decode_tunnel_frame(message.to_text().unwrap()).unwrap();
            match frame {
                TunnelFrame::TurnEvent { .. } => break,
                TunnelFrame::Ping { .. } => {}
                other => replies.push(other),
            }
        }
        assert!(matches!(replies.as_slice(), [
            TunnelFrame::Pong { ts_ms: 42 },
            TunnelFrame::RpcResponse {
                request_id,
                result: HostRpcResult::Err { code: HostRpcErrorCode::Unavailable, retryable: true, .. },
            },
        ] if request_id == &format!("req_{MAX_CONCURRENT_HOST_CONTROL_RPCS}")));
        stop_tx.send(()).unwrap();
        writer.await.unwrap().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_websocket_write_times_out_and_closes_outbound() {
        let (client, _unread) = tokio::io::duplex(1);
        let client = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
        let (out_tx, out_rx) = mpsc::channel(1);
        let (_control_tx, control_rx) = mpsc::channel(1);
        let (_stop_tx, stop_rx) = oneshot::channel();
        out_tx.try_send(TunnelFrame::Ping { ts_ms: 1 }).unwrap();
        let start = tokio::time::Instant::now();
        let error = tunnel_writer(client, control_rx, out_rx, stop_rx)
            .await
            .unwrap_err();
        assert!(
            error
                .downcast_ref::<tokio::time::error::Elapsed>()
                .is_some()
        );
        assert_eq!(start.elapsed(), WS_WRITE_TIMEOUT);
        assert!(out_tx.is_closed());
    }

    pub(super) fn tunnel_credentials() -> HostCredentials {
        HostCredentials {
            host_id: HostId::new("host_shutdown").unwrap(),
            org_id: OrgId::new("org_shutdown").unwrap(),
            name: "shutdown".into(),
            server_url: "http://localhost".into(),
            host_token: String::new(),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn writer_failure_ends_connection_while_reader_is_idle() {
        let tmp = tempfile::tempdir().unwrap();
        let executor = HostRuntimeExecutor::new(tmp.path().into());
        let (_shutdown, mut shutdown_rx) = watch::channel(false);
        let (reader, _live_peer) = tokio::io::duplex(1);
        let (writer, gone) = tokio::io::duplex(1);
        drop(gone); // Hello hits BrokenPipe, while the reader never sees EOF.
        let client =
            WebSocketStream::from_raw_socket(tokio::io::join(reader, writer), Role::Client, None)
                .await;
        let stop = tokio::time::timeout(
            Duration::from_secs(1),
            run_single_connection(&tunnel_credentials(), &executor, client, &mut shutdown_rx),
        )
        .await
        .expect("writer failure should preempt the liveness timeout");
        assert!(!stop, "writer failure must request reconnect");
    }

    #[tokio::test(start_paused = true)]
    async fn full_control_queue_forces_reconnect_before_write_timeout() {
        let tmp = tempfile::tempdir().unwrap();
        let executor = HostRuntimeExecutor::new(tmp.path().into());
        let (_shutdown, mut shutdown_rx) = watch::channel(false);
        let (reader, sender) = tokio::io::duplex(16 * 1024);
        let (writer, _unread) = tokio::io::duplex(1);
        let client =
            WebSocketStream::from_raw_socket(tokio::io::join(reader, writer), Role::Client, None)
                .await;
        let mut peer = WebSocketStream::from_raw_socket(sender, Role::Server, None).await;
        // Keep the peer open. Hello cannot finish, so every application ping requires
        // another queued Pong and the reader has no other reason to reconnect.
        assert_eq!(CONTROL_CAPACITY, 64);
        for ts_ms in 0..=CONTROL_CAPACITY as i64 {
            let ping = encode_tunnel_frame(&TunnelFrame::Ping { ts_ms }).unwrap();
            peer.send(WsMessage::Text(ping.into())).await.unwrap();
        }
        let stop = tokio::time::timeout(
            WS_CLOSE_TIMEOUT + Duration::from_secs(1),
            run_single_connection(&tunnel_credentials(), &executor, client, &mut shutdown_rx),
        )
        .await
        .expect("full control queue must preempt a blocked writer");
        assert!(!stop, "control queue overflow must request reconnect");
    }

    #[tokio::test]
    async fn shutdown_sends_a_websocket_close_frame() {
        let tmp = tempfile::tempdir().unwrap();
        let executor = HostRuntimeExecutor::new(tmp.path().into());
        let (shutdown, mut shutdown_rx) = watch::channel(false);
        let (client, server) = tokio::io::duplex(4096);
        let client = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
        let mut peer = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
        let task = tokio::spawn(async move {
            run_single_connection(&tunnel_credentials(), &executor, client, &mut shutdown_rx).await
        });
        tokio::time::timeout(Duration::from_secs(2), async {
            let hello = peer.next().await.unwrap().unwrap();
            assert!(matches!(
                decode_tunnel_frame(hello.to_text().unwrap()).unwrap(),
                TunnelFrame::Hello { .. }
            ));
            shutdown.send(true).unwrap();
            while !matches!(peer.next().await.unwrap().unwrap(), WsMessage::Close(_)) {}
            assert!(task.await.unwrap());
        })
        .await
        .expect("expected a close frame before EOF");
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_preempts_stalled_hello_write() {
        use tokio::io::AsyncReadExt;
        let (client, mut peer) = tokio::io::duplex(1);
        let client = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
        let (shutdown, mut shutdown_rx) = watch::channel(false);
        let tmp = tempfile::tempdir().unwrap();
        let executor = HostRuntimeExecutor::new(tmp.path().into());
        let creds = tunnel_credentials();
        let task = tokio::spawn(async move {
            run_single_connection(&creds, &executor, client, &mut shutdown_rx).await
        });
        peer.read_u8().await.unwrap();
        shutdown.send(true).unwrap();
        assert!(
            tokio::time::timeout(Duration::from_secs(2), task)
                .await
                .unwrap()
                .unwrap()
        );
    }

    #[tokio::test]
    async fn pairing_error_excludes_untrusted_response_body() {
        for (status, expected) in [
            (
                http::StatusCode::UNAUTHORIZED,
                "host pairing failed (HTTP 401 Unauthorized)",
            ),
            (
                http::StatusCode::OK,
                "failed parsing link response from dispatch-server",
            ),
        ] {
            let tmp = tempfile::tempdir().unwrap();
            let executor = HostRuntimeExecutor::new(tmp.path().into());
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let app = axum::Router::new().route(
                "/api/v1/hosts/link",
                axum::routing::post(move || async move {
                    (status, r#"{"host_token":"echoed pairing credentials"}"#)
                }),
            );
            let server = tokio::spawn(axum::serve(listener, app).into_future());
            let error = link_to_server(&url, "test", None, tmp.path(), None, &executor)
                .await
                .unwrap_err();
            server.abort();
            assert_eq!(format!("{error:#}"), expected);
        }
    }
}
