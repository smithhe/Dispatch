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
use futures_util::{SinkExt, StreamExt};
use http::header::{AUTHORIZATION, HeaderValue};
use rand::Rng as _;
use serde::{Deserialize, Serialize};
use tokio::sync::{Semaphore, mpsc, watch};
use tokio_tungstenite::Connector;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::{Error as WsError, Message as WsMessage};
use url::{Host, Url};
use zeroize::Zeroize as _;

pub use executor::{CustomHarnessFactory, HostRuntimeExecutor};

const MAX_LINK_RESPONSE_BYTES: usize = 64 * 1024;
const MAX_CONCURRENT_HOST_TURNS: usize = 32;
const MAX_CONCURRENT_HOST_CONTROL_RPCS: usize = 64;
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
    let req_body = LinkHostRequest {
        token: pairing_token.trim().to_string(),
        name,
        hostname: detect_machine_hostname(),
        os: Some(std::env::consts::OS.to_string()),
        arch: Some(std::env::consts::ARCH.to_string()),
        daemon_version: Some(env!("CARGO_PKG_VERSION").to_string()),
        installed_runtimes: executor.detect_installed_runtimes(),
    };

    let mut resp = client
        .post(&link_url)
        .json(&req_body)
        .send()
        .await
        .with_context(|| format!("failed connecting to `{link_url}`"))?;

    let status = resp.status();
    let mut body_bytes = Vec::new();
    while let Some(chunk) = resp
        .chunk()
        .await
        .context("failed reading link response body from dispatch-server")?
    {
        if body_bytes.len().saturating_add(chunk.len()) > MAX_LINK_RESPONSE_BYTES {
            body_bytes.zeroize();
            bail!(
                "link response from dispatch-server exceeded maximum allowed size ({MAX_LINK_RESPONSE_BYTES} bytes)"
            );
        }
        body_bytes.extend_from_slice(&chunk);
    }

    if !status.is_success() {
        let preview = String::from_utf8_lossy(&body_bytes).into_owned();
        body_bytes.zeroize();
        bail!("host pairing failed (HTTP {status}): {preview}");
    }

    let linked_res: anyhow::Result<LinkHostResponse> = serde_json::from_slice(&body_bytes)
        .context("failed parsing link response from dispatch-server");
    body_bytes.zeroize();
    let linked = linked_res?;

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
        let mut auth_val = HeaderValue::from_str(&format!("Bearer {}", creds.host_token))
            .context("invalid host_token header value")?;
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
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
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
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
            _ = tokio::time::sleep(sleep_dur) => {}
        }
    }

    executor.shutdown().await;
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
    let (mut ws_tx, mut ws_rx) = ws_stream.split();
    let (outbound_tx, mut outbound_rx) = mpsc::channel::<TunnelFrame>(256);
    // Dedicated semaphores prevent full concurrency of long-running `TurnStart` RPCs from
    // starving control RPCs (`TurnInterrupt`, `TurnSteer`, `SessionCompact`,
    // `SessionNativeCompact`, `Auth*`, `SkillsList`, `ModelsList`).
    let turn_semaphore = Arc::new(Semaphore::new(MAX_CONCURRENT_HOST_TURNS));
    let control_rpc_semaphore = Arc::new(Semaphore::new(MAX_CONCURRENT_HOST_CONTROL_RPCS));

    let hello = TunnelFrame::Hello {
        host_id: creds.host_id.clone(),
        hostname: detect_machine_hostname(),
        os: Some(std::env::consts::OS.to_string()),
        arch: Some(std::env::consts::ARCH.to_string()),
        daemon_version: Some(env!("CARGO_PKG_VERSION").to_string()),
        installed_runtimes: executor.detect_installed_runtimes(),
        supports_native_compact_rpc: true,
    };
    if let Ok(text) = encode_tunnel_frame(&hello)
        && ws_tx.send(WsMessage::Text(text.into())).await.is_err()
    {
        return false;
    }

    let mut heartbeat_secs = DEFAULT_HEARTBEAT_INTERVAL_SECS;
    let mut heartbeat = tokio::time::interval(Duration::from_secs(heartbeat_secs));
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut last_inbound_at = tokio::time::Instant::now();

    loop {
        let liveness_limit =
            Duration::from_secs(heartbeat_secs.saturating_mul(5) / 2).max(Duration::from_secs(15));
        let liveness_deadline = last_inbound_at + liveness_limit;

        tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    let _ = ws_tx.send(WsMessage::Close(None)).await;
                    return true;
                }
            }
            _ = tokio::time::sleep_until(liveness_deadline) => {
                tracing::warn!(
                    host_id = %creds.host_id,
                    liveness_secs = liveness_limit.as_secs(),
                    "dispatch-server tunnel liveness timeout exceeded; reconnecting"
                );
                let _ = ws_tx.send(WsMessage::Close(None)).await;
                return false;
            }
            _ = heartbeat.tick() => {
                let ping = TunnelFrame::Ping {
                    ts_ms: chrono::Utc::now().timestamp_millis(),
                };
                if let Ok(text) = encode_tunnel_frame(&ping)
                    && ws_tx.send(WsMessage::Text(text.into())).await.is_err()
                {
                    return false;
                }
            }
            maybe_out = outbound_rx.recv() => {
                let Some(frame) = maybe_out else {
                    return false;
                };
                match encode_tunnel_frame(&frame) {
                    Ok(text) => {
                        if ws_tx.send(WsMessage::Text(text.into())).await.is_err() {
                            return false;
                        }
                    }
                    Err(err) => {
                        if let TunnelFrame::RpcResponse { request_id, .. } = frame {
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
                            if let Ok(text) = encode_tunnel_frame(&fallback)
                                && ws_tx.send(WsMessage::Text(text.into())).await.is_err()
                            {
                                return false;
                            }
                        } else {
                            tracing::warn!(error = %err, "dropping oversized outbound host frame");
                        }
                    }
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
                                let _ = outbound_tx.try_send(TunnelFrame::Pong { ts_ms });
                            }
                            Ok(TunnelFrame::Pong { .. }) => {}
                            Ok(TunnelFrame::RpcRequest { request_id, payload }) => {
                                let sem = if matches!(payload, HostRpcRequest::TurnStart { .. }) {
                                    Arc::clone(&turn_semaphore)
                                } else {
                                    Arc::clone(&control_rpc_semaphore)
                                };
                                let Ok(permit) = sem.try_acquire_owned() else {
                                    let _ = outbound_tx.try_send(TunnelFrame::RpcResponse {
                                        request_id,
                                        result: HostRpcResult::Err {
                                            code: HostRpcErrorCode::Unavailable,
                                            message: "dispatch-host concurrent RPC limit reached".to_string(),
                                            partial_text: None,
                                            retryable: true,
                                        },
                                    });
                                    continue;
                                };
                                let exec = executor.clone();
                                let out_tx = outbound_tx.clone();
                                tokio::spawn(async move {
                                    let _permit = permit;
                                    let result = exec.handle_rpc(payload, out_tx.clone()).await;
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
                        if ws_tx.send(WsMessage::Pong(payload)).await.is_err() {
                            return false;
                        }
                    }
                    Some(Ok(WsMessage::Pong(_))) => {}
                    Some(Ok(WsMessage::Close(_))) | None | Some(Err(_)) => {
                        return false;
                    }
                    Some(Ok(WsMessage::Binary(_))) | Some(Ok(WsMessage::Frame(_))) => {}
                }
            }
        }
    }
}
