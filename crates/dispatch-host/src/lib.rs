//! `dispatch-host` library: credential storage (`0600` in `0700` dir), strict TLS configuration
//! (with explicit `--ca-cert <path>` support), `link` pairing client, and persistent outbound
//! WebSocket tunnel loop with exponential backoff + jitter and clean `401/403` exit on revocation.

pub mod executor;

use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, bail};
use dispatch_core::{HostId, OrgId};
use dispatch_server::hosts::{
    LinkHostRequest, LinkHostResponse, MAX_TUNNEL_MESSAGE_BYTES, TunnelFrame, decode_tunnel_frame,
    detect_machine_hostname, encode_tunnel_frame,
};
use dispatch_server::runtime::ensure_persistent_restricted_dir_under;
use futures_util::{SinkExt, StreamExt};
use http::header::{AUTHORIZATION, HeaderValue};
use rand::Rng as _;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, watch};
use tokio_tungstenite::Connector;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::{Error as WsError, Message as WsMessage};
use url::Url;

pub use executor::{CustomHarnessFactory, HostRuntimeExecutor};

/// Durable host credentials persisted to `<data_dir>/host.json` with `0600` permissions.
#[derive(Clone, Serialize, Deserialize)]
pub struct HostCredentials {
    pub host_id: HostId,
    pub org_id: OrgId,
    pub name: String,
    pub server_url: String,
    pub host_token: String,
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
pub fn save_host_credentials(data_dir: &Path, creds: &HostCredentials) -> anyhow::Result<PathBuf> {
    fs::create_dir_all(data_dir).with_context(|| {
        format!(
            "failed to create dispatch-host data directory `{}`",
            data_dir.display()
        )
    })?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        fs::set_permissions(data_dir, fs::Permissions::from_mode(0o700)).with_context(|| {
            format!("failed to restrict permissions on `{}`", data_dir.display())
        })?;
    }
    let agents_dir = data_dir.join("agents");
    ensure_persistent_restricted_dir_under(data_dir, &agents_dir)?;

    let path = data_dir.join("host.json");
    let body = serde_json::to_string_pretty(creds)?;

    #[cfg(unix)]
    {
        use std::io::Write as _;
        use std::os::unix::fs::OpenOptionsExt as _;
        let tmp_path = data_dir.join("host.json.tmp");
        let mut file = fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .mode(0o600)
            .open(&tmp_path)
            .with_context(|| format!("failed opening `{}`", tmp_path.display()))?;
        file.write_all(body.as_bytes())?;
        file.sync_all()?;
        drop(file);
        fs::rename(&tmp_path, &path).with_context(|| {
            format!("failed persisting host credentials to `{}`", path.display())
        })?;
    }
    #[cfg(not(unix))]
    {
        fs::write(&path, body.as_bytes()).with_context(|| {
            format!("failed persisting host credentials to `{}`", path.display())
        })?;
    }

    Ok(path)
}

/// Loads persisted host credentials from `<data_dir>/host.json`.
pub fn load_host_credentials(data_dir: &Path) -> anyhow::Result<HostCredentials> {
    let path = data_dir.join("host.json");
    let raw = fs::read_to_string(&path).with_context(|| {
        format!(
            "failed reading host credentials from `{}` (run `dispatch-host link` first)",
            path.display()
        )
    })?;
    let creds: HostCredentials = serde_json::from_str(&raw)
        .with_context(|| format!("invalid JSON in `{}`", path.display()))?;
    Ok(creds)
}

/// Builds a strict TLS `reqwest::Client`, optionally trusting an explicit PEM CA certificate.
pub fn build_http_client(ca_cert_path: Option<&Path>) -> anyhow::Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(30))
        .user_agent(format!("dispatch-host/{}", env!("CARGO_PKG_VERSION")));
    if let Some(ca_path) = ca_cert_path {
        let pem = fs::read(ca_path)
            .with_context(|| format!("failed reading CA certificate `{}`", ca_path.display()))?;
        let cert = reqwest::Certificate::from_pem(&pem).with_context(|| {
            format!("failed parsing PEM CA certificate `{}`", ca_path.display())
        })?;
        builder = builder.add_root_certificate(cert);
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
    let normalized_server = server_url.trim().trim_end_matches('/').to_string();
    let parsed = Url::parse(&normalized_server)
        .with_context(|| format!("invalid --server URL `{normalized_server}`"))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        bail!("--server URL must use http:// or https://");
    }

    let link_url = format!("{normalized_server}/api/v1/hosts/link");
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

    let resp = client
        .post(&link_url)
        .json(&req_body)
        .send()
        .await
        .with_context(|| format!("failed connecting to `{link_url}`"))?;

    if !resp.status().is_success() {
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        bail!("host pairing failed (HTTP {status}): {body}");
    }

    let linked: LinkHostResponse = resp
        .json()
        .await
        .context("failed parsing link response from dispatch-server")?;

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
    let mut parsed = Url::parse(server_url.trim().trim_end_matches('/'))
        .with_context(|| format!("invalid server_url `{server_url}`"))?;
    let ws_scheme = match parsed.scheme() {
        "https" => "wss",
        "http" => "ws",
        "wss" => "wss",
        "ws" => "ws",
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
    mut shutdown_rx: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let ws_url = build_host_ws_url(&creds.server_url)?;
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
                executor.fail_pending_approvals_on_disconnect();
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

    let hello = TunnelFrame::Hello {
        host_id: creds.host_id.clone(),
        hostname: detect_machine_hostname(),
        os: Some(std::env::consts::OS.to_string()),
        arch: Some(std::env::consts::ARCH.to_string()),
        daemon_version: Some(env!("CARGO_PKG_VERSION").to_string()),
        installed_runtimes: executor.detect_installed_runtimes(),
    };
    if let Ok(text) = encode_tunnel_frame(&hello)
        && ws_tx.send(WsMessage::Text(text.into())).await.is_err()
    {
        return false;
    }

    let mut heartbeat = tokio::time::interval(Duration::from_secs(25));
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    let _ = ws_tx.send(WsMessage::Close(None)).await;
                    return true;
                }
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
                        tracing::warn!(error = %err, "dropping oversized outbound host frame");
                    }
                }
            }
            maybe_in = ws_rx.next() => {
                match maybe_in {
                    Some(Ok(WsMessage::Text(txt))) => {
                        match decode_tunnel_frame(txt.as_str()) {
                            Ok(TunnelFrame::HelloAck { server_version, heartbeat_interval_secs }) => {
                                tracing::info!(
                                    %server_version,
                                    heartbeat_interval_secs,
                                    "host tunnel HelloAck received"
                                );
                            }
                            Ok(TunnelFrame::Ping { ts_ms }) => {
                                let _ = outbound_tx.try_send(TunnelFrame::Pong { ts_ms });
                            }
                            Ok(TunnelFrame::Pong { .. }) => {}
                            Ok(TunnelFrame::RpcRequest { request_id, payload }) => {
                                let exec = executor.clone();
                                let out_tx = outbound_tx.clone();
                                tokio::spawn(async move {
                                    let result = exec.handle_rpc(payload, out_tx.clone()).await;
                                    let _ = out_tx
                                        .send(TunnelFrame::RpcResponse { request_id, result })
                                        .await;
                                });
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
