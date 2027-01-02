//! Pure-Rust outbound HTTP client for `dispatch-mcp` worker API calls.
//!
//! Uses `reqwest` with `rustls-tls` + `rustls-tls-native-roots`, redirects disabled, bounded
//! response reads, and strict bearer-token redaction across all debug logs and error messages.

use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

use dispatch_core::{RoomId, TicketId};
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderValue};
use reqwest::{Client, Method, StatusCode};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use thiserror::Error;
use zeroize::Zeroizing;

use crate::config::{McpConfig, read_and_validate_token_file};

const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Maximum response body size buffered from `dispatch-server` (2 MiB).
const MAX_RESPONSE_BYTES: usize = 2 * 1024 * 1024;
const MAX_ERROR_MESSAGE_LEN: usize = 256;

/// Secret-free errors produced by [`DispatchWorkerClient`].
#[derive(Debug, Error)]
pub enum WorkerClientError {
    #[error("failed to construct HTTP client")]
    ClientBuild,
    #[error("invalid ticket_id parameter")]
    InvalidTicketId,
    #[error("invalid room_id parameter")]
    InvalidRoomId,
    #[error("request transport error: {0}")]
    Transport(String),
    #[error("dispatch-server response exceeded maximum allowed size")]
    ResponseTooLarge,
    #[error("dispatch-server returned invalid JSON payload")]
    InvalidResponseJson,
    #[error("dispatch-server rejected request ({status} {code}): {message}")]
    Api {
        status: u16,
        code: String,
        message: String,
    },
}

#[derive(Clone)]
enum WorkerTokenSource {
    Static(Zeroizing<String>),
    File(PathBuf),
}

/// Authenticated pure-Rust HTTP client talking to `dispatch-server` `/api/v1/worker/*`.
#[derive(Clone)]
pub struct DispatchWorkerClient {
    http: Client,
    base_url: String,
    token_source: WorkerTokenSource,
}

impl fmt::Debug for DispatchWorkerClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let token_desc = match &self.token_source {
            WorkerTokenSource::Static(_) => "[REDACTED]",
            WorkerTokenSource::File(_) => "file([REDACTED])",
        };
        f.debug_struct("DispatchWorkerClient")
            .field("base_url", &self.base_url)
            .field("worker_token", &token_desc)
            .finish()
    }
}

impl DispatchWorkerClient {
    pub fn from_config(config: &McpConfig) -> Result<Self, WorkerClientError> {
        let http = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(DEFAULT_CONNECT_TIMEOUT)
            .timeout(config.request_timeout())
            .user_agent(concat!("dispatch-mcp/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|_| WorkerClientError::ClientBuild)?;

        let token_source = match config.worker_token_file() {
            Some(path) => WorkerTokenSource::File(path.to_path_buf()),
            None => WorkerTokenSource::Static(config.worker_token().clone()),
        };

        Ok(Self {
            http,
            base_url: config.server_url().to_string(),
            token_source,
        })
    }

    pub fn server_url(&self) -> &str {
        &self.base_url
    }

    /// `GET /api/v1/meta` (public capability metadata; no worker token sent).
    pub async fn get_meta(&self) -> Result<Value, WorkerClientError> {
        self.send_json::<(), Value>(Method::GET, "/api/v1/meta", None, false)
            .await
    }

    /// `GET /api/v1/worker/me`
    pub async fn worker_me(&self) -> Result<Value, WorkerClientError> {
        self.send_json::<(), Value>(Method::GET, "/api/v1/worker/me", None, true)
            .await
    }

    /// `GET /api/v1/worker/tasks/{ticket_id}/context`
    pub async fn get_task_context(&self, ticket_id: &str) -> Result<Value, WorkerClientError> {
        let id = validate_ticket_id(ticket_id)?;
        let path = format!("/api/v1/worker/tasks/{}/context", id.as_str());
        self.send_json::<(), Value>(Method::GET, &path, None, true)
            .await
    }

    /// `POST /api/v1/worker/tasks/{ticket_id}/progress`
    pub async fn report_progress<B: Serialize>(
        &self,
        ticket_id: &str,
        body: &B,
    ) -> Result<Value, WorkerClientError> {
        let id = validate_ticket_id(ticket_id)?;
        let path = format!("/api/v1/worker/tasks/{}/progress", id.as_str());
        self.send_json(Method::POST, &path, Some(body), true).await
    }

    /// `POST /api/v1/worker/tasks/{ticket_id}/questions`
    pub async fn ask_question<B: Serialize>(
        &self,
        ticket_id: &str,
        body: &B,
    ) -> Result<Value, WorkerClientError> {
        let id = validate_ticket_id(ticket_id)?;
        let path = format!("/api/v1/worker/tasks/{}/questions", id.as_str());
        self.send_json(Method::POST, &path, Some(body), true).await
    }

    /// `POST /api/v1/worker/tasks/{ticket_id}/consultations`
    pub async fn consult_agent<B: Serialize>(
        &self,
        ticket_id: &str,
        body: &B,
    ) -> Result<Value, WorkerClientError> {
        let id = validate_ticket_id(ticket_id)?;
        let path = format!("/api/v1/worker/tasks/{}/consultations", id.as_str());
        self.send_json(Method::POST, &path, Some(body), true).await
    }

    /// `POST /api/v1/worker/tasks/{ticket_id}/child-tickets`
    pub async fn create_child_ticket<B: Serialize>(
        &self,
        ticket_id: &str,
        body: &B,
    ) -> Result<Value, WorkerClientError> {
        let id = validate_ticket_id(ticket_id)?;
        let path = format!("/api/v1/worker/tasks/{}/child-tickets", id.as_str());
        self.send_json(Method::POST, &path, Some(body), true).await
    }

    /// `POST /api/v1/worker/tasks/{ticket_id}/artifacts`
    pub async fn upload_artifact<B: Serialize>(
        &self,
        ticket_id: &str,
        body: &B,
    ) -> Result<Value, WorkerClientError> {
        let id = validate_ticket_id(ticket_id)?;
        let path = format!("/api/v1/worker/tasks/{}/artifacts", id.as_str());
        self.send_json(Method::POST, &path, Some(body), true).await
    }

    /// `POST /api/v1/worker/tasks/{ticket_id}/pull-requests`
    pub async fn report_pr<B: Serialize>(
        &self,
        ticket_id: &str,
        body: &B,
    ) -> Result<Value, WorkerClientError> {
        let id = validate_ticket_id(ticket_id)?;
        let path = format!("/api/v1/worker/tasks/{}/pull-requests", id.as_str());
        self.send_json(Method::POST, &path, Some(body), true).await
    }

    /// `GET /api/v1/worker/comms/reachable-agents`
    pub async fn list_reachable_agents(&self) -> Result<Value, WorkerClientError> {
        self.send_json::<(), Value>(
            Method::GET,
            "/api/v1/worker/comms/reachable-agents",
            None,
            true,
        )
        .await
    }

    /// `POST /api/v1/worker/comms/rooms`
    pub async fn open_agent_room<B: Serialize>(
        &self,
        body: &B,
    ) -> Result<Value, WorkerClientError> {
        self.send_json(Method::POST, "/api/v1/worker/comms/rooms", Some(body), true)
            .await
    }

    /// `POST /api/v1/worker/comms/rooms/{room_id}/messages`
    pub async fn post_room_message<B: Serialize>(
        &self,
        room_id: &str,
        body: &B,
    ) -> Result<Value, WorkerClientError> {
        let id = validate_room_id(room_id)?;
        let path = format!("/api/v1/worker/comms/rooms/{}/messages", id.as_str());
        self.send_json(Method::POST, &path, Some(body), true).await
    }

    /// `POST /api/v1/worker/comms/rooms/{room_id}/invite`
    pub async fn invite_to_room<B: Serialize>(
        &self,
        room_id: &str,
        body: &B,
    ) -> Result<Value, WorkerClientError> {
        let id = validate_room_id(room_id)?;
        let path = format!("/api/v1/worker/comms/rooms/{}/invite", id.as_str());
        self.send_json(Method::POST, &path, Some(body), true).await
    }

    /// `POST /api/v1/worker/comms/rooms/{room_id}/escalate`
    pub async fn escalate_to_owner<B: Serialize>(
        &self,
        room_id: &str,
        body: &B,
    ) -> Result<Value, WorkerClientError> {
        let id = validate_room_id(room_id)?;
        let path = format!("/api/v1/worker/comms/rooms/{}/escalate", id.as_str());
        self.send_json(Method::POST, &path, Some(body), true).await
    }

    /// `POST /api/v1/worker/comms/rooms/{room_id}/close`
    pub async fn close_agent_room<B: Serialize>(
        &self,
        room_id: &str,
        body: &B,
    ) -> Result<Value, WorkerClientError> {
        let id = validate_room_id(room_id)?;
        let path = format!("/api/v1/worker/comms/rooms/{}/close", id.as_str());
        self.send_json(Method::POST, &path, Some(body), true).await
    }

    /// `POST /api/v1/worker/questions`
    pub async fn ask_inline_question<B: Serialize>(
        &self,
        body: &B,
    ) -> Result<Value, WorkerClientError> {
        self.send_json(Method::POST, "/api/v1/worker/questions", Some(body), true)
            .await
    }

    async fn resolve_request_token(&self) -> Result<Zeroizing<String>, WorkerClientError> {
        match &self.token_source {
            WorkerTokenSource::Static(token) => Ok(token.clone()),
            WorkerTokenSource::File(path) => {
                let path = path.clone();
                let read_result =
                    tokio::task::spawn_blocking(move || read_and_validate_token_file(&path))
                        .await
                        .map_err(|_| WorkerClientError::Api {
                            status: StatusCode::UNAUTHORIZED.as_u16(),
                            code: "unauthorized".to_string(),
                            message: "worker authentication token is unavailable (no active turn)"
                                .to_string(),
                        })?;
                read_result.map_err(|_| WorkerClientError::Api {
                    status: StatusCode::UNAUTHORIZED.as_u16(),
                    code: "unauthorized".to_string(),
                    message: "worker authentication token is unavailable (no active turn)"
                        .to_string(),
                })
            }
        }
    }

    async fn send_json<B, R>(
        &self,
        method: Method,
        path: &str,
        body: Option<&B>,
        authenticate: bool,
    ) -> Result<R, WorkerClientError>
    where
        B: Serialize,
        R: DeserializeOwned,
    {
        let request_token = if authenticate {
            Some(self.resolve_request_token().await?)
        } else {
            None
        };

        let url = format!("{}{}", self.base_url, path);
        let mut req = self
            .http
            .request(method, &url)
            .header(ACCEPT, "application/json");

        if let Some(ref token) = request_token {
            let auth_header = build_authorization_header(token.as_str())?;
            req = req.header(AUTHORIZATION, auth_header);
        }

        if let Some(payload) = body {
            req = req.header(CONTENT_TYPE, "application/json").json(payload);
        }

        let extra_secret = request_token.as_deref().map(String::as_str);

        let mut response = req.send().await.map_err(|err| {
            let detail = if err.is_timeout() {
                "request timed out".to_string()
            } else if err.is_connect() {
                "failed to connect to dispatch-server".to_string()
            } else {
                self.redact_secret_with(&err.without_url().to_string(), extra_secret)
            };
            WorkerClientError::Transport(detail)
        })?;

        let status = response.status();
        if status.is_server_error() || status == StatusCode::UNAUTHORIZED {
            // Short-circuit before reading the response body so oversized proxy 5xx pages remain
            // retryable `Api` errors instead of becoming non-retryable `ResponseTooLarge`, and 401
            // never buffers unused payloads.
            return Err(self.build_api_error(status, &[], extra_secret));
        }

        let bytes = read_bounded_response(&mut response, MAX_RESPONSE_BYTES).await?;

        if status.is_success() {
            return serde_json::from_slice(&bytes)
                .map_err(|_| WorkerClientError::InvalidResponseJson);
        }

        Err(self.build_api_error(status, &bytes, extra_secret))
    }

    fn build_api_error(
        &self,
        status: StatusCode,
        body: &[u8],
        extra_secret: Option<&str>,
    ) -> WorkerClientError {
        if status.is_server_error() {
            // Never surface arbitrary 5xx body details to MCP clients.
            return WorkerClientError::Api {
                status: status.as_u16(),
                code: "server_error".to_string(),
                message: "dispatch-server encountered an internal error".to_string(),
            };
        }
        if status == StatusCode::UNAUTHORIZED {
            return WorkerClientError::Api {
                status: status.as_u16(),
                code: "unauthorized".to_string(),
                message: "worker authentication was rejected (check DISPATCH_WORKER_TOKEN)"
                    .to_string(),
            };
        }

        if let Ok(parsed) = serde_json::from_slice::<Value>(body) {
            let code = parsed
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("request_rejected");
            let message = parsed
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("request was rejected by dispatch-server");
            return WorkerClientError::Api {
                status: status.as_u16(),
                code: sanitize_text(&self.redact_secret_with(code, extra_secret), 64),
                message: sanitize_text(
                    &self.redact_secret_with(message, extra_secret),
                    MAX_ERROR_MESSAGE_LEN,
                ),
            };
        }

        WorkerClientError::Api {
            status: status.as_u16(),
            code: "http_error".to_string(),
            message: status
                .canonical_reason()
                .unwrap_or("request failed")
                .to_string(),
        }
    }

    #[cfg(test)]
    fn redact_secret(&self, raw: &str) -> String {
        self.redact_secret_with(raw, None)
    }

    fn redact_secret_with(&self, raw: &str, extra_secret: Option<&str>) -> String {
        let mut out = raw.to_string();
        if let WorkerTokenSource::Static(ref token) = self.token_source
            && !token.is_empty()
            && out.contains(token.as_str())
        {
            out = out.replace(token.as_str(), "[REDACTED]");
        }
        if let Some(secret) = extra_secret
            && !secret.is_empty()
            && out.contains(secret)
        {
            out = out.replace(secret, "[REDACTED]");
        }
        // Scrub every accidental Dispatch token occurrence in a single O(n) forward pass.
        scrub_dispatch_tokens(&out)
    }
}

fn is_dispatch_token_byte(b: u8) -> bool {
    b.is_ascii_graphic()
        && !matches!(
            b,
            b'"' | b'\'' | b',' | b';' | b')' | b']' | b'}' | b'>' | b'<'
        )
}

fn scrub_dispatch_tokens(input: &str) -> String {
    const DISPATCH_TOKEN_PREFIXES: &[&str] = &[
        "dsp_wrk_",
        "dsp_sess_",
        "dsp_own_",
        "dsp_csrf_",
        "dsp_tx_",
        "dsp_fv_",
        "dhost_",
        "dpair_",
    ];

    let bytes = input.as_bytes();
    let mut scrubbed: Option<String> = None;
    let mut copy_from = 0usize;
    let mut i = 0usize;

    while i < bytes.len() {
        if bytes[i] == b'd' {
            let rest = &bytes[i..];
            if let Some(prefix_len) = DISPATCH_TOKEN_PREFIXES
                .iter()
                .find(|prefix| rest.starts_with(prefix.as_bytes()))
                .map(|prefix| prefix.len())
            {
                let mut end = i + prefix_len;
                while end < bytes.len() && is_dispatch_token_byte(bytes[end]) {
                    end += 1;
                }
                let out = scrubbed.get_or_insert_with(|| String::with_capacity(input.len()));
                out.push_str(&input[copy_from..i]);
                out.push_str("[REDACTED]");
                i = end;
                copy_from = end;
                continue;
            }
        }
        i += 1;
    }

    match scrubbed {
        Some(mut out) => {
            out.push_str(&input[copy_from..]);
            out
        }
        None => input.to_string(),
    }
}

fn build_authorization_header(worker_token: &str) -> Result<HeaderValue, WorkerClientError> {
    let auth_value = Zeroizing::new(format!("Bearer {worker_token}"));
    let mut header_value =
        HeaderValue::from_str(auth_value.as_str()).map_err(|_| WorkerClientError::ClientBuild)?;
    header_value.set_sensitive(true);
    Ok(header_value)
}

fn validate_ticket_id(raw: &str) -> Result<TicketId, WorkerClientError> {
    TicketId::new(raw).map_err(|_| WorkerClientError::InvalidTicketId)
}

fn validate_room_id(raw: &str) -> Result<RoomId, WorkerClientError> {
    RoomId::new(raw).map_err(|_| WorkerClientError::InvalidRoomId)
}

async fn read_bounded_response(
    response: &mut reqwest::Response,
    max_bytes: usize,
) -> Result<Vec<u8>, WorkerClientError> {
    if let Some(len) = response.content_length()
        && len > max_bytes as u64
    {
        return Err(WorkerClientError::ResponseTooLarge);
    }

    let mut out = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| WorkerClientError::Transport("failed reading response body".to_string()))?
    {
        if out.len().saturating_add(chunk.len()) > max_bytes {
            return Err(WorkerClientError::ResponseTooLarge);
        }
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

fn sanitize_text(raw: &str, max_bytes: usize) -> String {
    let cleaned: String = raw
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    let trimmed = cleaned.trim();
    if trimmed.len() <= max_bytes {
        return trimmed.to_string();
    }
    let mut end = max_bytes;
    while end > 0 && !trimmed.is_char_boundary(end) {
        end -= 1;
    }
    trimmed[..end].to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redact_secret_scrubs_all_worker_token_occurrences() {
        let cfg = McpConfig::new("http://127.0.0.1:8080", "dsp_wrk_primary_secret").unwrap();
        let client = DispatchWorkerClient::from_config(&cfg).unwrap();
        let raw = "first=dsp_wrk_one_123 second=dsp_wrk_two_456 primary=dsp_wrk_primary_secret";
        let scrubbed = client.redact_secret(raw);
        assert!(!scrubbed.contains("dsp_wrk_"));
        assert!(!scrubbed.contains("one_123"));
        assert!(!scrubbed.contains("two_456"));
        assert!(!scrubbed.contains("primary_secret"));
    }

    #[test]
    fn redact_secret_scrubs_all_dispatch_token_prefixes_in_linear_time() {
        let cfg = McpConfig::new("http://127.0.0.1:8080", "dsp_wrk_primary_secret").unwrap();
        let client = DispatchWorkerClient::from_config(&cfg).unwrap();
        let raw = r#"{"host":"dhost_0123456789abcdef","pair":"dpair_fedcba9876543210","sess":"dsp_sess_web_secret_1","own":"dsp_own_native_secret_2","wrk":"dsp_wrk_worker_secret_3","csrf":"dsp_csrf_csrf_secret_4","tx":"dsp_tx_tx_secret_5","fv":"dsp_fv_fv_secret_6"}"#;
        let scrubbed = client.redact_secret(raw);
        for forbidden in [
            "dhost_",
            "dpair_",
            "dsp_sess_",
            "dsp_own_",
            "dsp_wrk_",
            "dsp_csrf_",
            "dsp_tx_",
            "dsp_fv_",
            "0123456789abcdef",
            "fedcba9876543210",
            "web_secret_1",
            "native_secret_2",
            "worker_secret_3",
            "csrf_secret_4",
            "tx_secret_5",
            "fv_secret_6",
        ] {
            assert!(
                !scrubbed.contains(forbidden),
                "MCP client scrubber leaked `{forbidden}`: {scrubbed}"
            );
        }
        assert_eq!(
            scrubbed,
            r#"{"host":"[REDACTED]","pair":"[REDACTED]","sess":"[REDACTED]","own":"[REDACTED]","wrk":"[REDACTED]","csrf":"[REDACTED]","tx":"[REDACTED]","fv":"[REDACTED]"}"#
        );

        // Verify adjacent `d`, non-ASCII boundaries, and large repeated-prefix payloads.
        assert_eq!(
            client.redact_secret("ddpair_abc123\u{00e9}tail tok_dsp_fv_xyz987"),
            "d[REDACTED]\u{00e9}tail tok_[REDACTED]"
        );

        let repeated = "dhost_a ".repeat(20_000);
        let scrubbed_many = client.redact_secret(&repeated);
        assert!(!scrubbed_many.contains("dhost_"));
        assert_eq!(scrubbed_many.matches("[REDACTED]").count(), 20_000);
    }

    #[test]
    fn authorization_header_is_marked_sensitive_and_redacts_debug() {
        let secret = "dsp_wrk_sensitive_header_secret_42";
        let header = build_authorization_header(secret).expect("valid auth header");
        assert!(header.is_sensitive());
        let debug = format!("{header:?}");
        assert!(!debug.contains(secret));
        assert!(!debug.contains("dsp_wrk_"));
    }

    #[tokio::test]
    async fn oversized_502_proxy_response_short_circuits_as_retryable_server_error() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server_task = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut req_buf = [0u8; 4096];
            let _ = socket.read(&mut req_buf).await;
            // Advertise and stream a 3 MiB 502 Bad Gateway page (larger than MAX_RESPONSE_BYTES).
            let oversized_len = MAX_RESPONSE_BYTES + 1024 * 1024;
            let header = format!(
                "HTTP/1.1 502 Bad Gateway\r\nContent-Type: text/html\r\nContent-Length: {oversized_len}\r\nConnection: close\r\n\r\n"
            );
            let _ = socket.write_all(header.as_bytes()).await;
            let chunk = vec![b'X'; 64 * 1024];
            let mut sent = 0usize;
            while sent < oversized_len {
                let to_send = (oversized_len - sent).min(chunk.len());
                if socket.write_all(&chunk[..to_send]).await.is_err() {
                    break;
                }
                sent += to_send;
            }
        });

        let cfg = McpConfig::new(format!("http://{addr}"), "dsp_wrk_test_token").unwrap();
        let client = DispatchWorkerClient::from_config(&cfg).unwrap();
        let err = client
            .worker_me()
            .await
            .expect_err("502 should return Api server_error");
        match err {
            WorkerClientError::Api { status, code, .. } => {
                assert_eq!(status, 502);
                assert_eq!(code, "server_error");
            }
            other => panic!("expected WorkerClientError::Api 502 server_error, got: {other:?}"),
        }

        let _ = server_task.await;
    }

    #[tokio::test]
    async fn token_file_reloads_rotated_token_fails_closed_when_cleared_or_removed_and_allows_meta()
    {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::sync::Mutex as TokioMutex;

        let dir = tempfile::tempdir().unwrap();
        let token_path = dir.path().join("worker-token");
        std::fs::write(&token_path, "dsp_wrk_turn_one_secret").unwrap();

        let seen_auth_headers: Arc<TokioMutex<Vec<Option<String>>>> =
            Arc::new(TokioMutex::new(Vec::new()));
        let worker_me_hits = Arc::new(AtomicUsize::new(0));
        let meta_hits = Arc::new(AtomicUsize::new(0));

        let auth_cap = Arc::clone(&seen_auth_headers);
        let me_hits_cap = Arc::clone(&worker_me_hits);
        let meta_hits_cap = Arc::clone(&meta_hits);

        let app = axum::Router::new()
            .route(
                "/api/v1/worker/me",
                axum::routing::get(move |headers: axum::http::HeaderMap| {
                    let auth_cap = Arc::clone(&auth_cap);
                    let me_hits_cap = Arc::clone(&me_hits_cap);
                    async move {
                        me_hits_cap.fetch_add(1, Ordering::SeqCst);
                        let auth = headers
                            .get(axum::http::header::AUTHORIZATION)
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_string);
                        auth_cap.lock().await.push(auth.clone());
                        if auth.as_deref() == Some("Bearer custom_error_secret_999") {
                            return (
                                axum::http::StatusCode::FORBIDDEN,
                                axum::Json(serde_json::json!({
                                    "error": "forbidden",
                                    "message": "echoed custom_error_secret_999 back"
                                })),
                            );
                        }
                        (
                            axum::http::StatusCode::OK,
                            axum::Json(serde_json::json!({ "ok": true })),
                        )
                    }
                }),
            )
            .route(
                "/api/v1/meta",
                axum::routing::get(move || {
                    let meta_hits_cap = Arc::clone(&meta_hits_cap);
                    async move {
                        meta_hits_cap.fetch_add(1, Ordering::SeqCst);
                        axum::Json(serde_json::json!({ "service": "dispatch" }))
                    }
                }),
            );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let cfg = McpConfig::from_token_file(format!("http://{addr}"), &token_path).unwrap();
        assert_eq!(cfg.worker_token_file(), Some(token_path.as_path()));
        let client = DispatchWorkerClient::from_config(&cfg).unwrap();

        // 1. Initial call uses token 1.
        let res1 = client.worker_me().await.expect("call 1 succeeds");
        assert_eq!(res1["ok"], true);

        // 2. Rotate token on disk -> very next call uses token 2.
        std::fs::write(&token_path, "dsp_wrk_turn_two_secret").unwrap();
        let res2 = client.worker_me().await.expect("call 2 succeeds");
        assert_eq!(res2["ok"], true);

        // 3. Freshly read non-prefixed token is redacted in API error messages.
        std::fs::write(&token_path, "custom_error_secret_999").unwrap();
        let err_403 = client
            .worker_me()
            .await
            .expect_err("403 must return redacted error");
        match err_403 {
            WorkerClientError::Api {
                status, message, ..
            } => {
                assert_eq!(status, 403);
                assert!(
                    !message.contains("custom_error_secret_999"),
                    "freshly read token must be redacted: {message}"
                );
                assert!(message.contains("[REDACTED]"));
            }
            other => panic!("expected Api 403 error, got {other:?}"),
        }

        let hits_before_clear = worker_me_hits.load(Ordering::SeqCst);
        assert_eq!(hits_before_clear, 3);

        // 4. Truncating token file to 0 bytes fails closed with 401 without sending HTTP request.
        std::fs::write(&token_path, "").unwrap();
        let err_empty = client
            .worker_me()
            .await
            .expect_err("empty token file must fail closed");
        match err_empty {
            WorkerClientError::Api {
                status,
                code,
                message,
            } => {
                assert_eq!(status, 401);
                assert_eq!(code, "unauthorized");
                assert_eq!(
                    message,
                    "worker authentication token is unavailable (no active turn)"
                );
            }
            other => panic!("expected 401 unauthorized, got {other:?}"),
        }
        assert_eq!(
            worker_me_hits.load(Ordering::SeqCst),
            hits_before_clear,
            "empty token file must not send any HTTP request"
        );

        // Unauthenticated GET /api/v1/meta still works while token file is empty.
        let meta = client.get_meta().await.expect("get_meta must still work");
        assert_eq!(meta["service"], "dispatch");
        assert_eq!(meta_hits.load(Ordering::SeqCst), 1);

        // 5. Removing token file also fails closed with 401 without sending any HTTP request.
        std::fs::remove_file(&token_path).unwrap();
        let err_missing = client
            .worker_me()
            .await
            .expect_err("removed token file must fail closed");
        assert!(matches!(
            err_missing,
            WorkerClientError::Api {
                status: 401,
                ref code,
                ..
            } if code == "unauthorized"
        ));
        assert_eq!(worker_me_hits.load(Ordering::SeqCst), hits_before_clear);

        let recorded = seen_auth_headers.lock().await.clone();
        assert_eq!(
            recorded,
            vec![
                Some("Bearer dsp_wrk_turn_one_secret".to_string()),
                Some("Bearer dsp_wrk_turn_two_secret".to_string()),
                Some("Bearer custom_error_secret_999".to_string()),
            ]
        );

        server_task.abort();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn token_file_replaced_with_symlink_fails_closed_without_sending_http_request() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let dir = tempfile::tempdir().unwrap();
        let token_path = dir.path().join("worker-token");
        let target_path = dir.path().join("real-target-token");
        std::fs::write(&token_path, "dsp_wrk_initial_token").unwrap();
        std::fs::write(&target_path, "dsp_wrk_symlinked_token").unwrap();

        let hits = Arc::new(AtomicUsize::new(0));
        let hits_cap = Arc::clone(&hits);
        let app = axum::Router::new().route(
            "/api/v1/worker/me",
            axum::routing::get(move || {
                let hits_cap = Arc::clone(&hits_cap);
                async move {
                    hits_cap.fetch_add(1, Ordering::SeqCst);
                    axum::Json(serde_json::json!({ "ok": true }))
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let cfg = McpConfig::from_token_file(format!("http://{addr}"), &token_path).unwrap();
        let client = DispatchWorkerClient::from_config(&cfg).unwrap();

        // Replace token file with a symlink pointing at a valid token file.
        std::fs::remove_file(&token_path).unwrap();
        std::os::unix::fs::symlink(&target_path, &token_path).unwrap();

        let err = client
            .worker_me()
            .await
            .expect_err("symlinked token file must fail closed");
        match err {
            WorkerClientError::Api {
                status,
                code,
                message,
            } => {
                assert_eq!(status, 401);
                assert_eq!(code, "unauthorized");
                assert_eq!(
                    message,
                    "worker authentication token is unavailable (no active turn)"
                );
            }
            other => panic!("expected 401 unauthorized for symlink, got {other:?}"),
        }
        assert_eq!(
            hits.load(Ordering::SeqCst),
            0,
            "symlinked token file must not send any HTTP request"
        );

        server_task.abort();
    }
}
