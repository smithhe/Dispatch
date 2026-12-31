//! Pure-Rust outbound HTTP client for `dispatch-mcp` worker API calls.
//!
//! Uses `reqwest` with `rustls-tls` + `rustls-tls-native-roots`, redirects disabled, bounded
//! response reads, and strict bearer-token redaction across all debug logs and error messages.

use std::fmt;
use std::time::Duration;

use dispatch_core::{RoomId, TicketId};
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderValue};
use reqwest::{Client, Method, StatusCode};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use thiserror::Error;
use zeroize::Zeroizing;

use crate::config::McpConfig;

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

/// Authenticated pure-Rust HTTP client talking to `dispatch-server` `/api/v1/worker/*`.
#[derive(Clone)]
pub struct DispatchWorkerClient {
    http: Client,
    base_url: String,
    worker_token: Zeroizing<String>,
}

impl fmt::Debug for DispatchWorkerClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DispatchWorkerClient")
            .field("base_url", &self.base_url)
            .field("worker_token", &"[REDACTED]")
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

        Ok(Self {
            http,
            base_url: config.server_url().to_string(),
            worker_token: config.worker_token().clone(),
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
        let url = format!("{}{}", self.base_url, path);
        let mut req = self
            .http
            .request(method, &url)
            .header(ACCEPT, "application/json");

        if authenticate {
            let auth_header = build_authorization_header(self.worker_token.as_str())?;
            req = req.header(AUTHORIZATION, auth_header);
        }

        if let Some(payload) = body {
            req = req.header(CONTENT_TYPE, "application/json").json(payload);
        }

        let mut response = req.send().await.map_err(|err| {
            let detail = if err.is_timeout() {
                "request timed out".to_string()
            } else if err.is_connect() {
                "failed to connect to dispatch-server".to_string()
            } else {
                self.redact_secret(&err.without_url().to_string())
            };
            WorkerClientError::Transport(detail)
        })?;

        let status = response.status();
        if status.is_server_error() || status == StatusCode::UNAUTHORIZED {
            // Short-circuit before reading the response body so oversized proxy 5xx pages remain
            // retryable `Api` errors instead of becoming non-retryable `ResponseTooLarge`, and 401
            // never buffers unused payloads.
            return Err(self.build_api_error(status, &[]));
        }

        let bytes = read_bounded_response(&mut response, MAX_RESPONSE_BYTES).await?;

        if status.is_success() {
            return serde_json::from_slice(&bytes)
                .map_err(|_| WorkerClientError::InvalidResponseJson);
        }

        Err(self.build_api_error(status, &bytes))
    }

    fn build_api_error(&self, status: StatusCode, body: &[u8]) -> WorkerClientError {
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
                code: sanitize_text(&self.redact_secret(code), 64),
                message: sanitize_text(&self.redact_secret(message), MAX_ERROR_MESSAGE_LEN),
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

    fn redact_secret(&self, raw: &str) -> String {
        let mut out = raw.to_string();
        if !self.worker_token.is_empty() && out.contains(self.worker_token.as_str()) {
            out = out.replace(self.worker_token.as_str(), "[REDACTED]");
        }
        // Scrub every accidental `dsp_wrk_` token occurrence in the text.
        while let Some(idx) = out.find("dsp_wrk_") {
            let end = out[idx..]
                .find(|c: char| !c.is_ascii_graphic())
                .map_or(out.len(), |offset| idx + offset);
            out.replace_range(idx..end, "[REDACTED]");
        }
        out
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
}
