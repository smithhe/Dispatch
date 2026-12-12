//! Linear private outbound GraphQL subscription spike (`graphql-transport-ws` + `reqwest`).
//!
//! Designed for zero inbound ports and zero public webhook endpoints:
//! - Outbound WebSocket connection implementing `graphql-transport-ws` handshake and keepalive.
//! - Bounded exponential backoff with jitter and clean resubscription.
//! - Bounded duplicate-event suppression and watermark-based HTTP GraphQL gap recovery.
//! - Secret-safe configuration, error formatting, and diagnostic redaction.

pub mod backoff;
pub mod catchup;
pub mod client;
pub mod dedupe;
pub mod protocol;

use std::collections::HashMap;
use std::fmt;
use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;
use tracing_subscriber::EnvFilter;
use url::{Host, Url};

pub use backoff::{BackoffPolicy, BackoffState};
pub use catchup::{
    AgentActivityAckResult, AgentSessionSchemaReport, CatchUpBatchOutcome, CatchUpProbeResult,
    IntrospectedField, LinearHttpClient, SchemaIntrospectionReport,
};
pub use client::{
    AgentSubscriptionProbeResult, LinearSubscriptionClient, SessionCommand, SessionMetrics,
    SubscriptionOperation, WebSocketProbeResult, build_agent_subscription_probe_operations,
    default_agent_session_subscription_for_field, default_agent_session_subscriptions,
    default_linear_subscription_for_field, default_linear_subscriptions,
};
pub use dedupe::DedupeCache;
pub use protocol::{
    ClientMessage, GRAPHQL_TRANSPORT_WS_PROTOCOL, ProtocolError, ServerMessage, SubscribePayload,
};

pub const DEFAULT_LINEAR_HTTP_URL: &str = "https://api.linear.app/graphql";
pub const DEFAULT_LINEAR_WS_URL: &str = "wss://api.linear.app/graphql";
pub const DEFAULT_CATCHUP_MAX_PAGES_PER_RESOURCE: usize = 20;
pub const DEFAULT_CATCHUP_OVERLAP: Duration = Duration::from_secs(5);
pub const DEFAULT_MAX_WS_MESSAGE_BYTES: usize = 4 * 1024 * 1024;
pub const DEFAULT_MAX_HTTP_RESPONSE_BYTES: usize = 8 * 1024 * 1024;
/// Linear's documented responsiveness window for acknowledging a newly created `AgentSession`.
pub const LINEAR_AGENT_SESSION_SLA_MS: i64 = 10_000;
/// Target immediate acknowledgement latency for `AgentSession` thought responses.
pub const TARGET_IMMEDIATE_ACK_MS: i64 = 2_000;

const PROTECTED_TRANSPORT_CRATES: &[&str] = &[
    "tungstenite",
    "tokio_tungstenite",
    "hyper",
    "hyper_util",
    "reqwest",
    "h2",
    "object_store",
];

/// Secret wrapper that never prints its underlying value in `Debug` output.
#[derive(Clone, PartialEq, Eq)]
pub struct SecretString(String);

impl SecretString {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn expose(&self) -> &str {
        &self.0
    }

    pub fn is_empty(&self) -> bool {
        self.0.trim().is_empty()
    }
}

impl fmt::Debug for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

/// Authentication method for Linear GraphQL HTTP and WebSocket connections.
#[derive(Clone, PartialEq, Eq)]
pub enum LinearAuth {
    /// Linear Personal API key (`Authorization: <api_key>`).
    PersonalApiKey(SecretString),
    /// Linear OAuth 2.0 bearer token (`Authorization: Bearer <token>`).
    OAuthBearer(SecretString),
}

impl LinearAuth {
    pub fn personal_api_key(key: impl Into<String>) -> Self {
        Self::PersonalApiKey(SecretString::new(key))
    }

    /// Creates an OAuth 2.0 bearer credential, normalizing away an optional leading `Bearer `
    /// prefix so callers cannot accidentally double-prefix the `Authorization` header and
    /// [`Self::raw_secret`] always returns the bare token for redaction.
    pub fn oauth_bearer(token: impl Into<String>) -> Self {
        let raw = token.into();
        let trimmed = raw.trim();
        let stripped = strip_bearer_prefix(trimmed);
        Self::OAuthBearer(SecretString::new(stripped))
    }

    pub const fn auth_mode(&self) -> &'static str {
        match self {
            Self::PersonalApiKey(_) => "personal_api_key",
            Self::OAuthBearer(_) => "oauth_bearer",
        }
    }

    pub const fn credential_env_key(&self) -> &'static str {
        match self {
            Self::PersonalApiKey(_) => "LINEAR_API_KEY",
            Self::OAuthBearer(_) => "LINEAR_OAUTH_TOKEN",
        }
    }

    pub fn authorization_header_value(&self) -> String {
        match self {
            Self::PersonalApiKey(secret) => secret.expose().trim().to_string(),
            Self::OAuthBearer(secret) => format!("Bearer {}", secret.expose().trim()),
        }
    }

    pub fn raw_secret(&self) -> &str {
        match self {
            Self::PersonalApiKey(secret) | Self::OAuthBearer(secret) => secret.expose().trim(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.raw_secret().is_empty()
    }
}

fn strip_bearer_prefix(value: &str) -> String {
    if value.eq_ignore_ascii_case("bearer") {
        return String::new();
    }
    let bytes = value.as_bytes();
    if bytes.len() >= 7
        && bytes[..6].eq_ignore_ascii_case(b"bearer")
        && bytes[6].is_ascii_whitespace()
    {
        value[6..].trim().to_string()
    } else {
        value.to_string()
    }
}

impl fmt::Debug for LinearAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PersonalApiKey(_) => f
                .debug_tuple("PersonalApiKey")
                .field(&"[REDACTED]")
                .finish(),
            Self::OAuthBearer(_) => f.debug_tuple("OAuthBearer").field(&"[REDACTED]").finish(),
        }
    }
}

/// Configuration for the Linear outbound GraphQL subscription and catch-up client.
#[derive(Clone, PartialEq)]
pub struct LinearSubscriptionConfig {
    pub http_url: String,
    pub ws_url: String,
    pub auth: LinearAuth,
    pub handshake_timeout: Duration,
    pub keepalive_interval: Duration,
    pub keepalive_timeout: Duration,
    pub http_timeout: Duration,
    pub backoff: BackoffPolicy,
    pub dedupe_capacity: usize,
    pub dedupe_ttl: Duration,
    pub catchup_limit_per_resource: usize,
    pub catchup_max_pages_per_resource: usize,
    pub catchup_overlap: Duration,
    pub max_ws_message_bytes: usize,
    pub max_http_response_bytes: usize,
    /// When true, watermark gap recovery also queries `agentSessions` alongside issues/comments/projects.
    pub enable_agent_session_catchup: bool,
}

impl fmt::Debug for LinearSubscriptionConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LinearSubscriptionConfig")
            .field("http_url", &self.http_url)
            .field("ws_url", &self.ws_url)
            .field("auth", &self.auth)
            .field("handshake_timeout", &self.handshake_timeout)
            .field("keepalive_interval", &self.keepalive_interval)
            .field("keepalive_timeout", &self.keepalive_timeout)
            .field("http_timeout", &self.http_timeout)
            .field("backoff", &self.backoff)
            .field("dedupe_capacity", &self.dedupe_capacity)
            .field("dedupe_ttl", &self.dedupe_ttl)
            .field(
                "catchup_limit_per_resource",
                &self.catchup_limit_per_resource,
            )
            .field(
                "catchup_max_pages_per_resource",
                &self.catchup_max_pages_per_resource,
            )
            .field("catchup_overlap", &self.catchup_overlap)
            .field("max_ws_message_bytes", &self.max_ws_message_bytes)
            .field("max_http_response_bytes", &self.max_http_response_bytes)
            .field(
                "enable_agent_session_catchup",
                &self.enable_agent_session_catchup,
            )
            .finish()
    }
}

impl LinearSubscriptionConfig {
    pub fn new(auth: LinearAuth) -> Result<Self, LinearSyncError> {
        let cfg = Self {
            http_url: DEFAULT_LINEAR_HTTP_URL.to_string(),
            ws_url: DEFAULT_LINEAR_WS_URL.to_string(),
            auth,
            handshake_timeout: Duration::from_secs(10),
            keepalive_interval: Duration::from_secs(25),
            keepalive_timeout: Duration::from_secs(10),
            http_timeout: Duration::from_secs(15),
            backoff: BackoffPolicy::default(),
            dedupe_capacity: 4_096,
            dedupe_ttl: Duration::from_secs(300),
            catchup_limit_per_resource: 50,
            catchup_max_pages_per_resource: DEFAULT_CATCHUP_MAX_PAGES_PER_RESOURCE,
            catchup_overlap: DEFAULT_CATCHUP_OVERLAP,
            max_ws_message_bytes: DEFAULT_MAX_WS_MESSAGE_BYTES,
            max_http_response_bytes: DEFAULT_MAX_HTTP_RESPONSE_BYTES,
            enable_agent_session_catchup: false,
        };
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn from_env() -> Result<Self, LinearSyncError> {
        let mut map = HashMap::new();
        for key in [
            "LINEAR_OAUTH_TOKEN",
            "LINEAR_API_KEY",
            "LINEAR_GRAPHQL_URL",
            "LINEAR_WS_URL",
        ] {
            if let Ok(val) = std::env::var(key) {
                map.insert(key.to_string(), val);
            }
        }
        Self::from_map(&map)
    }

    pub fn from_map(env: &HashMap<String, String>) -> Result<Self, LinearSyncError> {
        let auth = if let Some(oauth_token) = env
            .get("LINEAR_OAUTH_TOKEN")
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
        {
            LinearAuth::oauth_bearer(oauth_token)
        } else if let Some(api_key) = env
            .get("LINEAR_API_KEY")
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
        {
            LinearAuth::personal_api_key(api_key)
        } else {
            return Err(LinearSyncError::MissingCredential("LINEAR_API_KEY"));
        };

        let mut cfg = Self::new(auth)?;
        if let Some(http_url) = env
            .get("LINEAR_GRAPHQL_URL")
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
        {
            cfg.http_url = http_url.to_string();
        }
        if let Some(ws_url) = env
            .get("LINEAR_WS_URL")
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
        {
            cfg.ws_url = ws_url.to_string();
        }
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<(), LinearSyncError> {
        if self.auth.is_empty() {
            return Err(LinearSyncError::MissingCredential(
                self.auth.credential_env_key(),
            ));
        }
        if http::header::HeaderValue::from_str(&self.auth.authorization_header_value()).is_err() {
            return Err(LinearSyncError::InvalidConfig {
                field: self.auth.credential_env_key(),
                reason: "credential contains invalid HTTP header characters".to_string(),
            });
        }
        validate_endpoint_url(&self.http_url, "https", "http", "LINEAR_GRAPHQL_URL")?;
        validate_endpoint_url(&self.ws_url, "wss", "ws", "LINEAR_WS_URL")?;

        validate_positive_duration(self.handshake_timeout, "handshake_timeout")?;
        validate_positive_duration(self.keepalive_interval, "keepalive_interval")?;
        validate_positive_duration(self.keepalive_timeout, "keepalive_timeout")?;
        validate_positive_duration(self.http_timeout, "http_timeout")?;

        if self.catchup_limit_per_resource == 0 {
            return Err(LinearSyncError::InvalidConfig {
                field: "catchup_limit_per_resource",
                reason: "must be at least 1".to_string(),
            });
        }
        if self.catchup_max_pages_per_resource == 0 {
            return Err(LinearSyncError::InvalidConfig {
                field: "catchup_max_pages_per_resource",
                reason: "must be at least 1".to_string(),
            });
        }
        if self.max_ws_message_bytes < 1024 {
            return Err(LinearSyncError::InvalidConfig {
                field: "max_ws_message_bytes",
                reason: "must be at least 1024 bytes".to_string(),
            });
        }
        if self.max_http_response_bytes < 1024 {
            return Err(LinearSyncError::InvalidConfig {
                field: "max_http_response_bytes",
                reason: "must be at least 1024 bytes".to_string(),
            });
        }

        Ok(())
    }
}

pub(crate) fn validate_positive_duration(
    value: Duration,
    field: &'static str,
) -> Result<(), LinearSyncError> {
    if value.is_zero() {
        return Err(LinearSyncError::InvalidConfig {
            field,
            reason: "duration must be strictly greater than zero".to_string(),
        });
    }
    Ok(())
}

pub(crate) fn validate_endpoint_url(
    raw: &str,
    secure_scheme: &str,
    insecure_loopback_scheme: &str,
    field: &'static str,
) -> Result<(), LinearSyncError> {
    let parsed = Url::parse(raw).map_err(|_| LinearSyncError::InvalidEndpoint {
        field,
        reason: "malformed URL".to_string(),
    })?;
    let Some(host) = parsed.host() else {
        return Err(LinearSyncError::InvalidEndpoint {
            field,
            reason: "URL must include a host".to_string(),
        });
    };

    let scheme = parsed.scheme();
    if scheme == secure_scheme {
        return Ok(());
    }
    if scheme == insecure_loopback_scheme {
        if is_loopback_host(&host) {
            return Ok(());
        }
        return Err(LinearSyncError::InvalidEndpoint {
            field,
            reason: format!(
                "plaintext `{insecure_loopback_scheme}` is only permitted for loopback hosts (localhost, 127.0.0.1, ::1); use `{secure_scheme}` for remote endpoints"
            ),
        });
    }

    Err(LinearSyncError::InvalidEndpoint {
        field,
        reason: format!(
            "expected `{secure_scheme}` (or `{insecure_loopback_scheme}` for loopback) with a host"
        ),
    })
}

fn is_loopback_host(host: &Host<&str>) -> bool {
    match host {
        Host::Domain(domain) => domain.eq_ignore_ascii_case("localhost"),
        Host::Ipv4(ip) => ip.is_loopback(),
        Host::Ipv6(ip) => ip.is_loopback(),
    }
}

/// Builds an `EnvFilter` that honors `raw_rust_log` (or `default_directives`) while unconditionally
/// capping HTTP/WebSocket transport crates at `warn` so cleartext `Authorization` headers and
/// credential-bearing `connection_init` frames can never leak via `tracing-log` even under
/// `RUST_LOG=trace`.
pub fn build_safe_env_filter(raw_rust_log: Option<&str>, default_directives: &str) -> EnvFilter {
    let caps = PROTECTED_TRANSPORT_CRATES
        .iter()
        .map(|crate_name| format!("{crate_name}=warn"))
        .collect::<Vec<_>>()
        .join(",");

    let sanitize = |directives: &str| -> String {
        let kept: Vec<&str> = directives
            .split(',')
            .map(str::trim)
            .filter(|part| !part.is_empty() && !targets_protected_transport_crate(part))
            .collect();
        if kept.is_empty() {
            caps.clone()
        } else {
            format!("{},{caps}", kept.join(","))
        }
    };

    if let Some(raw) = raw_rust_log.map(str::trim).filter(|s| !s.is_empty())
        && let Ok(filter) = EnvFilter::try_new(sanitize(raw))
    {
        return filter;
    }

    EnvFilter::try_new(sanitize(default_directives)).unwrap_or_else(|_| EnvFilter::new(&caps))
}

fn targets_protected_transport_crate(directive: &str) -> bool {
    let before_eq = directive.split('=').next().unwrap_or(directive).trim();
    let target = before_eq.split('[').next().unwrap_or(before_eq).trim();
    PROTECTED_TRANSPORT_CRATES
        .iter()
        .any(|prefix| target.starts_with(prefix))
}

/// Errors produced by the Linear subscription and catch-up client.
#[derive(Debug, Error)]
pub enum LinearSyncError {
    #[error("missing required credential `{0}`")]
    MissingCredential(&'static str),
    #[error("invalid endpoint for `{field}`: {reason}")]
    InvalidEndpoint { field: &'static str, reason: String },
    #[error("invalid configuration for `{field}`: {reason}")]
    InvalidConfig { field: &'static str, reason: String },
    #[error("HTTP request failed: {0}")]
    Http(String),
    #[error("GraphQL endpoint returned HTTP status {status}: {body_snippet}")]
    HttpStatus { status: u16, body_snippet: String },
    #[error("HTTP response exceeded maximum allowed size of {max_bytes} bytes")]
    ResponseTooLarge { max_bytes: usize },
    #[error("GraphQL response contained errors: {0}")]
    GraphQl(String),
    #[error("failed to parse GraphQL payload: {0}")]
    Decode(String),
    #[error(
        "catch-up pagination safety cap exceeded for {resource:?} after {pages_fetched} pages (max {max_pages})"
    )]
    CatchUpLimitExceeded {
        resource: ResourceKind,
        pages_fetched: usize,
        max_pages: usize,
    },
    #[error("authentication rejected by Linear endpoint (code {code}): {reason}")]
    AuthRejected { code: u16, reason: String },
    #[error("fatal WebSocket protocol rejection (code {code}): {reason}")]
    FatalProtocolRejection { code: u16, reason: String },
    #[error("WebSocket transport error: {0}")]
    WebSocket(String),
    #[error("graphql-transport-ws handshake timed out after {0:?}")]
    HandshakeTimeout(Duration),
    #[error("graphql-transport-ws keepalive pong timed out after {0:?}")]
    KeepaliveTimeout(Duration),
    #[error(transparent)]
    Protocol(#[from] ProtocolError),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResourceKind {
    Issue,
    Comment,
    Project,
    AgentSession,
    AgentActivity,
    Unknown,
}

impl ResourceKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Issue => "issue",
            Self::Comment => "comment",
            Self::Project => "project",
            Self::AgentSession => "agent_session",
            Self::AgentActivity => "agent_activity",
            Self::Unknown => "unknown",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventSource {
    Subscription,
    CatchUpQuery,
}

/// Typed snapshot of workflow-relevant fields extracted from a Linear `Issue` event payload.
///
/// Kept off [`RedactedEventSummary`] so diagnostic reports remain free of issue metadata while
/// allowing bidirectional sync to consume [`NormalizedLinearEvent`] streams directly.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinearIssueEventSnapshot {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub team_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignee_id: Option<String>,
    /// True when the payload explicitly included an `assignee` key (distinguishing `null` from omitted).
    #[serde(default)]
    pub has_assignee_field: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delegate_id: Option<String>,
    /// True when the payload explicitly included a `delegate` key (distinguishing `null` from omitted).
    #[serde(default)]
    pub has_delegate_field: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// True when the payload explicitly included a `description` key (distinguishing `null` from omitted).
    #[serde(default)]
    pub has_description_field: bool,
    /// True when the event envelope carried a `updatedFrom` change map.
    #[serde(default)]
    pub has_updated_from: bool,
    /// True when `updatedFrom` indicates `delegate` / `delegateId` changed in this update.
    #[serde(default)]
    pub updated_from_delegate: bool,
    /// True when `updatedFrom` indicates `description` changed in this update.
    #[serde(default)]
    pub updated_from_description: bool,
}

/// Extracts typed workflow-relevant fields from a Linear `Issue` JSON node and optional envelope.
pub(crate) fn extract_issue_event_snapshot_with_envelope(
    node: &Value,
    envelope: Option<&Value>,
) -> Option<LinearIssueEventSnapshot> {
    let obj = node.as_object()?;
    let state = obj.get("state").and_then(Value::as_object);
    let non_empty = |value: Option<&Value>| -> Option<String> {
        value
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    };
    let nested_id =
        |key: &str| -> Option<String> { non_empty(obj.get(key).and_then(|v| v.get("id"))) };
    let updated_from = envelope
        .and_then(|env| env.get("updatedFrom"))
        .or_else(|| obj.get("updatedFrom"))
        .and_then(Value::as_object);

    Some(LinearIssueEventSnapshot {
        team_id: nested_id("team").or_else(|| non_empty(obj.get("teamId"))),
        project_id: nested_id("project").or_else(|| non_empty(obj.get("projectId"))),
        state_id: state
            .and_then(|s| non_empty(s.get("id")))
            .or_else(|| non_empty(obj.get("stateId"))),
        state_name: state.and_then(|s| non_empty(s.get("name"))),
        state_type: state.and_then(|s| non_empty(s.get("type"))),
        assignee_id: nested_id("assignee").or_else(|| non_empty(obj.get("assigneeId"))),
        has_assignee_field: obj.contains_key("assignee") || obj.contains_key("assigneeId"),
        delegate_id: nested_id("delegate").or_else(|| non_empty(obj.get("delegateId"))),
        has_delegate_field: obj.contains_key("delegate") || obj.contains_key("delegateId"),
        title: non_empty(obj.get("title")),
        description: obj
            .get("description")
            .and_then(Value::as_str)
            .map(str::to_string),
        has_description_field: obj.contains_key("description"),
        has_updated_from: updated_from.is_some(),
        updated_from_delegate: updated_from
            .is_some_and(|u| u.contains_key("delegate") || u.contains_key("delegateId")),
        updated_from_description: updated_from.is_some_and(|u| u.contains_key("description")),
    })
}

/// Extracts typed workflow-relevant fields from a Linear `Issue` JSON node.
pub(crate) fn extract_issue_event_snapshot(node: &Value) -> Option<LinearIssueEventSnapshot> {
    extract_issue_event_snapshot_with_envelope(node, None)
}

/// Typed snapshot of routing-relevant fields extracted from a Linear `Comment` event payload.
///
/// Kept off [`RedactedEventSummary`] so diagnostic reports remain free of comment text while
/// allowing agent mention routing to consume [`NormalizedLinearEvent`] streams directly.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinearCommentEventSnapshot {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issue_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issue_assignee_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issue_delegate_id: Option<String>,
}

/// Typed snapshot of routing and acknowledgement fields extracted from a Linear `AgentSession`
/// event payload.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinearAgentSessionEventSnapshot {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issue_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub app_user_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_body: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignee_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delegate_id: Option<String>,
}

/// Extracts typed routing-relevant fields from a Linear `Comment` JSON node.
pub(crate) fn extract_comment_event_snapshot(node: &Value) -> Option<LinearCommentEventSnapshot> {
    let obj = node.as_object()?;
    let non_empty = |value: Option<&Value>| -> Option<String> {
        value
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    };
    let issue_obj = obj.get("issue").and_then(Value::as_object);
    let issue_nested_id = |key: &str| -> Option<String> {
        issue_obj.and_then(|issue| {
            non_empty(issue.get(key).and_then(|v| v.get("id")))
                .or_else(|| non_empty(issue.get(&format!("{key}Id"))))
        })
    };

    Some(LinearCommentEventSnapshot {
        issue_id: issue_obj
            .and_then(|issue| non_empty(issue.get("id")))
            .or_else(|| non_empty(obj.get("issueId"))),
        body: obj.get("body").and_then(Value::as_str).map(str::to_string),
        author_id: non_empty(obj.get("user").and_then(|v| v.get("id")))
            .or_else(|| non_empty(obj.get("userId")))
            .or_else(|| non_empty(obj.get("actor").and_then(|v| v.get("id"))))
            .or_else(|| non_empty(obj.get("actorId"))),
        issue_assignee_id: issue_nested_id("assignee")
            .or_else(|| non_empty(obj.get("assignee").and_then(|v| v.get("id"))))
            .or_else(|| non_empty(obj.get("assigneeId"))),
        issue_delegate_id: issue_nested_id("delegate")
            .or_else(|| non_empty(obj.get("delegate").and_then(|v| v.get("id"))))
            .or_else(|| non_empty(obj.get("delegateId"))),
    })
}

/// Extracts typed routing and prompt fields from a Linear `AgentSession` JSON node and optional
/// outer event envelope (preserving envelope-level `promptContext`, `agentActivity`, `appUser`,
/// and `actor` fields when wrapped in `{ action, type, data: { ... } }`).
pub(crate) fn extract_agent_session_event_snapshot_with_envelope(
    node: &Value,
    envelope: Option<&Value>,
) -> Option<LinearAgentSessionEventSnapshot> {
    let obj = node.as_object()?;
    let env_obj = envelope.and_then(Value::as_object);
    let non_empty = |value: Option<&Value>| -> Option<String> {
        value
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    };
    let issue_obj = obj
        .get("issue")
        .and_then(Value::as_object)
        .or_else(|| env_obj.and_then(|env| env.get("issue").and_then(Value::as_object)));
    let issue_nested_id = |key: &str| -> Option<String> {
        issue_obj.and_then(|issue| {
            non_empty(issue.get(key).and_then(|v| v.get("id")))
                .or_else(|| non_empty(issue.get(&format!("{key}Id"))))
        })
    };
    let is_non_prompt_activity = |val: &Value| -> bool {
        non_empty(val.pointer("/agentActivity/content/type"))
            .is_some_and(|kind| !kind.eq_ignore_ascii_case("prompt"))
    };
    let extract_direct_prompt = |val: &Value| -> Option<String> {
        let map = val.as_object()?;
        non_empty(val.pointer("/agentActivity/content/body"))
            .or_else(|| non_empty(map.get("prompt")))
            .or_else(|| non_empty(map.get("promptContext")))
            .or_else(|| non_empty(map.get("body")))
    };
    let extract_comment_prompt =
        |val: &Value| -> Option<String> { non_empty(val.pointer("/comment/body")) };
    // Enforce envelope-over-entity precedence while short-circuiting non-`prompt` agent activities
    // (`thought`, `response`, `action`, `error`, `elicitation`) to `None` so they cannot fall back
    // to the session's initial persisted `/comment/body`:
    // 1. If the outer envelope carries a non-`prompt` activity, short-circuit to `None`.
    // 2. Otherwise, if the outer envelope carries an explicit direct prompt, use it even if `node`
    //    holds a stale non-`prompt` activity.
    // 3. Otherwise, if `node` carries a non-`prompt` activity, short-circuit to `None`.
    // 4. Otherwise, fall back to `node` direct fields, then envelope/node `/comment/body`.
    let prompt_body = if envelope.is_some_and(is_non_prompt_activity) {
        None
    } else if let Some(envelope_prompt) = envelope.and_then(extract_direct_prompt) {
        Some(envelope_prompt)
    } else if is_non_prompt_activity(node) {
        None
    } else {
        extract_direct_prompt(node)
            .or_else(|| envelope.and_then(extract_comment_prompt))
            .or_else(|| extract_comment_prompt(node))
    };

    Some(LinearAgentSessionEventSnapshot {
        issue_id: issue_obj
            .and_then(|issue| non_empty(issue.get("id")))
            .or_else(|| non_empty(obj.get("issueId")))
            .or_else(|| env_obj.and_then(|env| non_empty(env.get("issueId")))),
        app_user_id: non_empty(obj.get("appUser").and_then(|v| v.get("id")))
            .or_else(|| non_empty(obj.get("appUserId")))
            .or_else(|| {
                env_obj.and_then(|env| non_empty(env.get("appUser").and_then(|v| v.get("id"))))
            })
            .or_else(|| env_obj.and_then(|env| non_empty(env.get("appUserId")))),
        actor_id: non_empty(obj.get("actor").and_then(|v| v.get("id")))
            .or_else(|| non_empty(obj.get("actorId")))
            .or_else(|| {
                env_obj.and_then(|env| non_empty(env.get("actor").and_then(|v| v.get("id"))))
            })
            .or_else(|| env_obj.and_then(|env| non_empty(env.get("actorId")))),
        status: non_empty(obj.get("status"))
            .or_else(|| env_obj.and_then(|env| non_empty(env.get("status")))),
        prompt_body,
        assignee_id: issue_nested_id("assignee")
            .or_else(|| non_empty(obj.get("assignee").and_then(|v| v.get("id"))))
            .or_else(|| non_empty(obj.get("assigneeId")))
            .or_else(|| env_obj.and_then(|env| non_empty(env.get("assigneeId")))),
        delegate_id: issue_nested_id("delegate")
            .or_else(|| non_empty(obj.get("delegate").and_then(|v| v.get("id"))))
            .or_else(|| non_empty(obj.get("delegateId")))
            .or_else(|| env_obj.and_then(|env| non_empty(env.get("delegateId")))),
    })
}

/// Extracts typed routing and prompt fields from a Linear `AgentSession` JSON node.
pub(crate) fn extract_agent_session_event_snapshot(
    node: &Value,
) -> Option<LinearAgentSessionEventSnapshot> {
    extract_agent_session_event_snapshot_with_envelope(node, None)
}

/// Normalized event produced from either a live GraphQL subscription frame or a catch-up query.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NormalizedLinearEvent {
    pub dedupe_key: String,
    pub resource: ResourceKind,
    pub action: String,
    pub entity_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<DateTime<Utc>>,
    pub updated_at: DateTime<Utc>,
    #[serde(default = "default_true")]
    pub has_server_timestamp: bool,
    /// True only when an explicit `updatedAt` timestamp was parsed (distinct from `createdAt`
    /// fallback used for dedupe/watermarks).
    #[serde(default = "default_true")]
    pub has_updated_at: bool,
    pub observed_at: DateTime<Utc>,
    pub source: EventSource,
    /// Sorted top-level JSON field names captured for schema coverage verification without PII.
    pub field_shape: Vec<String>,
    /// Workflow-relevant fields extracted when `resource == ResourceKind::Issue`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issue: Option<LinearIssueEventSnapshot>,
    /// Routing-relevant fields extracted when `resource == ResourceKind::Comment`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<LinearCommentEventSnapshot>,
    /// Routing and prompt fields extracted when `resource == ResourceKind::AgentSession`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_session: Option<LinearAgentSessionEventSnapshot>,
}

/// Redacted view of a [`NormalizedLinearEvent`] safe for diagnostic reports and ticket comments.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RedactedEventSummary {
    pub resource: ResourceKind,
    pub action: String,
    pub updated_at: DateTime<Utc>,
    pub observed_at: DateTime<Utc>,
    pub delivery_latency_ms: i64,
    pub source: EventSource,
    pub field_shape: Vec<String>,
}

impl NormalizedLinearEvent {
    pub fn build_dedupe_key(
        resource: ResourceKind,
        entity_id: &str,
        updated_at: DateTime<Utc>,
    ) -> String {
        format!(
            "{}:{}:{}",
            resource.as_str(),
            entity_id,
            updated_at.to_rfc3339()
        )
    }

    pub fn redacted_summary(&self) -> RedactedEventSummary {
        RedactedEventSummary {
            resource: self.resource,
            action: self.action.clone(),
            updated_at: self.updated_at,
            observed_at: self.observed_at,
            delivery_latency_ms: (self.observed_at - self.updated_at).num_milliseconds(),
            source: self.source,
            field_shape: self.field_shape.clone(),
        }
    }
}

/// Monotonic watermark tracker used to drive missed-event gap recovery across disconnects.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WatermarkTracker {
    watermark: Option<DateTime<Utc>>,
}

impl WatermarkTracker {
    pub const fn new(initial: Option<DateTime<Utc>>) -> Self {
        Self { watermark: initial }
    }

    pub const fn current(&self) -> Option<DateTime<Utc>> {
        self.watermark
    }

    pub fn observe(&mut self, ts: DateTime<Utc>) {
        self.watermark = Some(match self.watermark {
            Some(existing) if existing > ts => existing,
            _ => ts,
        });
    }
}

/// Per-resource monotonic watermarks used to prevent cross-resource event skipping during
/// catch-up and to preserve unrecovered disconnect floors across catch-up retries.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceWatermarks {
    pub issues: Option<DateTime<Utc>>,
    pub comments: Option<DateTime<Utc>>,
    pub projects: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_sessions: Option<DateTime<Utc>>,
}

impl ResourceWatermarks {
    pub const fn uniform(ts: Option<DateTime<Utc>>) -> Self {
        Self {
            issues: ts,
            comments: ts,
            projects: ts,
            agent_sessions: None,
        }
    }

    pub const fn uniform_with_agent_sessions(ts: Option<DateTime<Utc>>) -> Self {
        Self {
            issues: ts,
            comments: ts,
            projects: ts,
            agent_sessions: ts,
        }
    }

    pub fn observe(&mut self, resource: ResourceKind, ts: DateTime<Utc>) {
        let slot = match resource {
            ResourceKind::Issue => &mut self.issues,
            ResourceKind::Comment => &mut self.comments,
            ResourceKind::Project => &mut self.projects,
            ResourceKind::AgentSession => &mut self.agent_sessions,
            ResourceKind::AgentActivity | ResourceKind::Unknown => return,
        };
        *slot = Some(match *slot {
            Some(existing) if existing > ts => existing,
            _ => ts,
        });
    }

    pub const fn get(&self, resource: ResourceKind) -> Option<DateTime<Utc>> {
        match resource {
            ResourceKind::Issue => self.issues,
            ResourceKind::Comment => self.comments,
            ResourceKind::Project => self.projects,
            ResourceKind::AgentSession => self.agent_sessions,
            ResourceKind::AgentActivity | ResourceKind::Unknown => None,
        }
    }

    pub fn set(&mut self, resource: ResourceKind, value: Option<DateTime<Utc>>) {
        match resource {
            ResourceKind::Issue => self.issues = value,
            ResourceKind::Comment => self.comments = value,
            ResourceKind::Project => self.projects = value,
            ResourceKind::AgentSession => self.agent_sessions = value,
            ResourceKind::AgentActivity | ResourceKind::Unknown => {}
        }
    }

    pub fn overall_max(&self) -> Option<DateTime<Utc>> {
        [
            self.issues,
            self.comments,
            self.projects,
            self.agent_sessions,
        ]
        .into_iter()
        .flatten()
        .max()
    }

    pub fn overall_min(&self) -> Option<DateTime<Utc>> {
        [
            self.issues,
            self.comments,
            self.projects,
            self.agent_sessions,
        ]
        .into_iter()
        .flatten()
        .min()
    }

    /// Returns this resource's own watermark, or falls back to the minimum observed watermark
    /// across sibling resources so resources that have not yet seen a live event are still
    /// queried during gap recovery.
    pub fn effective_for(&self, resource: ResourceKind) -> Option<DateTime<Utc>> {
        self.get(resource).or_else(|| self.overall_min())
    }

    /// Records any newly observed live watermarks into this pending recovery floor without
    /// advancing or overwriting an older unrecovered floor.
    pub fn merge_floor(&mut self, live: &Self) {
        if self.issues.is_none() {
            self.issues = live.effective_for(ResourceKind::Issue);
        }
        if self.comments.is_none() {
            self.comments = live.effective_for(ResourceKind::Comment);
        }
        if self.projects.is_none() {
            self.projects = live.effective_for(ResourceKind::Project);
        }
        if self.agent_sessions.is_none() && live.agent_sessions.is_some() {
            self.agent_sessions = live.agent_sessions;
        }
    }

    /// Returns a copy shifted earlier by `overlap` (bounded overlap lookback backed by
    /// `DedupeCache`) for catch-up queries.
    pub fn with_overlap(&self, overlap: Duration) -> Self {
        let delta = ChronoDuration::from_std(overlap).unwrap_or_else(|_| ChronoDuration::zero());
        Self {
            issues: self.issues.map(|ts| ts - delta),
            comments: self.comments.map(|ts| ts - delta),
            projects: self.projects.map(|ts| ts - delta),
            agent_sessions: self.agent_sessions.map(|ts| ts - delta),
        }
    }

    /// Returns the per-resource minimum across `self` and `other`, so exporting a checkpoint
    /// preserves any older unrecovered floor in `pending_catchup` alongside `live_watermarks`.
    pub fn min_with(&self, other: &Self) -> Self {
        let pick_min = |a: Option<DateTime<Utc>>, b: Option<DateTime<Utc>>| match (a, b) {
            (Some(x), Some(y)) => Some(x.min(y)),
            (Some(x), None) | (None, Some(x)) => Some(x),
            (None, None) => None,
        };
        Self {
            issues: pick_min(self.issues, other.issues),
            comments: pick_min(self.comments, other.comments),
            projects: pick_min(self.projects, other.projects),
            agent_sessions: pick_min(self.agent_sessions, other.agent_sessions),
        }
    }

    /// Clears slots whose stored recovery floor still matches a non-None slot in `completed`.
    pub fn clear_matching(&mut self, completed: &Self) {
        if completed.issues.is_some() && self.issues == completed.issues {
            self.issues = None;
        }
        if completed.comments.is_some() && self.comments == completed.comments {
            self.comments = None;
        }
        if completed.projects.is_some() && self.projects == completed.projects {
            self.projects = None;
        }
        if completed.agent_sessions.is_some() && self.agent_sessions == completed.agent_sessions {
            self.agent_sessions = None;
        }
    }

    /// Returns a subset containing only the slots whose resource appears in `resources`.
    pub fn select_resources(&self, resources: &[ResourceKind]) -> Self {
        Self {
            issues: if resources.contains(&ResourceKind::Issue) {
                self.issues
            } else {
                None
            },
            comments: if resources.contains(&ResourceKind::Comment) {
                self.comments
            } else {
                None
            },
            projects: if resources.contains(&ResourceKind::Project) {
                self.projects
            } else {
                None
            },
            agent_sessions: if resources.contains(&ResourceKind::AgentSession) {
                self.agent_sessions
            } else {
                None
            },
        }
    }

    pub const fn is_empty(&self) -> bool {
        self.issues.is_none()
            && self.comments.is_none()
            && self.projects.is_none()
            && self.agent_sessions.is_none()
    }
}

/// Evaluates whether the combined schema, WebSocket, and HTTP catch-up probes satisfy the
/// private outbound GraphQL subscription capability gate.
pub fn evaluate_private_subscription_gate(
    schema: &SchemaIntrospectionReport,
    websocket: &WebSocketProbeResult,
    catchup: &CatchUpProbeResult,
) -> (bool, Option<String>) {
    let mut gaps = Vec::new();
    if !schema.viewer_authenticated {
        gaps.push("Configured Linear credential failed viewer authentication".to_string());
    }
    let schema_has_subscriptions =
        schema.subscription_type_name.is_some() && !schema.subscription_fields.is_empty();
    if !schema_has_subscriptions {
        gaps.push(
            "GraphQL schema exposes no root subscriptionType / subscription fields".to_string(),
        );
    }
    if !websocket.upgrade_succeeded || !websocket.connection_ack_received {
        let detail = websocket
            .error
            .clone()
            .unwrap_or_else(|| "WebSocket handshake did not complete".to_string());
        gaps.push(format!(
            "Outbound graphql-transport-ws connection failed: {detail}"
        ));
    } else {
        if websocket.negotiated_subprotocol.as_deref() != Some(GRAPHQL_TRANSPORT_WS_PROTOCOL) {
            gaps.push(format!(
                "WebSocket negotiated subprotocol {:?} does not match expected `{GRAPHQL_TRANSPORT_WS_PROTOCOL}`",
                websocket.negotiated_subprotocol
            ));
        }
        if !websocket.keepalive_pong_received {
            let detail = websocket
                .error
                .clone()
                .unwrap_or_else(|| "no pong received".to_string());
            gaps.push(format!(
                "WebSocket keepalive ping/pong verification failed: {detail}"
            ));
        }
        if websocket.subscribe_accepted == Some(false) {
            let detail = websocket
                .subscribe_error
                .clone()
                .unwrap_or_else(|| "subscription operation rejected by server".to_string());
            gaps.push(format!(
                "Representative GraphQL subscribe operation rejected: {detail}"
            ));
        } else if schema_has_subscriptions && websocket.subscribe_accepted != Some(true) {
            gaps.push("Representative GraphQL subscribe operation was not verified".to_string());
        }
    }
    if !catchup.succeeded {
        let detail = catchup
            .error
            .clone()
            .unwrap_or_else(|| "unknown catch-up error".to_string());
        gaps.push(format!("HTTP GraphQL catch-up query failed: {detail}"));
    }

    let passes = gaps.is_empty();
    let summary = if gaps.is_empty() {
        None
    } else {
        Some(gaps.join("; "))
    };
    (passes, summary)
}

/// Evaluates whether the schema, OAuth WebSocket probe, `agentSession*` subscription probes,
/// and optional `AgentSession` catch-up probe satisfy the outbound `AgentSession` GraphQL
/// subscription capability gate.
pub fn evaluate_agent_session_gate(
    schema: &SchemaIntrospectionReport,
    agent_schema: &AgentSessionSchemaReport,
    websocket: &WebSocketProbeResult,
    agent_probes: &[AgentSubscriptionProbeResult],
    agent_session_catchup: Option<&CatchUpProbeResult>,
) -> (bool, Option<String>) {
    let mut gaps = Vec::new();
    if !schema.viewer_authenticated {
        gaps.push("OAuth credential failed viewer authentication".to_string());
    }
    if agent_schema.viewer_is_app != Some(true) {
        gaps.push(format!(
            "Authenticated Linear viewer is not confirmed as an `actor=app` OAuth application (`viewer.app` = {:?})",
            agent_schema.viewer_is_app
        ));
    }
    if !agent_schema.graphql_errors.is_empty() {
        gaps.push(format!(
            "AgentSession schema introspection returned GraphQL errors: {}",
            agent_schema.graphql_errors.join("; ")
        ));
    }
    if !websocket.upgrade_succeeded || !websocket.connection_ack_received {
        let detail = websocket
            .error
            .clone()
            .unwrap_or_else(|| "WebSocket handshake did not complete".to_string());
        gaps.push(format!(
            "Outbound graphql-transport-ws connection failed under OAuth auth: {detail}"
        ));
    } else {
        if websocket.negotiated_subprotocol.as_deref() != Some(GRAPHQL_TRANSPORT_WS_PROTOCOL) {
            gaps.push(format!(
                "WebSocket negotiated subprotocol {:?} does not match expected `{GRAPHQL_TRANSPORT_WS_PROTOCOL}`",
                websocket.negotiated_subprotocol
            ));
        }
        if !websocket.keepalive_pong_received {
            let detail = websocket
                .error
                .clone()
                .unwrap_or_else(|| "no pong received".to_string());
            gaps.push(format!(
                "WebSocket keepalive ping/pong verification failed: {detail}"
            ));
        }
    }

    let has_agent_session_created = agent_schema
        .agent_subscription_fields
        .iter()
        .any(|f| f.name == "agentSessionCreated");
    if !has_agent_session_created {
        gaps.push(
            "GraphQL root subscriptionType does not expose `agentSessionCreated`".to_string(),
        );
    } else {
        match agent_probes
            .iter()
            .find(|p| p.field_name == "agentSessionCreated")
        {
            None => {
                gaps.push("`agentSessionCreated` subscription operation was not probed".to_string())
            }
            Some(probe) if !probe.accepted => {
                let reason = probe
                    .error
                    .as_deref()
                    .unwrap_or("subscription rejected by server");
                gaps.push(format!(
                    "`agentSessionCreated` GraphQL subscription was rejected: {reason}"
                ));
            }
            Some(_) => {}
        }
    }

    // Verify follow-up `prompted` coverage: require `agentSessionPrompted` if exposed by the
    // schema, or fall back to confirming `agentSessionUpdated` is exposed and accepted.
    let has_agent_session_prompted = agent_schema
        .agent_subscription_fields
        .iter()
        .any(|f| f.name == "agentSessionPrompted");
    let has_agent_session_updated = agent_schema
        .agent_subscription_fields
        .iter()
        .any(|f| f.name == "agentSessionUpdated");
    if has_agent_session_prompted {
        match agent_probes
            .iter()
            .find(|p| p.field_name == "agentSessionPrompted")
        {
            None => gaps
                .push("`agentSessionPrompted` subscription operation was not probed".to_string()),
            Some(probe) if !probe.accepted => {
                let reason = probe
                    .error
                    .as_deref()
                    .unwrap_or("subscription rejected by server");
                gaps.push(format!(
                    "`agentSessionPrompted` GraphQL subscription was rejected: {reason}"
                ));
            }
            Some(_) => {}
        }
    } else if has_agent_session_updated {
        match agent_probes
            .iter()
            .find(|p| p.field_name == "agentSessionUpdated")
        {
            None => gaps.push(
                "`agentSessionUpdated` follow-up subscription operation was not probed".to_string(),
            ),
            Some(probe) if !probe.accepted => {
                let reason = probe
                    .error
                    .as_deref()
                    .unwrap_or("subscription rejected by server");
                gaps.push(format!(
                    "`agentSessionUpdated` follow-up GraphQL subscription was rejected: {reason}"
                ));
            }
            Some(_) => {}
        }
    } else {
        gaps.push(
            "GraphQL root subscriptionType exposes neither `agentSessionPrompted` nor `agentSessionUpdated` for follow-up events".to_string(),
        );
    }

    if let Some(catchup) = agent_session_catchup
        && !catchup.succeeded
    {
        let detail = catchup
            .error
            .clone()
            .unwrap_or_else(|| "unknown catch-up error".to_string());
        gaps.push(format!("AgentSession HTTP catch-up probe failed: {detail}"));
    }

    let passes = gaps.is_empty();
    let summary = if gaps.is_empty() {
        None
    } else {
        Some(gaps.join("; "))
    };
    (passes, summary)
}

/// Returns `true` if a normalized or envelope action represents resource creation
/// (matching both `"create"` and Linear's `"created"` event action).
pub fn is_create_action(action: &str) -> bool {
    action.eq_ignore_ascii_case("create") || action.eq_ignore_ascii_case("created")
}

/// Returns `true` if a normalized or envelope action represents a follow-up user prompt.
pub fn is_prompted_action(action: &str) -> bool {
    action.eq_ignore_ascii_case("prompted")
}

const fn default_true() -> bool {
    true
}

/// Redacted latency and immediate-acknowledgement measurement for a single `AgentSession` /
/// `AgentActivity` event evaluated against Linear's 10-second responsiveness requirement.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentSessionLatencyMeasurement {
    pub resource: ResourceKind,
    pub action: String,
    pub source: EventSource,
    pub event_timestamp: DateTime<Utc>,
    #[serde(default = "default_true")]
    pub has_authoritative_timestamp: bool,
    pub observed_at: DateTime<Utc>,
    pub delivery_latency_ms: i64,
    #[serde(default)]
    pub delivery_clock_skew_negative: bool,
    pub within_10s_sla: bool,
    pub ack_attempted: bool,
    pub ack_succeeded: Option<bool>,
    pub ack_rpc_latency_ms: Option<u64>,
    pub end_to_end_ack_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_end_to_end_ack_ms: Option<i64>,
    #[serde(default)]
    pub ack_latency_server_anchored: bool,
    #[serde(default)]
    pub ack_clock_skew_negative: bool,
    pub ack_within_2s_target: Option<bool>,
    pub ack_within_10s_sla: Option<bool>,
    pub ack_error: Option<String>,
    pub field_shape: Vec<String>,
}

impl AgentSessionLatencyMeasurement {
    pub fn from_event(event: &NormalizedLinearEvent) -> Self {
        let is_creation = is_create_action(&event.action);
        let (event_timestamp, has_authoritative_timestamp) = if is_creation {
            match event.created_at {
                Some(created_at) => (created_at, true),
                None => (event.updated_at, false),
            }
        } else {
            (
                event.updated_at,
                event.has_server_timestamp && event.has_updated_at,
            )
        };
        let delivery_latency_ms = (event.observed_at - event_timestamp).num_milliseconds();
        let delivery_clock_skew_negative = delivery_latency_ms < 0;
        Self {
            resource: event.resource,
            action: event.action.clone(),
            source: event.source,
            event_timestamp,
            has_authoritative_timestamp,
            observed_at: event.observed_at,
            delivery_latency_ms,
            delivery_clock_skew_negative,
            within_10s_sla: has_authoritative_timestamp
                && !delivery_clock_skew_negative
                && delivery_latency_ms <= LINEAR_AGENT_SESSION_SLA_MS,
            ack_attempted: false,
            ack_succeeded: None,
            ack_rpc_latency_ms: None,
            end_to_end_ack_ms: None,
            local_end_to_end_ack_ms: None,
            ack_latency_server_anchored: false,
            ack_clock_skew_negative: false,
            ack_within_2s_target: None,
            ack_within_10s_sla: None,
            ack_error: None,
            field_shape: event.field_shape.clone(),
        }
    }

    pub fn is_live_agent_session_creation(&self) -> bool {
        self.resource == ResourceKind::AgentSession
            && self.source == EventSource::Subscription
            && is_create_action(&self.action)
    }

    pub fn is_live_agent_session_prompted(&self) -> bool {
        self.resource == ResourceKind::AgentSession
            && self.source == EventSource::Subscription
            && is_prompted_action(&self.action)
    }

    pub fn record_ack_success(&mut self, ack: &AgentActivityAckResult) {
        let local_end_to_end_ack_ms = (ack.completed_at - self.event_timestamp).num_milliseconds();
        let server_end_to_end_ack_ms = ack
            .created_at
            .map(|ack_created| (ack_created - self.event_timestamp).num_milliseconds());
        let end_to_end_ack_ms = server_end_to_end_ack_ms.unwrap_or(local_end_to_end_ack_ms);
        let ack_latency_server_anchored = server_end_to_end_ack_ms.is_some();
        let ack_clock_skew_negative = end_to_end_ack_ms < 0 || local_end_to_end_ack_ms < 0;
        let sla_delta_valid = self.has_authoritative_timestamp && end_to_end_ack_ms >= 0;

        self.ack_attempted = true;
        self.ack_succeeded = Some(ack.success);
        self.ack_rpc_latency_ms = Some(ack.rpc_latency_ms);
        self.end_to_end_ack_ms = Some(end_to_end_ack_ms);
        self.local_end_to_end_ack_ms = Some(local_end_to_end_ack_ms);
        self.ack_latency_server_anchored = ack_latency_server_anchored;
        self.ack_clock_skew_negative = ack_clock_skew_negative;
        self.ack_within_2s_target =
            Some(ack.success && sla_delta_valid && end_to_end_ack_ms <= TARGET_IMMEDIATE_ACK_MS);
        self.ack_within_10s_sla = Some(
            ack.success && sla_delta_valid && end_to_end_ack_ms <= LINEAR_AGENT_SESSION_SLA_MS,
        );
        self.ack_error = if ack.success {
            None
        } else {
            Some("agentActivityCreate returned success=false".to_string())
        };
    }

    pub fn record_ack_failure(&mut self, error: String) {
        self.ack_attempted = true;
        self.ack_succeeded = Some(false);
        self.ack_within_2s_target = Some(false);
        self.ack_within_10s_sla = Some(false);
        self.ack_error = Some(error);
    }
}

/// Combined redacted evidence report from running the live capability probe against Linear.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LiveProbeReport {
    pub probed_at: DateTime<Utc>,
    #[serde(default)]
    pub auth_mode: String,
    pub http_url: String,
    pub ws_url: String,
    pub schema: SchemaIntrospectionReport,
    pub websocket: WebSocketProbeResult,
    pub catchup: CatchUpProbeResult,
    pub passes_private_subscription_gate: bool,
    pub gap_summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_session_schema: Option<AgentSessionSchemaReport>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_session_catchup: Option<CatchUpProbeResult>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub agent_subscription_probes: Vec<AgentSubscriptionProbeResult>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_session_prompted_probe_accepted: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub passes_agent_session_gate: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_session_gap_summary: Option<String>,
}

/// Scrubs the configured secret, recognizable Linear token prefixes, and `Bearer <token>` values
/// from diagnostic text.
pub fn redact_secret_occurrences(input: &str, secret: &str) -> String {
    let mut output = if secret.is_empty() {
        input.to_string()
    } else {
        input.replace(secret, "[REDACTED]")
    };

    for prefix in ["lin_api_", "lin_oauth_"] {
        output = redact_prefixed_tokens(&output, prefix);
    }
    output = redact_bearer_tokens(&output);
    output
}

fn redact_bearer_tokens(input: &str) -> String {
    let mut result = String::with_capacity(input.len());
    let mut rest = input;
    while let Some((_start, token_offset)) = find_bearer_prefix(rest) {
        result.push_str(&rest[..token_offset]);
        let token_start = &rest[token_offset..];
        let token_len = token_start
            .bytes()
            .take_while(|b| {
                !b.is_ascii_whitespace()
                    && *b != b'"'
                    && *b != b'\''
                    && *b != b','
                    && *b != b';'
                    && *b != b'}'
                    && *b != b')'
            })
            .count();
        if token_len > 0 {
            let candidate = &token_start[..token_len];
            let after_candidate = &token_start[token_len..];
            // If an empty `Bearer` marker was followed by another `Bearer <token>` (e.g.
            // `Bearer \nBearer eyJ...`), leave the second `Bearer` intact so the next iteration
            // redacts the actual credential instead of consuming the `Bearer` keyword.
            if candidate.eq_ignore_ascii_case("bearer")
                && after_candidate
                    .as_bytes()
                    .first()
                    .is_some_and(u8::is_ascii_whitespace)
            {
                rest = token_start;
                continue;
            }
            result.push_str("[REDACTED]");
            rest = after_candidate;
        } else {
            rest = token_start;
        }
    }
    result.push_str(rest);
    result
}

/// Finds the next ASCII case-insensitive `"bearer"` followed by ASCII whitespace (including
/// spaces, RFC 9110 tabs, direct newlines, and HTTP `obs-fold` `CRLF` continuations), returning
/// `(start_of_bearer, start_of_token)`.
fn find_bearer_prefix(haystack: &str) -> Option<(usize, usize)> {
    const BEARER: &[u8] = b"bearer";
    let bytes = haystack.as_bytes();
    if bytes.len() <= BEARER.len() {
        return None;
    }
    for i in 0..(bytes.len() - BEARER.len()) {
        if bytes[i..i + BEARER.len()].eq_ignore_ascii_case(BEARER)
            && bytes[i + BEARER.len()].is_ascii_whitespace()
        {
            let mut end = i + BEARER.len() + 1;
            while end < bytes.len() && bytes[end].is_ascii_whitespace() {
                end += 1;
            }
            return Some((i, end));
        }
    }
    None
}

fn redact_prefixed_tokens(input: &str, prefix: &str) -> String {
    let mut result = String::with_capacity(input.len());
    let mut rest = input;

    while let Some(idx) = rest.find(prefix) {
        result.push_str(&rest[..idx]);
        result.push_str("[REDACTED]");
        let after_prefix = &rest[idx + prefix.len()..];
        let token_len = after_prefix
            .bytes()
            .take_while(|b| b.is_ascii_alphanumeric() || *b == b'_' || *b == b'-')
            .count();
        rest = &after_prefix[token_len..];
    }
    result.push_str(rest);
    result
}

/// Extracts sorted top-level object keys from a JSON value for schema-shape logging.
pub fn json_field_shape(value: &Value) -> Vec<String> {
    let mut keys: Vec<String> = value
        .as_object()
        .map(|obj| obj.keys().cloned().collect())
        .unwrap_or_default();
    keys.sort();
    keys
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_debug_and_redaction_never_leak_api_keys() {
        let mut env = HashMap::new();
        env.insert("LINEAR_API_KEY".into(), "lin_api_top_secret_12345".into());
        let cfg = LinearSubscriptionConfig::from_map(&env).expect("valid config");

        let debug = format!("{cfg:?}");
        assert!(!debug.contains("lin_api_top_secret_12345"));
        assert!(debug.contains("[REDACTED]"));

        let scrubbed = redact_secret_occurrences(
            "failed with Authorization: lin_api_top_secret_12345 and lin_oauth_other_999",
            cfg.auth.raw_secret(),
        );
        assert!(!scrubbed.contains("lin_api_top_secret_12345"));
        assert!(!scrubbed.contains("lin_oauth_other_999"));
        assert_eq!(
            scrubbed,
            "failed with Authorization: [REDACTED] and [REDACTED]"
        );
    }

    #[test]
    fn watermark_tracker_is_strictly_monotonic() {
        let t1 = DateTime::parse_from_rfc3339("2026-06-01T10:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let t2 = DateTime::parse_from_rfc3339("2026-06-01T10:05:00Z")
            .unwrap()
            .with_timezone(&Utc);

        let mut tracker = WatermarkTracker::default();
        tracker.observe(t2);
        tracker.observe(t1);
        assert_eq!(tracker.current(), Some(t2));
    }

    #[test]
    fn rejects_invalid_url_schemes_and_missing_key() {
        assert!(matches!(
            LinearSubscriptionConfig::from_map(&HashMap::new()),
            Err(LinearSyncError::MissingCredential("LINEAR_API_KEY"))
        ));

        let mut env = HashMap::new();
        env.insert("LINEAR_API_KEY".into(), "lin_api_test".into());
        env.insert(
            "LINEAR_WS_URL".into(),
            "https://api.linear.app/graphql".into(),
        );
        assert!(matches!(
            LinearSubscriptionConfig::from_map(&env),
            Err(LinearSyncError::InvalidEndpoint {
                field: "LINEAR_WS_URL",
                ..
            })
        ));
    }

    #[test]
    fn rejects_plaintext_remote_urls_but_allows_loopback() {
        let mut cfg =
            LinearSubscriptionConfig::new(LinearAuth::personal_api_key("lin_api_test")).unwrap();

        cfg.http_url = "http://api.linear.app/graphql".into();
        assert!(matches!(
            cfg.validate(),
            Err(LinearSyncError::InvalidEndpoint {
                field: "LINEAR_GRAPHQL_URL",
                ..
            })
        ));

        cfg.http_url = DEFAULT_LINEAR_HTTP_URL.into();
        cfg.ws_url = "ws://api.linear.app/graphql".into();
        assert!(matches!(
            cfg.validate(),
            Err(LinearSyncError::InvalidEndpoint {
                field: "LINEAR_WS_URL",
                ..
            })
        ));

        for (http_url, ws_url) in [
            (
                "http://127.0.0.1:8080/graphql",
                "ws://127.0.0.1:8080/graphql",
            ),
            (
                "http://localhost:8080/graphql",
                "ws://localhost:8080/graphql",
            ),
            ("http://[::1]:8080/graphql", "ws://[::1]:8080/graphql"),
        ] {
            cfg.http_url = http_url.into();
            cfg.ws_url = ws_url.into();
            cfg.validate().expect("loopback plaintext URLs are allowed");
        }
    }

    #[test]
    fn rejects_zero_durations_in_config_validation() {
        let base =
            LinearSubscriptionConfig::new(LinearAuth::personal_api_key("lin_api_test")).unwrap();

        let mut c1 = base.clone();
        c1.handshake_timeout = Duration::ZERO;
        assert!(matches!(
            c1.validate(),
            Err(LinearSyncError::InvalidConfig {
                field: "handshake_timeout",
                ..
            })
        ));

        let mut c2 = base.clone();
        c2.keepalive_interval = Duration::ZERO;
        assert!(matches!(
            c2.validate(),
            Err(LinearSyncError::InvalidConfig {
                field: "keepalive_interval",
                ..
            })
        ));

        let mut c3 = base.clone();
        c3.keepalive_timeout = Duration::ZERO;
        assert!(matches!(
            c3.validate(),
            Err(LinearSyncError::InvalidConfig {
                field: "keepalive_timeout",
                ..
            })
        ));

        let mut c4 = base;
        c4.http_timeout = Duration::ZERO;
        assert!(matches!(
            c4.validate(),
            Err(LinearSyncError::InvalidConfig {
                field: "http_timeout",
                ..
            })
        ));
    }

    #[test]
    fn safe_env_filter_caps_transport_crates_even_under_trace() {
        use std::sync::{Arc, Mutex};
        use tracing_subscriber::Layer;
        use tracing_subscriber::layer::SubscriberExt;

        #[derive(Clone, Default)]
        struct CaptureLayer(Arc<Mutex<Vec<(String, tracing::Level)>>>);

        impl<S: tracing::Subscriber> Layer<S> for CaptureLayer {
            fn on_event(
                &self,
                event: &tracing::Event<'_>,
                _ctx: tracing_subscriber::layer::Context<'_, S>,
            ) {
                let meta = event.metadata();
                self.0
                    .lock()
                    .unwrap()
                    .push((meta.target().to_string(), *meta.level()));
            }
        }

        let filter = build_safe_env_filter(
            Some(
                "trace,tungstenite=trace,tungstenite:=trace,tokio_tungstenite::tls=debug,reqwest=trace,hyper=debug",
            ),
            "info",
        );
        let rendered = filter.to_string();
        assert!(rendered.contains("tungstenite=warn"), "filter: {rendered}");
        assert!(
            !rendered.contains("tungstenite:=trace"),
            "filter: {rendered}"
        );

        let captured = CaptureLayer::default();
        let subscriber = tracing_subscriber::registry()
            .with(filter)
            .with(captured.clone());
        tracing::subscriber::with_default(subscriber, || {
            tracing::trace!(target: "tungstenite::protocol", "redacted handshake");
            tracing::debug!(target: "tokio_tungstenite::tls", "redacted tls");
            tracing::info!(target: "reqwest::connect", "redacted http");
            tracing::warn!(target: "tungstenite::protocol", "real warning");
            tracing::trace!(target: "dispatch_server::test", "app trace");
        });

        let events = captured.0.lock().unwrap();
        assert!(
            !events
                .iter()
                .any(|(t, lvl)| t == "tungstenite::protocol" && *lvl > tracing::Level::WARN),
            "unexpected transport trace/debug/info event: {events:?}"
        );
        assert!(
            !events
                .iter()
                .any(|(t, _)| t == "tokio_tungstenite::tls" || t == "reqwest::connect"),
            "unexpected transport event: {events:?}"
        );
        assert!(
            events
                .iter()
                .any(|(t, lvl)| t == "tungstenite::protocol" && *lvl == tracing::Level::WARN)
        );
        assert!(
            events
                .iter()
                .any(|(t, lvl)| t == "dispatch_server::test" && *lvl == tracing::Level::TRACE)
        );
    }

    #[test]
    fn resource_watermarks_preserve_floor_and_prevent_cross_resource_skip() {
        let t1 = DateTime::parse_from_rfc3339("2026-06-01T10:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let t2 = DateTime::parse_from_rfc3339("2026-06-01T10:01:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let t3 = DateTime::parse_from_rfc3339("2026-06-01T10:05:00Z")
            .unwrap()
            .with_timezone(&Utc);

        let mut live = ResourceWatermarks::default();
        live.observe(ResourceKind::Comment, t2);
        live.observe(ResourceKind::Issue, t3);

        assert_eq!(live.effective_for(ResourceKind::Issue), Some(t3));
        assert_eq!(live.effective_for(ResourceKind::Comment), Some(t2));
        // Unseen resource falls back to minimum observed across siblings.
        assert_eq!(live.effective_for(ResourceKind::Project), Some(t2));

        let mut pending = ResourceWatermarks {
            issues: Some(t1),
            ..Default::default()
        };
        pending.merge_floor(&live);
        // Existing unrecovered floor t1 for issues is NOT overwritten by newer t3.
        assert_eq!(pending.issues, Some(t1));
        assert_eq!(pending.comments, Some(t2));
        assert_eq!(pending.projects, Some(t2));
    }

    #[test]
    fn oauth_bearer_normalizes_prefix_and_redacts_in_debug_and_errors() {
        let auth_raw = LinearAuth::oauth_bearer("opaque_app_token_xyz987");
        assert_eq!(auth_raw.auth_mode(), "oauth_bearer");
        assert_eq!(auth_raw.credential_env_key(), "LINEAR_OAUTH_TOKEN");
        assert_eq!(auth_raw.raw_secret(), "opaque_app_token_xyz987");
        assert_eq!(
            auth_raw.authorization_header_value(),
            "Bearer opaque_app_token_xyz987"
        );

        let auth_prefixed = LinearAuth::oauth_bearer("  Bearer   opaque_app_token_xyz987  ");
        assert_eq!(auth_prefixed.raw_secret(), "opaque_app_token_xyz987");
        assert_eq!(
            auth_prefixed.authorization_header_value(),
            "Bearer opaque_app_token_xyz987"
        );

        let debug = format!("{auth_prefixed:?}");
        assert!(!debug.contains("opaque_app_token_xyz987"));
        assert!(debug.contains("OAuthBearer(\"[REDACTED]\")"));

        let mut env = HashMap::new();
        env.insert(
            "LINEAR_OAUTH_TOKEN".into(),
            "Bearer opaque_app_token_xyz987".into(),
        );
        env.insert("LINEAR_API_KEY".into(), "lin_api_fallback".into());
        let cfg = LinearSubscriptionConfig::from_map(&env).expect("valid oauth config");
        assert_eq!(cfg.auth.auth_mode(), "oauth_bearer");
        assert_eq!(cfg.auth.raw_secret(), "opaque_app_token_xyz987");

        let scrubbed = redact_secret_occurrences(
            "upstream rejected Authorization: Bearer other_random_jwt.123.456 and Bearer opaque_app_token_xyz987",
            cfg.auth.raw_secret(),
        );
        assert!(!scrubbed.contains("other_random_jwt"));
        assert!(!scrubbed.contains("opaque_app_token_xyz987"));
        assert_eq!(
            scrubbed,
            "upstream rejected Authorization: Bearer [REDACTED] and Bearer [REDACTED]"
        );

        // RFC 9110 tab OWS, direct newlines, HTTP obs-fold (`CRLF` + space), consecutive empty
        // `Bearer` markers, and dotted/suffixed `lin_oauth_` tokens must all redact completely.
        let tab_and_dotted = redact_secret_occurrences(
            "headers: Bearer\topaque_tab_secret.999 and Bearer\nopaque_direct_nl.jwt and Bearer\r\n opaque_obs_fold.jwt and Bearer \nBearer eyJ.opaque_after_empty and Bearer lin_oauth_abc.def.ghi and Bearer lin_oauth_foo/bar+baz=123",
            "",
        );
        assert!(!tab_and_dotted.contains("opaque_tab_secret"));
        assert!(!tab_and_dotted.contains("opaque_direct_nl"));
        assert!(!tab_and_dotted.contains("opaque_obs_fold"));
        assert!(!tab_and_dotted.contains("opaque_after_empty"));
        assert!(!tab_and_dotted.contains(".def.ghi"));
        assert!(!tab_and_dotted.contains("/bar+baz=123"));
        assert_eq!(
            tab_and_dotted,
            "headers: Bearer\t[REDACTED] and Bearer\n[REDACTED] and Bearer\r\n [REDACTED] and Bearer \nBearer [REDACTED] and Bearer [REDACTED] and Bearer [REDACTED]"
        );

        let empty_oauth = LinearSubscriptionConfig::new(LinearAuth::oauth_bearer("Bearer   "));
        assert!(matches!(
            empty_oauth,
            Err(LinearSyncError::MissingCredential("LINEAR_OAUTH_TOKEN"))
        ));

        // Multi-line or header-invalid tokens fail fast in `LinearSubscriptionConfig::validate()`.
        let multiline_oauth =
            LinearSubscriptionConfig::new(LinearAuth::oauth_bearer("tok_line1\ntok_line2"));
        assert!(matches!(
            multiline_oauth,
            Err(LinearSyncError::InvalidConfig {
                field: "LINEAR_OAUTH_TOKEN",
                ..
            })
        ));
    }

    #[test]
    fn agent_session_gate_and_sla_measurement_evaluate_pass_and_fail_conditions() {
        let base_schema = SchemaIntrospectionReport {
            http_status: 200,
            latency_ms: 42,
            viewer_authenticated: true,
            query_type_name: Some("Query".into()),
            mutation_type_name: Some("Mutation".into()),
            subscription_type_name: Some("Subscription".into()),
            subscription_fields: vec![
                IntrospectedField {
                    name: "agentSessionCreated".into(),
                    description: None,
                    return_type: "AgentSession".into(),
                    arg_names: vec![],
                },
                IntrospectedField {
                    name: "agentSessionPrompted".into(),
                    description: None,
                    return_type: "AgentSession".into(),
                    arg_names: vec![],
                },
            ],
            subscription_object_type_kind: Some("OBJECT".into()),
            subscription_object_field_names: vec![],
            graphql_errors: vec![],
        };
        let agent_schema = AgentSessionSchemaReport {
            viewer_is_app: Some(true),
            agent_subscription_fields: base_schema.subscription_fields.clone(),
            agent_query_fields: vec![],
            agent_mutation_fields: vec![],
            agent_session_type_fields: vec!["id".into(), "status".into()],
            agent_activity_type_fields: vec!["id".into(), "ephemeral".into()],
            graphql_errors: vec![],
        };
        let ws_ok = WebSocketProbeResult {
            ws_url: DEFAULT_LINEAR_WS_URL.into(),
            requested_subprotocol: GRAPHQL_TRANSPORT_WS_PROTOCOL.into(),
            upgrade_succeeded: true,
            http_status: Some(101),
            negotiated_subprotocol: Some(GRAPHQL_TRANSPORT_WS_PROTOCOL.into()),
            response_headers: std::collections::BTreeMap::new(),
            connection_ack_received: true,
            handshake_latency_ms: Some(120),
            keepalive_pong_received: true,
            keepalive_rtt_ms: Some(40),
            subscribe_accepted: Some(true),
            subscribe_error: None,
            response_body_snippet: None,
            error: None,
        };
        let accepted = vec![
            AgentSubscriptionProbeResult {
                field_name: "agentSessionCreated".into(),
                operation_id: "agent-session-created".into(),
                accepted: true,
                error: None,
            },
            AgentSubscriptionProbeResult {
                field_name: "agentSessionPrompted".into(),
                operation_id: "agent-session-prompted".into(),
                accepted: true,
                error: None,
            },
        ];
        let (pass, summary) =
            evaluate_agent_session_gate(&base_schema, &agent_schema, &ws_ok, &accepted, None);
        assert!(pass, "expected pass, got {summary:?}");
        assert!(summary.is_none());

        // Non-app viewers (Personal API key or `actor=user` OAuth) must fail the gate.
        let mut user_schema = agent_schema.clone();
        user_schema.viewer_is_app = Some(false);
        let (pass, summary) =
            evaluate_agent_session_gate(&base_schema, &user_schema, &ws_ok, &accepted, None);
        assert!(!pass);
        assert!(summary.as_deref().is_some_and(|s| s.contains("actor=app")));

        // Non-empty `agent_schema.graphql_errors` must fail closed.
        let mut errored_schema = agent_schema.clone();
        errored_schema
            .graphql_errors
            .push("complexity limit exceeded".into());
        let (pass, summary) =
            evaluate_agent_session_gate(&base_schema, &errored_schema, &ws_ok, &accepted, None);
        assert!(!pass);
        assert!(
            summary
                .as_deref()
                .is_some_and(|s| s.contains("complexity limit exceeded"))
        );

        // Failed optional `agent_session_catchup` must fail closed when requested.
        let failed_catchup = CatchUpProbeResult {
            succeeded: false,
            latency_ms: 10,
            since: Utc::now(),
            recovered_count: 0,
            sample_shapes: vec![],
            error: Some("agentSessions forbidden".into()),
        };
        let (pass, summary) = evaluate_agent_session_gate(
            &base_schema,
            &agent_schema,
            &ws_ok,
            &accepted,
            Some(&failed_catchup),
        );
        assert!(!pass);
        assert!(
            summary
                .as_deref()
                .is_some_and(|s| s.contains("agentSessions forbidden"))
        );

        let rejected_created_only_updated_accepted = vec![
            AgentSubscriptionProbeResult {
                field_name: "agentSessionCreated".into(),
                operation_id: "agent-session-created".into(),
                accepted: false,
                error: Some("Forbidden".into()),
            },
            AgentSubscriptionProbeResult {
                field_name: "agentSessionUpdated".into(),
                operation_id: "agent-session-updated".into(),
                accepted: true,
                error: None,
            },
        ];
        let (pass, summary) = evaluate_agent_session_gate(
            &base_schema,
            &agent_schema,
            &ws_ok,
            &rejected_created_only_updated_accepted,
            None,
        );
        assert!(!pass);
        assert!(
            summary
                .as_deref()
                .is_some_and(|s| s.contains("agentSessionCreated") && s.contains("Forbidden"))
        );

        let created = DateTime::parse_from_rfc3339("2026-06-01T10:00:00.000Z")
            .unwrap()
            .with_timezone(&Utc);
        let updated = created + ChronoDuration::milliseconds(40);
        let observed = created + ChronoDuration::milliseconds(85);
        let event = NormalizedLinearEvent {
            dedupe_key: NormalizedLinearEvent::build_dedupe_key(
                ResourceKind::AgentSession,
                "as-1",
                updated,
            ),
            resource: ResourceKind::AgentSession,
            action: "create".into(),
            entity_id: "as-1".into(),
            created_at: Some(created),
            updated_at: updated,
            has_server_timestamp: true,
            has_updated_at: true,
            observed_at: observed,
            source: EventSource::Subscription,
            field_shape: vec!["createdAt".into(), "id".into(), "status".into()],
            issue: None,
            comment: None,
            agent_session: None,
        };
        let mut measurement = AgentSessionLatencyMeasurement::from_event(&event);
        // Creation SLA measures elapsed time from `created_at` even when `updated_at` is later.
        assert_eq!(measurement.event_timestamp, created);
        assert_eq!(measurement.delivery_latency_ms, 85);
        assert!(measurement.within_10s_sla);
        measurement.record_ack_success(&AgentActivityAckResult {
            success: true,
            rpc_latency_ms: 140,
            completed_at: observed + ChronoDuration::milliseconds(140),
            created_at: Some(observed + ChronoDuration::milliseconds(100)),
        });
        // Uses authoritative server-to-server `ack.created_at - event.created_at` (185 ms),
        // keeping local `completed_at - event.created_at` (225 ms) as diagnostic.
        assert_eq!(measurement.end_to_end_ack_ms, Some(185));
        assert_eq!(measurement.local_end_to_end_ack_ms, Some(225));
        assert!(measurement.ack_latency_server_anchored);
        assert!(!measurement.ack_clock_skew_negative);
        assert_eq!(measurement.ack_within_2s_target, Some(true));
        assert_eq!(measurement.ack_within_10s_sla, Some(true));

        // Lagging host clock (`completed_at < event.created_at`): without server `ack.created_at`,
        // negative local latency fails closed instead of falsely passing the 2s/10s SLA.
        let mut skewed = AgentSessionLatencyMeasurement::from_event(&event);
        skewed.record_ack_success(&AgentActivityAckResult {
            success: true,
            rpc_latency_ms: 50,
            completed_at: created - ChronoDuration::milliseconds(300),
            created_at: None,
        });
        assert!(!skewed.ack_latency_server_anchored);
        assert!(skewed.ack_clock_skew_negative);
        assert_eq!(skewed.end_to_end_ack_ms, Some(-300));
        assert_eq!(skewed.ack_within_2s_target, Some(false));
        assert_eq!(skewed.ack_within_10s_sla, Some(false));

        // Negative delivery clock skew (`observed_at < created_at`) also flags skew & fails closed.
        let mut skewed_delivery_evt = event.clone();
        skewed_delivery_evt.observed_at = created - ChronoDuration::milliseconds(200);
        let skewed_delivery = AgentSessionLatencyMeasurement::from_event(&skewed_delivery_evt);
        assert!(skewed_delivery.delivery_clock_skew_negative);
        assert!(!skewed_delivery.within_10s_sla);

        let mut update_event = event.clone();
        update_event.action = "update".into();
        let update_measurement = AgentSessionLatencyMeasurement::from_event(&update_event);
        assert!(update_measurement.has_authoritative_timestamp);
        assert_eq!(update_measurement.event_timestamp, updated);
        assert_eq!(update_measurement.delivery_latency_ms, 45);

        let mut unanchored_update = update_event;
        unanchored_update.has_server_timestamp = false;
        unanchored_update.updated_at = observed;
        let unanchored_update_measurement =
            AgentSessionLatencyMeasurement::from_event(&unanchored_update);
        assert!(!unanchored_update_measurement.has_authoritative_timestamp);
        assert!(!unanchored_update_measurement.within_10s_sla);

        // A creation event missing `created_at` (e.g. from a custom subscription query omitting
        // `createdAt`) must fail closed on creation SLA booleans even if ack succeeds quickly.
        let mut missing_created = event;
        missing_created.created_at = None;
        missing_created.updated_at = observed;
        let mut unanchored = AgentSessionLatencyMeasurement::from_event(&missing_created);
        assert!(!unanchored.has_authoritative_timestamp);
        assert_eq!(unanchored.delivery_latency_ms, 0);
        assert!(!unanchored.within_10s_sla);
        unanchored.record_ack_success(&AgentActivityAckResult {
            success: true,
            rpc_latency_ms: 50,
            completed_at: observed + ChronoDuration::milliseconds(50),
            created_at: None,
        });
        assert_eq!(unanchored.ack_succeeded, Some(true));
        assert_eq!(unanchored.ack_rpc_latency_ms, Some(50));
        assert_eq!(unanchored.ack_within_2s_target, Some(false));
        assert_eq!(unanchored.ack_within_10s_sla, Some(false));
    }
}
