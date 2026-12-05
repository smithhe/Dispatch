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

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;
use url::Url;

pub use backoff::{BackoffPolicy, BackoffState};
pub use catchup::{
    CatchUpProbeResult, IntrospectedField, LinearHttpClient, SchemaIntrospectionReport,
};
pub use client::{
    LinearSubscriptionClient, SessionCommand, SessionMetrics, SubscriptionOperation,
    WebSocketProbeResult, default_linear_subscriptions,
};
pub use dedupe::DedupeCache;
pub use protocol::{
    ClientMessage, GRAPHQL_TRANSPORT_WS_PROTOCOL, ProtocolError, ServerMessage, SubscribePayload,
};

pub const DEFAULT_LINEAR_HTTP_URL: &str = "https://api.linear.app/graphql";
pub const DEFAULT_LINEAR_WS_URL: &str = "wss://api.linear.app/graphql";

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

    pub fn oauth_bearer(token: impl Into<String>) -> Self {
        Self::OAuthBearer(SecretString::new(token))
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
        };
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn from_env() -> Result<Self, LinearSyncError> {
        let mut map = HashMap::new();
        for key in ["LINEAR_API_KEY", "LINEAR_GRAPHQL_URL", "LINEAR_WS_URL"] {
            if let Ok(val) = std::env::var(key) {
                map.insert(key.to_string(), val);
            }
        }
        Self::from_map(&map)
    }

    pub fn from_map(env: &HashMap<String, String>) -> Result<Self, LinearSyncError> {
        let api_key = env
            .get("LINEAR_API_KEY")
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
            .ok_or(LinearSyncError::MissingCredential("LINEAR_API_KEY"))?;

        let mut cfg = Self::new(LinearAuth::personal_api_key(api_key))?;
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
            return Err(LinearSyncError::MissingCredential("LINEAR_API_KEY"));
        }
        validate_url_scheme(&self.http_url, &["http", "https"], "LINEAR_GRAPHQL_URL")?;
        validate_url_scheme(&self.ws_url, &["ws", "wss"], "LINEAR_WS_URL")?;
        Ok(())
    }
}

fn validate_url_scheme(
    raw: &str,
    allowed: &[&str],
    field: &'static str,
) -> Result<(), LinearSyncError> {
    let parsed = Url::parse(raw).map_err(|_| LinearSyncError::InvalidEndpoint {
        field,
        reason: "malformed URL".to_string(),
    })?;
    if !allowed.contains(&parsed.scheme()) || parsed.host_str().is_none() {
        return Err(LinearSyncError::InvalidEndpoint {
            field,
            reason: format!("expected one of schemes {:?} with a host", allowed),
        });
    }
    Ok(())
}

/// Errors produced by the Linear subscription and catch-up client.
#[derive(Debug, Error)]
pub enum LinearSyncError {
    #[error("missing required credential `{0}`")]
    MissingCredential(&'static str),
    #[error("invalid endpoint for `{field}`: {reason}")]
    InvalidEndpoint { field: &'static str, reason: String },
    #[error("HTTP request failed: {0}")]
    Http(String),
    #[error("GraphQL endpoint returned HTTP status {status}: {body_snippet}")]
    HttpStatus { status: u16, body_snippet: String },
    #[error("GraphQL response contained errors: {0}")]
    GraphQl(String),
    #[error("failed to parse GraphQL payload: {0}")]
    Decode(String),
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
    Unknown,
}

impl ResourceKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Issue => "issue",
            Self::Comment => "comment",
            Self::Project => "project",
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

/// Normalized event produced from either a live GraphQL subscription frame or a catch-up query.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NormalizedLinearEvent {
    pub dedupe_key: String,
    pub resource: ResourceKind,
    pub action: String,
    pub entity_id: String,
    pub updated_at: DateTime<Utc>,
    pub observed_at: DateTime<Utc>,
    pub source: EventSource,
    /// Sorted top-level JSON field names captured for schema coverage verification without PII.
    pub field_shape: Vec<String>,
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

/// Combined redacted evidence report from running the live capability probe against Linear.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LiveProbeReport {
    pub probed_at: DateTime<Utc>,
    pub http_url: String,
    pub ws_url: String,
    pub schema: SchemaIntrospectionReport,
    pub websocket: WebSocketProbeResult,
    pub catchup: CatchUpProbeResult,
    pub passes_private_subscription_gate: bool,
    pub gap_summary: Option<String>,
}

/// Scrubs the configured secret and any recognizable Linear token prefix from diagnostic text.
pub fn redact_secret_occurrences(input: &str, secret: &str) -> String {
    let mut output = if secret.is_empty() {
        input.to_string()
    } else {
        input.replace(secret, "[REDACTED]")
    };

    for prefix in ["lin_api_", "lin_oauth_"] {
        output = redact_prefixed_tokens(&output, prefix);
    }
    output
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
}
