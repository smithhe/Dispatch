//! Connection defaults, environment configuration, and endpoint validation.

use std::collections::HashMap;
use std::fmt;
use std::time::Duration;

use url::{Host, Url};

use super::auth::LinearAuth;
use super::backoff::BackoffPolicy;
use super::error::LinearSyncError;

pub const DEFAULT_LINEAR_HTTP_URL: &str = "https://api.linear.app/graphql";
pub const DEFAULT_LINEAR_WS_URL: &str = "wss://api.linear.app/graphql";
pub const DEFAULT_CATCHUP_MAX_PAGES_PER_RESOURCE: usize = 20;
pub const DEFAULT_CATCHUP_OVERLAP: Duration = Duration::from_secs(5);
pub const DEFAULT_MAX_WS_MESSAGE_BYTES: usize = 4 * 1024 * 1024;
pub const DEFAULT_MAX_HTTP_RESPONSE_BYTES: usize = 8 * 1024 * 1024;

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
