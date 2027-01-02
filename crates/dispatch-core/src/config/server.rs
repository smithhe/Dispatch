//! Top-level Dispatch server configuration loading from environment lookups.

use std::collections::HashMap;
use std::ffi::OsString;
use std::fmt;
use std::net::{IpAddr, SocketAddr};

use crate::guardrails::{ExecutionGuardrails, ProjectGuardrails};

use super::env::EnvReader;
use super::error::ConfigError;
use super::network::{parse_origins, parse_trusted_proxy_ips};
use super::object_store::ObjectStoreConfig;
use super::oidc::OidcConfig;
use super::urls::{HttpUrlOptions, validate_desktop_redirect_uri, validate_http_url};

const DEFAULT_WEB_ORIGINS: &str = "http://localhost:5173,http://tauri.localhost,tauri://localhost";

/// Top-level Dispatch server configuration loaded from environment variables.
#[derive(Clone, PartialEq, Eq)]
pub struct ServerConfig {
    pub bind_addr: SocketAddr,
    pub public_url: String,
    pub web_origins: Vec<String>,
    /// Opt-in list of trusted reverse-proxy IP addresses whose `X-Forwarded-For` headers
    /// may be used to resolve client IPs for auth rate limiting. Empty by default.
    pub trusted_proxy_ips: Vec<IpAddr>,
    pub database_url: Option<String>,
    pub oidc: OidcConfig,
    pub object_store: ObjectStoreConfig,
    pub execution_guardrails: ExecutionGuardrails,
    pub project_guardrails: ProjectGuardrails,
}

impl fmt::Debug for ServerConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerConfig")
            .field("bind_addr", &self.bind_addr)
            .field("public_url", &self.public_url)
            .field("web_origins", &self.web_origins)
            .field("trusted_proxy_ips", &self.trusted_proxy_ips)
            .field(
                "database_url",
                &self.database_url.as_ref().map(|_| "[REDACTED]"),
            )
            .field("oidc", &self.oidc)
            .field("object_store", &self.object_store)
            .field("execution_guardrails", &self.execution_guardrails)
            .field("project_guardrails", &self.project_guardrails)
            .finish()
    }
}

impl ServerConfig {
    /// Loads server configuration from process environment variables without
    /// panicking on unrelated non-UTF-8 inherited variables.
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_os_lookup(|key| std::env::var_os(key))
    }

    /// Loads server configuration using a raw `OsString` lookup callback.
    pub fn from_os_lookup<F>(mut lookup: F) -> Result<Self, ConfigError>
    where
        F: FnMut(&str) -> Option<OsString>,
    {
        Self::from_lookup(|key| match lookup(key) {
            Some(raw) => raw
                .into_string()
                .map(Some)
                .map_err(|_| ConfigError::InvalidValue {
                    key,
                    value: "<non-utf8>".to_string(),
                }),
            None => Ok(None),
        })
    }

    /// Loads server configuration from a key-value map (deterministic for tests).
    pub fn from_map(env: &HashMap<String, String>) -> Result<Self, ConfigError> {
        Self::from_lookup(|key| Ok(env.get(key).cloned()))
    }

    /// Single source of truth for loading every configuration key from any lookup backend.
    fn from_lookup<F>(lookup: F) -> Result<Self, ConfigError>
    where
        F: FnMut(&'static str) -> Result<Option<String>, ConfigError>,
    {
        let mut reader = EnvReader { lookup };

        let bind_raw = reader.get_or("DISPATCH_BIND_ADDR", "127.0.0.1:8080")?;
        let bind_addr = bind_raw
            .parse::<SocketAddr>()
            .map_err(|_| ConfigError::InvalidValue {
                key: "DISPATCH_BIND_ADDR",
                value: bind_raw,
            })?;

        let public_url_raw = reader.get_or("DISPATCH_PUBLIC_URL", "http://localhost:8080")?;
        let public_url = validate_http_url(
            "DISPATCH_PUBLIC_URL",
            &public_url_raw,
            HttpUrlOptions {
                allow_query: false,
                require_https_non_loopback: false,
                preserve_exact: false,
            },
        )?;

        let web_origin_raw = reader.get_or("DISPATCH_WEB_ORIGIN", DEFAULT_WEB_ORIGINS)?;
        let web_origins = parse_origins("DISPATCH_WEB_ORIGIN", &web_origin_raw)?;
        let trusted_proxy_ips = match reader.get_non_empty("DISPATCH_TRUSTED_PROXY_IPS")? {
            Some(raw) => parse_trusted_proxy_ips("DISPATCH_TRUSTED_PROXY_IPS", &raw)?,
            None => Vec::new(),
        };
        let database_url = reader.get_non_empty("DATABASE_URL")?;

        // OIDC issuer and redirect URIs participate in exact string matching with the IdP,
        // so validate syntax strictly while preserving the configured string verbatim.
        let issuer_url = match reader.get_non_empty("OIDC_ISSUER_URL")? {
            Some(raw) => Some(validate_http_url(
                "OIDC_ISSUER_URL",
                &raw,
                HttpUrlOptions {
                    allow_query: false,
                    require_https_non_loopback: true,
                    preserve_exact: true,
                },
            )?),
            None => None,
        };
        let redirect_uri_raw = reader.get_or(
            "OIDC_REDIRECT_URI",
            "http://localhost:5173/api/v1/auth/callback",
        )?;
        let redirect_uri = validate_http_url(
            "OIDC_REDIRECT_URI",
            &redirect_uri_raw,
            HttpUrlOptions {
                allow_query: true,
                require_https_non_loopback: true,
                preserve_exact: true,
            },
        )?;

        let desktop_redirect_uri_raw =
            reader.get_or("OIDC_DESKTOP_REDIRECT_URI", "dispatch://auth/callback")?;
        let desktop_redirect_uri =
            validate_desktop_redirect_uri("OIDC_DESKTOP_REDIRECT_URI", &desktop_redirect_uri_raw)?;

        let oidc = OidcConfig {
            issuer_url,
            client_id: reader.get_non_empty("OIDC_CLIENT_ID")?,
            redirect_uri,
            desktop_redirect_uri,
            scopes: reader
                .get_or("OIDC_SCOPES", "openid profile email")?
                .split_whitespace()
                .map(str::to_string)
                .collect(),
            allowed_subject: reader.get_non_empty("OIDC_ALLOWED_SUBJECT")?,
        };

        let object_store = ObjectStoreConfig::from_reader(&mut reader)?;

        let default_exec = ExecutionGuardrails::default();
        let execution_guardrails = ExecutionGuardrails::new(
            reader.parse_i64(
                "DISPATCH_STALL_TIMEOUT_SECS",
                default_exec.stall_timeout_secs(),
            )?,
            reader.parse_i64(
                "DISPATCH_SOFT_CHECKPOINT_SECS",
                default_exec.soft_checkpoint_secs(),
            )?,
            reader.parse_i64(
                "DISPATCH_HARD_CEILING_SECS",
                default_exec.hard_ceiling_secs(),
            )?,
        )?;

        for (legacy_key, replacement_key) in [
            (
                "DISPATCH_GOAL_MAX_ACTIVE_SECS",
                "DISPATCH_PROJECT_MAX_ACTIVE_SECS",
            ),
            (
                "DISPATCH_GOAL_MAX_ATTEMPTS",
                "DISPATCH_PROJECT_MAX_ATTEMPTS",
            ),
            (
                "DISPATCH_GOAL_MAX_REVIEW_ROUNDS",
                "DISPATCH_PROJECT_MAX_REVIEW_ROUNDS",
            ),
        ] {
            if reader.get_non_empty(legacy_key)?.is_some() {
                return Err(ConfigError::InvalidValue {
                    key: legacy_key,
                    value: format!("legacy variable removed; rename to {replacement_key}"),
                });
            }
        }

        let default_project = ProjectGuardrails::default();
        let project_guardrails = ProjectGuardrails::new(
            reader.parse_i64(
                "DISPATCH_PROJECT_MAX_ACTIVE_SECS",
                default_project.max_active_secs(),
            )?,
            reader.parse_i32(
                "DISPATCH_PROJECT_MAX_ATTEMPTS",
                default_project.max_attempts(),
            )?,
            reader.parse_i32(
                "DISPATCH_PROJECT_MAX_REVIEW_ROUNDS",
                default_project.max_review_rounds(),
            )?,
        )?;

        Ok(Self {
            bind_addr,
            public_url,
            web_origins,
            trusted_proxy_ips,
            database_url,
            oidc,
            object_store,
            execution_guardrails,
            project_guardrails,
        })
    }
}
