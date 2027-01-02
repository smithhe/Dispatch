use std::collections::HashMap;
use std::ffi::OsString;
use std::fmt;
use std::net::{IpAddr, SocketAddr};

use serde::{Deserialize, Serialize};
use thiserror::Error;
use url::{Host, Url};
use utoipa::ToSchema;

use crate::guardrails::{ExecutionGuardrails, GuardrailError, ProjectGuardrails};

const DEFAULT_WEB_ORIGINS: &str = "http://localhost:5173,http://tauri.localhost,tauri://localhost";
const DEFAULT_OBJECT_STORE_PREFIX: &str = "artifacts";
const DEFAULT_OBJECT_STORE_LOCAL_DIR: &str = "./.data/artifacts";
const MAX_OBJECT_STORE_PREFIX_LEN: usize = 256;
/// Maximum allowed verbose-log retention window in days (100 years).
pub const MAX_OBJECT_STORE_LOG_RETENTION_DAYS: u32 = 36_500;
/// Maximum allowed length for any individual `/`-separated object-store key or prefix segment.
pub const MAX_OBJECT_STORE_KEY_SEGMENT_LEN: usize = 128;

/// Supported artifact storage backends compatible with the Rust `object_store` crate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum ObjectStoreBackend {
    Memory,
    Local,
    S3,
}

impl ObjectStoreBackend {
    pub fn parse(value: &str) -> Result<Self, ConfigError> {
        match value.trim().to_ascii_lowercase().as_str() {
            "memory" => Ok(Self::Memory),
            "local" => Ok(Self::Local),
            "s3" | "b2" => Ok(Self::S3),
            other => Err(ConfigError::InvalidValue {
                key: "OBJECT_STORE_BACKEND",
                value: other.to_string(),
            }),
        }
    }
}

/// Configuration for private artifact storage (Backblaze B2 S3-compatible API or local/in-memory dev).
#[derive(Clone, PartialEq, Eq)]
pub struct ObjectStoreConfig {
    pub backend: ObjectStoreBackend,
    pub endpoint: Option<String>,
    pub region: Option<String>,
    pub bucket: Option<String>,
    pub prefix: String,
    pub access_key_id: Option<String>,
    pub secret_access_key: Option<String>,
    pub local_dir: Option<String>,
    pub log_retention_days: u32,
}

impl fmt::Debug for ObjectStoreConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ObjectStoreConfig")
            .field("backend", &self.backend)
            .field("endpoint", &self.endpoint)
            .field("region", &self.region)
            .field("bucket", &self.bucket)
            .field("prefix", &self.prefix)
            .field(
                "access_key_id",
                &self.access_key_id.as_ref().map(|_| "[REDACTED]"),
            )
            .field(
                "secret_access_key",
                &self.secret_access_key.as_ref().map(|_| "[REDACTED]"),
            )
            .field("local_dir", &self.local_dir)
            .field("log_retention_days", &self.log_retention_days)
            .finish()
    }
}

impl ObjectStoreConfig {
    /// Loads object-store configuration directly from process environment variables.
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_os_lookup(|key| std::env::var_os(key))
    }

    /// Loads object-store configuration using a raw `OsString` lookup callback.
    pub fn from_os_lookup<F>(mut lookup: F) -> Result<Self, ConfigError>
    where
        F: FnMut(&str) -> Option<OsString>,
    {
        let mut reader = EnvReader {
            lookup: |key: &'static str| match lookup(key) {
                Some(raw) => raw
                    .into_string()
                    .map(Some)
                    .map_err(|_| ConfigError::InvalidValue {
                        key,
                        value: "<non-utf8>".to_string(),
                    }),
                None => Ok(None),
            },
        };
        Self::from_reader(&mut reader)
    }

    /// Loads object-store configuration from a key-value map (deterministic for tests).
    pub fn from_map(env: &HashMap<String, String>) -> Result<Self, ConfigError> {
        let mut reader = EnvReader {
            lookup: |key: &'static str| Ok(env.get(key).cloned()),
        };
        Self::from_reader(&mut reader)
    }

    fn from_reader<F>(reader: &mut EnvReader<F>) -> Result<Self, ConfigError>
    where
        F: FnMut(&'static str) -> Result<Option<String>, ConfigError>,
    {
        let backend_raw = reader.get_or("OBJECT_STORE_BACKEND", "memory")?;
        let backend = ObjectStoreBackend::parse(&backend_raw)?;

        let log_retention_days = reader.parse_u32("OBJECT_STORE_LOG_RETENTION_DAYS", 90)?;
        if log_retention_days == 0 || log_retention_days > MAX_OBJECT_STORE_LOG_RETENTION_DAYS {
            return Err(ConfigError::InvalidValue {
                key: "OBJECT_STORE_LOG_RETENTION_DAYS",
                value: log_retention_days.to_string(),
            });
        }

        let endpoint = match reader.get_non_empty("OBJECT_STORE_ENDPOINT")? {
            Some(raw) => Some(validate_http_url(
                "OBJECT_STORE_ENDPOINT",
                &raw,
                HttpUrlOptions {
                    allow_query: false,
                    require_https_non_loopback: true,
                    preserve_exact: false,
                },
            )?),
            None => None,
        };

        let prefix = match (reader.lookup)("OBJECT_STORE_PREFIX")? {
            Some(raw) => {
                if raw.chars().any(char::is_control) {
                    return Err(ConfigError::InvalidValue {
                        key: "OBJECT_STORE_PREFIX",
                        value: "<invalid prefix>".to_string(),
                    });
                }
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    DEFAULT_OBJECT_STORE_PREFIX.to_string()
                } else {
                    validate_and_normalize_object_store_prefix("OBJECT_STORE_PREFIX", trimmed)?
                }
            }
            None => DEFAULT_OBJECT_STORE_PREFIX.to_string(),
        };

        let local_dir = match (reader.lookup)("OBJECT_STORE_LOCAL_DIR")? {
            Some(raw) => {
                if raw.chars().any(char::is_control) {
                    return Err(ConfigError::InvalidValue {
                        key: "OBJECT_STORE_LOCAL_DIR",
                        value: "<invalid path>".to_string(),
                    });
                }
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    if backend == ObjectStoreBackend::Local {
                        return Err(ConfigError::InvalidValue {
                            key: "OBJECT_STORE_LOCAL_DIR",
                            value: "<empty path>".to_string(),
                        });
                    }
                    None
                } else {
                    Some(trimmed.to_string())
                }
            }
            None if backend == ObjectStoreBackend::Local => {
                Some(DEFAULT_OBJECT_STORE_LOCAL_DIR.to_string())
            }
            None => None,
        };

        let region = read_optional_no_control(reader, "OBJECT_STORE_REGION", false)?;
        let bucket = read_optional_no_control(reader, "OBJECT_STORE_BUCKET", false)?;
        let access_key_id = read_optional_no_control(reader, "OBJECT_STORE_ACCESS_KEY_ID", true)?;
        let secret_access_key =
            read_optional_no_control(reader, "OBJECT_STORE_SECRET_ACCESS_KEY", true)?;

        let config = Self {
            backend,
            endpoint,
            region,
            bucket,
            prefix,
            access_key_id,
            secret_access_key,
            local_dir,
            log_retention_days,
        };
        config.validate()?;
        Ok(config)
    }

    /// Validates all backend-specific invariants so callers cannot bypass config checks by
    /// constructing or mutating [`ObjectStoreConfig`] directly.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.log_retention_days == 0
            || self.log_retention_days > MAX_OBJECT_STORE_LOG_RETENTION_DAYS
        {
            return Err(ConfigError::InvalidValue {
                key: "OBJECT_STORE_LOG_RETENTION_DAYS",
                value: self.log_retention_days.to_string(),
            });
        }

        let _ = validate_and_normalize_object_store_prefix("OBJECT_STORE_PREFIX", &self.prefix)?;

        if let Some(endpoint) = self.endpoint.as_deref() {
            let _ = validate_http_url(
                "OBJECT_STORE_ENDPOINT",
                endpoint,
                HttpUrlOptions {
                    allow_query: false,
                    require_https_non_loopback: true,
                    preserve_exact: false,
                },
            )?;
        }

        if let Some(local_dir) = self.local_dir.as_deref()
            && (local_dir.trim().is_empty() || local_dir.chars().any(char::is_control))
        {
            return Err(ConfigError::InvalidValue {
                key: "OBJECT_STORE_LOCAL_DIR",
                value: "<invalid path>".to_string(),
            });
        }

        if let Some(region) = self.region.as_deref() {
            validate_object_store_region("OBJECT_STORE_REGION", region)?;
        }

        if let Some(bucket) = self.bucket.as_deref() {
            validate_object_store_bucket("OBJECT_STORE_BUCKET", bucket)?;
        }

        if let Some(access_key_id) = self.access_key_id.as_deref()
            && (access_key_id.trim().is_empty() || access_key_id.chars().any(char::is_control))
        {
            return Err(ConfigError::InvalidValue {
                key: "OBJECT_STORE_ACCESS_KEY_ID",
                value: "<redacted>".to_string(),
            });
        }

        if let Some(secret_access_key) = self.secret_access_key.as_deref()
            && (secret_access_key.trim().is_empty()
                || secret_access_key.chars().any(char::is_control))
        {
            return Err(ConfigError::InvalidValue {
                key: "OBJECT_STORE_SECRET_ACCESS_KEY",
                value: "<redacted>".to_string(),
            });
        }

        match self.backend {
            ObjectStoreBackend::Memory => {}
            ObjectStoreBackend::Local => {
                if self
                    .local_dir
                    .as_deref()
                    .map(str::trim)
                    .is_none_or(str::is_empty)
                {
                    return Err(ConfigError::InvalidValue {
                        key: "OBJECT_STORE_LOCAL_DIR",
                        value: "<missing>".to_string(),
                    });
                }
            }
            ObjectStoreBackend::S3 => {
                if self.endpoint.is_none() {
                    return Err(ConfigError::InvalidValue {
                        key: "OBJECT_STORE_ENDPOINT",
                        value: "<missing>".to_string(),
                    });
                }
                if self.region.is_none() {
                    return Err(ConfigError::InvalidValue {
                        key: "OBJECT_STORE_REGION",
                        value: "<missing>".to_string(),
                    });
                }
                if self.bucket.is_none() {
                    return Err(ConfigError::InvalidValue {
                        key: "OBJECT_STORE_BUCKET",
                        value: "<missing>".to_string(),
                    });
                }
                if self.access_key_id.is_none() {
                    return Err(ConfigError::InvalidValue {
                        key: "OBJECT_STORE_ACCESS_KEY_ID",
                        value: "<missing>".to_string(),
                    });
                }
                if self.secret_access_key.is_none() {
                    return Err(ConfigError::InvalidValue {
                        key: "OBJECT_STORE_SECRET_ACCESS_KEY",
                        value: "<missing>".to_string(),
                    });
                }
            }
        }

        Ok(())
    }

    /// Returns the validated, normalized prefix without any leading or trailing slash.
    pub fn normalized_prefix(&self) -> Result<String, ConfigError> {
        validate_and_normalize_object_store_prefix("OBJECT_STORE_PREFIX", &self.prefix)
    }

    /// Returns true when the configured endpoint is a valid loopback `http://` URL.
    pub fn is_loopback_http_endpoint(&self) -> bool {
        let Some(endpoint) = self.endpoint.as_deref() else {
            return false;
        };
        Url::parse(endpoint)
            .ok()
            .is_some_and(|parsed| parsed.scheme() == "http" && is_loopback_host(&parsed))
    }
}

/// Configuration for standard OIDC + PKCE owner authentication (e.g. Pocket ID).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OidcConfig {
    pub issuer_url: Option<String>,
    pub client_id: Option<String>,
    pub redirect_uri: String,
    pub desktop_redirect_uri: String,
    pub scopes: Vec<String>,
    pub allowed_subject: Option<String>,
}

impl OidcConfig {
    /// Returns true only when OIDC is fully configured for fail-closed single-owner login
    /// (`OIDC_ISSUER_URL`, `OIDC_CLIENT_ID`, and `OIDC_ALLOWED_SUBJECT` are all non-empty).
    pub fn is_configured(&self) -> bool {
        let non_empty =
            |v: &Option<String>| v.as_deref().map(str::trim).is_some_and(|s| !s.is_empty());
        non_empty(&self.issuer_url)
            && non_empty(&self.client_id)
            && non_empty(&self.allowed_subject)
    }
}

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

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ConfigError {
    #[error("invalid value for {key}: {value}")]
    InvalidValue { key: &'static str, value: String },
    #[error(transparent)]
    Guardrails(#[from] GuardrailError),
}

struct EnvReader<F> {
    lookup: F,
}

impl<F> EnvReader<F>
where
    F: FnMut(&'static str) -> Result<Option<String>, ConfigError>,
{
    fn get_non_empty(&mut self, key: &'static str) -> Result<Option<String>, ConfigError> {
        Ok((self.lookup)(key)?
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty()))
    }

    fn get_or(&mut self, key: &'static str, default: &str) -> Result<String, ConfigError> {
        Ok(self
            .get_non_empty(key)?
            .unwrap_or_else(|| default.to_string()))
    }

    fn parse_i64(&mut self, key: &'static str, default: i64) -> Result<i64, ConfigError> {
        match self.get_non_empty(key)? {
            Some(raw) => raw
                .parse::<i64>()
                .map_err(|_| ConfigError::InvalidValue { key, value: raw }),
            None => Ok(default),
        }
    }

    fn parse_i32(&mut self, key: &'static str, default: i32) -> Result<i32, ConfigError> {
        match self.get_non_empty(key)? {
            Some(raw) => raw
                .parse::<i32>()
                .map_err(|_| ConfigError::InvalidValue { key, value: raw }),
            None => Ok(default),
        }
    }

    fn parse_u32(&mut self, key: &'static str, default: u32) -> Result<u32, ConfigError> {
        match self.get_non_empty(key)? {
            Some(raw) => raw
                .parse::<u32>()
                .map_err(|_| ConfigError::InvalidValue { key, value: raw }),
            None => Ok(default),
        }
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

/// Normalizes IPv4-mapped IPv6 addresses (`::ffff:a.b.c.d`) into their canonical IPv4 form.
pub fn canonicalize_ip_addr(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(IpAddr::V6(v6), IpAddr::V4),
        v4 => v4,
    }
}

/// Parses and deduplicates a comma-separated list of reverse-proxy IP addresses, normalizing
/// IPv4-mapped IPv6 addresses consistently and failing closed on malformed, unspecified, or
/// multicast entries.
pub fn parse_trusted_proxy_ips(key: &'static str, raw: &str) -> Result<Vec<IpAddr>, ConfigError> {
    let mut ips = Vec::new();
    for entry in raw.split(',') {
        let trimmed = entry.trim();
        if trimmed.is_empty() {
            return Err(ConfigError::InvalidValue {
                key,
                value: "<invalid ip list>".to_string(),
            });
        }
        let parsed = trimmed
            .parse::<IpAddr>()
            .map_err(|_| ConfigError::InvalidValue {
                key,
                value: if trimmed.chars().any(char::is_control) {
                    "<invalid ip>".to_string()
                } else {
                    trimmed.to_string()
                },
            })?;
        let canonical = canonicalize_ip_addr(parsed);
        if canonical.is_unspecified() || canonical.is_multicast() {
            return Err(ConfigError::InvalidValue {
                key,
                value: trimmed.to_string(),
            });
        }
        if !ips.contains(&canonical) {
            ips.push(canonical);
        }
    }
    Ok(ips)
}

/// Validates and canonicalizes a comma-separated list of strict origins
/// (`http://`, `https://`, or `tauri://`), normalizing scheme/host casing,
/// preserving single trailing-dot FQDNs, serializing IPv6 per WHATWG rules
/// (including `[::ffff:7f00:1]`), and stripping default ports (`:80` for `http`,
/// `:443` for `https`).
pub fn parse_origins(key: &'static str, raw: &str) -> Result<Vec<String>, ConfigError> {
    let mut origins = Vec::new();
    for entry in raw.split(',') {
        let trimmed = entry.trim();
        let canonical =
            canonicalize_strict_origin(trimmed).ok_or_else(|| ConfigError::InvalidValue {
                key,
                value: sanitize_url_for_error(raw),
            })?;
        if !origins.contains(&canonical) {
            origins.push(canonical);
        }
    }
    if origins.is_empty() {
        return Err(ConfigError::InvalidValue {
            key,
            value: sanitize_url_for_error(raw),
        });
    }
    Ok(origins)
}

/// Validates and canonicalizes a strict `<scheme>://<host>[:<port>]` origin using
/// the WHATWG-compliant `url` crate, rejecting wildcards, control characters,
/// backslashes, paths, trailing slashes, empty ports, port 0, userinfo, queries,
/// fragments, and invalid IPv4/domain hosts.
pub fn canonicalize_strict_origin(origin: &str) -> Option<String> {
    if origin.is_empty()
        || origin.contains('*')
        || !origin.bytes().all(|byte| byte.is_ascii_graphic())
    {
        return None;
    }

    let (scheme_raw, authority) = origin.split_once("://")?;
    let scheme = match scheme_raw.to_ascii_lowercase().as_str() {
        "http" => "http",
        "https" => "https",
        "tauri" => "tauri",
        _ => return None,
    };

    if authority.is_empty()
        || authority.ends_with(':')
        || authority.contains('/')
        || authority.contains('\\')
        || authority.contains('?')
        || authority.contains('#')
        || authority.contains('@')
        || authority.contains('%')
    {
        return None;
    }

    let (parsed_for_host, explicit_port) = if scheme == "tauri" {
        // Parse with `tauri://` to preserve explicit ports like `:80`/`:443` (not default for
        // `tauri`), and also parse with `http://` to enforce WHATWG special-scheme host
        // normalization and strict IPv4/IPv6 parsing.
        let tauri_url = Url::parse(&format!("tauri://{authority}")).ok()?;
        let http_probe = Url::parse(&format!("http://{authority}")).ok()?;
        if !tauri_url.path().is_empty()
            || !tauri_url.username().is_empty()
            || tauri_url.password().is_some()
            || tauri_url.query().is_some()
            || tauri_url.fragment().is_some()
        {
            return None;
        }
        (http_probe, tauri_url.port())
    } else {
        let parsed = Url::parse(&format!("{scheme}://{authority}")).ok()?;
        if parsed.path() != "/"
            || !parsed.username().is_empty()
            || parsed.password().is_some()
            || parsed.query().is_some()
            || parsed.fragment().is_some()
        {
            return None;
        }
        let port = parsed.port();
        (parsed, port)
    };

    if explicit_port == Some(0) {
        return None;
    }

    validate_url_host(&parsed_for_host)?;
    let canonical_host = parsed_for_host.host_str()?;

    Some(match explicit_port {
        Some(port) => format!("{scheme}://{canonical_host}:{port}"),
        None => format!("{scheme}://{canonical_host}"),
    })
}

/// Returns true when `origin` is a valid strict origin.
pub fn is_strict_origin(origin: &str) -> bool {
    canonicalize_strict_origin(origin).is_some()
}

struct HttpUrlOptions {
    allow_query: bool,
    require_https_non_loopback: bool,
    preserve_exact: bool,
}

fn validate_http_url(
    key: &'static str,
    raw: &str,
    opts: HttpUrlOptions,
) -> Result<String, ConfigError> {
    let invalid = || ConfigError::InvalidValue {
        key,
        value: sanitize_url_for_error(raw),
    };

    if raw.is_empty() || raw.contains('\\') || !raw.bytes().all(|byte| byte.is_ascii_graphic()) {
        return Err(invalid());
    }

    let (scheme_raw, after_scheme) = raw.split_once("://").ok_or_else(invalid)?;
    let scheme_lower = scheme_raw.to_ascii_lowercase();
    if !matches!(scheme_lower.as_str(), "http" | "https") {
        return Err(invalid());
    }

    let authority_end = after_scheme
        .find(['/', '?', '#'])
        .unwrap_or(after_scheme.len());
    let authority = &after_scheme[..authority_end];
    if authority.is_empty()
        || authority.ends_with(':')
        || authority.contains('\\')
        || authority.contains('@')
        || authority.contains('%')
    {
        return Err(invalid());
    }

    let parsed = Url::parse(raw).map_err(|_| invalid())?;
    if !matches!(parsed.scheme(), "http" | "https")
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.fragment().is_some()
        || (!opts.allow_query && parsed.query().is_some())
        || parsed.port() == Some(0)
    {
        return Err(invalid());
    }

    validate_url_host(&parsed).ok_or_else(invalid)?;

    if opts.require_https_non_loopback && parsed.scheme() == "http" && !is_loopback_host(&parsed) {
        return Err(invalid());
    }

    if opts.preserve_exact {
        return Ok(raw.to_string());
    }

    let serialized = parsed.as_str();
    let canonical = if parsed.path() == "/" && parsed.query().is_none() {
        serialized.strip_suffix('/').unwrap_or(serialized)
    } else {
        serialized
    };
    Ok(canonical.to_string())
}

/// Validates a native/desktop OIDC redirect URI per RFC 8252 while preserving the configured
/// string verbatim for exact IdP matching:
/// - Loopback HTTP (`http://127.0.0.1[:port]/...`, `http://localhost[:port]/...`, `http://[::1][:port]/...`)
/// - HTTPS universal links (`https://...`)
/// - Private-use custom schemes with either validated authority (`dispatch://auth/callback`) or
///   RFC 8252 §7.1 single-slash path (`com.example.app:/oauth2redirect`)
fn validate_desktop_redirect_uri(key: &'static str, raw: &str) -> Result<String, ConfigError> {
    let invalid = || ConfigError::InvalidValue {
        key,
        value: sanitize_url_for_error(raw),
    };

    if raw.is_empty() || raw.contains('\\') || !raw.bytes().all(|byte| byte.is_ascii_graphic()) {
        return Err(invalid());
    }

    let (scheme_raw, rest) = raw.split_once(':').ok_or_else(invalid)?;
    let scheme_lower = scheme_raw.to_ascii_lowercase();
    if !is_valid_uri_scheme(&scheme_lower) || is_disallowed_redirect_scheme(&scheme_lower) {
        return Err(invalid());
    }

    if scheme_lower == "http" {
        return validate_http_url(
            key,
            raw,
            HttpUrlOptions {
                allow_query: true,
                require_https_non_loopback: true,
                preserve_exact: true,
            },
        );
    }

    if scheme_lower == "https" {
        return validate_http_url(
            key,
            raw,
            HttpUrlOptions {
                allow_query: true,
                require_https_non_loopback: false,
                preserve_exact: true,
            },
        );
    }

    let parsed = Url::parse(raw).map_err(|_| invalid())?;
    if !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.fragment().is_some()
        || parsed.port() == Some(0)
    {
        return Err(invalid());
    }

    if let Some(after_slashes) = rest.strip_prefix("//") {
        let authority_end = after_slashes
            .find(['/', '?', '#'])
            .unwrap_or(after_slashes.len());
        let authority = &after_slashes[..authority_end];
        if authority.is_empty()
            || authority.ends_with(':')
            || authority.contains('*')
            || authority.contains('\\')
            || authority.contains('@')
            || authority.contains('%')
        {
            return Err(invalid());
        }
        // Validate the custom scheme's authority through the WHATWG special-scheme host parser.
        let http_probe = Url::parse(&format!("http://{authority}")).map_err(|_| invalid())?;
        validate_url_host(&http_probe).ok_or_else(invalid)?;
    } else if let Some(path_and_query) = rest.strip_prefix('/') {
        // RFC 8252 §7.1 single-slash private-use URI (e.g. `com.example.app:/oauth2redirect`).
        let path_end = path_and_query
            .find(['?', '#'])
            .unwrap_or(path_and_query.len());
        let path_part = &path_and_query[..path_end];
        if path_part.is_empty() || path_part.contains('\\') {
            return Err(invalid());
        }
    } else {
        return Err(invalid());
    }

    Ok(raw.to_string())
}

fn is_valid_uri_scheme(scheme: &str) -> bool {
    let mut bytes = scheme.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    first.is_ascii_alphabetic()
        && bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
}

fn is_disallowed_redirect_scheme(scheme: &str) -> bool {
    matches!(
        scheme,
        "javascript"
            | "data"
            | "file"
            | "vbscript"
            | "ftp"
            | "ftps"
            | "ws"
            | "wss"
            | "blob"
            | "about"
            | "ssh"
            | "mailto"
            | "tel"
    )
}

fn is_loopback_host(url: &Url) -> bool {
    match url.host() {
        Some(Host::Domain(domain)) => {
            let trimmed = domain.strip_suffix('.').unwrap_or(domain);
            trimmed.eq_ignore_ascii_case("localhost")
        }
        Some(Host::Ipv4(ip)) => ip.is_loopback(),
        Some(Host::Ipv6(ip)) => ip.is_loopback(),
        None => false,
    }
}

fn sanitize_url_for_error(raw: &str) -> String {
    if raw.contains('@') {
        "<redacted url with userinfo>".to_string()
    } else {
        "<invalid url>".to_string()
    }
}

fn validate_url_host(url: &Url) -> Option<()> {
    match url.host()? {
        Host::Domain(domain) => is_valid_domain_host(domain).then_some(()),
        Host::Ipv4(_) | Host::Ipv6(_) => Some(()),
    }
}

fn is_valid_domain_host(domain: &str) -> bool {
    // Allow at most one trailing DNS root dot (e.g. `dispatch.example.org.`).
    let without_root = domain.strip_suffix('.').unwrap_or(domain);
    if without_root.is_empty() || without_root.starts_with('.') || without_root.ends_with('.') {
        return false;
    }
    without_root.split('.').all(|label| {
        !label.is_empty()
            && !label.starts_with('-')
            && !label.ends_with('-')
            && label
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    })
}

fn read_optional_no_control<F>(
    reader: &mut EnvReader<F>,
    key: &'static str,
    redact_error: bool,
) -> Result<Option<String>, ConfigError>
where
    F: FnMut(&'static str) -> Result<Option<String>, ConfigError>,
{
    match (reader.lookup)(key)? {
        Some(raw) => {
            if raw.chars().any(char::is_control) {
                return Err(ConfigError::InvalidValue {
                    key,
                    value: if redact_error {
                        "<redacted>".to_string()
                    } else {
                        "<invalid value>".to_string()
                    },
                });
            }
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                Ok(None)
            } else {
                Ok(Some(trimmed.to_string()))
            }
        }
        None => Ok(None),
    }
}

fn validate_and_normalize_object_store_prefix(
    key: &'static str,
    raw: &str,
) -> Result<String, ConfigError> {
    let invalid = || ConfigError::InvalidValue {
        key,
        value: "<invalid prefix>".to_string(),
    };

    if raw.is_empty()
        || raw.chars().any(char::is_control)
        || raw.starts_with('/')
        || raw.contains('\\')
        || raw.contains("..")
    {
        return Err(invalid());
    }

    let without_trailing = raw.strip_suffix('/').unwrap_or(raw);
    if without_trailing.is_empty() || without_trailing.len() > MAX_OBJECT_STORE_PREFIX_LEN {
        return Err(invalid());
    }

    for segment in without_trailing.split('/') {
        if segment.is_empty()
            || segment.len() > MAX_OBJECT_STORE_KEY_SEGMENT_LEN
            || segment == "."
            || segment == ".."
            || segment.starts_with('.')
            || segment.ends_with('.')
            || !segment
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        {
            return Err(invalid());
        }
    }

    Ok(without_trailing.to_string())
}

fn validate_object_store_region(key: &'static str, raw: &str) -> Result<(), ConfigError> {
    if raw.is_empty()
        || raw.len() > 64
        || !raw
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(ConfigError::InvalidValue {
            key,
            value: "<invalid region>".to_string(),
        });
    }
    Ok(())
}

fn validate_object_store_bucket(key: &'static str, raw: &str) -> Result<(), ConfigError> {
    if raw.is_empty()
        || raw.len() > 63
        || raw.starts_with('.')
        || raw.ends_with('.')
        || raw.contains("..")
        || !raw
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(ConfigError::InvalidValue {
            key,
            value: "<invalid bucket>".to_string(),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_parse_from_empty_env() {
        let cfg = ServerConfig::from_map(&HashMap::new()).expect("default config");
        assert_eq!(cfg.bind_addr, "127.0.0.1:8080".parse().unwrap());
        assert_eq!(cfg.public_url, "http://localhost:8080");
        assert_eq!(
            cfg.web_origins,
            vec![
                "http://localhost:5173".to_string(),
                "http://tauri.localhost".to_string(),
                "tauri://localhost".to_string(),
            ]
        );
        assert!(cfg.trusted_proxy_ips.is_empty());
        assert_eq!(cfg.object_store.backend, ObjectStoreBackend::Memory);
        assert_eq!(cfg.object_store.log_retention_days, 90);
        assert_eq!(
            cfg.oidc.redirect_uri,
            "http://localhost:5173/api/v1/auth/callback"
        );
        assert_eq!(cfg.oidc.desktop_redirect_uri, "dispatch://auth/callback");
    }

    #[test]
    fn parses_b2_s3_and_oidc_configuration() {
        let mut env = HashMap::new();
        env.insert("OBJECT_STORE_BACKEND".into(), "s3".into());
        env.insert(
            "OBJECT_STORE_ENDPOINT".into(),
            "https://s3.us-west-004.backblazeb2.com".into(),
        );
        env.insert("OBJECT_STORE_REGION".into(), "us-west-004".into());
        env.insert("OBJECT_STORE_BUCKET".into(), "dispatch-artifacts".into());
        env.insert("OBJECT_STORE_ACCESS_KEY_ID".into(), "b2-key-id".into());
        env.insert(
            "OBJECT_STORE_SECRET_ACCESS_KEY".into(),
            "b2-application-key".into(),
        );
        env.insert("OBJECT_STORE_PREFIX".into(), "artifacts/".into());
        env.insert(
            "OIDC_ISSUER_URL".into(),
            "https://id.example.internal".into(),
        );
        env.insert("OIDC_CLIENT_ID".into(), "dispatch-web".into());

        let cfg = ServerConfig::from_map(&env).expect("parse s3 + oidc");
        assert_eq!(cfg.object_store.backend, ObjectStoreBackend::S3);
        assert_eq!(
            cfg.object_store.endpoint.as_deref(),
            Some("https://s3.us-west-004.backblazeb2.com")
        );
        assert_eq!(cfg.object_store.region.as_deref(), Some("us-west-004"));
        assert_eq!(
            cfg.object_store.bucket.as_deref(),
            Some("dispatch-artifacts")
        );
        assert_eq!(cfg.object_store.prefix, "artifacts");
        assert_eq!(
            cfg.oidc.issuer_url.as_deref(),
            Some("https://id.example.internal")
        );
    }

    #[test]
    fn object_store_validation_rejects_zero_retention_non_loopback_http_bad_prefix_and_missing_s3_fields()
     {
        // Zero log retention days must fail closed.
        let mut zero_retention = HashMap::new();
        zero_retention.insert("OBJECT_STORE_LOG_RETENTION_DAYS".into(), "0".into());
        assert!(matches!(
            ServerConfig::from_map(&zero_retention),
            Err(ConfigError::InvalidValue {
                key: "OBJECT_STORE_LOG_RETENTION_DAYS",
                ..
            })
        ));

        // Non-loopback plaintext HTTP endpoint must fail closed, while loopback HTTP is permitted.
        let mut remote_http = HashMap::new();
        remote_http.insert(
            "OBJECT_STORE_ENDPOINT".into(),
            "http://s3.us-west-004.backblazeb2.com".into(),
        );
        assert!(matches!(
            ServerConfig::from_map(&remote_http),
            Err(ConfigError::InvalidValue {
                key: "OBJECT_STORE_ENDPOINT",
                ..
            })
        ));

        let mut loopback_s3 = HashMap::new();
        loopback_s3.insert("OBJECT_STORE_BACKEND".into(), "b2".into());
        loopback_s3.insert(
            "OBJECT_STORE_ENDPOINT".into(),
            "http://127.0.0.1:9000".into(),
        );
        loopback_s3.insert("OBJECT_STORE_REGION".into(), "us-west-004".into());
        loopback_s3.insert("OBJECT_STORE_BUCKET".into(), "local-test".into());
        loopback_s3.insert("OBJECT_STORE_ACCESS_KEY_ID".into(), "test-key".into());
        loopback_s3.insert(
            "OBJECT_STORE_SECRET_ACCESS_KEY".into(),
            "test-secret".into(),
        );
        let parsed = ServerConfig::from_map(&loopback_s3).expect("loopback s3 valid");
        assert_eq!(parsed.object_store.backend, ObjectStoreBackend::S3);
        assert!(parsed.object_store.is_loopback_http_endpoint());

        // Missing any required S3/B2 field fails closed.
        for missing_key in [
            "OBJECT_STORE_ENDPOINT",
            "OBJECT_STORE_REGION",
            "OBJECT_STORE_BUCKET",
            "OBJECT_STORE_ACCESS_KEY_ID",
            "OBJECT_STORE_SECRET_ACCESS_KEY",
        ] {
            let mut env = loopback_s3.clone();
            env.remove(missing_key);
            let err = ServerConfig::from_map(&env).expect_err(missing_key);
            assert!(
                matches!(err, ConfigError::InvalidValue { key, .. } if key == missing_key),
                "expected missing {missing_key} error, got {err:?}"
            );
        }

        // Local backend defaults local_dir when omitted and rejects blank / control-char paths.
        let mut max_retention = HashMap::new();
        max_retention.insert(
            "OBJECT_STORE_LOG_RETENTION_DAYS".into(),
            MAX_OBJECT_STORE_LOG_RETENTION_DAYS.to_string(),
        );
        let max_cfg = ServerConfig::from_map(&max_retention).expect("max retention valid");
        assert_eq!(
            max_cfg.object_store.log_retention_days,
            MAX_OBJECT_STORE_LOG_RETENTION_DAYS
        );

        let mut over_retention = HashMap::new();
        over_retention.insert(
            "OBJECT_STORE_LOG_RETENTION_DAYS".into(),
            (MAX_OBJECT_STORE_LOG_RETENTION_DAYS + 1).to_string(),
        );
        assert_eq!(
            ServerConfig::from_map(&over_retention),
            Err(ConfigError::InvalidValue {
                key: "OBJECT_STORE_LOG_RETENTION_DAYS",
                value: (MAX_OBJECT_STORE_LOG_RETENTION_DAYS + 1).to_string(),
            })
        );
        let mut mutated = max_cfg.object_store;
        mutated.log_retention_days = MAX_OBJECT_STORE_LOG_RETENTION_DAYS + 1;
        assert_eq!(
            mutated.validate(),
            Err(ConfigError::InvalidValue {
                key: "OBJECT_STORE_LOG_RETENTION_DAYS",
                value: (MAX_OBJECT_STORE_LOG_RETENTION_DAYS + 1).to_string(),
            })
        );

        let mut local_default = HashMap::new();
        local_default.insert("OBJECT_STORE_BACKEND".into(), "local".into());
        let cfg = ServerConfig::from_map(&local_default).expect("local default dir");
        assert_eq!(
            cfg.object_store.local_dir.as_deref(),
            Some("./.data/artifacts")
        );

        for bad_dir in [
            "",
            "   ",
            "./artifacts\nnext",
            "./artifacts\0bad",
            "\t./dir",
        ] {
            let mut env = HashMap::new();
            env.insert("OBJECT_STORE_BACKEND".into(), "local".into());
            env.insert("OBJECT_STORE_LOCAL_DIR".into(), bad_dir.into());
            assert!(
                matches!(
                    ServerConfig::from_map(&env),
                    Err(ConfigError::InvalidValue {
                        key: "OBJECT_STORE_LOCAL_DIR",
                        ..
                    })
                ),
                "expected invalid local_dir for {bad_dir:?}"
            );
        }

        // Prefix normalization and traversal/control-char rejection.
        let mut norm_env = HashMap::new();
        norm_env.insert("OBJECT_STORE_PREFIX".into(), "dispatch/prod/".into());
        let cfg = ServerConfig::from_map(&norm_env).expect("valid nested prefix");
        assert_eq!(cfg.object_store.prefix, "dispatch/prod");

        for bad_prefix in [
            "/",
            "/artifacts",
            "../secrets",
            "artifacts/../secrets",
            "..",
            ".",
            "artifacts/./logs",
            "artifacts\\logs",
            "artifacts//logs",
            "artifacts\nlogs",
            "artifacts\0logs",
            "artifacts\tlogs",
            "artifacts logs",
            ".hidden/artifacts",
        ] {
            let mut env = HashMap::new();
            env.insert("OBJECT_STORE_PREFIX".into(), bad_prefix.into());
            assert!(
                matches!(
                    ServerConfig::from_map(&env),
                    Err(ConfigError::InvalidValue {
                        key: "OBJECT_STORE_PREFIX",
                        ..
                    })
                ),
                "expected invalid prefix for {bad_prefix:?}"
            );
        }

        // Single prefix segment exceeding `MAX_OBJECT_STORE_KEY_SEGMENT_LEN` (128) must fail closed
        // at config load time rather than later during key construction.
        let mut long_seg_env = HashMap::new();
        long_seg_env.insert(
            "OBJECT_STORE_PREFIX".into(),
            "a".repeat(MAX_OBJECT_STORE_KEY_SEGMENT_LEN + 1),
        );
        assert!(matches!(
            ServerConfig::from_map(&long_seg_env),
            Err(ConfigError::InvalidValue {
                key: "OBJECT_STORE_PREFIX",
                ..
            })
        ));
    }

    #[test]
    fn canonicalizes_origin_case_default_ports_fqdn_trailing_dot_and_whatwg_ipv6() {
        let mut env = HashMap::new();
        env.insert(
            "DISPATCH_WEB_ORIGIN".into(),
            "HTTPS://Example.COM:443, http://LOCALHOST:80, http://[0:0:0:0:0:0:0:1]:5173, https://Dispatch.Example.Org., http://[::ffff:127.0.0.1]:8080, TAURI://LOCALHOST, tauri://localhost:80".into(),
        );
        let cfg = ServerConfig::from_map(&env).expect("canonicalized origins");
        assert_eq!(
            cfg.web_origins,
            vec![
                "https://example.com".to_string(),
                "http://localhost".to_string(),
                "http://[::1]:5173".to_string(),
                "https://dispatch.example.org.".to_string(),
                "http://[::ffff:7f00:1]:8080".to_string(),
                "tauri://localhost".to_string(),
                "tauri://localhost:80".to_string(),
            ]
        );
    }

    #[test]
    fn rejects_malformed_or_wildcard_web_origins() {
        for bad in [
            "*",
            "http://localhost:5173/",
            "http://localhost:5173/app",
            "http://localhost:5173\\app",
            "https://example.com?foo=bar",
            "https://example.com#frag",
            "ftp://example.com",
            "http://user:pass@localhost:5173",
            "http://localhost:5173\r\nX-Injected: 1",
            "http://localhost:0",
            "http://localhost:",
            "http://localhost:5173,",
            "http://[abcd]",
            "http://bad..host",
            "https://dispatch.example.org..",
            "http://.example.com",
            "http://999.999.999.999",
            "https://999.999.999.999.",
            "tauri://999.999.999.999",
            "http://-bad.example.com",
        ] {
            let mut env = HashMap::new();
            env.insert("DISPATCH_WEB_ORIGIN".into(), bad.into());
            let err = ServerConfig::from_map(&env).expect_err(bad);
            assert!(
                matches!(
                    err,
                    ConfigError::InvalidValue {
                        key: "DISPATCH_WEB_ORIGIN",
                        ..
                    }
                ),
                "unexpected error for {bad}: {err:?}"
            );
        }
    }

    #[test]
    fn validates_public_oidc_and_object_store_urls_and_redacts_error_credentials() {
        for (key, bad) in [
            ("DISPATCH_PUBLIC_URL", "http://999.999.999.999"),
            ("DISPATCH_PUBLIC_URL", "ftp://dispatch.example.org"),
            (
                "DISPATCH_PUBLIC_URL",
                "https://user:pass@dispatch.example.org",
            ),
            ("DISPATCH_PUBLIC_URL", "https://dispatch.example.org?a=1"),
            ("DISPATCH_PUBLIC_URL", "https://dispatch.example.org#frag"),
            ("DISPATCH_PUBLIC_URL", "https://dispatch.example.org:0"),
            ("OIDC_ISSUER_URL", "not-a-url"),
            ("OIDC_ISSUER_URL", "http://id.example.org"),
            ("OIDC_ISSUER_URL", "https://999.999.999.999"),
            ("OIDC_ISSUER_URL", "https://id.example.org?query=1"),
            ("OIDC_ISSUER_URL", "https://id.example.org/oidc\\v1"),
            ("OIDC_REDIRECT_URI", "https://app.example.org/cb#frag"),
            ("OIDC_REDIRECT_URI", "http://app.example.org/cb"),
            ("OIDC_REDIRECT_URI", "ftp://app.example.org/cb"),
            ("OIDC_DESKTOP_REDIRECT_URI", "javascript://alert(1)"),
            ("OIDC_DESKTOP_REDIRECT_URI", "dispatch://auth\\callback"),
            ("OIDC_DESKTOP_REDIRECT_URI", "ws://localhost:8080/cb"),
            ("OIDC_DESKTOP_REDIRECT_URI", "http://remote.example.org/cb"),
            ("OIDC_DESKTOP_REDIRECT_URI", "dispatch://999.999.999.999/cb"),
            ("OIDC_DESKTOP_REDIRECT_URI", "dispatch://bad..host/cb"),
            ("OIDC_DESKTOP_REDIRECT_URI", "dispatch://auth/callback#frag"),
            ("OIDC_DESKTOP_REDIRECT_URI", "not-a-uri"),
            ("OBJECT_STORE_ENDPOINT", "https://999.999.999.999"),
            ("OBJECT_STORE_ENDPOINT", "s3://bucket-only"),
            (
                "OBJECT_STORE_ENDPOINT",
                "https://key:super-secret@s3.example.org",
            ),
        ] {
            let mut env = HashMap::new();
            env.insert(key.into(), bad.into());
            let err = ServerConfig::from_map(&env).expect_err(bad);
            assert!(
                matches!(err, ConfigError::InvalidValue { key: err_key, .. } if err_key == key),
                "expected InvalidValue for {key}={bad}, got {err:?}"
            );
            let rendered = err.to_string();
            assert!(!rendered.contains("super-secret"));
            assert!(!rendered.contains("user:pass"));
        }

        // OIDC URLs preserve exact configured strings (e.g. explicit `:443`, single-slash RFC 8252
        // native callback), while public_url and endpoint canonicalize consistently (stripping bare `/`).
        let mut valid = HashMap::new();
        valid.insert(
            "DISPATCH_PUBLIC_URL".into(),
            "HTTPS://Dispatch.Example.Org.:443/".into(),
        );
        valid.insert(
            "OIDC_ISSUER_URL".into(),
            "https://id.example.org:443/oidc".into(),
        );
        valid.insert(
            "OIDC_REDIRECT_URI".into(),
            "https://dispatch.example.org:443/auth/callback?provider=oidc".into(),
        );
        valid.insert(
            "OIDC_DESKTOP_REDIRECT_URI".into(),
            "com.example.dispatch:/oauth2redirect".into(),
        );
        valid.insert(
            "OBJECT_STORE_ENDPOINT".into(),
            "https://s3.us-west-004.backblazeb2.com./".into(),
        );

        let cfg = ServerConfig::from_map(&valid).expect("valid urls");
        assert_eq!(cfg.public_url, "https://dispatch.example.org.");
        assert_eq!(
            cfg.oidc.issuer_url.as_deref(),
            Some("https://id.example.org:443/oidc")
        );
        assert_eq!(
            cfg.oidc.redirect_uri,
            "https://dispatch.example.org:443/auth/callback?provider=oidc"
        );
        assert_eq!(
            cfg.oidc.desktop_redirect_uri,
            "com.example.dispatch:/oauth2redirect"
        );
        assert_eq!(
            cfg.object_store.endpoint.as_deref(),
            Some("https://s3.us-west-004.backblazeb2.com.")
        );

        // Loopback HTTP is permitted for both local OIDC issuer and RFC 8252 desktop callback.
        let mut loopback = HashMap::new();
        loopback.insert("OIDC_ISSUER_URL".into(), "http://localhost:8081".into());
        loopback.insert(
            "OIDC_DESKTOP_REDIRECT_URI".into(),
            "http://127.0.0.1:41234/auth/callback".into(),
        );
        let cfg = ServerConfig::from_map(&loopback).expect("loopback oidc valid");
        assert_eq!(
            cfg.oidc.issuer_url.as_deref(),
            Some("http://localhost:8081")
        );
        assert_eq!(
            cfg.oidc.desktop_redirect_uri,
            "http://127.0.0.1:41234/auth/callback"
        );
    }

    #[test]
    fn from_os_lookup_and_from_map_share_the_exact_same_key_set() {
        let mut map = HashMap::new();
        map.insert("DISPATCH_BIND_ADDR".into(), "0.0.0.0:9090".into());
        map.insert(
            "DISPATCH_PUBLIC_URL".into(),
            "https://dispatch.example.org".into(),
        );
        map.insert(
            "DISPATCH_TRUSTED_PROXY_IPS".into(),
            "127.0.0.1, ::ffff:10.0.0.2, ::1".into(),
        );
        map.insert("DISPATCH_STALL_TIMEOUT_SECS".into(), "300".into());
        map.insert("DISPATCH_PROJECT_MAX_ATTEMPTS".into(), "20".into());

        let from_map = ServerConfig::from_map(&map).expect("from_map");
        let from_os = ServerConfig::from_os_lookup(|key| map.get(key).map(OsString::from))
            .expect("from_os_lookup");
        assert_eq!(from_map, from_os);
    }

    #[test]
    fn guardrail_env_vars_reject_negative_and_out_of_range_integers() {
        let mut neg = HashMap::new();
        neg.insert("DISPATCH_STALL_TIMEOUT_SECS".into(), "-10".into());
        assert_eq!(
            ServerConfig::from_map(&neg),
            Err(ConfigError::Guardrails(
                GuardrailError::InvalidExecutionOrdering
            ))
        );

        let mut overflow = HashMap::new();
        overflow.insert("DISPATCH_PROJECT_MAX_ATTEMPTS".into(), "2147483648".into());
        assert_eq!(
            ServerConfig::from_map(&overflow),
            Err(ConfigError::InvalidValue {
                key: "DISPATCH_PROJECT_MAX_ATTEMPTS",
                value: "2147483648".to_string(),
            })
        );
    }

    #[test]
    fn legacy_goal_guardrail_env_vars_fail_fast_with_rename_guidance() {
        for (legacy, replacement) in [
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
            let mut env = HashMap::new();
            env.insert(legacy.into(), "5".into());
            let err = ServerConfig::from_map(&env)
                .expect_err("legacy goal guardrail env var must fail fast");
            assert_eq!(
                err,
                ConfigError::InvalidValue {
                    key: legacy,
                    value: format!("legacy variable removed; rename to {replacement}"),
                }
            );
            assert!(err.to_string().contains(replacement));
        }

        // Blank/empty legacy env vars remain ignored (treated as unset).
        let mut blank = HashMap::new();
        blank.insert("DISPATCH_GOAL_MAX_ATTEMPTS".into(), "   ".into());
        assert!(ServerConfig::from_map(&blank).is_ok());
    }

    #[test]
    fn debug_output_redacts_credentials() {
        let mut env = HashMap::new();
        env.insert(
            "DATABASE_URL".into(),
            "postgres://dispatch:db-secret-pw@127.0.0.1:5432/dispatch".into(),
        );
        env.insert("OBJECT_STORE_ACCESS_KEY_ID".into(), "b2-key-id-123".into());
        env.insert(
            "OBJECT_STORE_SECRET_ACCESS_KEY".into(),
            "b2-app-secret-456".into(),
        );

        let cfg = ServerConfig::from_map(&env).expect("valid config");
        let debug = format!("{cfg:?}");
        assert!(!debug.contains("db-secret-pw"));
        assert!(!debug.contains("b2-key-id-123"));
        assert!(!debug.contains("b2-app-secret-456"));
        assert!(debug.contains("[REDACTED]"));
    }

    #[cfg(unix)]
    #[test]
    fn from_os_lookup_handles_non_utf8_without_panicking() {
        use std::os::unix::ffi::OsStringExt;

        let bad_os = OsString::from_vec(vec![0xff, 0xfe]);
        let err = ServerConfig::from_os_lookup(|key| {
            if key == "DISPATCH_PUBLIC_URL" {
                Some(bad_os.clone())
            } else {
                None
            }
        })
        .expect_err("non-utf8 dispatch key should error");

        assert_eq!(
            err,
            ConfigError::InvalidValue {
                key: "DISPATCH_PUBLIC_URL",
                value: "<non-utf8>".to_string(),
            }
        );
    }

    #[test]
    fn rejects_percent_encoded_hosts_across_url_validators() {
        assert_eq!(canonicalize_strict_origin("http://%6cocalhost:8081"), None);
        assert_eq!(canonicalize_strict_origin("https://%65xample.com"), None);

        let mut bad_public = HashMap::new();
        bad_public.insert(
            "DISPATCH_PUBLIC_URL".into(),
            "https://%65xample.com/app".into(),
        );
        assert!(ServerConfig::from_map(&bad_public).is_err());

        let mut bad_http_redirect = HashMap::new();
        bad_http_redirect.insert(
            "OIDC_DESKTOP_REDIRECT_URI".into(),
            "http://%6cocalhost:8081/callback".into(),
        );
        assert!(ServerConfig::from_map(&bad_http_redirect).is_err());

        let mut bad_custom_redirect = HashMap::new();
        bad_custom_redirect.insert(
            "OIDC_DESKTOP_REDIRECT_URI".into(),
            "dispatch://%61uth/callback".into(),
        );
        assert!(ServerConfig::from_map(&bad_custom_redirect).is_err());
    }

    #[test]
    fn parses_and_normalizes_trusted_proxy_ips_and_rejects_malformed_entries() {
        // Blank/whitespace value stays empty (opt-in disabled).
        let mut blank = HashMap::new();
        blank.insert("DISPATCH_TRUSTED_PROXY_IPS".into(), "   ".into());
        let blank_cfg = ServerConfig::from_map(&blank).expect("blank trusted proxies valid");
        assert!(blank_cfg.trusted_proxy_ips.is_empty());

        // Comma-separated IPv4, IPv6, and IPv4-mapped IPv6 entries normalize and deduplicate.
        let mut valid = HashMap::new();
        valid.insert(
            "DISPATCH_TRUSTED_PROXY_IPS".into(),
            " 127.0.0.1 , ::ffff:127.0.0.1 , ::ffff:10.0.0.5 , ::1 , 2001:db8::1 ".into(),
        );
        let cfg = ServerConfig::from_map(&valid).expect("valid trusted proxies");
        assert_eq!(
            cfg.trusted_proxy_ips,
            vec![
                "127.0.0.1".parse::<IpAddr>().unwrap(),
                "10.0.0.5".parse::<IpAddr>().unwrap(),
                "::1".parse::<IpAddr>().unwrap(),
                "2001:db8::1".parse::<IpAddr>().unwrap(),
            ]
        );

        for bad in [
            "127.0.0.1,",
            ",127.0.0.1",
            "127.0.0.1,,10.0.0.1",
            "localhost",
            "10.0.0.0/8",
            "127.0.0.1:8080",
            "[::1]",
            "0.0.0.0",
            "::",
            "::ffff:0.0.0.0",
            "224.0.0.1",
            "ff02::1",
            "127.0.0.1\r\n10.0.0.1",
        ] {
            let mut env = HashMap::new();
            env.insert("DISPATCH_TRUSTED_PROXY_IPS".into(), bad.into());
            let err = ServerConfig::from_map(&env).expect_err(bad);
            assert!(
                matches!(
                    err,
                    ConfigError::InvalidValue {
                        key: "DISPATCH_TRUSTED_PROXY_IPS",
                        ..
                    }
                ),
                "expected InvalidValue for DISPATCH_TRUSTED_PROXY_IPS={bad:?}, got {err:?}"
            );
        }
    }
}
