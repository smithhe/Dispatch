use std::collections::HashMap;
use std::ffi::OsString;
use std::fmt;
use std::net::{Ipv6Addr, SocketAddr};

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::guardrails::{ExecutionGuardrails, GoalGuardrails, GuardrailError};

const DEFAULT_WEB_ORIGINS: &str = "http://localhost:5173,http://tauri.localhost,tauri://localhost";

const KNOWN_ENV_KEYS: &[&str] = &[
    "DISPATCH_BIND_ADDR",
    "DISPATCH_PUBLIC_URL",
    "DISPATCH_WEB_ORIGIN",
    "DATABASE_URL",
    "OIDC_ISSUER_URL",
    "OIDC_CLIENT_ID",
    "OIDC_REDIRECT_URI",
    "OIDC_DESKTOP_REDIRECT_URI",
    "OIDC_SCOPES",
    "OIDC_ALLOWED_SUBJECT",
    "OBJECT_STORE_BACKEND",
    "OBJECT_STORE_ENDPOINT",
    "OBJECT_STORE_REGION",
    "OBJECT_STORE_BUCKET",
    "OBJECT_STORE_PREFIX",
    "OBJECT_STORE_ACCESS_KEY_ID",
    "OBJECT_STORE_SECRET_ACCESS_KEY",
    "OBJECT_STORE_LOCAL_DIR",
    "OBJECT_STORE_LOG_RETENTION_DAYS",
    "DISPATCH_STALL_TIMEOUT_SECS",
    "DISPATCH_SOFT_CHECKPOINT_SECS",
    "DISPATCH_HARD_CEILING_SECS",
    "DISPATCH_GOAL_MAX_ACTIVE_SECS",
    "DISPATCH_GOAL_MAX_ATTEMPTS",
    "DISPATCH_GOAL_MAX_REVIEW_ROUNDS",
];

/// Supported artifact storage backends compatible with the Rust `object_store` crate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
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

/// Top-level Dispatch server configuration loaded from environment variables.
#[derive(Clone, PartialEq, Eq)]
pub struct ServerConfig {
    pub bind_addr: SocketAddr,
    pub public_url: String,
    pub web_origins: Vec<String>,
    pub database_url: Option<String>,
    pub oidc: OidcConfig,
    pub object_store: ObjectStoreConfig,
    pub execution_guardrails: ExecutionGuardrails,
    pub goal_guardrails: GoalGuardrails,
}

impl fmt::Debug for ServerConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerConfig")
            .field("bind_addr", &self.bind_addr)
            .field("public_url", &self.public_url)
            .field("web_origins", &self.web_origins)
            .field(
                "database_url",
                &self.database_url.as_ref().map(|_| "[REDACTED]"),
            )
            .field("oidc", &self.oidc)
            .field("object_store", &self.object_store)
            .field("execution_guardrails", &self.execution_guardrails)
            .field("goal_guardrails", &self.goal_guardrails)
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

impl ServerConfig {
    /// Loads server configuration from known process environment variables without
    /// panicking on unrelated non-UTF-8 inherited variables.
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_os_lookup(|key| std::env::var_os(key))
    }

    /// Loads server configuration using a raw `OsString` lookup callback.
    pub fn from_os_lookup<F>(mut lookup: F) -> Result<Self, ConfigError>
    where
        F: FnMut(&str) -> Option<OsString>,
    {
        let mut env = HashMap::new();
        for &key in KNOWN_ENV_KEYS {
            if let Some(raw) = lookup(key) {
                let value = raw.into_string().map_err(|_| ConfigError::InvalidValue {
                    key,
                    value: "<non-utf8>".to_string(),
                })?;
                env.insert(key.to_string(), value);
            }
        }
        Self::from_map(&env)
    }

    /// Loads server configuration from a key-value map (deterministic for tests).
    pub fn from_map(env: &HashMap<String, String>) -> Result<Self, ConfigError> {
        let bind_raw = get_or(env, "DISPATCH_BIND_ADDR", "127.0.0.1:8080");
        let bind_addr = bind_raw
            .parse::<SocketAddr>()
            .map_err(|_| ConfigError::InvalidValue {
                key: "DISPATCH_BIND_ADDR",
                value: bind_raw,
            })?;

        let public_url = get_or(env, "DISPATCH_PUBLIC_URL", "http://localhost:8080");
        let web_origin_raw = get_or(env, "DISPATCH_WEB_ORIGIN", DEFAULT_WEB_ORIGINS);
        let web_origins = parse_origins("DISPATCH_WEB_ORIGIN", &web_origin_raw)?;
        let database_url = get_non_empty(env, "DATABASE_URL");

        let oidc = OidcConfig {
            issuer_url: get_non_empty(env, "OIDC_ISSUER_URL"),
            client_id: get_non_empty(env, "OIDC_CLIENT_ID"),
            redirect_uri: get_or(
                env,
                "OIDC_REDIRECT_URI",
                "http://localhost:5173/auth/callback",
            ),
            desktop_redirect_uri: get_or(
                env,
                "OIDC_DESKTOP_REDIRECT_URI",
                "dispatch://auth/callback",
            ),
            scopes: get_or(env, "OIDC_SCOPES", "openid profile email")
                .split_whitespace()
                .map(str::to_string)
                .collect(),
            allowed_subject: get_non_empty(env, "OIDC_ALLOWED_SUBJECT"),
        };

        let backend_raw = get_or(env, "OBJECT_STORE_BACKEND", "memory");
        let backend = ObjectStoreBackend::parse(&backend_raw)?;
        let log_retention_days = parse_u32(env, "OBJECT_STORE_LOG_RETENTION_DAYS", 90)?;

        let object_store = ObjectStoreConfig {
            backend,
            endpoint: get_non_empty(env, "OBJECT_STORE_ENDPOINT"),
            region: get_non_empty(env, "OBJECT_STORE_REGION"),
            bucket: get_non_empty(env, "OBJECT_STORE_BUCKET"),
            prefix: get_or(env, "OBJECT_STORE_PREFIX", "artifacts/"),
            access_key_id: get_non_empty(env, "OBJECT_STORE_ACCESS_KEY_ID"),
            secret_access_key: get_non_empty(env, "OBJECT_STORE_SECRET_ACCESS_KEY"),
            local_dir: get_non_empty(env, "OBJECT_STORE_LOCAL_DIR"),
            log_retention_days,
        };

        let default_exec = ExecutionGuardrails::default();
        let execution_guardrails = ExecutionGuardrails {
            stall_timeout_secs: parse_u64(
                env,
                "DISPATCH_STALL_TIMEOUT_SECS",
                default_exec.stall_timeout_secs,
            )?,
            soft_checkpoint_secs: parse_u64(
                env,
                "DISPATCH_SOFT_CHECKPOINT_SECS",
                default_exec.soft_checkpoint_secs,
            )?,
            hard_ceiling_secs: parse_u64(
                env,
                "DISPATCH_HARD_CEILING_SECS",
                default_exec.hard_ceiling_secs,
            )?,
        };
        execution_guardrails.validate()?;

        let default_goal = GoalGuardrails::default();
        let goal_guardrails = GoalGuardrails {
            max_active_secs: parse_u64(
                env,
                "DISPATCH_GOAL_MAX_ACTIVE_SECS",
                default_goal.max_active_secs,
            )?,
            max_attempts: parse_u32(env, "DISPATCH_GOAL_MAX_ATTEMPTS", default_goal.max_attempts)?,
            max_review_rounds: parse_u32(
                env,
                "DISPATCH_GOAL_MAX_REVIEW_ROUNDS",
                default_goal.max_review_rounds,
            )?,
        };
        goal_guardrails.validate()?;

        Ok(Self {
            bind_addr,
            public_url,
            web_origins,
            database_url,
            oidc,
            object_store,
            execution_guardrails,
            goal_guardrails,
        })
    }
}

/// Validates and canonicalizes a comma-separated list of strict origins
/// (`http://`, `https://`, or `tauri://`), normalizing scheme/host casing and
/// stripping default ports (`:80` for `http`, `:443` for `https`).
pub fn parse_origins(key: &'static str, raw: &str) -> Result<Vec<String>, ConfigError> {
    let mut origins = Vec::new();
    for entry in raw.split(',') {
        let trimmed = entry.trim();
        let canonical =
            canonicalize_strict_origin(trimmed).ok_or_else(|| ConfigError::InvalidValue {
                key,
                value: raw.to_string(),
            })?;
        if !origins.contains(&canonical) {
            origins.push(canonical);
        }
    }
    if origins.is_empty() {
        return Err(ConfigError::InvalidValue {
            key,
            value: raw.to_string(),
        });
    }
    Ok(origins)
}

/// Validates and canonicalizes a strict `<scheme>://<host>[:<port>]` origin without
/// wildcards, control characters, paths, trailing slashes, userinfo, queries, or fragments.
pub fn canonicalize_strict_origin(origin: &str) -> Option<String> {
    if origin.is_empty()
        || origin.contains('*')
        || !origin
            .bytes()
            .all(|byte| byte.is_ascii_graphic() && byte != b' ')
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
        || authority.contains('/')
        || authority.contains('?')
        || authority.contains('#')
        || authority.contains('@')
    {
        return None;
    }

    let (canonical_host, port_opt) = if let Some(rest) = authority.strip_prefix('[') {
        let (ipv6_raw, after_bracket) = rest.split_once(']')?;
        let addr = ipv6_raw.parse::<Ipv6Addr>().ok()?;
        let port_opt = if after_bracket.is_empty() {
            None
        } else {
            Some(after_bracket.strip_prefix(':')?)
        };
        (format!("[{addr}]"), port_opt)
    } else {
        let (host_raw, port_opt) = if let Some((host, port)) = authority.rsplit_once(':') {
            if host.contains(':') {
                return None;
            }
            (host, Some(port))
        } else {
            (authority, None)
        };

        if !is_valid_host(host_raw) {
            return None;
        }
        (host_raw.to_ascii_lowercase(), port_opt)
    };

    let parsed_port = match port_opt {
        None => None,
        Some(port_str) => {
            if port_str.is_empty() || !port_str.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            let port = port_str.parse::<u16>().ok().filter(|&p| p > 0)?;
            let is_default = (scheme == "http" && port == 80) || (scheme == "https" && port == 443);
            if is_default { None } else { Some(port) }
        }
    };

    Some(match parsed_port {
        Some(port) => format!("{scheme}://{canonical_host}:{port}"),
        None => format!("{scheme}://{canonical_host}"),
    })
}

/// Returns true when `origin` is a valid strict origin.
pub fn is_strict_origin(origin: &str) -> bool {
    canonicalize_strict_origin(origin).is_some()
}

fn is_valid_host(host: &str) -> bool {
    if host.is_empty() || host.starts_with('.') || host.ends_with('.') {
        return false;
    }
    host.split('.').all(|label| {
        !label.is_empty()
            && !label.starts_with('-')
            && !label.ends_with('-')
            && label
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    })
}

fn get_non_empty(env: &HashMap<String, String>, key: &str) -> Option<String> {
    env.get(key)
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

fn get_or(env: &HashMap<String, String>, key: &str, default: &str) -> String {
    get_non_empty(env, key).unwrap_or_else(|| default.to_string())
}

fn parse_u64(
    env: &HashMap<String, String>,
    key: &'static str,
    default: u64,
) -> Result<u64, ConfigError> {
    match get_non_empty(env, key) {
        Some(raw) => raw
            .parse::<u64>()
            .map_err(|_| ConfigError::InvalidValue { key, value: raw }),
        None => Ok(default),
    }
}

fn parse_u32(
    env: &HashMap<String, String>,
    key: &'static str,
    default: u32,
) -> Result<u32, ConfigError> {
    match get_non_empty(env, key) {
        Some(raw) => raw
            .parse::<u32>()
            .map_err(|_| ConfigError::InvalidValue { key, value: raw }),
        None => Ok(default),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_parse_from_empty_env() {
        let cfg = ServerConfig::from_map(&HashMap::new()).expect("default config");
        assert_eq!(cfg.bind_addr, "127.0.0.1:8080".parse().unwrap());
        assert_eq!(
            cfg.web_origins,
            vec![
                "http://localhost:5173".to_string(),
                "http://tauri.localhost".to_string(),
                "tauri://localhost".to_string(),
            ]
        );
        assert_eq!(cfg.object_store.backend, ObjectStoreBackend::Memory);
        assert_eq!(cfg.object_store.log_retention_days, 90);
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
        env.insert("OBJECT_STORE_BUCKET".into(), "dispatch-artifacts".into());
        env.insert(
            "OIDC_ISSUER_URL".into(),
            "https://id.example.internal".into(),
        );
        env.insert("OIDC_CLIENT_ID".into(), "dispatch-web".into());

        let cfg = ServerConfig::from_map(&env).expect("parse s3 + oidc");
        assert_eq!(cfg.object_store.backend, ObjectStoreBackend::S3);
        assert_eq!(
            cfg.object_store.bucket.as_deref(),
            Some("dispatch-artifacts")
        );
        assert_eq!(
            cfg.oidc.issuer_url.as_deref(),
            Some("https://id.example.internal")
        );
    }

    #[test]
    fn canonicalizes_origin_case_default_ports_and_ipv6() {
        let mut env = HashMap::new();
        env.insert(
            "DISPATCH_WEB_ORIGIN".into(),
            "HTTPS://Example.COM:443, http://LOCALHOST:80, http://[0:0:0:0:0:0:0:1]:5173".into(),
        );
        let cfg = ServerConfig::from_map(&env).expect("canonicalized origins");
        assert_eq!(
            cfg.web_origins,
            vec![
                "https://example.com".to_string(),
                "http://localhost".to_string(),
                "http://[::1]:5173".to_string(),
            ]
        );
    }

    #[test]
    fn rejects_malformed_or_wildcard_web_origins() {
        for bad in [
            "*",
            "http://localhost:5173/",
            "http://localhost:5173/app",
            "https://example.com?foo=bar",
            "ftp://example.com",
            "http://user:pass@localhost:5173",
            "http://localhost:5173\r\nX-Injected: 1",
            "http://localhost:0",
            "http://localhost:5173,",
            "http://[abcd]",
            "http://bad..host",
        ] {
            let mut env = HashMap::new();
            env.insert("DISPATCH_WEB_ORIGIN".into(), bad.into());
            let err = ServerConfig::from_map(&env).expect_err(bad);
            assert!(matches!(
                err,
                ConfigError::InvalidValue {
                    key: "DISPATCH_WEB_ORIGIN",
                    ..
                }
            ));
        }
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
}
