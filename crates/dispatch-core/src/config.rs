use std::collections::HashMap;
use std::net::SocketAddr;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::guardrails::{ExecutionGuardrails, GoalGuardrails, GuardrailError};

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
#[derive(Debug, Clone, PartialEq, Eq)]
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
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerConfig {
    pub bind_addr: SocketAddr,
    pub public_url: String,
    pub web_origin: String,
    pub database_url: Option<String>,
    pub oidc: OidcConfig,
    pub object_store: ObjectStoreConfig,
    pub execution_guardrails: ExecutionGuardrails,
    pub goal_guardrails: GoalGuardrails,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ConfigError {
    #[error("invalid value for {key}: {value}")]
    InvalidValue { key: &'static str, value: String },
    #[error(transparent)]
    Guardrails(#[from] GuardrailError),
}

impl ServerConfig {
    /// Loads server configuration from process environment variables.
    pub fn from_env() -> Result<Self, ConfigError> {
        let env: HashMap<String, String> = std::env::vars().collect();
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
        let web_origin = get_or(env, "DISPATCH_WEB_ORIGIN", "http://localhost:5173");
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
            web_origin,
            database_url,
            oidc,
            object_store,
            execution_guardrails,
            goal_guardrails,
        })
    }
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
}
