//! Artifact object-store backend selection, configuration loading, and validation.

use std::collections::HashMap;
use std::ffi::OsString;
use std::fmt;

use serde::{Deserialize, Serialize};
use url::Url;
use utoipa::ToSchema;

use super::env::{EnvReader, read_optional_no_control};
use super::error::ConfigError;
use super::urls::{HttpUrlOptions, is_loopback_host, validate_http_url};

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

    pub(super) fn from_reader<F>(reader: &mut EnvReader<F>) -> Result<Self, ConfigError>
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
