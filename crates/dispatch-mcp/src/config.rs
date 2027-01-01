//! Validated configuration loader for the `dispatch-mcp` stdio bridge.

use std::collections::HashMap;
use std::fmt;
use std::fs::OpenOptions;
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

use thiserror::Error;
use url::{Host, Url};
use zeroize::Zeroizing;

/// Default local development server URL when `DISPATCH_SERVER_URL` is unset.
pub const DEFAULT_SERVER_URL: &str = "http://127.0.0.1:8080";
/// Default outbound HTTP request timeout in seconds.
pub const DEFAULT_REQUEST_TIMEOUT_SECS: u64 = 30;
/// Maximum configurable outbound HTTP request timeout in seconds.
pub const MAX_REQUEST_TIMEOUT_SECS: u64 = 300;
/// Default maximum incoming JSON-RPC stdio frame size (4 MiB).
pub const DEFAULT_MAX_FRAME_BYTES: usize = 4 * 1024 * 1024;
/// Minimum configurable incoming JSON-RPC stdio frame size (1 KiB).
pub const MIN_MAX_FRAME_BYTES: usize = 1024;
/// Maximum configurable incoming JSON-RPC stdio frame size (16 MiB).
pub const MAX_ALLOWED_FRAME_BYTES: usize = 16 * 1024 * 1024;
/// Maximum bytes read from `DISPATCH_WORKER_TOKEN_FILE` (8 KiB).
pub const MAX_TOKEN_FILE_BYTES: usize = 8 * 1024;
/// Maximum allowed worker token length after trimming.
pub const MAX_WORKER_TOKEN_LEN: usize = 4096;

/// Secret-free configuration validation errors.
#[derive(Debug, Error)]
pub enum McpConfigError {
    #[error("DISPATCH_SERVER_URL is invalid: {0}")]
    InvalidServerUrl(&'static str),
    #[error("DISPATCH_WORKER_TOKEN or DISPATCH_WORKER_TOKEN_FILE is required")]
    MissingWorkerToken,
    #[error("specify only one of DISPATCH_WORKER_TOKEN or DISPATCH_WORKER_TOKEN_FILE")]
    AmbiguousWorkerTokenSource,
    #[error("worker token is invalid: {0}")]
    InvalidWorkerToken(&'static str),
    #[error("failed to read DISPATCH_WORKER_TOKEN_FILE: {0}")]
    TokenFileRead(&'static str),
    #[error("{key} is invalid: {reason}")]
    InvalidNumeric {
        key: &'static str,
        reason: &'static str,
    },
}

/// Validated runtime configuration for [`crate::DispatchMcpServer`].
///
/// The bearer token is stored in [`Zeroizing<String>`] and redacted in [`fmt::Debug`].
#[derive(Clone)]
pub struct McpConfig {
    server_url: String,
    worker_token: Zeroizing<String>,
    worker_token_file: Option<PathBuf>,
    request_timeout: Duration,
    max_frame_bytes: usize,
    comms_room_scoped: bool,
}

impl fmt::Debug for McpConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("McpConfig")
            .field("server_url", &self.server_url)
            .field("worker_token", &"[REDACTED]")
            .field("worker_token_file", &self.worker_token_file)
            .field("request_timeout", &self.request_timeout)
            .field("max_frame_bytes", &self.max_frame_bytes)
            .field("comms_room_scoped", &self.comms_room_scoped)
            .finish()
    }
}

impl McpConfig {
    /// Builds and validates configuration directly from explicit values (ideal for tests).
    pub fn new(
        server_url: impl AsRef<str>,
        worker_token: impl Into<String>,
    ) -> Result<Self, McpConfigError> {
        let normalized_url = validate_and_normalize_server_url(server_url.as_ref())?;
        let token = validate_worker_token(Zeroizing::new(worker_token.into()))?;
        Ok(Self {
            server_url: normalized_url,
            worker_token: token,
            worker_token_file: None,
            request_timeout: Duration::from_secs(DEFAULT_REQUEST_TIMEOUT_SECS),
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            comms_room_scoped: false,
        })
    }

    /// Builds and validates configuration backed by a dynamic `DISPATCH_WORKER_TOKEN_FILE` path.
    ///
    /// Reads and validates the initial token at startup and retains `token_file` so
    /// [`crate::DispatchWorkerClient`] reloads the token fresh on every authenticated HTTP call.
    pub fn from_token_file(
        server_url: impl AsRef<str>,
        token_file: impl Into<PathBuf>,
    ) -> Result<Self, McpConfigError> {
        let normalized_url = validate_and_normalize_server_url(server_url.as_ref())?;
        let path = token_file.into();
        if path.to_string_lossy().chars().any(char::is_control) {
            return Err(McpConfigError::TokenFileRead(
                "token file path contains control characters",
            ));
        }
        let token = read_and_validate_token_file(&path)?;
        Ok(Self {
            server_url: normalized_url,
            worker_token: token,
            worker_token_file: Some(path),
            request_timeout: Duration::from_secs(DEFAULT_REQUEST_TIMEOUT_SECS),
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            comms_room_scoped: false,
        })
    }

    pub fn with_comms_room_scoped(mut self, comms_room_scoped: bool) -> Self {
        self.comms_room_scoped = comms_room_scoped;
        self
    }

    pub fn with_request_timeout(mut self, timeout: Duration) -> Result<Self, McpConfigError> {
        let secs = timeout.as_secs();
        if timeout.is_zero() || secs > MAX_REQUEST_TIMEOUT_SECS {
            return Err(McpConfigError::InvalidNumeric {
                key: "DISPATCH_MCP_TIMEOUT_SECS",
                reason: "must be between 1 and 300 seconds",
            });
        }
        self.request_timeout = timeout;
        Ok(self)
    }

    pub fn with_max_frame_bytes(mut self, max_frame_bytes: usize) -> Result<Self, McpConfigError> {
        if !(MIN_MAX_FRAME_BYTES..=MAX_ALLOWED_FRAME_BYTES).contains(&max_frame_bytes) {
            return Err(McpConfigError::InvalidNumeric {
                key: "DISPATCH_MCP_MAX_FRAME_BYTES",
                reason: "must be between 1024 and 16777216 bytes",
            });
        }
        self.max_frame_bytes = max_frame_bytes;
        Ok(self)
    }

    /// Loads configuration from process environment variables.
    pub fn from_env() -> Result<Self, McpConfigError> {
        Self::from_lookup(|key| std::env::var(key).ok())
    }

    /// Loads configuration from an explicit key-value map (deterministic for tests).
    pub fn from_map(env: &HashMap<String, String>) -> Result<Self, McpConfigError> {
        Self::from_lookup(|key| env.get(key).cloned())
    }

    fn from_lookup<F>(mut lookup: F) -> Result<Self, McpConfigError>
    where
        F: FnMut(&str) -> Option<String>,
    {
        let raw_url = lookup("DISPATCH_SERVER_URL");
        let server_url = match raw_url.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            Some(url) => validate_and_normalize_server_url(url)?,
            None => DEFAULT_SERVER_URL.to_string(),
        };

        let raw_env_token = lookup("DISPATCH_WORKER_TOKEN").map(Zeroizing::new);
        let raw_token_file = lookup("DISPATCH_WORKER_TOKEN_FILE");

        let has_env_token = raw_env_token
            .as_deref()
            .is_some_and(|v| !v.trim().is_empty());
        let has_file_token = raw_token_file
            .as_deref()
            .is_some_and(|v| !v.trim().is_empty());

        let (worker_token, worker_token_file) = match (has_env_token, has_file_token) {
            (true, true) => return Err(McpConfigError::AmbiguousWorkerTokenSource),
            (true, false) => {
                let raw = raw_env_token.ok_or(McpConfigError::MissingWorkerToken)?;
                (validate_worker_token(raw)?, None)
            }
            (false, true) => {
                let path_str = raw_token_file
                    .as_deref()
                    .map(str::trim)
                    .ok_or(McpConfigError::MissingWorkerToken)?;
                if path_str.chars().any(char::is_control) {
                    return Err(McpConfigError::TokenFileRead(
                        "token file path contains control characters",
                    ));
                }
                let path = PathBuf::from(path_str);
                let token = read_and_validate_token_file(&path)?;
                (token, Some(path))
            }
            (false, false) => return Err(McpConfigError::MissingWorkerToken),
        };

        let timeout_secs = match lookup("DISPATCH_MCP_TIMEOUT_SECS")
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(raw) => raw
                .parse::<u64>()
                .map_err(|_| McpConfigError::InvalidNumeric {
                    key: "DISPATCH_MCP_TIMEOUT_SECS",
                    reason: "must be an integer",
                })?,
            None => DEFAULT_REQUEST_TIMEOUT_SECS,
        };
        if timeout_secs == 0 || timeout_secs > MAX_REQUEST_TIMEOUT_SECS {
            return Err(McpConfigError::InvalidNumeric {
                key: "DISPATCH_MCP_TIMEOUT_SECS",
                reason: "must be between 1 and 300 seconds",
            });
        }

        let max_frame_bytes = match lookup("DISPATCH_MCP_MAX_FRAME_BYTES")
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(raw) => raw
                .parse::<usize>()
                .map_err(|_| McpConfigError::InvalidNumeric {
                    key: "DISPATCH_MCP_MAX_FRAME_BYTES",
                    reason: "must be an integer",
                })?,
            None => DEFAULT_MAX_FRAME_BYTES,
        };
        if !(MIN_MAX_FRAME_BYTES..=MAX_ALLOWED_FRAME_BYTES).contains(&max_frame_bytes) {
            return Err(McpConfigError::InvalidNumeric {
                key: "DISPATCH_MCP_MAX_FRAME_BYTES",
                reason: "must be between 1024 and 16777216 bytes",
            });
        }

        let comms_room_scoped = lookup("DISPATCH_COMMS_ROOM_ID")
            .as_deref()
            .is_some_and(|v| !v.trim().is_empty());

        Ok(Self {
            server_url,
            worker_token,
            worker_token_file,
            request_timeout: Duration::from_secs(timeout_secs),
            max_frame_bytes,
            comms_room_scoped,
        })
    }

    /// Returns the validated, normalized server base URL (without trailing slash).
    pub fn server_url(&self) -> &str {
        &self.server_url
    }

    /// Returns the worker bearer token wrapped in [`Zeroizing<String>`].
    pub fn worker_token(&self) -> &Zeroizing<String> {
        &self.worker_token
    }

    /// Returns the configured `DISPATCH_WORKER_TOKEN_FILE` path when dynamic per-request token
    /// reloading is enabled.
    pub fn worker_token_file(&self) -> Option<&Path> {
        self.worker_token_file.as_deref()
    }

    pub const fn request_timeout(&self) -> Duration {
        self.request_timeout
    }

    pub const fn max_frame_bytes(&self) -> usize {
        self.max_frame_bytes
    }

    /// Returns `true` when `DISPATCH_COMMS_ROOM_ID` is set, restricting exposed MCP tools strictly
    /// to the 5 room-scoped coordination tools.
    pub const fn is_comms_room_scoped(&self) -> bool {
        self.comms_room_scoped
    }
}

/// Validates and normalizes `DISPATCH_SERVER_URL`:
/// - trims surrounding whitespace and strips trailing slashes,
/// - rejects control characters, embedded credentials, queries, and fragments,
/// - enforces `https://` for all non-loopback hosts, allowing `http://` only for loopback
///   (`127.0.0.1`, `localhost`, `::1`).
pub fn validate_and_normalize_server_url(raw: &str) -> Result<String, McpConfigError> {
    if raw.chars().any(char::is_control) {
        return Err(McpConfigError::InvalidServerUrl(
            "must not contain control characters",
        ));
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(McpConfigError::InvalidServerUrl("must not be empty"));
    }
    let parsed = Url::parse(trimmed)
        .map_err(|_| McpConfigError::InvalidServerUrl("must be a valid http(s) URL"))?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(McpConfigError::InvalidServerUrl(
            "must not contain embedded credentials",
        ));
    }
    if parsed.query().is_some() || parsed.fragment().is_some() {
        return Err(McpConfigError::InvalidServerUrl(
            "must not contain query parameters or fragments",
        ));
    }
    if parsed.host().is_none() {
        return Err(McpConfigError::InvalidServerUrl("must include a host"));
    }

    match parsed.scheme() {
        "https" => {}
        "http" if is_loopback_host(&parsed) => {}
        "http" => {
            return Err(McpConfigError::InvalidServerUrl(
                "non-loopback hosts must use https://",
            ));
        }
        _ => {
            return Err(McpConfigError::InvalidServerUrl(
                "scheme must be https (or http for loopback only)",
            ));
        }
    }

    let normalized = parsed.as_str().trim_end_matches('/').to_string();
    Ok(normalized)
}

fn is_loopback_host(url: &Url) -> bool {
    match url.host() {
        Some(Host::Domain(domain)) => {
            let clean = domain.strip_suffix('.').unwrap_or(domain);
            clean.eq_ignore_ascii_case("localhost")
        }
        Some(Host::Ipv4(ip)) => ip.is_loopback(),
        Some(Host::Ipv6(ip)) => ip.is_loopback(),
        None => false,
    }
}

fn validate_worker_token(raw: Zeroizing<String>) -> Result<Zeroizing<String>, McpConfigError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(McpConfigError::MissingWorkerToken);
    }
    if trimmed.len() > MAX_WORKER_TOKEN_LEN {
        return Err(McpConfigError::InvalidWorkerToken(
            "exceeds maximum allowed length",
        ));
    }
    if !trimmed.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(McpConfigError::InvalidWorkerToken(
            "must contain only printable ASCII characters without whitespace or control chars",
        ));
    }
    Ok(Zeroizing::new(trimmed.to_string()))
}

pub(crate) fn read_and_validate_token_file(
    path: &Path,
) -> Result<Zeroizing<String>, McpConfigError> {
    let raw = read_bounded_token_file(path)?;
    validate_worker_token(raw)
}

fn read_bounded_token_file(path: &Path) -> Result<Zeroizing<String>, McpConfigError> {
    let meta = std::fs::symlink_metadata(path)
        .map_err(|_| McpConfigError::TokenFileRead("unable to open token file"))?;
    if meta.file_type().is_symlink() {
        return Err(McpConfigError::TokenFileRead(
            "token file must not be a symlink",
        ));
    }
    if !meta.file_type().is_file() {
        return Err(McpConfigError::TokenFileRead(
            "token file must be a regular file",
        ));
    }

    let mut opts = OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        opts.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let file = opts
        .open(path)
        .map_err(|_| McpConfigError::TokenFileRead("unable to open token file"))?;
    let opened_meta = file
        .metadata()
        .map_err(|_| McpConfigError::TokenFileRead("unable to inspect token file"))?;
    if !opened_meta.file_type().is_file() {
        return Err(McpConfigError::TokenFileRead(
            "token file must be a regular file",
        ));
    }

    let mut buf = Zeroizing::new(Vec::new());
    let mut handle = file.take((MAX_TOKEN_FILE_BYTES as u64) + 1);
    handle
        .read_to_end(&mut buf)
        .map_err(|_| McpConfigError::TokenFileRead("unable to read token file"))?;
    if buf.len() > MAX_TOKEN_FILE_BYTES {
        return Err(McpConfigError::TokenFileRead(
            "token file exceeds maximum allowed size",
        ));
    }
    let text = String::from_utf8(std::mem::take(&mut *buf))
        .map_err(|_| McpConfigError::TokenFileRead("token file is not valid UTF-8"))?;
    Ok(Zeroizing::new(text))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_valid_urls_and_rejects_insecure_or_malformed_urls() {
        assert_eq!(
            validate_and_normalize_server_url("  https://dispatch.example.org/api/  ").unwrap(),
            "https://dispatch.example.org/api"
        );
        assert_eq!(
            validate_and_normalize_server_url("http://127.0.0.1:8080///").unwrap(),
            "http://127.0.0.1:8080"
        );
        assert_eq!(
            validate_and_normalize_server_url("http://localhost:9000/").unwrap(),
            "http://localhost:9000"
        );
        assert_eq!(
            validate_and_normalize_server_url("http://[::1]:8080/").unwrap(),
            "http://[::1]:8080"
        );

        assert!(validate_and_normalize_server_url("http://dispatch.example.org").is_err());
        assert!(
            validate_and_normalize_server_url("https://user:pass@dispatch.example.org").is_err()
        );
        assert!(validate_and_normalize_server_url("https://dispatch.example.org?foo=bar").is_err());
        assert!(validate_and_normalize_server_url("https://dispatch.example.org\n").is_err());
        assert!(validate_and_normalize_server_url("ftp://127.0.0.1:8080").is_err());
    }

    #[test]
    fn config_debug_redacts_worker_token_and_supports_token_file() {
        let dir = tempfile::tempdir().unwrap();
        let token_path = dir.path().join("worker.token");
        std::fs::write(&token_path, "  dsp_wrk_super_secret_value \n").unwrap();

        let mut env = HashMap::new();
        env.insert(
            "DISPATCH_SERVER_URL".into(),
            "http://127.0.0.1:8080/".into(),
        );
        env.insert(
            "DISPATCH_WORKER_TOKEN_FILE".into(),
            token_path.to_string_lossy().into_owned(),
        );

        let cfg = McpConfig::from_map(&env).expect("valid config from file");
        assert_eq!(cfg.server_url(), "http://127.0.0.1:8080");
        assert_eq!(cfg.worker_token().as_str(), "dsp_wrk_super_secret_value");

        let debug_str = format!("{cfg:?}");
        assert!(debug_str.contains("[REDACTED]"));
        assert!(!debug_str.contains("dsp_wrk_super_secret_value"));

        // Setting both env token and file fails closed as ambiguous.
        env.insert("DISPATCH_WORKER_TOKEN".into(), "dsp_wrk_other".into());
        assert!(matches!(
            McpConfig::from_map(&env),
            Err(McpConfigError::AmbiguousWorkerTokenSource)
        ));
    }

    #[test]
    fn config_sets_comms_room_scoped_only_when_room_id_env_is_non_empty() {
        let mut env = HashMap::new();
        env.insert("DISPATCH_WORKER_TOKEN".into(), "dsp_wrk_room_test".into());
        assert!(!McpConfig::from_map(&env).unwrap().is_comms_room_scoped());

        env.insert("DISPATCH_COMMS_ROOM_ID".into(), "   ".into());
        assert!(!McpConfig::from_map(&env).unwrap().is_comms_room_scoped());

        env.insert("DISPATCH_COMMS_ROOM_ID".into(), "room_abc123".into());
        assert!(McpConfig::from_map(&env).unwrap().is_comms_room_scoped());
    }

    #[cfg(unix)]
    #[test]
    fn config_rejects_symlink_worker_token_file() {
        let dir = tempfile::tempdir().unwrap();
        let real_path = dir.path().join("real-token");
        let link_path = dir.path().join("link-token");
        std::fs::write(&real_path, "dsp_wrk_real_secret").unwrap();
        std::os::unix::fs::symlink(&real_path, &link_path).unwrap();

        let mut env = HashMap::new();
        env.insert(
            "DISPATCH_WORKER_TOKEN_FILE".into(),
            link_path.to_string_lossy().into_owned(),
        );
        assert!(matches!(
            McpConfig::from_map(&env),
            Err(McpConfigError::TokenFileRead(_))
        ));
    }
}
