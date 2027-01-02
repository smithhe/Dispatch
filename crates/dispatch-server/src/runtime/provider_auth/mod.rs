//! Official CLI browser-OAuth sessions, status checks, and logout for Dispatch runtime providers.
//!
//! Strictly invokes official CLI login/status/logout subcommands:
//! - Codex: `codex login --device-auth`, `codex login status`, `codex logout`
//! - Antigravity: `agy login --no-browser`, `agy login --status`, `agy logout`
//! - Cursor: `NO_OPEN_BROWSER=1 cursor-agent login`, `cursor-agent status --format json`,
//!   `cursor-agent logout`
//!
//! Enforces strict security & lifecycle hygiene:
//! - At most 1 active auth session per `(org_id, runtime_kind)`
//! - Bounded TTL (default 5 minutes) with automatic process-group teardown (`SIGTERM` -> `SIGKILL`)
//! - Captures & exposes ONLY official per-provider `https://` sign-in URLs and optional device
//!   codes; redacts all diagnostic output via [`crate::storage::Redactor`] and NEVER logs or
//!   echoes submitted authorization codes.

mod commands;
mod environment;
mod manager;
mod output;
mod transport;
mod types;

pub use self::commands::{
    build_official_login_spec, build_official_logout_spec, build_official_status_spec,
};
pub use self::environment::resolve_binary_exists;
pub use self::manager::ProviderAuthManager;
pub use self::output::{
    extract_account_hint, extract_device_code, extract_official_auth_url, is_cli_authenticated,
    is_cli_explicitly_signed_out,
};
pub use self::transport::StdProviderCliTransport;
pub use self::types::{
    CliCommandOutput, CliCommandSpec, CliLoginSpec, DEFAULT_AUTH_SESSION_TTL,
    DEFAULT_CLI_PROBE_TIMEOUT, MAX_AUTH_CODE_BYTES, OnAuthCompletedCallback,
    OnScopedAuthCompletedCallback, ProviderAuthError, ProviderAuthKiller, ProviderAuthProcess,
    ProviderAuthSessionSnapshot, ProviderAuthSessionState, ProviderCliTransport,
};

#[cfg(all(test, unix))]
mod tests;
