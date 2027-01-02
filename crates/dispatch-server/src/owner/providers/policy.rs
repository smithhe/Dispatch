//! Server-level provider security policy, environment defaults, path normalization, and error sanitization.

use std::collections::HashMap;
use std::path::PathBuf;

use dispatch_core::{OrgId, RuntimeKind};

use crate::auth::SecretToken;
use crate::db::runtime_kind_to_str;
use crate::storage::Redactor;

/// Server-level security policy flags controlling which privileged runtime provider overrides are
/// permitted via HTTP API calls. All dangerous capabilities default to `false` (fail closed).
#[derive(Debug, Clone, Default)]
pub(super) struct ProviderSecurityPolicy {
    pub(super) allow_custom_binaries: bool,
    pub(super) allow_inherit_user_home: bool,
    pub(super) allow_insecure_local_urls: bool,
    pub(super) allow_local_external_ws: bool,
    pub(super) allowed_cursor_api_hosts: Vec<String>,
    pub(super) allowed_codex_ws_hosts: Vec<String>,
    pub(super) env_configured_binaries: HashMap<RuntimeKind, String>,
    pub(super) env_configured_args: HashMap<RuntimeKind, Vec<String>>,
}

impl ProviderSecurityPolicy {
    pub(super) fn from_env_map(env: &HashMap<String, String>) -> Self {
        let mut env_configured_binaries = HashMap::new();
        if let Some(bin) = non_empty_env(env, "DISPATCH_CODEX_BINARY") {
            env_configured_binaries.insert(RuntimeKind::Codex, bin);
        }
        if let Some(bin) = non_empty_env(env, "DISPATCH_ANTIGRAVITY_BINARY")
            .or_else(|| non_empty_env(env, "DISPATCH_ANTIGRAVITY_ACP_BIN"))
            .or_else(|| non_empty_env(env, "DISPATCH_WRITING_ACP_BIN"))
        {
            env_configured_binaries.insert(RuntimeKind::Antigravity, bin);
        }
        if let Some(bin) = non_empty_env(env, "DISPATCH_CURSOR_LOCAL_ACP_BIN")
            .or_else(|| non_empty_env(env, "DISPATCH_CURSOR_ACP_BIN"))
        {
            env_configured_binaries.insert(RuntimeKind::CursorCloud, bin);
        }

        let mut env_configured_args = HashMap::new();
        if let Some(raw) = non_empty_env(env, "DISPATCH_ANTIGRAVITY_ACP_ARGS") {
            let parsed = split_env_args(&raw);
            if !parsed.is_empty() {
                env_configured_args.insert(RuntimeKind::Antigravity, parsed);
            }
        }
        if let Some(raw) = non_empty_env(env, "DISPATCH_CURSOR_LOCAL_ACP_ARGS") {
            let parsed = split_env_args(&raw);
            if !parsed.is_empty() {
                env_configured_args.insert(RuntimeKind::CursorCloud, parsed);
            }
        }

        let allowed_cursor_api_hosts = non_empty_env(env, "DISPATCH_ALLOWED_CURSOR_API_HOSTS")
            .map(|raw| {
                raw.split(',')
                    .map(|s| s.trim().trim_end_matches('.').to_ascii_lowercase())
                    .filter(|s| !s.is_empty())
                    .collect()
            })
            .unwrap_or_default();
        let allowed_codex_ws_hosts = non_empty_env(env, "DISPATCH_ALLOWED_CODEX_WS_HOSTS")
            .map(|raw| {
                raw.split(',')
                    .map(|s| s.trim().trim_end_matches('.').to_ascii_lowercase())
                    .filter(|s| !s.is_empty())
                    .collect()
            })
            .unwrap_or_default();

        Self {
            allow_custom_binaries: parse_env_bool(env, "DISPATCH_ALLOW_CUSTOM_PROVIDER_BINARIES"),
            allow_inherit_user_home: parse_env_bool(env, "DISPATCH_ALLOW_INHERIT_USER_HOME"),
            allow_insecure_local_urls: parse_env_bool(
                env,
                "DISPATCH_ALLOW_INSECURE_LOCAL_PROVIDER_URLS",
            ),
            allow_local_external_ws: parse_env_bool(env, "DISPATCH_ALLOW_LOCAL_EXTERNAL_WS"),
            allowed_cursor_api_hosts,
            allowed_codex_ws_hosts,
            env_configured_binaries,
            env_configured_args,
        }
    }
}

pub(super) fn non_empty_env(env: &HashMap<String, String>, key: &str) -> Option<String> {
    env.get(key)
        .map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn parse_env_bool(env: &HashMap<String, String>, key: &str) -> bool {
    env.get(key)
        .map(|v| {
            matches!(
                v.trim().to_ascii_lowercase().as_str(),
                "true" | "1" | "yes" | "on"
            )
        })
        .unwrap_or(false)
}

fn split_env_args(raw: &str) -> Vec<String> {
    raw.split_whitespace()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}

/// Resolves `path` to an absolute path and canonicalizes its longest existing prefix so OS
/// symlink ancestors (such as macOS `/tmp -> /private/tmp` or `/var -> /private/var` and
/// symlinked Linux mounts) are resolved consistently before any directory confinement or
/// subprocess isolation checks.
pub(super) fn resolve_abs_dir(path: PathBuf) -> PathBuf {
    let abs = if path.is_absolute() {
        path
    } else {
        match std::env::current_dir() {
            Ok(cwd) => cwd.join(path),
            Err(_) => path,
        }
    };
    let mut existing = abs.clone();
    let mut tail: Vec<std::ffi::OsString> = Vec::new();
    while !existing.exists() {
        let Some(name) = existing.file_name() else {
            return abs;
        };
        tail.push(name.to_os_string());
        let Some(parent) = existing.parent() else {
            return abs;
        };
        if parent.as_os_str().is_empty() {
            return abs;
        }
        existing = parent.to_path_buf();
    }
    match std::fs::canonicalize(&existing) {
        Ok(mut canon) => {
            for seg in tail.into_iter().rev() {
                canon.push(seg);
            }
            canon
        }
        Err(_) => abs,
    }
}

/// Optional env-configured external provider credentials captured from process environment so
/// `POST /api/v1/providers/{runtime_kind}/test` can execute live connectivity probes even when
/// no persisted database row exists yet.
#[derive(Clone, Default)]
pub(super) struct EnvProviderDefaults {
    pub(super) codex_ws_url: Option<String>,
    pub(super) codex_auth_token: Option<SecretToken>,
    pub(super) cursor_api_base_url: Option<String>,
    pub(super) cursor_api_key: Option<SecretToken>,
}

impl EnvProviderDefaults {
    pub(super) fn from_env_map(env: &HashMap<String, String>) -> Self {
        Self {
            codex_ws_url: non_empty_env(env, "DISPATCH_CODEX_WS_URL"),
            codex_auth_token: non_empty_env(env, "DISPATCH_CODEX_AUTH_TOKEN").map(SecretToken::new),
            cursor_api_base_url: non_empty_env(env, "DISPATCH_CURSOR_CLOUD_API_URL"),
            cursor_api_key: non_empty_env(env, "DISPATCH_CURSOR_CLOUD_API_KEY")
                .map(SecretToken::new),
        }
    }
}

pub(super) fn secret_aad(org_id: &OrgId, runtime_kind: RuntimeKind) -> Vec<u8> {
    format!(
        "dispatch:provider-secret:v1:{}:{}",
        org_id.as_str(),
        runtime_kind_to_str(runtime_kind)
    )
    .into_bytes()
}

pub(super) fn sanitize_error(raw: &str, extra_secrets: &[&str]) -> String {
    let mut redactor = Redactor::new();
    for s in extra_secrets {
        redactor.push_extra_secret(*s);
    }
    redactor
        .redact_str(raw.trim())
        .redacted_str()
        .unwrap_or("provider check failed")
        .chars()
        .take(256)
        .collect()
}
