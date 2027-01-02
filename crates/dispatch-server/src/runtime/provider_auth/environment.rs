//! Provider CLI environment isolation and executable lookup.

use std::collections::BTreeMap;
use std::path::Path;
use std::process::Command;

use dispatch_core::RuntimeKind;

use crate::runtime::{ensure_persistent_restricted_dir, sanitized_absolute_path_env};

use super::types::ProviderAuthError;

const SAFE_CLI_INHERITED_ENV: &[&str] = &[
    "PATH",
    "LANG",
    "LC_ALL",
    "LC_CTYPE",
    "TERM",
    "TZ",
    "USER",
    "LOGNAME",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "NO_PROXY",
    "http_proxy",
    "https_proxy",
    "no_proxy",
];

const USER_HOME_CLI_ENV: &[&str] = &[
    "HOME",
    "XDG_CONFIG_HOME",
    "XDG_CACHE_HOME",
    "XDG_DATA_HOME",
    "XDG_STATE_HOME",
    "CODEX_HOME",
    "TMPDIR",
];

pub(super) fn configure_cli_env(
    cmd: &mut Command,
    runtime_kind: RuntimeKind,
    isolated_home_dir: Option<&Path>,
    extra_env: &BTreeMap<String, String>,
) -> Result<(), ProviderAuthError> {
    cmd.env_clear();
    for key in SAFE_CLI_INHERITED_ENV {
        if *key == "PATH" {
            if let Some(val) = sanitized_absolute_path_env() {
                cmd.env(key, val);
            }
        } else if let Some(val) = std::env::var_os(key) {
            cmd.env(key, val);
        }
    }
    if let Some(home_dir) = isolated_home_dir {
        let resolved_home = if home_dir.is_relative() {
            let cwd = std::env::current_dir().map_err(|err| {
                ProviderAuthError::CommandFailed(format!(
                    "failed resolving working directory for isolated provider home: {err}"
                ))
            })?;
            cwd.join(home_dir)
        } else {
            home_dir.to_path_buf()
        };
        let xdg_config = resolved_home.join("config");
        let xdg_cache = resolved_home.join("cache");
        let tmp_dir = resolved_home.join("tmp");
        for dir in [&resolved_home, &xdg_config, &xdg_cache, &tmp_dir] {
            ensure_persistent_restricted_dir(dir).map_err(|err| {
                ProviderAuthError::CommandFailed(format!(
                    "failed preparing isolated provider directory `{}`: {err}",
                    dir.display()
                ))
            })?;
        }
        cmd.env("HOME", &resolved_home);
        cmd.env("XDG_CONFIG_HOME", &xdg_config);
        cmd.env("XDG_CACHE_HOME", &xdg_cache);
        cmd.env("TMPDIR", &tmp_dir);
        if runtime_kind == RuntimeKind::Codex {
            let codex_home = resolved_home.join(".codex");
            ensure_persistent_restricted_dir(&codex_home).map_err(|err| {
                ProviderAuthError::CommandFailed(format!(
                    "failed preparing isolated CODEX_HOME directory `{}`: {err}",
                    codex_home.display()
                ))
            })?;
            cmd.env("CODEX_HOME", &codex_home);
        }
    } else {
        for key in USER_HOME_CLI_ENV {
            if let Some(val) = std::env::var_os(key) {
                cmd.env(key, val);
            }
        }
    }
    for (k, v) in extra_env {
        cmd.env(k, v);
    }
    Ok(())
}

fn is_executable_file(path: &Path) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        meta.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

/// Checks whether `binary` exists on `PATH` (or as a direct executable path).
pub fn resolve_binary_exists(binary: &str) -> bool {
    let trimmed = binary.trim();
    if trimmed.is_empty() || trimmed.contains('\0') {
        return false;
    }
    let path = Path::new(trimmed);
    if path.components().count() > 1 || path.is_absolute() {
        return is_executable_file(path);
    }
    let Some(path_env) = std::env::var_os("PATH") else {
        return false;
    };
    for dir in std::env::split_paths(&path_env) {
        if dir.as_os_str().is_empty() || !dir.is_absolute() {
            continue;
        }
        if is_executable_file(&dir.join(trimmed)) {
            return true;
        }
    }
    false
}
