//! Official provider CLI commands for login, status checks, and logout.

use std::collections::BTreeMap;
use std::path::PathBuf;

use dispatch_core::RuntimeKind;

use super::types::{CliCommandSpec, CliLoginSpec, DEFAULT_CLI_PROBE_TIMEOUT};

/// Builds the official CLI login specification for `runtime_kind`.
pub fn build_official_login_spec(
    runtime_kind: RuntimeKind,
    binary: String,
    isolated_home_dir: Option<PathBuf>,
) -> CliLoginSpec {
    let mut extra_env = BTreeMap::new();
    match runtime_kind {
        RuntimeKind::Codex => CliLoginSpec {
            runtime_kind,
            binary,
            args: vec!["login".to_string(), "--device-auth".to_string()],
            isolated_home_dir,
            extra_env,
            needs_code_input: false,
        },
        RuntimeKind::Antigravity => CliLoginSpec {
            runtime_kind,
            binary,
            args: vec!["login".to_string(), "--no-browser".to_string()],
            isolated_home_dir,
            extra_env,
            needs_code_input: true,
        },
        RuntimeKind::CursorCloud => {
            extra_env.insert("NO_OPEN_BROWSER".to_string(), "1".to_string());
            CliLoginSpec {
                runtime_kind,
                binary,
                args: vec!["login".to_string()],
                isolated_home_dir,
                extra_env,
                needs_code_input: false,
            }
        }
    }
}

/// Builds the official CLI status-probe specification for `runtime_kind`.
pub fn build_official_status_spec(
    runtime_kind: RuntimeKind,
    binary: String,
    isolated_home_dir: Option<PathBuf>,
) -> CliCommandSpec {
    let args = match runtime_kind {
        RuntimeKind::Codex => vec!["login".to_string(), "status".to_string()],
        RuntimeKind::Antigravity => vec!["login".to_string(), "--status".to_string()],
        RuntimeKind::CursorCloud => vec![
            "status".to_string(),
            "--format".to_string(),
            "json".to_string(),
        ],
    };
    CliCommandSpec {
        runtime_kind,
        binary,
        args,
        isolated_home_dir,
        extra_env: BTreeMap::new(),
        timeout: DEFAULT_CLI_PROBE_TIMEOUT,
    }
}

/// Builds the official CLI logout specification for `runtime_kind`.
pub fn build_official_logout_spec(
    runtime_kind: RuntimeKind,
    binary: String,
    isolated_home_dir: Option<PathBuf>,
) -> CliCommandSpec {
    CliCommandSpec {
        runtime_kind,
        binary,
        args: vec!["logout".to_string()],
        isolated_home_dir,
        extra_env: BTreeMap::new(),
        timeout: DEFAULT_CLI_PROBE_TIMEOUT,
    }
}
