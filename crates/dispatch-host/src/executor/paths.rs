//! Harness binary selection and isolated session workspace paths.

use std::path::{Path, PathBuf};

use dispatch_core::{AgentId, ChatSessionId, RuntimeKind};
use dispatch_server::hosts::agent_isolated_home_dir;
use dispatch_server::owner::providers::{default_binary_for, validate_official_binary_path};

use super::state::HostRuntimeExecutor;

impl HostRuntimeExecutor {
    pub(super) fn resolve_binary(
        &self,
        runtime_kind: RuntimeKind,
        custom: Option<&str>,
    ) -> Result<String, &'static str> {
        let Some(raw) = custom.map(str::trim).filter(|s| !s.is_empty()) else {
            return Ok(default_binary_for(runtime_kind).to_string());
        };
        validate_official_binary_path(runtime_kind, raw, self.allow_custom_binaries)?;
        Ok(raw.to_string())
    }
}

pub(super) fn agent_session_workspace_dir(
    data_dir: &Path,
    agent_id: &AgentId,
    session_id: &ChatSessionId,
) -> Result<PathBuf, &'static str> {
    let raw_sid = session_id.as_str();
    if raw_sid.is_empty()
        || raw_sid.contains('/')
        || raw_sid.contains('\\')
        || raw_sid.contains("..")
        || raw_sid.starts_with('-')
        || raw_sid.bytes().any(|b| b.is_ascii_control())
    {
        return Err("invalid session_id for isolated workspace");
    }
    let home = agent_isolated_home_dir(data_dir, agent_id)
        .map_err(|_| "invalid agent_id for isolated workspace")?;
    let agent_root = home
        .parent()
        .ok_or("invalid isolated agent directory layout")?;
    Ok(agent_root.join("workspaces").join(raw_sid))
}
