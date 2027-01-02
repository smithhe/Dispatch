//! Discovery execution context, deadline budgeting, binary allowlisting, and isolated-home helpers.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use dispatch_core::{AgentId, RuntimeKind};

use crate::auth::SecretToken;
use crate::hosts::protocol::{AgentModelsStatus, RemoteModelsListResult};
use crate::hosts::service::agent_isolated_home_dir;
use crate::owner::providers::{default_binary_for, validate_official_binary_path};
use crate::runtime::{
    ManagedCodexSupervisor, ManagedCodexTransport, ProviderCliTransport,
    build_official_status_spec, ensure_persistent_restricted_dir_under, is_cli_authenticated,
};

/// Execution context for live per-agent model discovery on either Local Host or `dispatch-host`.
pub struct ModelDiscoveryContext {
    pub agent_id: AgentId,
    pub runtime_kind: RuntimeKind,
    pub mode: String,
    pub binary_path: Option<String>,
    pub ws_url: Option<String>,
    pub api_base_url: Option<String>,
    pub api_secret: Option<SecretToken>,
    pub data_dir: PathBuf,
    pub mcp_bin: String,
    pub allow_custom_binaries: bool,
    pub allow_local_external_ws: bool,
    pub allow_insecure_local_urls: bool,
    pub allowed_codex_ws_hosts: Vec<String>,
    pub allowed_cursor_api_hosts: Vec<String>,
    pub cli_transport: Arc<dyn ProviderCliTransport>,
    pub codex_transport: Arc<dyn ManagedCodexTransport>,
    pub managed_codex_agents: Arc<StdMutex<HashMap<AgentId, Arc<ManagedCodexSupervisor>>>>,
    pub active_managed_ports: Arc<StdMutex<HashMap<u16, usize>>>,
}

pub(super) fn remaining_budget(
    deadline: tokio::time::Instant,
) -> Result<Duration, RemoteModelsListResult> {
    let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
    if rem.is_zero() {
        return Err(RemoteModelsListResult {
            status: AgentModelsStatus::Error,
            models: Vec::new(),
            error: Some("Timed out while discovering live models from the agent harness.".into()),
        });
    }
    Ok(rem)
}

pub(super) fn resolve_validated_binary(
    ctx: &ModelDiscoveryContext,
) -> Result<String, RemoteModelsListResult> {
    let Some(raw) = ctx
        .binary_path
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return Ok(default_binary_for(ctx.runtime_kind).to_string());
    };
    if let Err(reason) =
        validate_official_binary_path(ctx.runtime_kind, raw, ctx.allow_custom_binaries)
    {
        return Err(RemoteModelsListResult {
            status: AgentModelsStatus::Error,
            models: Vec::new(),
            error: Some(reason.to_string()),
        });
    }
    Ok(raw.to_string())
}

pub(super) fn prepare_isolated_home(
    ctx: &ModelDiscoveryContext,
) -> Result<PathBuf, RemoteModelsListResult> {
    let isolated_home = agent_isolated_home_dir(&ctx.data_dir, &ctx.agent_id).map_err(|err| {
        RemoteModelsListResult {
            status: AgentModelsStatus::Error,
            models: Vec::new(),
            error: Some(err.to_string()),
        }
    })?;
    ensure_persistent_restricted_dir_under(&ctx.data_dir, &isolated_home).map_err(|err| {
        RemoteModelsListResult {
            status: AgentModelsStatus::Error,
            models: Vec::new(),
            error: Some(format!("Failed securing isolated agent home: {err}")),
        }
    })?;
    Ok(isolated_home)
}

pub(super) async fn verify_cli_binary_and_auth(
    ctx: &ModelDiscoveryContext,
    binary: &str,
    isolated_home: &Path,
    deadline: tokio::time::Instant,
) -> Result<(), RemoteModelsListResult> {
    if !ctx.cli_transport.binary_exists(binary) {
        return Err(RemoteModelsListResult {
            status: AgentModelsStatus::BinaryMissing,
            models: Vec::new(),
            error: Some(format!("CLI binary `{binary}` was not found on this host.")),
        });
    }
    let rem = remaining_budget(deadline)?;
    let mut status_spec = build_official_status_spec(
        ctx.runtime_kind,
        binary.to_string(),
        Some(isolated_home.to_path_buf()),
    );
    status_spec.timeout = status_spec.timeout.min(rem);
    match ctx.cli_transport.run_command(status_spec).await {
        Ok(out) => {
            if is_cli_authenticated(ctx.runtime_kind, &out) {
                Ok(())
            } else {
                Err(RemoteModelsListResult {
                    status: AgentModelsStatus::AuthRequired,
                    models: Vec::new(),
                    error: Some(
                        "Sign in to this agent's harness first to discover available models."
                            .to_string(),
                    ),
                })
            }
        }
        Err(err) => Err(RemoteModelsListResult {
            status: AgentModelsStatus::Error,
            models: Vec::new(),
            error: Some(format!("Failed probing harness auth status: {err}")),
        }),
    }
}
