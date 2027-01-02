//! Local Antigravity model discovery via `agy models` with bounded ACP stdio probe fallback.

use std::collections::BTreeMap;

use dispatch_core::RuntimeKind;

use crate::hosts::protocol::{AgentModelsStatus, RemoteModelsListResult};
use crate::runtime::CliCommandSpec;
use crate::writing::config::DEFAULT_ACP_ARGS;

use super::acp_probe::probe_acp_available_models;
use super::cli_parsers::parse_agy_models_output;
use super::context::{
    ModelDiscoveryContext, prepare_isolated_home, remaining_budget, resolve_validated_binary,
    verify_cli_binary_and_auth,
};
use super::sanitize::{looks_like_auth_error, sanitize_model_error};

pub(super) async fn discover_antigravity_local(
    ctx: &ModelDiscoveryContext,
    secrets: &[&str],
    deadline: tokio::time::Instant,
) -> RemoteModelsListResult {
    let binary = match resolve_validated_binary(ctx) {
        Ok(b) => b,
        Err(res) => return res,
    };
    let isolated_home = match prepare_isolated_home(ctx) {
        Ok(dir) => dir,
        Err(res) => return res,
    };
    if let Err(res) = verify_cli_binary_and_auth(ctx, &binary, &isolated_home, deadline).await {
        return res;
    }

    let cli_rem = match remaining_budget(deadline) {
        Ok(r) => r,
        Err(res) => return res,
    };
    let spec = CliCommandSpec {
        runtime_kind: RuntimeKind::Antigravity,
        binary: binary.clone(),
        args: vec!["models".to_string()],
        isolated_home_dir: Some(isolated_home.clone()),
        extra_env: BTreeMap::new(),
        timeout: cli_rem,
    };

    let mut cli_error: Option<String> = None;
    let mut cli_auth_required = false;
    match ctx.cli_transport.run_command(spec).await {
        Ok(out) => {
            let models = parse_agy_models_output(&out.stdout, &out.stderr);
            if !models.is_empty() {
                return RemoteModelsListResult {
                    status: AgentModelsStatus::Ok,
                    models,
                    error: None,
                };
            }
            let combined = format!("{}\n{}", out.stdout, out.stderr);
            if looks_like_auth_error(&combined) {
                cli_auth_required = true;
            } else if !out.success() {
                cli_error = Some(format!(
                    "Antigravity `models` command exited with code {:?}.",
                    out.exit_code
                ));
            }
        }
        Err(err) => {
            cli_error = Some(format!("Antigravity `models` command failed: {err}"));
        }
    }

    let acp_rem = match remaining_budget(deadline) {
        Ok(r) => r,
        Err(res) => return res,
    };
    // Fallback: bounded ACP stdio `initialize` -> `session/new` probe sharing the single deadline.
    match probe_acp_available_models(
        RuntimeKind::Antigravity,
        &binary,
        DEFAULT_ACP_ARGS,
        &isolated_home,
        acp_rem,
    )
    .await
    {
        Ok(models) if !models.is_empty() => RemoteModelsListResult {
            status: AgentModelsStatus::Ok,
            models,
            error: None,
        },
        Ok(_) => {
            if cli_auth_required {
                RemoteModelsListResult {
                    status: AgentModelsStatus::AuthRequired,
                    models: Vec::new(),
                    error: Some(
                        "Sign in to Antigravity for this agent to discover models.".to_string(),
                    ),
                }
            } else {
                RemoteModelsListResult {
                    status: AgentModelsStatus::Ok,
                    models: Vec::new(),
                    error: None,
                }
            }
        }
        Err(probe_err) => {
            if cli_auth_required || looks_like_auth_error(&probe_err) {
                RemoteModelsListResult {
                    status: AgentModelsStatus::AuthRequired,
                    models: Vec::new(),
                    error: Some(
                        "Sign in to Antigravity for this agent to discover models.".to_string(),
                    ),
                }
            } else if cli_error.is_none() {
                // `agy models` succeeded cleanly with 0 models; don't turn that into an error just
                // because ACP fallback wasn't available (e.g., mock CLI transport in unit tests).
                RemoteModelsListResult {
                    status: AgentModelsStatus::Ok,
                    models: Vec::new(),
                    error: None,
                }
            } else {
                let err_msg = cli_error.unwrap_or(probe_err);
                RemoteModelsListResult {
                    status: AgentModelsStatus::Error,
                    models: Vec::new(),
                    error: Some(sanitize_model_error(&err_msg, secrets)),
                }
            }
        }
    }
}
