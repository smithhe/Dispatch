//! Live per-agent model discovery shared between `dispatch-server` (Local Host) and
//! `dispatch-host` (linked remote hosts).
//!
//! Security guarantees:
//! - Queries ONLY the single requested agent's harness inside that agent's isolated `0700` home
//!   directory (`<data_dir>/agents/<agent_id>/home`).
//! - Enforces the exact same binary allowlist (`validate_official_binary_path`), SSRF/DNS-pinning
//!   (`resolve_and_validate_ws_addrs`, `connect_pinned_ws`, `build_pinned_cursor_http_client`),
//!   and bounded timeout/response-size caps as live turn execution.
//! - Scrubs secrets from all error messages via [`Redactor`](crate::storage::Redactor) and
//!   [`redact_secrets`](crate::runtime::redact_secrets).

mod acp_probe;
mod antigravity;
mod cli_parsers;
mod codex;
mod context;
mod cursor;
mod json_parsers;
mod normalize;
mod policy;
mod sanitize;
#[cfg(test)]
mod tests;

use dispatch_core::RuntimeKind;

use crate::hosts::protocol::{AgentModelsStatus, RemoteModelsListResult};
use crate::owner::providers::{
    MODE_CLOUD_API, MODE_EXTERNAL_WS, MODE_LOCAL_ACP, MODE_MANAGED_LOCAL,
};

use self::antigravity::discover_antigravity_local;
use self::codex::{discover_codex_external_ws, discover_codex_managed_local};
use self::cursor::{discover_cursor_cloud_api, discover_cursor_local};

pub use self::acp_probe::probe_acp_available_models;
pub use self::cli_parsers::{
    parse_agy_models_output, parse_cursor_models_output, strip_ansi_codes,
};
pub use self::codex::codex_ws_list_models;
pub use self::context::ModelDiscoveryContext;
pub use self::json_parsers::{
    parse_acp_session_new_models, parse_codex_model_list_response,
    parse_cursor_list_available_models, parse_models_json_value,
};
pub use self::normalize::normalize_and_cap_models;
pub use self::policy::{
    canonical_model_param_dimension, canonical_model_param_value,
    filter_discovered_models_by_policy, is_reserved_model_param_key, is_supported_model_param_key,
    model_allowed_by_policy, parse_parameterized_model_id, validate_parameterized_model_params,
};
pub(crate) use self::sanitize::sanitize_model_error;
pub use self::sanitize::{
    MAX_CODEX_MODEL_PAGES, MAX_DISCOVERED_MODELS, MAX_MODEL_ID_LEN, MAX_MODELS_HTTP_BODY_BYTES,
    MODEL_DISCOVERY_TIMEOUT,
};

/// Discovers live models for a single agent strictly on its assigned host and isolated home dir.
pub async fn discover_agent_models(ctx: ModelDiscoveryContext) -> RemoteModelsListResult {
    let secret_owned = ctx
        .api_secret
        .as_ref()
        .map(|s| s.expose().to_string())
        .unwrap_or_default();
    let secrets: Vec<&str> = if secret_owned.is_empty() {
        Vec::new()
    } else {
        vec![secret_owned.as_str()]
    };

    let deadline = tokio::time::Instant::now() + MODEL_DISCOVERY_TIMEOUT;
    let result = match tokio::time::timeout_at(
        deadline,
        discover_agent_models_inner(&ctx, &secrets, deadline),
    )
    .await
    {
        Ok(res) => res,
        Err(_) => RemoteModelsListResult {
            status: AgentModelsStatus::Error,
            models: Vec::new(),
            error: Some("Timed out while discovering live models from the agent harness.".into()),
        },
    };

    RemoteModelsListResult {
        status: result.status,
        models: normalize_and_cap_models(result.models),
        error: result.error.map(|e| sanitize_model_error(&e, &secrets)),
    }
}

async fn discover_agent_models_inner(
    ctx: &ModelDiscoveryContext,
    secrets: &[&str],
    deadline: tokio::time::Instant,
) -> RemoteModelsListResult {
    match (ctx.runtime_kind, ctx.mode.as_str()) {
        (RuntimeKind::Codex, MODE_MANAGED_LOCAL) => {
            discover_codex_managed_local(ctx, secrets, deadline).await
        }
        (RuntimeKind::Codex, MODE_EXTERNAL_WS) => {
            discover_codex_external_ws(ctx, secrets, deadline).await
        }
        (RuntimeKind::Antigravity, MODE_LOCAL_ACP) => {
            discover_antigravity_local(ctx, secrets, deadline).await
        }
        (RuntimeKind::CursorCloud, MODE_LOCAL_ACP) => {
            discover_cursor_local(ctx, secrets, deadline).await
        }
        (RuntimeKind::CursorCloud, MODE_CLOUD_API) => {
            discover_cursor_cloud_api(ctx, secrets, deadline).await
        }
        _ => RemoteModelsListResult {
            status: AgentModelsStatus::Error,
            models: Vec::new(),
            error: Some(format!(
                "Unsupported harness mode `{}` for model discovery.",
                ctx.mode
            )),
        },
    }
}
