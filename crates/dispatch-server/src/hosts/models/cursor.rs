//! Cursor model discovery via local ACP/`--list-models` and DNS-pinned Cloud API `/v0/models`.

use std::collections::BTreeMap;

use dispatch_core::RuntimeKind;
use http::header::{AUTHORIZATION, HeaderValue};
use serde_json::Value;
use url::Url;

use crate::hosts::protocol::{AgentModelsStatus, RemoteModelsListResult};
use crate::owner::providers::validate_cursor_api_base_url_for_policy;
use crate::runtime::cursor_cloud::DEFAULT_CURSOR_CLOUD_API_URL;
use crate::runtime::{
    CliCommandSpec, DEFAULT_CURSOR_ACP_ARGS, build_pinned_cursor_http_client,
    read_bounded_http_body,
};

use super::acp_probe::probe_acp_available_models;
use super::cli_parsers::parse_cursor_models_output;
use super::context::{
    ModelDiscoveryContext, prepare_isolated_home, remaining_budget, resolve_validated_binary,
    verify_cli_binary_and_auth,
};
use super::json_parsers::parse_models_json_value;
use super::normalize::normalize_and_cap_models;
use super::sanitize::{MAX_MODELS_HTTP_BODY_BYTES, looks_like_auth_error, sanitize_model_error};

pub(super) async fn discover_cursor_local(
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

    // Prefer live ACP `session/new` discovery first because `cursor-agent acp` requires exact
    // bracket-parameterized ACP `modelId`s (which `cursor-agent --list-models` does not emit).
    // Give the ACP probe the full remaining deadline budget since ACP timeouts fail closed.
    let acp_rem = match remaining_budget(deadline) {
        Ok(r) => r,
        Err(res) => return res,
    };
    let mut acp_error: Option<String> = None;
    match probe_acp_available_models(
        RuntimeKind::CursorCloud,
        &binary,
        DEFAULT_CURSOR_ACP_ARGS,
        &isolated_home,
        acp_rem,
    )
    .await
    {
        Ok(models) if !models.is_empty() => {
            return RemoteModelsListResult {
                status: AgentModelsStatus::Ok,
                models,
                error: None,
            };
        }
        Ok(_) => {}
        Err(probe_err) => {
            if looks_like_auth_error(&probe_err) {
                return RemoteModelsListResult {
                    status: AgentModelsStatus::AuthRequired,
                    models: Vec::new(),
                    error: Some("Sign in to Cursor for this agent to discover models.".to_string()),
                };
            }
            if probe_err.to_ascii_lowercase().contains("timed out") {
                return RemoteModelsListResult {
                    status: AgentModelsStatus::Error,
                    models: Vec::new(),
                    error: Some(sanitize_model_error(&probe_err, secrets)),
                };
            }
            acp_error = Some(probe_err);
        }
    }

    // Fallback: `cursor-agent --list-models` (e.g., when ACP probe is unavailable or mocked).
    let cli_rem = match remaining_budget(deadline) {
        Ok(r) => r,
        Err(res) => return res,
    };
    let spec = CliCommandSpec {
        runtime_kind: RuntimeKind::CursorCloud,
        binary: binary.clone(),
        args: vec!["--list-models".to_string()],
        isolated_home_dir: Some(isolated_home.clone()),
        extra_env: BTreeMap::new(),
        timeout: cli_rem,
    };

    match ctx.cli_transport.run_command(spec).await {
        Ok(out) => {
            let models = parse_cursor_models_output(&out.stdout, &out.stderr);
            if !models.is_empty() {
                return RemoteModelsListResult {
                    status: AgentModelsStatus::Ok,
                    models,
                    error: None,
                };
            }
            let combined = format!("{}\n{}", out.stdout, out.stderr);
            if looks_like_auth_error(&combined) {
                RemoteModelsListResult {
                    status: AgentModelsStatus::AuthRequired,
                    models: Vec::new(),
                    error: Some("Sign in to Cursor for this agent to discover models.".to_string()),
                }
            } else if !out.success() {
                let err_msg = format!(
                    "Cursor `--list-models` exited with code {:?}.",
                    out.exit_code
                );
                RemoteModelsListResult {
                    status: AgentModelsStatus::Error,
                    models: Vec::new(),
                    error: Some(sanitize_model_error(&err_msg, secrets)),
                }
            } else if let Some(err_msg) = acp_error {
                RemoteModelsListResult {
                    status: AgentModelsStatus::Error,
                    models: Vec::new(),
                    error: Some(sanitize_model_error(&err_msg, secrets)),
                }
            } else {
                RemoteModelsListResult {
                    status: AgentModelsStatus::Ok,
                    models: Vec::new(),
                    error: None,
                }
            }
        }
        Err(err) => {
            let err_msg =
                acp_error.unwrap_or_else(|| format!("Cursor `--list-models` failed: {err}"));
            RemoteModelsListResult {
                status: AgentModelsStatus::Error,
                models: Vec::new(),
                error: Some(sanitize_model_error(&err_msg, secrets)),
            }
        }
    }
}

pub(super) async fn discover_cursor_cloud_api(
    ctx: &ModelDiscoveryContext,
    secrets: &[&str],
    deadline: tokio::time::Instant,
) -> RemoteModelsListResult {
    let Some(secret) = ctx
        .api_secret
        .as_ref()
        .map(|s| s.expose())
        .filter(|s| !s.trim().is_empty())
    else {
        return RemoteModelsListResult {
            status: AgentModelsStatus::AuthRequired,
            models: Vec::new(),
            error: Some("Cursor Cloud API key is not configured for this agent.".to_string()),
        };
    };

    let base_raw = ctx
        .api_base_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(DEFAULT_CURSOR_CLOUD_API_URL);

    if let Err(err) = validate_cursor_api_base_url_for_policy(
        base_raw,
        ctx.allow_insecure_local_urls,
        &ctx.allowed_cursor_api_hosts,
        true,
    )
    .await
    {
        return RemoteModelsListResult {
            status: AgentModelsStatus::Error,
            models: Vec::new(),
            error: Some(sanitize_model_error(&err.to_string(), secrets)),
        };
    }

    let mut endpoint = match Url::parse(base_raw) {
        Ok(u) => u,
        Err(_) => {
            return RemoteModelsListResult {
                status: AgentModelsStatus::Error,
                models: Vec::new(),
                error: Some("Invalid Cursor Cloud API base URL.".to_string()),
            };
        }
    };

    let http_rem = match remaining_budget(deadline) {
        Ok(r) => r,
        Err(res) => return res,
    };
    let client = match build_pinned_cursor_http_client(
        &endpoint,
        http_rem,
        "dispatch-server",
        !ctx.allow_insecure_local_urls,
        &ctx.allowed_cursor_api_hosts,
    )
    .await
    {
        Ok(c) => c,
        Err(reason) => {
            return RemoteModelsListResult {
                status: AgentModelsStatus::Error,
                models: Vec::new(),
                error: Some(sanitize_model_error(&reason, secrets)),
            };
        }
    };

    if let Ok(mut segs) = endpoint.path_segments_mut() {
        segs.pop_if_empty().push("v0").push("models");
    } else {
        return RemoteModelsListResult {
            status: AgentModelsStatus::Error,
            models: Vec::new(),
            error: Some("Invalid Cursor Cloud API base URL path.".to_string()),
        };
    }

    let Ok(mut auth_val) = HeaderValue::from_str(&format!("Bearer {secret}")) else {
        return RemoteModelsListResult {
            status: AgentModelsStatus::Error,
            models: Vec::new(),
            error: Some("Invalid Cursor Cloud API key header.".to_string()),
        };
    };
    auth_val.set_sensitive(true);

    let mut response = match client
        .get(endpoint)
        .header(AUTHORIZATION, auth_val)
        .send()
        .await
    {
        Ok(r) => r,
        Err(err) => {
            return RemoteModelsListResult {
                status: AgentModelsStatus::Error,
                models: Vec::new(),
                error: Some(sanitize_model_error(
                    &format!("Cursor Cloud API request failed: {err}"),
                    secrets,
                )),
            };
        }
    };

    let status_code = response.status();
    if status_code == reqwest::StatusCode::UNAUTHORIZED
        || status_code == reqwest::StatusCode::FORBIDDEN
    {
        return RemoteModelsListResult {
            status: AgentModelsStatus::AuthRequired,
            models: Vec::new(),
            error: Some("Cursor Cloud API rejected the configured credentials.".to_string()),
        };
    }
    if status_code == reqwest::StatusCode::NOT_FOUND {
        return RemoteModelsListResult {
            status: AgentModelsStatus::Ok,
            models: Vec::new(),
            error: None,
        };
    }
    if !status_code.is_success() {
        return RemoteModelsListResult {
            status: AgentModelsStatus::Error,
            models: Vec::new(),
            error: Some(format!(
                "Cursor Cloud API returned HTTP {} while listing models.",
                status_code.as_u16()
            )),
        };
    }

    let body = match read_bounded_http_body(
        &mut response,
        MAX_MODELS_HTTP_BODY_BYTES,
        RuntimeKind::CursorCloud,
        secrets,
    )
    .await
    {
        Ok(b) => b,
        Err(err) => {
            return RemoteModelsListResult {
                status: AgentModelsStatus::Error,
                models: Vec::new(),
                error: Some(sanitize_model_error(&err.to_string(), secrets)),
            };
        }
    };

    match serde_json::from_slice::<Value>(&body) {
        Ok(val) => RemoteModelsListResult {
            status: AgentModelsStatus::Ok,
            models: normalize_and_cap_models(parse_models_json_value(&val)),
            error: None,
        },
        Err(err) => RemoteModelsListResult {
            status: AgentModelsStatus::Error,
            models: Vec::new(),
            error: Some(sanitize_model_error(
                &format!("Failed parsing Cursor Cloud API models JSON: {err}"),
                secrets,
            )),
        },
    }
}
