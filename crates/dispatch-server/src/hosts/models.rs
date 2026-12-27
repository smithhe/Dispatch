//! Live per-agent model discovery shared between `dispatch-server` (Local Host) and
//! `dispatch-host` (linked remote hosts).
//!
//! Security guarantees:
//! - Queries ONLY the single requested agent's harness inside that agent's isolated `0700` home
//!   directory (`<data_dir>/agents/<agent_id>/home`).
//! - Enforces the exact same binary allowlist (`validate_official_binary_path`), SSRF/DNS-pinning
//!   (`resolve_and_validate_ws_addrs`, `connect_pinned_ws`, `build_pinned_cursor_http_client`),
//!   and bounded timeout/response-size caps as live turn execution.
//! - Scrubs secrets from all error messages via [`Redactor`] and [`redact_secrets`].

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{BufRead, BufReader as StdBufReader, Read as _, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Condvar, Mutex as StdMutex};
use std::time::{Duration, Instant};

use dispatch_core::{AgentId, RuntimeKind};
use futures_util::{SinkExt, StreamExt};
use http::header::{AUTHORIZATION, HeaderValue};
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use url::Url;

use crate::auth::SecretToken;
use crate::hosts::protocol::{
    AgentModelCapabilityOption, AgentModelOption, AgentModelOptionChoice, AgentModelsStatus,
    RemoteModelsListResult,
};
use crate::hosts::service::agent_isolated_home_dir;
use crate::owner::providers::{
    MODE_CLOUD_API, MODE_EXTERNAL_WS, MODE_LOCAL_ACP, MODE_MANAGED_LOCAL, default_binary_for,
    validate_codex_ws_url_for_policy, validate_cursor_api_base_url_for_policy,
    validate_official_binary_path,
};
use crate::runtime::cursor_cloud::DEFAULT_CURSOR_CLOUD_API_URL;
use crate::runtime::{
    CliCommandSpec, DEFAULT_CURSOR_ACP_ARGS, ManagedCodexConfig, ManagedCodexSupervisor,
    ManagedCodexTransport, ProviderCliTransport, build_official_status_spec,
    build_pinned_cursor_http_client, connect_pinned_ws, ensure_persistent_restricted_dir,
    ensure_persistent_restricted_dir_under, is_cli_authenticated, process_group_is_empty,
    read_bounded_http_body, redact_secrets, resolve_and_validate_ws_addrs,
    sanitized_absolute_path_env, signal_process_group,
};
use crate::storage::Redactor;
use crate::writing::config::DEFAULT_ACP_ARGS;

/// Maximum number of discovered model entries returned for a single agent.
pub const MAX_DISCOVERED_MODELS: usize = 200;
/// Maximum number of `model/list` pagination pages fetched from Codex app-server.
pub const MAX_CODEX_MODEL_PAGES: usize = 5;
/// Hard end-to-end timeout for a single live model discovery request.
pub const MODEL_DISCOVERY_TIMEOUT: Duration = Duration::from_secs(15);
/// Maximum HTTP response size read from Cursor Cloud `/v0/models`.
pub const MAX_MODELS_HTTP_BODY_BYTES: usize = 1024 * 1024;
/// Maximum WebSocket frame size accepted during Codex `model/list`.
const MAX_MODELS_WS_FRAME_BYTES: usize = 2 * 1024 * 1024;
/// Maximum line length accepted during ACP stdio model probing.
const MAX_ACP_PROBE_LINE_BYTES: usize = 512 * 1024;
/// Maximum cumulative stdout bytes read across all lines during a single ACP stdio probe.
const MAX_ACP_PROBE_TOTAL_BYTES: usize = 4 * 1024 * 1024;
/// Maximum model ID length accepted from discovery outputs, model policies, and agent config.
pub const MAX_MODEL_ID_LEN: usize = 128;
const MAX_MODEL_DISPLAY_NAME_LEN: usize = 200;
const MAX_MODEL_DESCRIPTION_LEN: usize = 400;
const MAX_MODEL_CAPABILITY_OPTIONS: usize = 16;
const MAX_MODEL_OPTION_CHOICES: usize = 32;
const MAX_OPTION_ID_LEN: usize = 64;
const MAX_OPTION_VALUE_LEN: usize = 64;
const MAX_OPTION_LABEL_LEN: usize = 100;
const MAX_ERROR_LEN: usize = 400;

/// Parses a bracket-parameterized model ID such as `grok-4.6[effort=high,fast=false]` into
/// `(base_id, vec![("effort", "high"), ("fast", "false")])`.
///
/// Only splits when `raw` matches `base[k1=v1,k2=v2]` and EVERY comma-separated token is a
/// valid non-empty `key=value` pair with no whitespace or control characters. Plain IDs and
/// bare bracket modifiers (e.g. `claude-sonnet-4-5[1m]`) are returned verbatim as `(raw, vec![])`.
pub fn parse_parameterized_model_id(raw: &str) -> (&str, Vec<(&str, &str)>) {
    let Some((base, rest)) = raw.split_once('[') else {
        return (raw, Vec::new());
    };
    let Some(inside) = rest.strip_suffix(']') else {
        return (raw, Vec::new());
    };
    if base.is_empty()
        || base.contains('[')
        || base.contains(']')
        || base.chars().any(|c| c.is_whitespace() || c.is_control())
        || inside.is_empty()
        || inside.contains('[')
        || inside.contains(']')
    {
        return (raw, Vec::new());
    }

    let mut pairs = Vec::new();
    for token in inside.split(',') {
        if token.is_empty() {
            return (raw, Vec::new());
        }
        let Some((key, val)) = token.split_once('=') else {
            return (raw, Vec::new());
        };
        if key.is_empty()
            || val.is_empty()
            || key.contains('=')
            || key.chars().any(|c| c.is_whitespace() || c.is_control())
            || val.chars().any(|c| c.is_whitespace() || c.is_control())
        {
            return (raw, Vec::new());
        }
        pairs.push((key, val));
    }
    if pairs.is_empty() {
        return (raw, Vec::new());
    }
    (base, pairs)
}

/// Returns `true` when `key` is a reserved ACP configuration ID (`model` or `mode`) that MUST
/// never be supplied as a bracket parameter on a model ID.
pub fn is_reserved_model_param_key(key: &str) -> bool {
    key.eq_ignore_ascii_case("model") || key.eq_ignore_ascii_case("mode")
}

/// Canonicalizes known model-capability parameter key aliases onto a single semantic dimension
/// so conflicting aliases (e.g. `effort=low,reasoning_effort=xhigh` or
/// `fast=false,service_tier=priority`) cannot duplicate settings or bypass allowlist policies.
pub fn canonical_model_param_dimension(key: &str) -> String {
    let lower = key.to_ascii_lowercase();
    match lower.as_str() {
        "effort" | "reasoning_effort" | "reasoning" | "thought_level" => "effort".to_string(),
        "fast" | "fast_mode" | "fastmode" | "service_tier" | "servicetier" => "fast".to_string(),
        "context" | "context_window" | "contextwindow" => "context".to_string(),
        _ => lower,
    }
}

/// Returns `true` when `key` is a recognized model-capability parameter key that may be
/// serialized in parameterized model IDs and forwarded to model-capability config options.
/// Unknown or arbitrary ACP config keys are rejected fail-closed so bracket parameters cannot
/// smuggle non-model ACP configuration IDs.
pub fn is_supported_model_param_key(key: &str) -> bool {
    matches!(
        key.to_ascii_lowercase().as_str(),
        "effort"
            | "reasoning_effort"
            | "reasoning"
            | "thought_level"
            | "fast"
            | "fast_mode"
            | "fastmode"
            | "service_tier"
            | "servicetier"
            | "context"
            | "context_window"
            | "contextwindow"
            | "optimize_for"
            | "thinking"
            | "adaptive_thinking"
            | "verbosity"
    )
}

pub fn canonical_model_param_value(canonical_dim: &str, value: &str) -> String {
    if canonical_dim == "fast" {
        let lower = value.to_ascii_lowercase();
        return match lower.as_str() {
            "true" | "1" | "on" | "yes" | "priority" => "true".to_string(),
            "false" | "0" | "off" | "no" | "default" => "false".to_string(),
            _ => lower,
        };
    }
    value.to_string()
}

/// Validates that a model ID's bracket parameters (if any) do not contain reserved ACP keys
/// (`model`, `mode`, case-insensitively), unsupported/arbitrary config keys, or duplicate/aliased
/// keys targeting the same semantic capability dimension.
pub fn validate_parameterized_model_params(model_id: &str) -> Result<(), &'static str> {
    let (_, params) = parse_parameterized_model_id(model_id);
    if params.is_empty() {
        return Ok(());
    }
    let mut seen_dims: HashSet<String> = HashSet::with_capacity(params.len());
    for (key, _) in params {
        if is_reserved_model_param_key(key) {
            return Err("model parameters must not override reserved keys (`model` or `mode`)");
        }
        if !is_supported_model_param_key(key) {
            return Err("model parameters contain an unsupported capability key");
        }
        if !seen_dims.insert(canonical_model_param_dimension(key)) {
            return Err("model parameters must not contain duplicate or aliased keys");
        }
    }
    Ok(())
}

/// Checks whether `model_id` is permitted by an organization's `allowed_models` policy.
///
/// - Rejects any `model_id` with reserved (`model`, `mode`), unsupported, or duplicate/aliased
///   parameter keys.
/// - An empty `allowed_models` list permits all valid models.
/// - A base-model entry without brackets (`!allowed.contains('[') && allowed == base_id`)
///   permits any valid parameterized capability combination of that base model.
/// - A parameterized entry (`grok-4.6[effort=high]` or `grok-4.6[fast=false,effort=high]`)
///   matches semantically and order-insensitively over canonical capability dimensions and values:
///   `cand_base == allow_base` and every canonical `(dim, val)` constrained by the policy entry is
///   present in `model_id`'s parameters. Because duplicate/aliased and unsupported keys are
///   rejected above, extra parameters cannot override constrained dimensions or smuggle arbitrary
///   ACP config IDs.
/// - A bare-bracket entry without `key=value` pairs (e.g. `grok-4.6[1m]`) requires literal equality.
pub fn model_allowed_by_policy(model_id: &str, allowed_models: &[String]) -> bool {
    if validate_parameterized_model_params(model_id).is_err() {
        return false;
    }
    if allowed_models.is_empty() {
        return true;
    }
    let (cand_base, cand_params) = parse_parameterized_model_id(model_id);
    let cand_canonical: Vec<(String, String)> = cand_params
        .iter()
        .map(|(k, v)| {
            let dim = canonical_model_param_dimension(k);
            let val = canonical_model_param_value(&dim, v);
            (dim, val)
        })
        .collect();
    allowed_models.iter().any(|allowed| {
        if validate_parameterized_model_params(allowed).is_err() {
            return false;
        }
        let (allow_base, allow_params) = parse_parameterized_model_id(allowed);
        if allow_params.is_empty() {
            if !allowed.contains('[') {
                return allowed == cand_base;
            }
            return allowed == model_id;
        }
        if allow_base != cand_base {
            return false;
        }
        allow_params.iter().all(|(ak, av)| {
            let adim = canonical_model_param_dimension(ak);
            let aval = canonical_model_param_value(&adim, av);
            cand_canonical
                .iter()
                .any(|(cdim, cval)| cdim == &adim && cval == &aval)
        })
    })
}

fn format_concrete_variant_id(base_id: &str, pairs: &[(&str, &str)]) -> String {
    if pairs.is_empty() {
        return base_id.to_string();
    }
    let inner = pairs
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join(",");
    format!("{base_id}[{inner}]")
}

fn format_concrete_variant_display_name(
    base_name: &str,
    options: &[AgentModelCapabilityOption],
    pairs: &[(&str, &str)],
) -> String {
    if pairs.is_empty() {
        return base_name.to_string();
    }
    let parts = pairs
        .iter()
        .map(|(k, v)| {
            let label = options
                .iter()
                .find(|opt| opt.id == *k)
                .and_then(|opt| opt.values.iter().find(|c| c.value == *v))
                .map(|c| c.label.as_str())
                .unwrap_or(*v);
            format!("{k}={label}")
        })
        .collect::<Vec<_>>()
        .join(", ");
    let raw = format!("{base_name} ({parts})");
    truncate_chars(&raw, MAX_MODEL_DISPLAY_NAME_LEN)
}

/// Checks whether the Cartesian product of `narrowed_options` is completely permitted by
/// `allowed_models` (i.e. contains no disallowed cross-combinations).
fn narrowed_options_product_is_sound(
    base_id: &str,
    narrowed_options: &[AgentModelCapabilityOption],
    satisfiable_entries: &[Vec<(&str, &str)>],
    allowed_models: &[String],
) -> bool {
    if narrowed_options.is_empty() {
        return false;
    }
    let product_size: Option<usize> = narrowed_options.iter().try_fold(1usize, |acc, opt| {
        if opt.values.is_empty() {
            None
        } else {
            acc.checked_mul(opt.values.len())
        }
    });

    if let Some(total) = product_size
        && total <= 256
    {
        let mut indices = vec![0usize; narrowed_options.len()];
        loop {
            let pairs: Vec<(&str, &str)> = narrowed_options
                .iter()
                .enumerate()
                .map(|(i, opt)| (opt.id.as_str(), opt.values[indices[i]].value.as_str()))
                .collect();
            let candidate = format_concrete_variant_id(base_id, &pairs);
            if !model_allowed_by_policy(&candidate, allowed_models) {
                return false;
            }
            let mut pos = narrowed_options.len();
            while pos > 0 {
                pos -= 1;
                indices[pos] += 1;
                if indices[pos] < narrowed_options[pos].values.len() {
                    break;
                }
                indices[pos] = 0;
                if pos == 0 {
                    return true;
                }
            }
        }
    }

    // For large products (> 256 combinations), only treat as a sound Cartesian product when a
    // single policy entry constrains the model (or all entries constrain the exact same keys and
    // differ on at most one key).
    if satisfiable_entries.len() == 1 {
        return true;
    }
    let first_keys: HashSet<String> = satisfiable_entries[0]
        .iter()
        .map(|(k, _)| canonical_model_param_dimension(k))
        .collect();
    if !satisfiable_entries.iter().all(|entry| {
        entry.len() == first_keys.len()
            && entry
                .iter()
                .all(|(k, _)| first_keys.contains(&canonical_model_param_dimension(k)))
    }) {
        return false;
    }
    let varying_keys = first_keys
        .iter()
        .filter(|dim| {
            let vals: HashSet<String> = satisfiable_entries
                .iter()
                .filter_map(|entry| {
                    entry.iter().find_map(|(k, v)| {
                        (canonical_model_param_dimension(k) == **dim)
                            .then(|| canonical_model_param_value(dim, v))
                    })
                })
                .collect();
            vals.len() > 1
        })
        .count();
    varying_keys <= 1
}

/// Filters discovered models against an organization's `allowed_models` policy while keeping
/// base models discoverable when parameterized allowlist entries target them:
/// - Base-only allowlist entries keep the full model and all options.
/// - Optionless models are excluded unless literally permitted.
/// - Parameterized entries that form a sound Cartesian product over `model.options` narrow each
///   constrained option's choices cleanly.
/// - Disjoint multi-variant allowlists (whose unioned product would admit disallowed
///   cross-combinations) are expanded into concrete allowed `AgentModelOption` variants while
///   strictly honoring [`MAX_DISCOVERED_MODELS`], [`MAX_MODEL_DISPLAY_NAME_LEN`], bounded
///   iteration budgets, and single-default semantics.
pub fn filter_discovered_models_by_policy(
    models: Vec<AgentModelOption>,
    allowed_models: &[String],
) -> Vec<AgentModelOption> {
    if allowed_models.is_empty() {
        return models;
    }
    let mut out = Vec::with_capacity(models.len().min(MAX_DISCOVERED_MODELS));
    for mut model in models {
        if out.len() >= MAX_DISCOVERED_MODELS {
            break;
        }
        if model_allowed_by_policy(&model.id, allowed_models) {
            out.push(model);
            continue;
        }
        // Only parameterized entries targeting this base model can match from here.
        if model.options.is_empty() {
            continue;
        }
        let matching_entries: Vec<Vec<(&str, &str)>> = allowed_models
            .iter()
            .filter_map(|allowed| {
                if validate_parameterized_model_params(allowed).is_err() {
                    return None;
                }
                let (base, params) = parse_parameterized_model_id(allowed);
                (base == model.id && !params.is_empty()).then_some(params)
            })
            .collect();
        if matching_entries.is_empty() {
            continue;
        }

        // Keep only entries whose constraints are all satisfiable against `model.options`
        // (evaluating alias keys and boolean/tier values over canonical dimensions).
        let satisfiable_entries: Vec<Vec<(&str, &str)>> = matching_entries
            .into_iter()
            .filter(|params| {
                params.iter().all(|(k, v)| {
                    let dim = canonical_model_param_dimension(k);
                    let cval = canonical_model_param_value(&dim, v);
                    model
                        .options
                        .iter()
                        .find(|opt| canonical_model_param_dimension(&opt.id) == dim)
                        .is_some_and(|opt| {
                            opt.values
                                .iter()
                                .any(|c| canonical_model_param_value(&dim, &c.value) == cval)
                        })
                })
            })
            .collect();
        if satisfiable_entries.is_empty() {
            continue;
        }

        // Build candidate narrowed options.
        let mut narrowed_options = model.options.clone();
        let mut any_empty = false;
        for opt in &mut narrowed_options {
            let opt_dim = canonical_model_param_dimension(&opt.id);
            let mut constrained_vals: HashSet<String> = HashSet::new();
            let mut all_specify = true;
            for params in &satisfiable_entries {
                if let Some((_, v)) = params
                    .iter()
                    .find(|(k, _)| canonical_model_param_dimension(k) == opt_dim)
                {
                    constrained_vals.insert(canonical_model_param_value(&opt_dim, v));
                } else {
                    all_specify = false;
                    break;
                }
            }
            if all_specify {
                let narrowed: Vec<AgentModelOptionChoice> = opt
                    .values
                    .iter()
                    .filter(|choice| {
                        constrained_vals
                            .contains(&canonical_model_param_value(&opt_dim, &choice.value))
                    })
                    .cloned()
                    .collect();
                if narrowed.is_empty() {
                    any_empty = true;
                    break;
                }
                if let Some(ref def) = opt.default_value
                    && !narrowed.iter().any(|c| &c.value == def)
                {
                    opt.default_value = Some(narrowed[0].value.clone());
                }
                opt.values = narrowed;
            }
        }
        if any_empty {
            continue;
        }

        if narrowed_options_product_is_sound(
            &model.id,
            &narrowed_options,
            &satisfiable_entries,
            allowed_models,
        ) {
            model.options = narrowed_options;
            out.push(model);
            continue;
        }

        // Disjoint multi-variant allowlist: emit concrete exact variants so disallowed
        // cross-combinations are never selectable in the UI.
        const MAX_DISJOINT_ATTEMPTS_PER_ENTRY: usize = MAX_MODEL_OPTION_CHOICES * 4;
        let mut emitted_ids: HashSet<String> = HashSet::new();
        let mut emitted_default = false;
        for entry in &satisfiable_entries {
            if out.len() >= MAX_DISCOVERED_MODELS {
                break;
            }
            // Order keys consistently by `model.options` order, filling constrained options with
            // the matching harness choice value(s) and unconstrained options boundedly.
            let per_opt_choices: Vec<(&str, Vec<&str>)> = model
                .options
                .iter()
                .map(|opt| {
                    let opt_dim = canonical_model_param_dimension(&opt.id);
                    if let Some((_, v)) = entry
                        .iter()
                        .find(|(k, _)| canonical_model_param_dimension(k) == opt_dim)
                    {
                        let target = canonical_model_param_value(&opt_dim, v);
                        let matched: Vec<&str> = opt
                            .values
                            .iter()
                            .filter(|c| canonical_model_param_value(&opt_dim, &c.value) == target)
                            .map(|c| c.value.as_str())
                            .collect();
                        (opt.id.as_str(), matched)
                    } else {
                        (
                            opt.id.as_str(),
                            opt.values.iter().map(|c| c.value.as_str()).collect(),
                        )
                    }
                })
                .collect();
            if per_opt_choices.iter().any(|(_, vals)| vals.is_empty()) {
                continue;
            }
            // Skip expansion early if even the shortest possible serialized ID exceeds the cap.
            let min_serialized_len: usize = model.id.len()
                + 2
                + per_opt_choices
                    .iter()
                    .map(|(k, vals)| k.len() + 1 + vals.iter().map(|v| v.len()).min().unwrap_or(0))
                    .sum::<usize>()
                + per_opt_choices.len().saturating_sub(1);
            if min_serialized_len > MAX_MODEL_ID_LEN {
                continue;
            }

            let mut indices = vec![0usize; per_opt_choices.len()];
            let mut emitted_for_entry = 0usize;
            let mut visited_for_entry = 0usize;
            loop {
                if out.len() >= MAX_DISCOVERED_MODELS
                    || visited_for_entry >= MAX_DISJOINT_ATTEMPTS_PER_ENTRY
                {
                    break;
                }
                visited_for_entry += 1;

                let pairs: Vec<(&str, &str)> = per_opt_choices
                    .iter()
                    .enumerate()
                    .map(|(i, (k, vals))| (*k, vals[indices[i]]))
                    .collect();
                let variant_id = format_concrete_variant_id(&model.id, &pairs);
                if variant_id.len() <= MAX_MODEL_ID_LEN && emitted_ids.insert(variant_id.clone()) {
                    let is_default = model.is_default && !emitted_default;
                    if is_default {
                        emitted_default = true;
                    }
                    out.push(AgentModelOption {
                        id: variant_id,
                        display_name: format_concrete_variant_display_name(
                            &model.display_name,
                            &model.options,
                            &pairs,
                        ),
                        description: model.description.clone(),
                        is_default,
                        options: Vec::new(),
                    });
                    emitted_for_entry += 1;
                    if emitted_for_entry >= MAX_MODEL_OPTION_CHOICES {
                        break;
                    }
                }
                let mut pos = per_opt_choices.len();
                let mut done = false;
                while pos > 0 {
                    pos -= 1;
                    indices[pos] += 1;
                    if indices[pos] < per_opt_choices[pos].1.len() {
                        break;
                    }
                    indices[pos] = 0;
                    if pos == 0 {
                        done = true;
                    }
                }
                if done {
                    break;
                }
            }
        }
    }
    out
}

const SAFE_ACP_INHERITED_ENV: &[&str] = &["PATH", "LANG", "LC_ALL", "TERM", "TZ", "TMPDIR"];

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

fn remaining_budget(deadline: tokio::time::Instant) -> Result<Duration, RemoteModelsListResult> {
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

fn resolve_validated_binary(ctx: &ModelDiscoveryContext) -> Result<String, RemoteModelsListResult> {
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

fn prepare_isolated_home(ctx: &ModelDiscoveryContext) -> Result<PathBuf, RemoteModelsListResult> {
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

async fn verify_cli_binary_and_auth(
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

async fn discover_codex_managed_local(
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
    if !ctx.cli_transport.binary_exists(&binary) {
        return RemoteModelsListResult {
            status: AgentModelsStatus::BinaryMissing,
            models: Vec::new(),
            error: Some(format!("CLI binary `{binary}` was not found on this host.")),
        };
    }

    let status_rem = match remaining_budget(deadline) {
        Ok(r) => r,
        Err(res) => return res,
    };
    let mut status_spec = build_official_status_spec(
        RuntimeKind::Codex,
        binary.clone(),
        Some(isolated_home.clone()),
    );
    status_spec.timeout = status_spec.timeout.min(status_rem);
    let authenticated = match ctx.cli_transport.run_command(status_spec).await {
        Ok(out) => is_cli_authenticated(RuntimeKind::Codex, &out),
        Err(err) => {
            return RemoteModelsListResult {
                status: AgentModelsStatus::Error,
                models: Vec::new(),
                error: Some(sanitize_model_error(
                    &format!("Failed probing harness auth status: {err}"),
                    secrets,
                )),
            };
        }
    };

    let sup_cfg = ManagedCodexConfig {
        binary,
        isolated_home_dir: Some(isolated_home),
        mcp_bin: ctx.mcp_bin.clone(),
        ..ManagedCodexConfig::default()
    };

    if authenticated {
        let (supervisor, prev) = {
            let mut map = ctx
                .managed_codex_agents
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(existing) = map.get(&ctx.agent_id)
                && existing.config() == &sup_cfg
            {
                (Arc::clone(existing), None)
            } else {
                let fresh = Arc::new(
                    ManagedCodexSupervisor::with_transport(
                        sup_cfg,
                        Arc::clone(&ctx.codex_transport),
                    )
                    .with_tracked_ports(Arc::clone(&ctx.active_managed_ports)),
                );
                let old = map.insert(ctx.agent_id.clone(), Arc::clone(&fresh));
                (fresh, old)
            }
        };
        if let Some(old) = prev {
            old.shutdown().await;
        }

        let start_rem = match remaining_budget(deadline) {
            Ok(r) => r,
            Err(res) => return res,
        };
        let (ws_url, auth_token) =
            match tokio::time::timeout(start_rem, supervisor.ensure_ws_endpoint()).await {
                Ok(Ok(ep)) => ep,
                Ok(Err(err)) => {
                    return RemoteModelsListResult {
                        status: AgentModelsStatus::Error,
                        models: Vec::new(),
                        error: Some(sanitize_model_error(
                            &format!("Failed starting managed Codex app-server: {err}"),
                            secrets,
                        )),
                    };
                }
                Err(_) => {
                    return RemoteModelsListResult {
                        status: AgentModelsStatus::Error,
                        models: Vec::new(),
                        error: Some(
                            "Timed out while starting managed Codex app-server.".to_string(),
                        ),
                    };
                }
            };

        let rem = match remaining_budget(deadline) {
            Ok(r) => r,
            Err(res) => return res,
        };
        let token_str = auth_token.as_ref().map(|t| t.expose());
        return codex_ws_list_models(&ws_url, token_str, true, &[], rem).await;
    }

    // Unauthenticated path: `codex app-server` often serves its full model catalog before OAuth
    // sign-in. Query via an ephemeral supervisor (never stored in `ctx.managed_codex_agents`) and
    // always shut it down before returning; fall back cleanly to `AuthRequired` if empty or failed.
    let ephemeral =
        ManagedCodexSupervisor::with_transport(sup_cfg, Arc::clone(&ctx.codex_transport))
            .with_tracked_ports(Arc::clone(&ctx.active_managed_ports));

    let auth_required_fallback = || RemoteModelsListResult {
        status: AgentModelsStatus::AuthRequired,
        models: Vec::new(),
        error: Some(
            "Sign in to this agent's harness first to discover available models.".to_string(),
        ),
    };

    let Ok(start_rem) = remaining_budget(deadline) else {
        ephemeral.shutdown().await;
        return auth_required_fallback();
    };
    let ep_res = tokio::time::timeout(start_rem, ephemeral.ensure_ws_endpoint()).await;
    let outcome = match ep_res {
        Ok(Ok((ws_url, auth_token))) => match remaining_budget(deadline) {
            Ok(rem) => {
                let token_str = auth_token.as_ref().map(|t| t.expose());
                let listed = codex_ws_list_models(&ws_url, token_str, true, &[], rem).await;
                if listed.status == AgentModelsStatus::Ok && !listed.models.is_empty() {
                    RemoteModelsListResult {
                        status: AgentModelsStatus::Ok,
                        models: listed.models,
                        error: None,
                    }
                } else {
                    auth_required_fallback()
                }
            }
            Err(_) => auth_required_fallback(),
        },
        _ => auth_required_fallback(),
    };
    ephemeral.shutdown().await;
    outcome
}

async fn discover_codex_external_ws(
    ctx: &ModelDiscoveryContext,
    secrets: &[&str],
    deadline: tokio::time::Instant,
) -> RemoteModelsListResult {
    let Some(ws_url) = ctx
        .ws_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return RemoteModelsListResult {
            status: AgentModelsStatus::AuthRequired,
            models: Vec::new(),
            error: Some("Codex external WebSocket URL is not configured.".to_string()),
        };
    };

    let managed_ports: Vec<u16> = ctx
        .active_managed_ports
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .keys()
        .copied()
        .collect();

    if let Err(err) = validate_codex_ws_url_for_policy(
        ws_url,
        ctx.allow_local_external_ws,
        &ctx.allowed_codex_ws_hosts,
        &managed_ports,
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

    let rem = match remaining_budget(deadline) {
        Ok(r) => r,
        Err(res) => return res,
    };
    codex_ws_list_models(
        ws_url,
        ctx.api_secret.as_ref().map(|s| s.expose()),
        ctx.allow_local_external_ws,
        &managed_ports,
        rem,
    )
    .await
}

/// Queries Codex App Server's `model/list` JSON-RPC method over a DNS-pinned WebSocket connection,
/// paginating `nextCursor` up to [`MAX_CODEX_MODEL_PAGES`] and [`MAX_DISCOVERED_MODELS`].
pub async fn codex_ws_list_models(
    ws_url: &str,
    auth_token: Option<&str>,
    allow_local_or_private: bool,
    forbidden_loopback_ports: &[u16],
    timeout: Duration,
) -> RemoteModelsListResult {
    let secrets: Vec<&str> = auth_token.into_iter().filter(|s| !s.is_empty()).collect();
    let parsed_ws = match Url::parse(ws_url) {
        Ok(u) if matches!(u.scheme(), "ws" | "wss") => u,
        _ => {
            return RemoteModelsListResult {
                status: AgentModelsStatus::Error,
                models: Vec::new(),
                error: Some("Invalid Codex WebSocket URL.".to_string()),
            };
        }
    };

    let validated_addrs = match resolve_and_validate_ws_addrs(
        &parsed_ws,
        allow_local_or_private,
        forbidden_loopback_ports,
    )
    .await
    {
        Ok(addrs) => addrs,
        Err(reason) => {
            return RemoteModelsListResult {
                status: AgentModelsStatus::Error,
                models: Vec::new(),
                error: Some(sanitize_model_error(&reason, &secrets)),
            };
        }
    };

    let mut ws_req = match parsed_ws.as_str().into_client_request() {
        Ok(req) => req,
        Err(err) => {
            return RemoteModelsListResult {
                status: AgentModelsStatus::Error,
                models: Vec::new(),
                error: Some(sanitize_model_error(&err.to_string(), &secrets)),
            };
        }
    };
    if let Some(token) = auth_token.filter(|t| !t.is_empty()) {
        let Ok(mut val) = HeaderValue::from_str(&format!("Bearer {token}")) else {
            return RemoteModelsListResult {
                status: AgentModelsStatus::Error,
                models: Vec::new(),
                error: Some("Invalid Codex WebSocket authorization header.".to_string()),
            };
        };
        val.set_sensitive(true);
        ws_req.headers_mut().insert(AUTHORIZATION, val);
    }

    let mut ws_cfg = WebSocketConfig::default();
    ws_cfg.max_message_size = Some(MAX_MODELS_WS_FRAME_BYTES);
    ws_cfg.max_frame_size = Some(MAX_MODELS_WS_FRAME_BYTES);

    let deadline = tokio::time::Instant::now() + timeout;
    let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
    let mut ws = match connect_pinned_ws(ws_req, &validated_addrs, ws_cfg, rem).await {
        Ok(stream) => stream,
        Err(reason) => {
            let status = if looks_like_auth_error(&reason) {
                AgentModelsStatus::AuthRequired
            } else {
                AgentModelsStatus::Error
            };
            return RemoteModelsListResult {
                status,
                models: Vec::new(),
                error: Some(sanitize_model_error(&reason, &secrets)),
            };
        }
    };

    // 1. JSON-RPC `initialize` + `initialized` handshake.
    let init_msg = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "clientInfo": {
                "name": "dispatch",
                "title": "Dispatch",
                "version": env!("CARGO_PKG_VERSION"),
            },
            "capabilities": {
                "experimentalApi": true,
            }
        }
    });
    if let Err(err) = send_ws_json(&mut ws, &init_msg, deadline).await {
        return RemoteModelsListResult {
            status: AgentModelsStatus::Error,
            models: Vec::new(),
            error: Some(sanitize_model_error(&err, &secrets)),
        };
    }
    match read_ws_jsonrpc_response(&mut ws, 1, deadline).await {
        Ok(Ok(_)) => {}
        Ok(Err(rpc_err)) => {
            let status = if looks_like_auth_error(&rpc_err) {
                AgentModelsStatus::AuthRequired
            } else {
                AgentModelsStatus::Error
            };
            let _ = tokio::time::timeout(Duration::from_millis(250), ws.close(None)).await;
            return RemoteModelsListResult {
                status,
                models: Vec::new(),
                error: Some(sanitize_model_error(&rpc_err, &secrets)),
            };
        }
        Err(err) => {
            let _ = tokio::time::timeout(Duration::from_millis(250), ws.close(None)).await;
            return RemoteModelsListResult {
                status: AgentModelsStatus::Error,
                models: Vec::new(),
                error: Some(sanitize_model_error(&err, &secrets)),
            };
        }
    }

    let initialized_notif = json!({
        "jsonrpc": "2.0",
        "method": "initialized",
        "params": {}
    });
    if let Err(err) = send_ws_json(&mut ws, &initialized_notif, deadline).await {
        let _ = tokio::time::timeout(Duration::from_millis(250), ws.close(None)).await;
        return RemoteModelsListResult {
            status: AgentModelsStatus::Error,
            models: Vec::new(),
            error: Some(sanitize_model_error(&err, &secrets)),
        };
    }

    // 2. Paginated `model/list` queries (`includeHidden: false`).
    let mut collected = Vec::new();
    let mut cursor: Option<String> = None;
    let mut seen_cursors: HashSet<String> = HashSet::new();

    for page in 0..MAX_CODEX_MODEL_PAGES {
        if collected.len() >= MAX_DISCOVERED_MODELS {
            break;
        }
        let req_id = (page as u64) + 2;
        let mut params = serde_json::Map::new();
        params.insert("includeHidden".to_string(), Value::Bool(false));
        if let Some(ref cur) = cursor {
            params.insert("cursor".to_string(), Value::String(cur.clone()));
        }
        let req_msg = json!({
            "jsonrpc": "2.0",
            "id": req_id,
            "method": "model/list",
            "params": Value::Object(params),
        });
        if let Err(err) = send_ws_json(&mut ws, &req_msg, deadline).await {
            let _ = tokio::time::timeout(Duration::from_millis(250), ws.close(None)).await;
            return RemoteModelsListResult {
                status: AgentModelsStatus::Error,
                models: Vec::new(),
                error: Some(sanitize_model_error(&err, &secrets)),
            };
        }

        match read_ws_jsonrpc_response(&mut ws, req_id, deadline).await {
            Ok(Ok(result_val)) => {
                collected.extend(parse_codex_model_list_response(&result_val));
                let next = result_val
                    .get("nextCursor")
                    .or_else(|| result_val.get("next_cursor"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string);
                match next {
                    Some(next_cur) if seen_cursors.insert(next_cur.clone()) => {
                        cursor = Some(next_cur);
                    }
                    _ => break,
                }
            }
            Ok(Err(rpc_err)) => {
                let status = if looks_like_auth_error(&rpc_err) {
                    AgentModelsStatus::AuthRequired
                } else {
                    AgentModelsStatus::Error
                };
                let _ = tokio::time::timeout(Duration::from_millis(250), ws.close(None)).await;
                return RemoteModelsListResult {
                    status,
                    models: Vec::new(),
                    error: Some(sanitize_model_error(&rpc_err, &secrets)),
                };
            }
            Err(err) => {
                let _ = tokio::time::timeout(Duration::from_millis(250), ws.close(None)).await;
                return RemoteModelsListResult {
                    status: AgentModelsStatus::Error,
                    models: Vec::new(),
                    error: Some(sanitize_model_error(&err, &secrets)),
                };
            }
        }
    }

    let _ = tokio::time::timeout(Duration::from_millis(250), ws.close(None)).await;
    RemoteModelsListResult {
        status: AgentModelsStatus::Ok,
        models: normalize_and_cap_models(collected),
        error: None,
    }
}

async fn send_ws_json(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    payload: &Value,
    deadline: tokio::time::Instant,
) -> Result<(), String> {
    let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
    if rem.is_zero() {
        return Err("Timed out sending Codex model/list request".to_string());
    }
    let text = serde_json::to_string(payload).map_err(|e| e.to_string())?;
    tokio::time::timeout(rem, ws.send(WsMessage::Text(text.into())))
        .await
        .map_err(|_| "Timed out sending Codex model/list request".to_string())?
        .map_err(|e| format!("Codex WebSocket send failed: {e}"))
}

async fn read_ws_jsonrpc_response(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    expected_id: u64,
    deadline: tokio::time::Instant,
) -> Result<Result<Value, String>, String> {
    loop {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        if rem.is_zero() {
            return Err("Timed out awaiting Codex model/list response".to_string());
        }
        let next = tokio::time::timeout(rem, ws.next())
            .await
            .map_err(|_| "Timed out awaiting Codex model/list response".to_string())?;
        match next {
            Some(Ok(WsMessage::Text(txt))) => {
                let Ok(val) = serde_json::from_str::<Value>(txt.as_str()) else {
                    continue;
                };
                if val.get("id").and_then(Value::as_u64) != Some(expected_id) {
                    continue;
                }
                if let Some(err_obj) = val.get("error") {
                    let msg = err_obj
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("Codex app-server returned an error");
                    return Ok(Err(msg.to_string()));
                }
                return Ok(Ok(val.get("result").cloned().unwrap_or(Value::Null)));
            }
            Some(Ok(WsMessage::Ping(payload))) => {
                let _ = tokio::time::timeout(
                    Duration::from_millis(500),
                    ws.send(WsMessage::Pong(payload)),
                )
                .await;
            }
            Some(Ok(WsMessage::Pong(_))) => {}
            Some(Ok(WsMessage::Close(_))) | None => {
                return Err("Codex WebSocket closed before returning model list".to_string());
            }
            Some(Ok(WsMessage::Binary(_))) | Some(Ok(WsMessage::Frame(_))) => {}
            Some(Err(err)) => {
                return Err(format!("Codex WebSocket read error: {err}"));
            }
        }
    }
}

async fn discover_antigravity_local(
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

async fn discover_cursor_local(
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

async fn discover_cursor_cloud_api(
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

#[derive(Default)]
struct AcpProbeCancelState {
    cancelled: bool,
    pgid: Option<u32>,
    in_flight_signals: usize,
}

type SharedAcpProbeCancel = Arc<(StdMutex<AcpProbeCancelState>, Condvar)>;

/// Decrements `in_flight_signals` and wakes any waiter in [`AcpProbeProcessGuard::terminate_now`]
/// once a `terminate_probe_pgid` call finishes (even on unwind). If dropped BEFORE termination
/// ran (e.g., cleanup thread failed to spawn or was dropped during shutdown), restores `st.pgid`
/// so [`AcpProbeProcessGuard::terminate_now`] never deadlocks and still terminates descendants.
struct SignalFlightGuard {
    shared: SharedAcpProbeCancel,
    pgid: Option<u32>,
}

impl SignalFlightGuard {
    fn run_and_finish(mut self) {
        if let Some(pgid) = self.pgid.take() {
            terminate_probe_pgid(pgid);
        }
        // `Drop` decrements `in_flight_signals` and wakes waiters without restoring `pgid`.
    }
}

impl Drop for SignalFlightGuard {
    fn drop(&mut self) {
        let (lock, cvar) = &*self.shared;
        let mut st = lock.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(pgid) = self.pgid.take() {
            st.pgid.get_or_insert(pgid);
        }
        st.in_flight_signals = st.in_flight_signals.saturating_sub(1);
        cvar.notify_all();
    }
}

/// Async-future drop guard guaranteeing that cancelling or timing out
/// [`probe_acp_available_models`] marks the probe cancelled and dispatches PGID termination on a
/// dedicated OS thread (avoiding blocking Tokio workers or starving Tokio's blocking pool), with
/// an inline fallback if thread creation fails.
struct AcpProbeAsyncCancelGuard {
    shared: SharedAcpProbeCancel,
}

impl Drop for AcpProbeAsyncCancelGuard {
    fn drop(&mut self) {
        let (lock, _cvar) = &*self.shared;
        let pgid = {
            let mut st = lock.lock().unwrap_or_else(|e| e.into_inner());
            st.cancelled = true;
            match st.pgid.take() {
                Some(pgid) => {
                    st.in_flight_signals += 1;
                    Some(pgid)
                }
                None => None,
            }
        };
        if let Some(pgid) = pgid {
            let shared = Arc::clone(&self.shared);
            let spawn_res = std::thread::Builder::new()
                .name("acp-probe-cancel".to_string())
                .spawn({
                    let shared = Arc::clone(&shared);
                    move || {
                        SignalFlightGuard {
                            shared,
                            pgid: Some(pgid),
                        }
                        .run_and_finish();
                    }
                });
            if spawn_res.is_err() {
                // `in_flight_signals` stayed held across the failed spawn; run cleanup inline now.
                SignalFlightGuard {
                    shared,
                    pgid: Some(pgid),
                }
                .run_and_finish();
            }
        }
    }
}

/// RAII process-group terminator for short-lived ACP stdio probe subprocesses.
/// Uses `st.pgid.take()` as the sole permission to signal the PGID and loops until BOTH
/// `st.pgid.is_none()` AND `st.in_flight_signals == 0` BEFORE reaping `child` via `wait()`,
/// preventing PID-reuse races and draining any restored `pgid`.
struct AcpProbeProcessGuard {
    shared: SharedAcpProbeCancel,
    child: Option<Child>,
}

impl AcpProbeProcessGuard {
    fn terminate_now(&mut self) {
        let (lock, cvar) = &*self.shared;
        loop {
            let pgid = {
                let mut st = lock.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(pgid) = st.pgid.take() {
                    st.in_flight_signals += 1;
                    Some(pgid)
                } else if st.in_flight_signals > 0 {
                    let _st = cvar.wait(st).unwrap_or_else(|e| e.into_inner());
                    continue;
                } else {
                    break;
                }
            };
            if let Some(pgid) = pgid {
                SignalFlightGuard {
                    shared: Arc::clone(&self.shared),
                    pgid: Some(pgid),
                }
                .run_and_finish();
            }
        }
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl Drop for AcpProbeProcessGuard {
    fn drop(&mut self) {
        self.terminate_now();
    }
}

fn terminate_probe_pgid(pgid: u32) {
    let _ = signal_process_group(pgid, "TERM");
    if !process_group_is_empty(pgid) {
        let _ = signal_process_group(pgid, "KILL");
    }
}

/// Spawns a bounded one-shot ACP stdio subprocess (`initialize` -> `session/new`) inside
/// `isolated_home` to read `result.models.availableModels[]` as a fallback when CLI model listing
/// is unavailable or empty.
pub async fn probe_acp_available_models(
    runtime_kind: RuntimeKind,
    binary: &str,
    args: &[&str],
    isolated_home: &Path,
    timeout: Duration,
) -> Result<Vec<AgentModelOption>, String> {
    let binary_owned = binary.to_string();
    let args_owned: Vec<String> = args.iter().map(|s| (*s).to_string()).collect();
    let home_owned = isolated_home.to_path_buf();
    let cancel_shared: SharedAcpProbeCancel = Arc::new((
        StdMutex::new(AcpProbeCancelState::default()),
        Condvar::new(),
    ));
    let _async_cancel_guard = AcpProbeAsyncCancelGuard {
        shared: Arc::clone(&cancel_shared),
    };
    let worker_shared = Arc::clone(&cancel_shared);

    let handle = tokio::task::spawn_blocking(move || {
        probe_acp_available_models_blocking(
            runtime_kind,
            &binary_owned,
            &args_owned,
            &home_owned,
            timeout,
            worker_shared,
        )
    });

    match tokio::time::timeout(timeout, handle).await {
        Ok(Ok(res)) => res,
        Ok(Err(_)) => Err("ACP model probe task terminated unexpectedly".to_string()),
        Err(_) => Err("Timed out awaiting ACP model probe response".to_string()),
    }
}

fn probe_acp_available_models_blocking(
    runtime_kind: RuntimeKind,
    binary: &str,
    args: &[String],
    isolated_home: &Path,
    timeout: Duration,
    cancel_shared: SharedAcpProbeCancel,
) -> Result<Vec<AgentModelOption>, String> {
    if cancel_shared
        .0
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .cancelled
    {
        return Err("ACP model probe cancelled".to_string());
    }

    let resolved_home = if isolated_home.is_relative() {
        std::env::current_dir()
            .map_err(|err| format!("failed resolving isolated home working directory: {err}"))?
            .join(isolated_home)
    } else {
        isolated_home.to_path_buf()
    };
    let xdg_config = resolved_home.join("config");
    let xdg_cache = resolved_home.join("cache");
    let tmp_dir = resolved_home.join("tmp");
    for dir in [&resolved_home, &xdg_config, &xdg_cache, &tmp_dir] {
        ensure_persistent_restricted_dir(dir)
            .map_err(|err| format!("failed preparing isolated ACP probe directory: {err}"))?;
    }

    let mut cmd = Command::new(binary);
    cmd.args(args)
        .current_dir(&resolved_home)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());

    cmd.env_clear();
    for key in SAFE_ACP_INHERITED_ENV {
        if *key == "PATH" {
            if let Some(val) = sanitized_absolute_path_env() {
                cmd.env("PATH", val);
            }
        } else if let Ok(val) = std::env::var(key) {
            cmd.env(key, val);
        }
    }
    cmd.env("HOME", &resolved_home)
        .env("XDG_CONFIG_HOME", &xdg_config)
        .env("XDG_CACHE_HOME", &xdg_cache)
        .env("TMPDIR", &tmp_dir)
        .env("NO_COLOR", "1");
    if runtime_kind == RuntimeKind::Codex {
        let codex_home = resolved_home.join(".codex");
        ensure_persistent_restricted_dir(&codex_home)
            .map_err(|err| format!("failed preparing isolated CODEX_HOME directory: {err}"))?;
        cmd.env("CODEX_HOME", &codex_home);
    }

    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt as _;
        cmd.process_group(0);
    }

    // Re-check cancellation right before spawning.
    if cancel_shared
        .0
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .cancelled
    {
        return Err("ACP model probe cancelled".to_string());
    }

    let mut child = cmd
        .spawn()
        .map_err(|err| format!("failed spawning ACP model probe `{binary}`: {err}"))?;
    let pgid = Some(child.id());

    // Atomically register `pgid` OR immediately reap if cancelled while `spawn()` was in flight.
    {
        let mut st = cancel_shared.0.lock().unwrap_or_else(|e| e.into_inner());
        if st.cancelled {
            drop(st);
            if let Some(p) = pgid {
                terminate_probe_pgid(p);
            }
            let _ = child.kill();
            let _ = child.wait();
            return Err("ACP model probe cancelled".to_string());
        }
        st.pgid = pgid;
    }

    let mut stdin = child
        .stdin
        .take()
        .ok_or_else(|| "ACP probe child missing stdin".to_string())?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| "ACP probe child missing stdout".to_string())?;
    let mut guard = AcpProbeProcessGuard {
        shared: cancel_shared,
        child: Some(child),
    };

    let mut reader = StdBufReader::new(stdout);
    let deadline = Instant::now() + timeout;

    let client_capabilities = if runtime_kind == RuntimeKind::CursorCloud {
        json!({
            "_meta": {
                "parameterizedModelPicker": true,
            }
        })
    } else {
        json!({})
    };

    let init_line = serde_json::to_string(&json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": 1,
            "clientCapabilities": client_capabilities,
            "clientInfo": {
                "name": "dispatch",
                "version": env!("CARGO_PKG_VERSION"),
            }
        }
    }))
    .map_err(|e| e.to_string())?;

    write_acp_line(&mut stdin, &init_line, deadline)?;
    let init_val = match read_acp_jsonrpc_response(&mut reader, 1, deadline)? {
        Ok(val) => val,
        Err((_code, rpc_err)) => {
            guard.terminate_now();
            return Err(rpc_err);
        }
    };

    // Cursor ACP (`cursor-agent acp`) advertises `cursor_login` in `initialize.result.authMethods`
    // and requires an explicit `authenticate` call before querying models or opening sessions.
    let mut next_rpc_id: u64 = 2;
    if runtime_kind == RuntimeKind::CursorCloud
        && acp_advertises_auth_method(&init_val, "cursor_login")
    {
        let auth_id = next_rpc_id;
        next_rpc_id += 1;
        let auth_line = serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "id": auth_id,
            "method": "authenticate",
            "params": {
                "methodId": "cursor_login",
            }
        }))
        .map_err(|e| e.to_string())?;
        write_acp_line(&mut stdin, &auth_line, deadline)?;
        if let Err((_code, rpc_err)) = read_acp_jsonrpc_response(&mut reader, auth_id, deadline)? {
            guard.terminate_now();
            return Err(rpc_err);
        }
    }

    // Cursor ACP supports `cursor/list_available_models` returning clean base models with rich
    // per-model `configOptions` (context, reasoning_effort, effort, fast, optimize_for, thinking).
    // Fall back to `session/new` only if the method is unsupported (`-32601`) or returns empty/error.
    if runtime_kind == RuntimeKind::CursorCloud {
        let list_id = next_rpc_id;
        next_rpc_id += 1;
        let list_line = serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "id": list_id,
            "method": "cursor/list_available_models",
            "params": {}
        }))
        .map_err(|e| e.to_string())?;
        write_acp_line(&mut stdin, &list_line, deadline)?;
        match read_acp_jsonrpc_response(&mut reader, list_id, deadline)? {
            Ok(result_val) => {
                let models = parse_cursor_list_available_models(&result_val);
                if !models.is_empty() {
                    guard.terminate_now();
                    return Ok(models);
                }
            }
            Err((_code, rpc_err)) => {
                if looks_like_auth_error(&rpc_err) {
                    guard.terminate_now();
                    return Err(rpc_err);
                }
            }
        }
    }

    let session_new_id = next_rpc_id;
    let session_new_line = serde_json::to_string(&json!({
        "jsonrpc": "2.0",
        "id": session_new_id,
        "method": "session/new",
        "params": {
            "cwd": resolved_home.to_string_lossy(),
            "mcpServers": [],
        }
    }))
    .map_err(|e| e.to_string())?;

    write_acp_line(&mut stdin, &session_new_line, deadline)?;
    let session_res = read_acp_jsonrpc_response(&mut reader, session_new_id, deadline)?;
    guard.terminate_now();

    match session_res {
        Ok(result_val) => Ok(normalize_and_cap_models(parse_acp_session_new_models(
            &result_val,
        ))),
        Err((_code, rpc_err)) => Err(rpc_err),
    }
}

fn acp_advertises_auth_method(init_result: &Value, method_id: &str) -> bool {
    init_result
        .get("authMethods")
        .or_else(|| init_result.get("auth_methods"))
        .and_then(Value::as_array)
        .is_some_and(|methods| {
            methods.iter().any(|entry| {
                entry
                    .get("id")
                    .or_else(|| entry.get("methodId"))
                    .and_then(Value::as_str)
                    == Some(method_id)
            })
        })
}

fn write_acp_line(
    stdin: &mut std::process::ChildStdin,
    line: &str,
    deadline: Instant,
) -> Result<(), String> {
    if Instant::now() >= deadline {
        return Err("Timed out writing to ACP model probe".to_string());
    }
    let mut payload = String::with_capacity(line.len() + 1);
    payload.push_str(line);
    payload.push('\n');
    stdin
        .write_all(payload.as_bytes())
        .and_then(|()| stdin.flush())
        .map_err(|err| format!("Failed writing to ACP model probe: {err}"))
}

fn read_acp_jsonrpc_response<R: BufRead>(
    reader: &mut R,
    expected_id: u64,
    deadline: Instant,
) -> Result<Result<Value, (Option<i64>, String)>, String> {
    let mut buf = Vec::new();
    let mut total_bytes_read: usize = 0;
    loop {
        buf.clear();
        if Instant::now() >= deadline {
            return Err("Timed out awaiting ACP model probe response".to_string());
        }
        let n = reader
            .by_ref()
            .take((MAX_ACP_PROBE_LINE_BYTES + 1) as u64)
            .read_until(b'\n', &mut buf)
            .map_err(|err| format!("Failed reading ACP model probe output: {err}"))?;
        if n == 0 {
            return Err("ACP model probe exited before returning a response".to_string());
        }
        if buf.len() > MAX_ACP_PROBE_LINE_BYTES {
            return Err("ACP model probe emitted an oversized JSON-RPC line".to_string());
        }
        total_bytes_read = total_bytes_read.saturating_add(n);
        if total_bytes_read > MAX_ACP_PROBE_TOTAL_BYTES {
            return Err("ACP model probe exceeded maximum output budget".to_string());
        }
        let Ok(line) = std::str::from_utf8(&buf) else {
            continue;
        };
        let trimmed = line.trim();
        if !trimmed.starts_with('{') {
            continue;
        }
        let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        if val.get("id").and_then(Value::as_u64) != Some(expected_id) {
            continue;
        }
        if let Some(err_obj) = val.get("error") {
            let code = err_obj.get("code").and_then(Value::as_i64);
            let msg = err_obj
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("ACP server returned an error");
            return Ok(Err((code, msg.to_string())));
        }
        return Ok(Ok(val.get("result").cloned().unwrap_or(Value::Null)));
    }
}

/// Parses Cursor ACP's `cursor/list_available_models` response (`result.models[]`) including
/// structured per-model `configOptions` (context window, effort/reasoning, fast mode, etc.).
pub fn parse_cursor_list_available_models(result_val: &Value) -> Vec<AgentModelOption> {
    let Some(arr) = result_val
        .get("models")
        .and_then(Value::as_array)
        .or_else(|| result_val.as_array())
    else {
        return Vec::new();
    };

    let mut out = Vec::new();
    for item in arr {
        let Some(obj) = item.as_object() else {
            continue;
        };
        if obj.get("hidden").and_then(Value::as_bool) == Some(true) {
            continue;
        }
        let Some(id) = obj
            .get("value")
            .or_else(|| obj.get("id"))
            .or_else(|| obj.get("modelId"))
            .or_else(|| obj.get("model_id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let display_name = obj
            .get("name")
            .or_else(|| obj.get("displayName"))
            .or_else(|| obj.get("display_name"))
            .and_then(Value::as_str)
            .map(strip_control_and_invisible_chars)
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| id.to_string());
        let description = obj
            .get("description")
            .and_then(Value::as_str)
            .map(strip_control_and_invisible_chars)
            .filter(|s| !s.is_empty());
        let explicit_default = obj
            .get("isDefault")
            .or_else(|| obj.get("is_default"))
            .or_else(|| obj.get("default"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let is_default = explicit_default || id == "auto-smart" || id == "auto";
        let options = obj
            .get("configOptions")
            .or_else(|| obj.get("config_options"))
            .and_then(Value::as_array)
            .map(|opts| parse_cursor_config_options(opts))
            .unwrap_or_default();

        out.push(AgentModelOption {
            id: id.to_string(),
            display_name,
            description,
            is_default,
            options,
        });
    }
    normalize_and_cap_models(out)
}

fn parse_cursor_config_options(raw_options: &[Value]) -> Vec<AgentModelCapabilityOption> {
    let mut out = Vec::new();
    for entry in raw_options {
        if out.len() >= MAX_MODEL_CAPABILITY_OPTIONS {
            break;
        }
        let Some(obj) = entry.as_object() else {
            continue;
        };
        let Some(id) = obj
            .get("id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        if id.eq_ignore_ascii_case("mode")
            || id.eq_ignore_ascii_case("model")
            || !is_supported_model_param_key(id)
        {
            continue;
        }
        let Some(choices_arr) = obj
            .get("options")
            .or_else(|| obj.get("values"))
            .and_then(Value::as_array)
        else {
            continue;
        };
        let mut values = Vec::new();
        for choice in choices_arr {
            if values.len() >= MAX_MODEL_OPTION_CHOICES {
                break;
            }
            if let Some(val_str) = choice.as_str() {
                let v = val_str.trim();
                if !v.is_empty() {
                    values.push(AgentModelOptionChoice {
                        value: v.to_string(),
                        label: v.to_string(),
                        description: None,
                    });
                }
                continue;
            }
            let Some(cobj) = choice.as_object() else {
                continue;
            };
            let Some(val) = cobj
                .get("value")
                .or_else(|| cobj.get("id"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                continue;
            };
            let label = cobj
                .get("name")
                .or_else(|| cobj.get("label"))
                .and_then(Value::as_str)
                .map(strip_control_and_invisible_chars)
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| val.to_string());
            let description = cobj
                .get("description")
                .and_then(Value::as_str)
                .map(strip_control_and_invisible_chars)
                .filter(|s| !s.is_empty());
            values.push(AgentModelOptionChoice {
                value: val.to_string(),
                label,
                description,
            });
        }
        if values.is_empty() {
            continue;
        }
        let name = obj
            .get("name")
            .or_else(|| obj.get("label"))
            .and_then(Value::as_str)
            .map(strip_control_and_invisible_chars)
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| id.to_string());
        let category = obj
            .get("category")
            .and_then(Value::as_str)
            .map(strip_control_and_invisible_chars)
            .filter(|s| !s.is_empty());
        let default_value = obj
            .get("currentValue")
            .or_else(|| obj.get("current_value"))
            .or_else(|| obj.get("defaultValue"))
            .or_else(|| obj.get("default_value"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        out.push(AgentModelCapabilityOption {
            id: id.to_string(),
            name,
            category,
            default_value,
            values,
        });
    }
    out
}

/// Parses ACP `session/new` `result.models.availableModels[]` (and `currentModelId`).
pub fn parse_acp_session_new_models(result_val: &Value) -> Vec<AgentModelOption> {
    let models_obj = result_val.get("models").unwrap_or(result_val);
    let current_id = models_obj
        .get("currentModelId")
        .or_else(|| models_obj.get("current_model_id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let Some(arr) = models_obj
        .get("availableModels")
        .or_else(|| models_obj.get("available_models"))
        .and_then(Value::as_array)
    else {
        return parse_models_json_value(models_obj);
    };

    let mut out = Vec::new();
    for item in arr {
        if item.get("hidden").and_then(Value::as_bool) == Some(true) {
            continue;
        }
        let Some(id) = item
            .get("modelId")
            .or_else(|| item.get("model_id"))
            .or_else(|| item.get("id"))
            .or_else(|| item.get("model"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let raw_display_name = item
            .get("name")
            .or_else(|| item.get("displayName"))
            .or_else(|| item.get("display_name"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(id);
        let display_name = format_acp_model_display_name(id, raw_display_name);
        let description = item
            .get("description")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let explicit_default = item
            .get("isDefault")
            .or_else(|| item.get("is_default"))
            .or_else(|| item.get("default"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let is_default = explicit_default || current_id == Some(id);
        out.push(AgentModelOption {
            id: id.to_string(),
            display_name,
            description,
            is_default,
            options: Vec::new(),
        });
    }
    normalize_and_cap_models(out)
}

/// Formats bracket-parameterized ACP model IDs (e.g. `grok-4.6[effort=high,fast=true]`) into
/// readable dropdown labels (`grok-4.6 (effort=high, fast=true)`) when `raw_display_name` omits
/// the parameter suffix, while keeping `<option value>` bound to the exact ACP `modelId`.
fn format_acp_model_display_name(id: &str, raw_display_name: &str) -> String {
    if !raw_display_name.contains('[')
        && !raw_display_name.contains('(')
        && let Some((_base, rest)) = id.split_once('[')
        && let Some(params) = rest.strip_suffix(']')
    {
        let trimmed_params = params.trim();
        if !trimmed_params.is_empty() {
            let formatted_params = trimmed_params
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .collect::<Vec<_>>()
                .join(", ");
            if !formatted_params.is_empty() {
                return format!("{raw_display_name} ({formatted_params})");
            }
        }
    }
    raw_display_name.to_string()
}

/// Parses Codex `app-server` `model/list` responses (`result.data[]` / `models[]`), extracting
/// per-model `supportedReasoningEfforts`, `defaultReasoningEffort`, and fast/priority service
/// tier options into [`AgentModelCapabilityOption`] entries.
pub fn parse_codex_model_list_response(val: &Value) -> Vec<AgentModelOption> {
    parse_models_json_value(val)
}

fn format_codex_effort_label(effort: &str) -> String {
    match effort.trim().to_ascii_lowercase().as_str() {
        "minimal" => "Minimal".to_string(),
        "low" => "Low".to_string(),
        "medium" => "Medium".to_string(),
        "high" => "High".to_string(),
        "xhigh" => "Extra High".to_string(),
        "max" => "Max".to_string(),
        "ultra" => "Ultra".to_string(),
        "persistent" => "Persistent".to_string(),
        other => {
            let mut chars = other.chars();
            match chars.next() {
                Some(first) => format!("{}{}", first.to_ascii_uppercase(), chars.as_str()),
                None => effort.to_string(),
            }
        }
    }
}

fn parse_codex_model_options(
    obj: &serde_json::Map<String, Value>,
) -> Vec<AgentModelCapabilityOption> {
    let mut options = Vec::new();

    if let Some(efforts_arr) = obj
        .get("supportedReasoningEfforts")
        .or_else(|| obj.get("supported_reasoning_efforts"))
        .and_then(Value::as_array)
    {
        let mut values = Vec::new();
        for entry in efforts_arr {
            if values.len() >= MAX_MODEL_OPTION_CHOICES {
                break;
            }
            if let Some(raw_effort) = entry.as_str() {
                let eff = raw_effort.trim();
                if !eff.is_empty() {
                    values.push(AgentModelOptionChoice {
                        value: eff.to_string(),
                        label: format_codex_effort_label(eff),
                        description: None,
                    });
                }
                continue;
            }
            let Some(eobj) = entry.as_object() else {
                continue;
            };
            let Some(eff) = eobj
                .get("reasoningEffort")
                .or_else(|| eobj.get("reasoning_effort"))
                .or_else(|| eobj.get("effort"))
                .or_else(|| eobj.get("value"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                continue;
            };
            let description = eobj
                .get("description")
                .and_then(Value::as_str)
                .map(strip_control_and_invisible_chars)
                .filter(|s| !s.is_empty());
            values.push(AgentModelOptionChoice {
                value: eff.to_string(),
                label: format_codex_effort_label(eff),
                description,
            });
        }
        if !values.is_empty() {
            let default_value = obj
                .get("defaultReasoningEffort")
                .or_else(|| obj.get("default_reasoning_effort"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            options.push(AgentModelCapabilityOption {
                id: "effort".to_string(),
                name: "Effort".to_string(),
                category: Some("thought_level".to_string()),
                default_value,
                values,
            });
        }
    }

    let mut priority_description: Option<String> = None;
    let has_priority_service_tier = obj
        .get("serviceTiers")
        .or_else(|| obj.get("service_tiers"))
        .and_then(Value::as_array)
        .is_some_and(|tiers| {
            tiers.iter().any(|entry| {
                if let Some(s) = entry.as_str() {
                    return s.trim().eq_ignore_ascii_case("priority");
                }
                if let Some(tobj) = entry.as_object() {
                    let is_priority = tobj
                        .get("id")
                        .or_else(|| tobj.get("tier"))
                        .and_then(Value::as_str)
                        .is_some_and(|s| s.trim().eq_ignore_ascii_case("priority"));
                    if is_priority && priority_description.is_none() {
                        priority_description = tobj
                            .get("description")
                            .and_then(Value::as_str)
                            .map(strip_control_and_invisible_chars)
                            .filter(|s| !s.is_empty());
                    }
                    return is_priority;
                }
                false
            })
        });
    let has_fast_speed_tier = obj
        .get("additionalSpeedTiers")
        .or_else(|| obj.get("additional_speed_tiers"))
        .and_then(Value::as_array)
        .is_some_and(|tiers| {
            tiers.iter().any(|entry| {
                entry
                    .as_str()
                    .is_some_and(|s| s.trim().eq_ignore_ascii_case("fast"))
            })
        });

    if has_priority_service_tier || has_fast_speed_tier {
        let default_is_priority = obj
            .get("defaultServiceTier")
            .or_else(|| obj.get("default_service_tier"))
            .and_then(Value::as_str)
            .is_some_and(|s| s.trim().eq_ignore_ascii_case("priority"));
        options.push(AgentModelCapabilityOption {
            id: "fast".to_string(),
            name: "Fast Mode".to_string(),
            category: Some("fast_mode".to_string()),
            default_value: Some(if default_is_priority {
                "true".to_string()
            } else {
                "false".to_string()
            }),
            values: vec![
                AgentModelOptionChoice {
                    value: "false".to_string(),
                    label: "Off".to_string(),
                    description: None,
                },
                AgentModelOptionChoice {
                    value: "true".to_string(),
                    label: "Fast".to_string(),
                    description: priority_description,
                },
            ],
        });
    }

    options
}

/// Parses structured JSON model lists from Codex `model/list`, Cursor Cloud `/v0/models`,
/// or JSON-formatted CLI output.
pub fn parse_models_json_value(val: &Value) -> Vec<AgentModelOption> {
    if let Some(models_obj) = val.get("models").and_then(Value::as_object)
        && (models_obj.contains_key("availableModels")
            || models_obj.contains_key("available_models"))
    {
        return parse_acp_session_new_models(val);
    }

    let items = if let Some(arr) = val.as_array() {
        arr
    } else if let Some(arr) = val.get("data").and_then(Value::as_array) {
        arr
    } else if let Some(arr) = val.get("models").and_then(Value::as_array) {
        arr
    } else if let Some(arr) = val.get("availableModels").and_then(Value::as_array) {
        arr
    } else if let Some(arr) = val.get("available_models").and_then(Value::as_array) {
        arr
    } else {
        return Vec::new();
    };

    let current_id = val
        .get("currentModelId")
        .or_else(|| val.get("current_model_id"))
        .or_else(|| val.get("defaultModel"))
        .or_else(|| val.get("default_model"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let mut out = Vec::new();
    for item in items {
        if let Some(id_str) = item.as_str() {
            let trimmed = id_str.trim();
            if !trimmed.is_empty() {
                out.push(AgentModelOption {
                    id: trimmed.to_string(),
                    display_name: trimmed.to_string(),
                    description: None,
                    is_default: current_id == Some(trimmed),
                    options: Vec::new(),
                });
            }
            continue;
        }
        let Some(obj) = item.as_object() else {
            continue;
        };
        if obj.get("hidden").and_then(Value::as_bool) == Some(true) {
            continue;
        }
        let Some(id) = obj
            .get("id")
            .or_else(|| obj.get("model"))
            .or_else(|| obj.get("modelId"))
            .or_else(|| obj.get("model_id"))
            .or_else(|| obj.get("slug"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let display_name = obj
            .get("displayName")
            .or_else(|| obj.get("display_name"))
            .or_else(|| obj.get("name"))
            .or_else(|| obj.get("label"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(id)
            .to_string();
        let description = obj
            .get("description")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let explicit_default = obj
            .get("isDefault")
            .or_else(|| obj.get("is_default"))
            .or_else(|| obj.get("default"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let is_default = explicit_default || current_id == Some(id);
        let options = if let Some(cfg_opts) = obj
            .get("configOptions")
            .or_else(|| obj.get("config_options"))
            .and_then(Value::as_array)
        {
            parse_cursor_config_options(cfg_opts)
        } else {
            parse_codex_model_options(obj)
        };
        out.push(AgentModelOption {
            id: id.to_string(),
            display_name,
            description,
            is_default,
            options,
        });
    }
    normalize_and_cap_models(out)
}

/// Strips ANSI CSI and OSC escape sequences from CLI output.
pub fn strip_ansi_codes(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == 0x1b && i + 1 < bytes.len() {
            match bytes[i + 1] {
                b'[' => {
                    i += 2;
                    while i < bytes.len() {
                        let b = bytes[i];
                        i += 1;
                        if (0x40..=0x7e).contains(&b) {
                            break;
                        }
                    }
                    continue;
                }
                b']' => {
                    i += 2;
                    while i < bytes.len() {
                        if bytes[i] == 0x07 {
                            i += 1;
                            break;
                        }
                        if bytes[i] == 0x1b && i + 1 < bytes.len() && bytes[i + 1] == b'\\' {
                            i += 2;
                            break;
                        }
                        i += 1;
                    }
                    continue;
                }
                _ => {
                    if bytes[i + 1].is_ascii() {
                        i += 2;
                    } else {
                        i += 1;
                    }
                    continue;
                }
            }
        }
        if let Some(ch) = input[i..].chars().next() {
            out.push(ch);
            i += ch.len_utf8();
        } else {
            break;
        }
    }
    out
}

/// Parses `cursor-agent --list-models` output (JSON or human-readable `id - Name (default)` lines).
pub fn parse_cursor_models_output(stdout: &str, _stderr: &str) -> Vec<AgentModelOption> {
    let clean = strip_ansi_codes(stdout);
    let trimmed = clean.trim();
    if (trimmed.starts_with('{') || trimmed.starts_with('['))
        && let Ok(val) = serde_json::from_str::<Value>(trimmed)
    {
        return parse_models_json_value(&val);
    }
    parse_cli_model_lines(&clean)
}

/// Parses `agy models` output (JSON, `id - Name (default)`, or tabular human-readable lines).
pub fn parse_agy_models_output(stdout: &str, _stderr: &str) -> Vec<AgentModelOption> {
    let clean = strip_ansi_codes(stdout);
    let trimmed = clean.trim();
    if (trimmed.starts_with('{') || trimmed.starts_with('['))
        && let Ok(val) = serde_json::from_str::<Value>(trimmed)
    {
        return parse_models_json_value(&val);
    }
    parse_cli_model_lines(&clean)
}

fn parse_cli_model_lines(clean: &str) -> Vec<AgentModelOption> {
    let mut out = Vec::new();
    for raw_line in clean.lines() {
        let mut line = raw_line.trim();
        if line.is_empty() {
            continue;
        }
        // Skip box/table dividers.
        if line
            .chars()
            .all(|c| matches!(c, '-' | '=' | '_' | '─' | '━' | '═' | '+' | '|' | ' '))
        {
            continue;
        }
        let lower = line.to_ascii_lowercase();
        if is_cli_header_or_status_line(&lower) {
            continue;
        }

        // Strip common leading bullet / selection markers (`* `, `• `, `- `, `▸ `, `> `, `✓ `).
        let mut marked_default = false;
        for prefix in ["* ", "• ", "- ", "▸ ", "> ", "✓ ", "✔ "] {
            if let Some(rest) = line.strip_prefix(prefix) {
                if matches!(prefix, "* " | "✓ " | "✔ ") {
                    marked_default = true;
                }
                line = rest.trim_start();
                break;
            }
        }
        if line.is_empty() {
            continue;
        }

        // Check for `(default)` / `(current)` / `[default]` tags anywhere on the line.
        let (line_without_tags, tag_default) = strip_default_tags(line);
        let is_default = marked_default || tag_default;
        let line_clean = line_without_tags.trim();
        if line_clean.is_empty() {
            continue;
        }

        // Pattern 1: `model-id - Display Name` (also supports ` — ` and ` – `).
        if let Some((left, right)) = split_dash_separator(line_clean) {
            let id = left.trim();
            if is_valid_model_slug(id) {
                let display_name = right.trim();
                out.push(AgentModelOption {
                    id: id.to_string(),
                    display_name: if display_name.is_empty() {
                        id.to_string()
                    } else {
                        display_name.to_string()
                    },
                    description: None,
                    is_default,
                    options: Vec::new(),
                });
                continue;
            }
        }

        // Pattern 2: Tab or multi-space column layout (`model-id   Display Name   Description`).
        let cols = split_columns(line_clean);
        if cols.len() >= 2 && is_valid_model_slug(cols[0]) {
            let id = cols[0];
            let display_name = cols[1];
            let description = if cols.len() >= 3 {
                let joined = cols[2..].join(" — ");
                if joined.is_empty() {
                    None
                } else {
                    Some(joined)
                }
            } else {
                None
            };
            out.push(AgentModelOption {
                id: id.to_string(),
                display_name: display_name.to_string(),
                description,
                is_default,
                options: Vec::new(),
            });
            continue;
        }

        // Pattern 3: Single bare model slug on a line (e.g. `gemini-2.5-pro`).
        if !line_clean.contains(char::is_whitespace) && is_valid_model_slug(line_clean) {
            out.push(AgentModelOption {
                id: line_clean.to_string(),
                display_name: line_clean.to_string(),
                description: None,
                is_default,
                options: Vec::new(),
            });
        }
    }
    normalize_and_cap_models(out)
}

fn is_cli_header_or_status_line(lower: &str) -> bool {
    lower.starts_with("available models")
        || lower.starts_with("fetching ")
        || lower.starts_with("loading ")
        || lower.starts_with("connecting ")
        || lower.starts_with("tip:")
        || lower.starts_with("note:")
        || lower.starts_with("usage:")
        || lower.starts_with("use ")
        || lower.starts_with("run ")
        || lower.starts_with("no models")
        || lower.starts_with("error:")
        || lower.starts_with("warning:")
        || lower.starts_with("model ")
        || lower.starts_with("model\t")
        || lower.starts_with("id ")
        || lower.starts_with("id\t")
        || lower == "models:"
        || lower == "models"
}

fn strip_default_tags(input: &str) -> (String, bool) {
    let mut is_default = false;
    let mut current = input.to_string();
    for tag in [
        "(default)",
        "(Default)",
        "(DEFAULT)",
        "[default]",
        "(current)",
        "(Current)",
        "(active)",
        "(default, current)",
        "(current, default)",
    ] {
        if current.contains(tag) {
            if tag.to_ascii_lowercase().contains("default") {
                is_default = true;
            }
            current = current.replace(tag, "");
        }
    }
    (current, is_default)
}

fn split_dash_separator(line: &str) -> Option<(&str, &str)> {
    for sep in [" - ", " — ", " – "] {
        if let Some((l, r)) = line.split_once(sep) {
            return Some((l, r));
        }
    }
    None
}

fn split_columns(line: &str) -> Vec<&str> {
    if line.contains('\t') {
        return line
            .split('\t')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
    }
    // Split on runs of 2 or more ASCII spaces.
    let mut cols = Vec::new();
    let mut start = 0usize;
    let bytes = line.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b' ' && i + 1 < bytes.len() && bytes[i + 1] == b' ' {
            let seg = line[start..i].trim();
            if !seg.is_empty() {
                cols.push(seg);
            }
            while i < bytes.len() && bytes[i] == b' ' {
                i += 1;
            }
            start = i;
        } else {
            i += 1;
        }
    }
    let tail = line[start..].trim();
    if !tail.is_empty() {
        cols.push(tail);
    }
    cols
}

fn is_valid_model_slug(candidate: &str) -> bool {
    if candidate.is_empty() || candidate.len() > MAX_MODEL_ID_LEN {
        return false;
    }
    let mut chars = candidate.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !first.is_ascii_alphanumeric() {
        return false;
    }
    // Require either a hyphen/dot/slash/underscore/colon OR be a known short slug like `auto`/`o3`/`o4`.
    let has_separator = candidate
        .chars()
        .any(|c| matches!(c, '-' | '.' | '/' | '_' | ':' | '+'));
    let all_allowed = candidate
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '.' | '/' | '_' | ':' | '+'));
    if !all_allowed {
        return false;
    }
    if has_separator {
        return true;
    }
    // Allow short alphanumeric model IDs such as `auto`, `o1`, `o3`, `o4`, `sonnet`, `opus`, `haiku`
    // while avoiding obvious English header/prose words.
    let lower = candidate.to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "auto" | "o1" | "o3" | "o4" | "sonnet" | "opus" | "haiku" | "composer" | "default"
    ) || (candidate.len() <= 24 && candidate.chars().any(|c| c.is_ascii_digit()))
}

fn looks_like_auth_error(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    lower.contains("not logged in")
        || lower.contains("not authenticated")
        || lower.contains("unauthorized")
        || lower.contains("unauthenticated")
        || lower.contains("authentication required")
        || lower.contains("please sign in")
        || lower.contains("please login")
        || lower.contains("invalid api key")
        || lower.contains("401 ")
        || lower.contains("http 401")
}

/// Deduplicates, sanitizes, and caps discovered model options (including nested capability options).
pub fn normalize_and_cap_models(raw: Vec<AgentModelOption>) -> Vec<AgentModelOption> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for item in raw {
        if out.len() >= MAX_DISCOVERED_MODELS {
            break;
        }
        let id = item.id.trim();
        if id.is_empty()
            || id.len() > MAX_MODEL_ID_LEN
            || id.chars().any(|c| c.is_control() || c.is_whitespace())
        {
            continue;
        }
        if !seen.insert(id.to_string()) {
            continue;
        }
        let display_raw = strip_control_and_invisible_chars(item.display_name.trim());
        let display_name = if display_raw.is_empty() {
            id.to_string()
        } else {
            truncate_chars(&display_raw, MAX_MODEL_DISPLAY_NAME_LEN)
        };
        let description = item
            .description
            .as_deref()
            .map(str::trim)
            .map(strip_control_and_invisible_chars)
            .filter(|s| !s.is_empty())
            .map(|s| truncate_chars(&s, MAX_MODEL_DESCRIPTION_LEN));
        let options = normalize_and_cap_capability_options(item.options);
        out.push(AgentModelOption {
            id: id.to_string(),
            display_name,
            description,
            is_default: item.is_default,
            options,
        });
    }
    out
}

fn is_valid_option_token(token: &str, max_len: usize) -> bool {
    !token.is_empty()
        && token.len() <= max_len
        && !token.chars().any(|c| {
            c.is_control()
                || c.is_whitespace()
                || is_invisible_format_char(c)
                || matches!(c, '[' | ']' | ',' | '=')
        })
}

fn normalize_and_cap_capability_options(
    raw: Vec<AgentModelCapabilityOption>,
) -> Vec<AgentModelCapabilityOption> {
    let mut seen_opts = HashSet::new();
    let mut out = Vec::new();
    for opt in raw {
        if out.len() >= MAX_MODEL_CAPABILITY_OPTIONS {
            break;
        }
        let opt_id = opt.id.trim();
        if !is_valid_option_token(opt_id, MAX_OPTION_ID_LEN)
            || is_reserved_model_param_key(opt_id)
            || !is_supported_model_param_key(opt_id)
        {
            continue;
        }
        let opt_dim = canonical_model_param_dimension(opt_id);
        if seen_opts.contains(&opt_dim) {
            continue;
        }
        let mut seen_vals = HashSet::new();
        let mut values = Vec::new();
        for choice in opt.values {
            if values.len() >= MAX_MODEL_OPTION_CHOICES {
                break;
            }
            let val = choice.value.trim();
            if !is_valid_option_token(val, MAX_OPTION_VALUE_LEN) {
                continue;
            }
            if !seen_vals.insert(val.to_string()) {
                continue;
            }
            let label_clean = strip_control_and_invisible_chars(choice.label.trim());
            let label = if label_clean.is_empty() {
                val.to_string()
            } else {
                truncate_chars(&label_clean, MAX_OPTION_LABEL_LEN)
            };
            let description = choice
                .description
                .as_deref()
                .map(str::trim)
                .map(strip_control_and_invisible_chars)
                .filter(|s| !s.is_empty())
                .map(|s| truncate_chars(&s, MAX_MODEL_DESCRIPTION_LEN));
            values.push(AgentModelOptionChoice {
                value: val.to_string(),
                label,
                description,
            });
        }
        if values.is_empty() {
            continue;
        }
        seen_opts.insert(opt_dim);
        let name_clean = strip_control_and_invisible_chars(opt.name.trim());
        let name = if name_clean.is_empty() {
            opt_id.to_string()
        } else {
            truncate_chars(&name_clean, MAX_OPTION_LABEL_LEN)
        };
        let category = opt
            .category
            .as_deref()
            .map(str::trim)
            .map(strip_control_and_invisible_chars)
            .filter(|s| !s.is_empty())
            .map(|s| truncate_chars(&s, MAX_OPTION_ID_LEN));
        let default_value = opt
            .default_value
            .as_deref()
            .map(str::trim)
            .filter(|v| values.iter().any(|c| c.value == *v))
            .map(str::to_string);
        out.push(AgentModelCapabilityOption {
            id: opt_id.to_string(),
            name,
            category,
            default_value,
            values,
        });
    }
    out
}

fn is_invisible_format_char(c: char) -> bool {
    matches!(
        c,
        '\u{00AD}'
            | '\u{034F}'
            | '\u{061C}'
            | '\u{180E}'
            | '\u{200B}'..='\u{200F}'
            | '\u{202A}'..='\u{202E}'
            | '\u{2060}'..='\u{206F}'
            | '\u{FEFF}'
    )
}

fn strip_control_and_invisible_chars(input: &str) -> String {
    input
        .chars()
        .filter(|c| !is_invisible_format_char(*c))
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect::<String>()
        .trim()
        .to_string()
}

fn truncate_chars(input: &str, max_chars: usize) -> String {
    if input.chars().count() <= max_chars {
        input.to_string()
    } else {
        let mut s: String = input.chars().take(max_chars.saturating_sub(1)).collect();
        s.push('…');
        s
    }
}

pub(crate) fn sanitize_model_error(raw: &str, secrets: &[&str]) -> String {
    let scrubbed = redact_secrets(raw, secrets);
    let redacted = Redactor::new()
        .redact_str(scrubbed.trim())
        .redacted_str()
        .unwrap_or("model discovery failed")
        .to_string();
    truncate_chars(redacted.trim(), MAX_ERROR_LEN)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    #[test]
    fn strip_ansi_codes_removes_csi_and_osc_sequences() {
        let raw = "\x1b[1;32mgpt-5\x1b[0m - \x1b]0;title\x07GPT-5 \x1b[2m(default)\x1b[0m";
        assert_eq!(strip_ansi_codes(raw), "gpt-5 - GPT-5 (default)");
    }

    #[test]
    fn parse_cursor_models_output_handles_human_text_ansi_and_tags() {
        let sample = "\
\x1b[2mLoading models...\x1b[0m
Available models

\x1b[32mauto\x1b[0m - Auto
gpt-5 - GPT-5 (default)
claude-4-sonnet - Claude 4 Sonnet (current)
claude-4-sonnet - Duplicate Ignored
Tip: Use --model <id> to override.
";
        let models = parse_cursor_models_output(sample, "");
        assert_eq!(models.len(), 3);
        assert_eq!(models[0].id, "auto");
        assert_eq!(models[0].display_name, "Auto");
        assert!(!models[0].is_default);
        assert_eq!(models[1].id, "gpt-5");
        assert_eq!(models[1].display_name, "GPT-5");
        assert!(models[1].is_default);
        assert_eq!(models[2].id, "claude-4-sonnet");
        assert_eq!(models[2].display_name, "Claude 4 Sonnet");
        assert!(!models[2].is_default);
    }

    #[test]
    fn parse_agy_models_output_handles_table_bullets_and_json() {
        let table = "\
Fetching available models...
MODEL                   NAME                  DESCRIPTION
----------------------------------------------------------------
* gemini-2.5-pro        Gemini 2.5 Pro        High reasoning model
  gemini-2.5-flash      Gemini 2.5 Flash      Fast general model
  claude-sonnet-4-5 - Claude Sonnet 4.5 (default)
";
        let models = parse_agy_models_output(table, "");
        assert_eq!(models.len(), 3);
        assert_eq!(models[0].id, "gemini-2.5-pro");
        assert_eq!(models[0].display_name, "Gemini 2.5 Pro");
        assert_eq!(
            models[0].description.as_deref(),
            Some("High reasoning model")
        );
        assert!(models[0].is_default);
        assert_eq!(models[1].id, "gemini-2.5-flash");
        assert!(!models[1].is_default);
        assert_eq!(models[2].id, "claude-sonnet-4-5");
        assert_eq!(models[2].display_name, "Claude Sonnet 4.5");
        assert!(models[2].is_default);

        let json_out = r#"{"models":[{"id":"gemini-3-pro","displayName":"Gemini 3 Pro","isDefault":true},{"id":"internal-hidden","hidden":true}]}"#;
        let json_models = parse_agy_models_output(json_out, "");
        assert_eq!(json_models.len(), 1);
        assert_eq!(json_models[0].id, "gemini-3-pro");
        assert!(json_models[0].is_default);
    }

    #[test]
    fn parse_acp_session_new_models_maps_available_models_and_current() {
        let val = json!({
            "sessionId": "sess_1",
            "models": {
                "currentModelId": "gemini-2.5-pro",
                "availableModels": [
                    {
                        "modelId": "gemini-2.5-pro",
                        "name": "Gemini 2.5 Pro",
                        "description": "Primary reasoning model"
                    },
                    {
                        "modelId": "gemini-2.5-flash",
                        "name": "Gemini 2.5 Flash"
                    }
                ]
            }
        });
        let models = parse_acp_session_new_models(&val);
        assert_eq!(models.len(), 2);
        assert_eq!(models[0].id, "gemini-2.5-pro");
        assert!(models[0].is_default);
        assert_eq!(models[1].id, "gemini-2.5-flash");
        assert!(!models[1].is_default);
    }

    #[tokio::test]
    async fn codex_ws_list_models_paginates_filters_hidden_and_maps_defaults() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept");
            let mut ws = tokio_tungstenite::accept_async(stream)
                .await
                .expect("ws accept");
            while let Some(Ok(WsMessage::Text(txt))) = ws.next().await {
                let msg: Value = serde_json::from_str(txt.as_str()).expect("json");
                let method = msg.get("method").and_then(Value::as_str).unwrap_or("");
                let id = msg.get("id").cloned();
                match method {
                    "initialize" => {
                        let resp = json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "serverInfo": { "name": "mock-codex" } }
                        });
                        ws.send(WsMessage::Text(resp.to_string().into()))
                            .await
                            .unwrap();
                    }
                    "initialized" => {}
                    "model/list" => {
                        let cursor = msg
                            .get("params")
                            .and_then(|p| p.get("cursor"))
                            .and_then(Value::as_str);
                        let resp = if cursor.is_none() {
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "data": [
                                        {
                                            "id": "gpt-5.3-codex",
                                            "displayName": "GPT-5.3 Codex",
                                            "description": "Default coding model",
                                            "isDefault": true,
                                            "hidden": false
                                        },
                                        {
                                            "id": "secret-hidden-model",
                                            "displayName": "Hidden",
                                            "hidden": true
                                        }
                                    ],
                                    "nextCursor": "page-2"
                                }
                            })
                        } else {
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "data": [
                                        {
                                            "id": "gpt-5.3-codex",
                                            "displayName": "Duplicate Page 2"
                                        },
                                        {
                                            "id": "o4-mini",
                                            "displayName": "o4-mini",
                                            "isDefault": false
                                        }
                                    ],
                                    "nextCursor": null
                                }
                            })
                        };
                        ws.send(WsMessage::Text(resp.to_string().into()))
                            .await
                            .unwrap();
                    }
                    _ => {}
                }
            }
        });

        let ws_url = format!("ws://{addr}");
        let res = codex_ws_list_models(&ws_url, None, true, &[], Duration::from_secs(5)).await;
        assert_eq!(res.status, AgentModelsStatus::Ok);
        assert!(res.error.is_none());
        assert_eq!(res.models.len(), 2);
        assert_eq!(res.models[0].id, "gpt-5.3-codex");
        assert_eq!(res.models[0].display_name, "GPT-5.3 Codex");
        assert!(res.models[0].is_default);
        assert_eq!(res.models[1].id, "o4-mini");
        assert!(!res.models[1].is_default);
        let _ = server.await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn probe_acp_available_models_reads_session_new_and_exits_cleanly() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().expect("tempdir");
        let script_path = dir.path().join("mock-acp.sh");
        let script = r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}\n'
      ;;
    *'"method":"session/new"'*)
      printf '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"s1","models":{"currentModelId":"gemini-2.5-pro","availableModels":[{"modelId":"gemini-2.5-pro","name":"Gemini 2.5 Pro"},{"modelId":"gemini-2.5-flash","name":"Gemini 2.5 Flash"}]}}}\n'
      ;;
  esac
done
"#;
        std::fs::write(&script_path, script).expect("write script");
        std::fs::set_permissions(&script_path, std::fs::Permissions::from_mode(0o700))
            .expect("chmod");

        let models = probe_acp_available_models(
            RuntimeKind::Antigravity,
            script_path.to_str().unwrap(),
            &[],
            dir.path(),
            Duration::from_secs(5),
        )
        .await
        .expect("acp probe should succeed");
        assert_eq!(models.len(), 2);
        assert_eq!(models[0].id, "gemini-2.5-pro");
        assert!(models[0].is_default);
        assert_eq!(models[1].id, "gemini-2.5-flash");
        assert!(!models[1].is_default);
        assert!(dir.path().join("config").is_dir());
        assert!(dir.path().join("cache").is_dir());
        assert!(dir.path().join("tmp").is_dir());
    }

    #[test]
    fn strip_ansi_codes_handles_non_ascii_after_esc_without_panic() {
        assert_eq!(strip_ansi_codes("\x1bé"), "é");
        assert_eq!(strip_ansi_codes("\x1b[32mhéllo\x1b[0m\x1b🚀"), "héllo🚀");
    }

    #[test]
    fn read_acp_jsonrpc_response_rejects_oversized_line_and_total_budget() {
        let oversized = vec![b'a'; MAX_ACP_PROBE_LINE_BYTES + 64];
        let mut cursor = std::io::Cursor::new(oversized);
        let err =
            read_acp_jsonrpc_response(&mut cursor, 1, Instant::now() + Duration::from_secs(5))
                .expect_err("oversized ACP line must be rejected");
        assert!(err.contains("oversized"), "unexpected error: {err}");

        // Multiple skipped valid-length lines exceeding MAX_ACP_PROBE_TOTAL_BYTES must fail cleanly.
        let mut spam = Vec::with_capacity(MAX_ACP_PROBE_TOTAL_BYTES + 4096);
        let chunk = format!("{}\n", "x".repeat(64 * 1024));
        while spam.len() <= MAX_ACP_PROBE_TOTAL_BYTES + 1024 {
            spam.extend_from_slice(chunk.as_bytes());
        }
        let mut spam_cursor = std::io::Cursor::new(spam);
        let budget_err =
            read_acp_jsonrpc_response(&mut spam_cursor, 1, Instant::now() + Duration::from_secs(5))
                .expect_err("cumulative ACP output exceeding budget must be rejected");
        assert!(
            budget_err.contains("output budget"),
            "unexpected error: {budget_err}"
        );
    }

    #[test]
    fn signal_flight_guard_drop_before_run_restores_pgid_and_wakes_condvar() {
        let shared: SharedAcpProbeCancel = Arc::new((
            StdMutex::new(AcpProbeCancelState {
                cancelled: true,
                pgid: None,
                in_flight_signals: 1,
            }),
            Condvar::new(),
        ));

        let waiter_shared = Arc::clone(&shared);
        let waiter = std::thread::spawn(move || {
            let (lock, cvar) = &*waiter_shared;
            let mut st = lock.lock().unwrap();
            let (guard, timeout_res) = cvar
                .wait_timeout_while(st, Duration::from_secs(3), |s| s.in_flight_signals > 0)
                .unwrap();
            st = guard;
            assert!(
                !timeout_res.timed_out(),
                "condvar waiter must wake when SignalFlightGuard drops"
            );
            assert_eq!(st.in_flight_signals, 0);
            assert_eq!(st.pgid, Some(424242));
        });

        // Drop without running `run_and_finish()` -> simulates cleanup closure dropped before exec.
        let guard = SignalFlightGuard {
            shared: Arc::clone(&shared),
            pgid: Some(424242),
        };
        drop(guard);

        waiter.join().expect("waiter thread completes cleanly");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn probe_acp_cancel_drop_terminates_stalled_probe_without_deadlock() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().expect("tempdir");
        let pid_file = dir.path().join("stalled.pid");
        let script_path = dir.path().join("stalled-acp.sh");
        let script = format!(
            "#!/bin/sh\nprintf '%s\\n' \"$$\" > \"{}\"\nexec sleep 30\n",
            pid_file.display()
        );
        std::fs::write(&script_path, script).expect("write script");
        std::fs::set_permissions(&script_path, std::fs::Permissions::from_mode(0o700))
            .expect("chmod");

        let binary = script_path.to_string_lossy().to_string();
        let home = dir.path().to_path_buf();
        let probe_handle = tokio::spawn(async move {
            probe_acp_available_models(
                RuntimeKind::Antigravity,
                &binary,
                &[],
                &home,
                Duration::from_secs(30),
            )
            .await
        });

        // Wait until the child actually spawns and writes its PID/PGID to disk.
        let pid: u32 = {
            let deadline = Instant::now() + Duration::from_secs(3);
            loop {
                if let Ok(raw) = std::fs::read_to_string(&pid_file)
                    && let Ok(parsed) = raw.trim().parse::<u32>()
                {
                    break parsed;
                }
                assert!(
                    Instant::now() < deadline,
                    "stalled ACP child failed to spawn and write PID file"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };

        // Abort/drop the probe future mid-flight -> AcpProbeAsyncCancelGuard must terminate PGID.
        probe_handle.abort();
        let _ = probe_handle.await;

        let cleanup_deadline = Instant::now() + Duration::from_secs(3);
        while !process_group_is_empty(pid) {
            assert!(
                Instant::now() < cleanup_deadline,
                "cancelled ACP probe process group {pid} was not terminated promptly"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn probe_acp_available_models_cursor_authenticates_with_cursor_login_before_session_new()
    {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().expect("tempdir");
        let script_path = dir.path().join("mock-cursor-acp.sh");
        let script = r#"#!/bin/sh
authed=0
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"authMethods":[{"id":"cursor_login","name":"Cursor Login"}]}}\n'
      ;;
    *'"method":"authenticate"'*'"methodId":"cursor_login"'*)
      authed=1
      printf '{"jsonrpc":"2.0","id":2,"result":{"authenticated":true}}\n'
      ;;
    *'"method":"cursor/list_available_models"'*)
      printf '{"jsonrpc":"2.0","id":3,"error":{"code":-32601,"message":"Method not found"}}\n'
      ;;
    *'"method":"session/new"'*)
      if [ "$authed" -eq 1 ]; then
        printf '{"jsonrpc":"2.0","id":4,"result":{"sessionId":"s_cur","models":{"currentModelId":"claude-4-sonnet","availableModels":[{"modelId":"claude-4-sonnet","name":"Claude 4 Sonnet"},{"modelId":"gpt-5","name":"GPT-5"}]}}}\n'
      else
        printf '{"jsonrpc":"2.0","id":2,"error":{"code":-32000,"message":"Authentication required. Call authenticate(cursor_login) first."}}\n'
      fi
      ;;
  esac
done
"#;
        std::fs::write(&script_path, script).expect("write script");
        std::fs::set_permissions(&script_path, std::fs::Permissions::from_mode(0o700))
            .expect("chmod");

        let models = probe_acp_available_models(
            RuntimeKind::CursorCloud,
            script_path.to_str().unwrap(),
            &[],
            dir.path(),
            Duration::from_secs(5),
        )
        .await
        .expect("cursor ACP probe must call authenticate(cursor_login) before session/new");
        assert_eq!(models.len(), 2);
        assert_eq!(models[0].id, "claude-4-sonnet");
        assert!(models[0].is_default);
        assert_eq!(models[1].id, "gpt-5");
    }

    struct UnauthenticatedMockCli;

    #[async_trait::async_trait]
    impl ProviderCliTransport for UnauthenticatedMockCli {
        fn binary_exists(&self, binary: &str) -> bool {
            binary == "codex"
        }

        async fn run_command(
            &self,
            _spec: CliCommandSpec,
        ) -> Result<crate::runtime::CliCommandOutput, crate::runtime::ProviderAuthError> {
            Ok(crate::runtime::CliCommandOutput {
                exit_code: Some(1),
                stdout: "Not logged in\n".to_string(),
                stderr: String::new(),
            })
        }

        async fn spawn_login(
            &self,
            _spec: crate::runtime::CliLoginSpec,
        ) -> Result<Box<dyn crate::runtime::ProviderAuthProcess>, crate::runtime::ProviderAuthError>
        {
            Err(crate::runtime::ProviderAuthError::CommandFailed(
                "not used".to_string(),
            ))
        }
    }

    struct MockEphemeralCodexProcess {
        ws_url: String,
        terminated: Arc<std::sync::atomic::AtomicBool>,
    }

    impl crate::runtime::ManagedCodexProcess for MockEphemeralCodexProcess {
        fn ws_url(&self) -> &str {
            &self.ws_url
        }

        fn is_alive(&self) -> bool {
            !self.terminated.load(std::sync::atomic::Ordering::SeqCst)
        }

        fn terminate(&self) {
            self.terminated
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    struct MockEphemeralCodexTransport {
        ws_url: Option<String>,
        terminated: Arc<std::sync::atomic::AtomicBool>,
    }

    #[async_trait::async_trait]
    impl ManagedCodexTransport for MockEphemeralCodexTransport {
        async fn spawn(
            &self,
            _config: &ManagedCodexConfig,
        ) -> Result<Box<dyn crate::runtime::ManagedCodexProcess>, crate::runtime::ChatProviderError>
        {
            match &self.ws_url {
                Some(url) => Ok(Box::new(MockEphemeralCodexProcess {
                    ws_url: url.clone(),
                    terminated: Arc::clone(&self.terminated),
                })),
                None => Err(crate::runtime::ChatProviderError::Unavailable {
                    reason: "spawn failed".to_string(),
                    retryable: false,
                }),
            }
        }
    }

    #[tokio::test]
    async fn discover_codex_managed_local_unauthenticated_uses_ephemeral_supervisor_without_caching()
     {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept");
            let mut ws = tokio_tungstenite::accept_async(stream)
                .await
                .expect("ws accept");
            while let Some(Ok(WsMessage::Text(txt))) = ws.next().await {
                let msg: Value = serde_json::from_str(txt.as_str()).expect("json");
                let method = msg.get("method").and_then(Value::as_str).unwrap_or("");
                let id = msg.get("id").cloned();
                match method {
                    "initialize" => {
                        let resp = json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "serverInfo": { "name": "mock-codex" } }
                        });
                        ws.send(WsMessage::Text(resp.to_string().into()))
                            .await
                            .unwrap();
                    }
                    "model/list" => {
                        let resp = json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "data": [
                                    {
                                        "id": "gpt-5.3-codex",
                                        "displayName": "GPT-5.3 Codex",
                                        "isDefault": true
                                    }
                                ]
                            }
                        });
                        ws.send(WsMessage::Text(resp.to_string().into()))
                            .await
                            .unwrap();
                    }
                    _ => {}
                }
            }
        });

        let dir = tempfile::tempdir().expect("tempdir");
        let terminated = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let managed_map = Arc::new(StdMutex::new(HashMap::new()));
        let res = discover_agent_models(ModelDiscoveryContext {
            agent_id: AgentId::new("agt_unauth_codex").unwrap(),
            runtime_kind: RuntimeKind::Codex,
            mode: MODE_MANAGED_LOCAL.to_string(),
            binary_path: None,
            ws_url: None,
            api_base_url: None,
            api_secret: None,
            data_dir: dir.path().to_path_buf(),
            mcp_bin: "dispatch-mcp".to_string(),
            allow_custom_binaries: false,
            allow_local_external_ws: false,
            allow_insecure_local_urls: false,
            allowed_codex_ws_hosts: Vec::new(),
            allowed_cursor_api_hosts: Vec::new(),
            cli_transport: Arc::new(UnauthenticatedMockCli),
            codex_transport: Arc::new(MockEphemeralCodexTransport {
                ws_url: Some(format!("ws://{addr}")),
                terminated: Arc::clone(&terminated),
            }),
            managed_codex_agents: Arc::clone(&managed_map),
            active_managed_ports: Arc::new(StdMutex::new(HashMap::new())),
        })
        .await;

        assert_eq!(res.status, AgentModelsStatus::Ok);
        assert_eq!(res.models.len(), 1);
        assert_eq!(res.models[0].id, "gpt-5.3-codex");
        assert!(
            managed_map.lock().unwrap().is_empty(),
            "unauthenticated ephemeral supervisor must not be persisted in managed_codex_agents"
        );
        assert!(
            terminated.load(std::sync::atomic::Ordering::SeqCst),
            "ephemeral supervisor must be shut down before returning"
        );
        let _ = server.await;
    }

    #[tokio::test]
    async fn discover_codex_managed_local_unauthenticated_falls_back_to_auth_required_on_empty_or_error()
     {
        let dir = tempfile::tempdir().expect("tempdir");
        let managed_map = Arc::new(StdMutex::new(HashMap::new()));

        // Case 1: Ephemeral supervisor fails to spawn -> falls back to AuthRequired.
        let res_err = discover_agent_models(ModelDiscoveryContext {
            agent_id: AgentId::new("agt_unauth_err").unwrap(),
            runtime_kind: RuntimeKind::Codex,
            mode: MODE_MANAGED_LOCAL.to_string(),
            binary_path: None,
            ws_url: None,
            api_base_url: None,
            api_secret: None,
            data_dir: dir.path().to_path_buf(),
            mcp_bin: "dispatch-mcp".to_string(),
            allow_custom_binaries: false,
            allow_local_external_ws: false,
            allow_insecure_local_urls: false,
            allowed_codex_ws_hosts: Vec::new(),
            allowed_cursor_api_hosts: Vec::new(),
            cli_transport: Arc::new(UnauthenticatedMockCli),
            codex_transport: Arc::new(MockEphemeralCodexTransport {
                ws_url: None,
                terminated: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            }),
            managed_codex_agents: Arc::clone(&managed_map),
            active_managed_ports: Arc::new(StdMutex::new(HashMap::new())),
        })
        .await;
        assert_eq!(res_err.status, AgentModelsStatus::AuthRequired);
        assert!(res_err.models.is_empty());
        assert!(managed_map.lock().unwrap().is_empty());

        // Case 2: Ephemeral supervisor returns empty model list -> falls back to AuthRequired.
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept");
            let mut ws = tokio_tungstenite::accept_async(stream)
                .await
                .expect("ws accept");
            while let Some(Ok(WsMessage::Text(txt))) = ws.next().await {
                let msg: Value = serde_json::from_str(txt.as_str()).expect("json");
                let method = msg.get("method").and_then(Value::as_str).unwrap_or("");
                let id = msg.get("id").cloned();
                if method == "initialize" {
                    ws.send(WsMessage::Text(
                        json!({"jsonrpc":"2.0","id":id,"result":{}})
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                } else if method == "model/list" {
                    ws.send(WsMessage::Text(
                        json!({"jsonrpc":"2.0","id":id,"result":{"data":[]}})
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                }
            }
        });
        let terminated = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let res_empty = discover_agent_models(ModelDiscoveryContext {
            agent_id: AgentId::new("agt_unauth_empty").unwrap(),
            runtime_kind: RuntimeKind::Codex,
            mode: MODE_MANAGED_LOCAL.to_string(),
            binary_path: None,
            ws_url: None,
            api_base_url: None,
            api_secret: None,
            data_dir: dir.path().to_path_buf(),
            mcp_bin: "dispatch-mcp".to_string(),
            allow_custom_binaries: false,
            allow_local_external_ws: false,
            allow_insecure_local_urls: false,
            allowed_codex_ws_hosts: Vec::new(),
            allowed_cursor_api_hosts: Vec::new(),
            cli_transport: Arc::new(UnauthenticatedMockCli),
            codex_transport: Arc::new(MockEphemeralCodexTransport {
                ws_url: Some(format!("ws://{addr}")),
                terminated: Arc::clone(&terminated),
            }),
            managed_codex_agents: Arc::clone(&managed_map),
            active_managed_ports: Arc::new(StdMutex::new(HashMap::new())),
        })
        .await;
        assert_eq!(res_empty.status, AgentModelsStatus::AuthRequired);
        assert!(res_empty.models.is_empty());
        assert!(managed_map.lock().unwrap().is_empty());
        assert!(terminated.load(std::sync::atomic::Ordering::SeqCst));
        let _ = server.await;
    }

    struct FailingStatusMockCli;

    #[async_trait::async_trait]
    impl ProviderCliTransport for FailingStatusMockCli {
        fn binary_exists(&self, binary: &str) -> bool {
            binary == "codex"
        }

        async fn run_command(
            &self,
            _spec: CliCommandSpec,
        ) -> Result<crate::runtime::CliCommandOutput, crate::runtime::ProviderAuthError> {
            Err(crate::runtime::ProviderAuthError::CommandFailed(
                "status probe timed out".to_string(),
            ))
        }

        async fn spawn_login(
            &self,
            _spec: crate::runtime::CliLoginSpec,
        ) -> Result<Box<dyn crate::runtime::ProviderAuthProcess>, crate::runtime::ProviderAuthError>
        {
            Err(crate::runtime::ProviderAuthError::CommandFailed(
                "not used".to_string(),
            ))
        }
    }

    #[tokio::test]
    async fn discover_codex_managed_local_propagates_status_probe_transport_error() {
        let dir = tempfile::tempdir().expect("tempdir");
        let managed_map = Arc::new(StdMutex::new(HashMap::new()));
        let res = discover_agent_models(ModelDiscoveryContext {
            agent_id: AgentId::new("agt_status_err").unwrap(),
            runtime_kind: RuntimeKind::Codex,
            mode: MODE_MANAGED_LOCAL.to_string(),
            binary_path: None,
            ws_url: None,
            api_base_url: None,
            api_secret: None,
            data_dir: dir.path().to_path_buf(),
            mcp_bin: "dispatch-mcp".to_string(),
            allow_custom_binaries: false,
            allow_local_external_ws: false,
            allow_insecure_local_urls: false,
            allowed_codex_ws_hosts: Vec::new(),
            allowed_cursor_api_hosts: Vec::new(),
            cli_transport: Arc::new(FailingStatusMockCli),
            codex_transport: Arc::new(MockEphemeralCodexTransport {
                ws_url: None,
                terminated: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            }),
            managed_codex_agents: Arc::clone(&managed_map),
            active_managed_ports: Arc::new(StdMutex::new(HashMap::new())),
        })
        .await;
        assert_eq!(res.status, AgentModelsStatus::Error);
        assert!(res.models.is_empty());
        assert!(
            res.error
                .as_deref()
                .unwrap_or_default()
                .contains("Failed probing harness auth status"),
            "unexpected error: {:?}",
            res.error
        );
        assert!(managed_map.lock().unwrap().is_empty());
    }

    #[test]
    fn parse_acp_session_new_models_formats_cursor_bracket_params_into_display_names() {
        let val = json!({
            "sessionId": "s_cursor",
            "models": {
                "currentModelId": "auto-smart[optimize_for=balanced]",
                "availableModels": [
                    {
                        "modelId": "auto-smart[optimize_for=balanced]",
                        "name": "Auto"
                    },
                    {
                        "modelId": "grok-4.6[effort=high,fast=true]",
                        "name": "grok-4.6"
                    },
                    {
                        "modelId": "grok-4.6[effort=low]",
                        "name": "grok-4.6 (Low)"
                    }
                ]
            }
        });
        let models = parse_acp_session_new_models(&val);
        assert_eq!(models.len(), 3);
        assert_eq!(models[0].id, "auto-smart[optimize_for=balanced]");
        assert_eq!(models[0].display_name, "Auto (optimize_for=balanced)");
        assert!(models[0].is_default);
        assert_eq!(models[1].id, "grok-4.6[effort=high,fast=true]");
        assert_eq!(models[1].display_name, "grok-4.6 (effort=high, fast=true)");
        assert_eq!(models[2].id, "grok-4.6[effort=low]");
        assert_eq!(models[2].display_name, "grok-4.6 (Low)");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn discover_cursor_local_prefers_acp_models_and_falls_back_to_list_models() {
        use std::os::unix::fs::PermissionsExt;

        struct AuthenticatedCursorMockCli {
            binary: String,
        }

        #[async_trait::async_trait]
        impl ProviderCliTransport for AuthenticatedCursorMockCli {
            fn binary_exists(&self, binary: &str) -> bool {
                binary == self.binary
            }

            async fn run_command(
                &self,
                spec: CliCommandSpec,
            ) -> Result<crate::runtime::CliCommandOutput, crate::runtime::ProviderAuthError>
            {
                if spec.args.first().map(String::as_str) == Some("--list-models") {
                    return Ok(crate::runtime::CliCommandOutput {
                        exit_code: Some(0),
                        stdout: "cursor-cli-fallback - CLI Fallback Model (default)\n".to_string(),
                        stderr: String::new(),
                    });
                }
                Ok(crate::runtime::CliCommandOutput {
                    exit_code: Some(0),
                    stdout: "Logged in as dev@example.com\n".to_string(),
                    stderr: String::new(),
                })
            }

            async fn spawn_login(
                &self,
                _spec: crate::runtime::CliLoginSpec,
            ) -> Result<
                Box<dyn crate::runtime::ProviderAuthProcess>,
                crate::runtime::ProviderAuthError,
            > {
                Err(crate::runtime::ProviderAuthError::CommandFailed(
                    "not used".to_string(),
                ))
            }
        }

        let dir = tempfile::tempdir().expect("tempdir");

        // 1. When ACP binary succeeds, `discover_cursor_local` returns ACP `modelId`s (NOT `--list-models`).
        let acp_script = dir.path().join("mock-cursor-agent");
        std::fs::write(
            &acp_script,
            r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"authMethods":[{"id":"cursor_login"}]}}\n'
      ;;
    *'"method":"authenticate"'*)
      printf '{"jsonrpc":"2.0","id":2,"result":{"authenticated":true}}\n'
      ;;
    *'"method":"cursor/list_available_models"'*)
      printf '{"jsonrpc":"2.0","id":3,"error":{"code":-32601,"message":"Method not found"}}\n'
      ;;
    *'"method":"session/new"'*)
      printf '{"jsonrpc":"2.0","id":4,"result":{"sessionId":"s1","models":{"currentModelId":"grok-4.6[effort=high,fast=true]","availableModels":[{"modelId":"grok-4.6[effort=high,fast=true]","name":"grok-4.6"}]}}}\n'
      ;;
  esac
done
"#,
        )
        .unwrap();
        std::fs::set_permissions(&acp_script, std::fs::Permissions::from_mode(0o700)).unwrap();
        let acp_bin = acp_script.to_string_lossy().to_string();

        let acp_res = discover_agent_models(ModelDiscoveryContext {
            agent_id: AgentId::new("agt_cur_acp").unwrap(),
            runtime_kind: RuntimeKind::CursorCloud,
            mode: MODE_LOCAL_ACP.to_string(),
            binary_path: Some(acp_bin.clone()),
            ws_url: None,
            api_base_url: None,
            api_secret: None,
            data_dir: dir.path().to_path_buf(),
            mcp_bin: "dispatch-mcp".to_string(),
            allow_custom_binaries: true,
            allow_local_external_ws: false,
            allow_insecure_local_urls: false,
            allowed_codex_ws_hosts: Vec::new(),
            allowed_cursor_api_hosts: Vec::new(),
            cli_transport: Arc::new(AuthenticatedCursorMockCli { binary: acp_bin }),
            codex_transport: Arc::new(MockEphemeralCodexTransport {
                ws_url: None,
                terminated: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            }),
            managed_codex_agents: Arc::new(StdMutex::new(HashMap::new())),
            active_managed_ports: Arc::new(StdMutex::new(HashMap::new())),
        })
        .await;
        assert_eq!(acp_res.status, AgentModelsStatus::Ok);
        assert_eq!(acp_res.models.len(), 1);
        assert_eq!(acp_res.models[0].id, "grok-4.6[effort=high,fast=true]");
        assert_eq!(
            acp_res.models[0].display_name,
            "grok-4.6 (effort=high, fast=true)"
        );

        // 2. When ACP probe fails (e.g. non-existent binary on disk while mock cli_transport reports it),
        //    `discover_cursor_local` falls back cleanly to `--list-models`.
        let fallback_bin = dir
            .path()
            .join("missing-acp-binary")
            .to_string_lossy()
            .to_string();
        let fallback_res = discover_agent_models(ModelDiscoveryContext {
            agent_id: AgentId::new("agt_cur_fb").unwrap(),
            runtime_kind: RuntimeKind::CursorCloud,
            mode: MODE_LOCAL_ACP.to_string(),
            binary_path: Some(fallback_bin.clone()),
            ws_url: None,
            api_base_url: None,
            api_secret: None,
            data_dir: dir.path().to_path_buf(),
            mcp_bin: "dispatch-mcp".to_string(),
            allow_custom_binaries: true,
            allow_local_external_ws: false,
            allow_insecure_local_urls: false,
            allowed_codex_ws_hosts: Vec::new(),
            allowed_cursor_api_hosts: Vec::new(),
            cli_transport: Arc::new(AuthenticatedCursorMockCli {
                binary: fallback_bin,
            }),
            codex_transport: Arc::new(MockEphemeralCodexTransport {
                ws_url: None,
                terminated: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            }),
            managed_codex_agents: Arc::new(StdMutex::new(HashMap::new())),
            active_managed_ports: Arc::new(StdMutex::new(HashMap::new())),
        })
        .await;
        assert_eq!(fallback_res.status, AgentModelsStatus::Ok);
        assert_eq!(fallback_res.models.len(), 1);
        assert_eq!(fallback_res.models[0].id, "cursor-cli-fallback");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn discover_cursor_local_returns_auth_required_without_falling_back_to_list_models() {
        use std::os::unix::fs::PermissionsExt;
        use std::sync::atomic::{AtomicBool, Ordering};

        struct TrackingCursorMockCli {
            binary: String,
            called_list_models: Arc<AtomicBool>,
        }

        #[async_trait::async_trait]
        impl ProviderCliTransport for TrackingCursorMockCli {
            fn binary_exists(&self, binary: &str) -> bool {
                binary == self.binary
            }

            async fn run_command(
                &self,
                spec: CliCommandSpec,
            ) -> Result<crate::runtime::CliCommandOutput, crate::runtime::ProviderAuthError>
            {
                if spec.args.first().map(String::as_str) == Some("--list-models") {
                    self.called_list_models.store(true, Ordering::SeqCst);
                    return Ok(crate::runtime::CliCommandOutput {
                        exit_code: Some(0),
                        stdout: "cursor-cli-slug - Should Not Mask Auth Error\n".to_string(),
                        stderr: String::new(),
                    });
                }
                Ok(crate::runtime::CliCommandOutput {
                    exit_code: Some(0),
                    stdout: "Logged in as dev@example.com\n".to_string(),
                    stderr: String::new(),
                })
            }

            async fn spawn_login(
                &self,
                _spec: crate::runtime::CliLoginSpec,
            ) -> Result<
                Box<dyn crate::runtime::ProviderAuthProcess>,
                crate::runtime::ProviderAuthError,
            > {
                Err(crate::runtime::ProviderAuthError::CommandFailed(
                    "not used".to_string(),
                ))
            }
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let acp_script = dir.path().join("mock-cursor-unauth");
        std::fs::write(
            &acp_script,
            r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"authMethods":[{"id":"cursor_login"}]}}\n'
      ;;
    *'"method":"authenticate"'*)
      printf '{"jsonrpc":"2.0","id":2,"error":{"code":-32001,"message":"Authentication required: please log in"}}\n'
      ;;
  esac
done
"#,
        )
        .unwrap();
        std::fs::set_permissions(&acp_script, std::fs::Permissions::from_mode(0o700)).unwrap();
        let acp_bin = acp_script.to_string_lossy().to_string();
        let called_list_models = Arc::new(AtomicBool::new(false));

        let res = discover_agent_models(ModelDiscoveryContext {
            agent_id: AgentId::new("agt_cur_auth_err").unwrap(),
            runtime_kind: RuntimeKind::CursorCloud,
            mode: MODE_LOCAL_ACP.to_string(),
            binary_path: Some(acp_bin.clone()),
            ws_url: None,
            api_base_url: None,
            api_secret: None,
            data_dir: dir.path().to_path_buf(),
            mcp_bin: "dispatch-mcp".to_string(),
            allow_custom_binaries: true,
            allow_local_external_ws: false,
            allow_insecure_local_urls: false,
            allowed_codex_ws_hosts: Vec::new(),
            allowed_cursor_api_hosts: Vec::new(),
            cli_transport: Arc::new(TrackingCursorMockCli {
                binary: acp_bin,
                called_list_models: Arc::clone(&called_list_models),
            }),
            codex_transport: Arc::new(MockEphemeralCodexTransport {
                ws_url: None,
                terminated: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            }),
            managed_codex_agents: Arc::new(StdMutex::new(HashMap::new())),
            active_managed_ports: Arc::new(StdMutex::new(HashMap::new())),
        })
        .await;

        assert_eq!(res.status, AgentModelsStatus::AuthRequired);
        assert!(res.models.is_empty());
        assert_eq!(
            res.error.as_deref(),
            Some("Sign in to Cursor for this agent to discover models.")
        );
        assert!(
            !called_list_models.load(Ordering::SeqCst),
            "discover_cursor_local must not fall back to --list-models on ACP auth error"
        );
    }

    #[test]
    fn parse_parameterized_model_id_and_policy_matching_work_strictly() {
        assert_eq!(
            parse_parameterized_model_id("grok-4.6[effort=high,fast=false]"),
            ("grok-4.6", vec![("effort", "high"), ("fast", "false")])
        );
        assert_eq!(
            parse_parameterized_model_id("gpt-6.3-astra"),
            ("gpt-6.3-astra", vec![])
        );
        // Bare bracket modifiers and malformed params stay verbatim.
        assert_eq!(
            parse_parameterized_model_id("claude-sonnet-4-5[1m]"),
            ("claude-sonnet-4-5[1m]", vec![])
        );
        assert_eq!(
            parse_parameterized_model_id("grok-4.6[effort=high,fast]"),
            ("grok-4.6[effort=high,fast]", vec![])
        );
        assert_eq!(
            parse_parameterized_model_id("grok-4.6[effort=high, ]"),
            ("grok-4.6[effort=high, ]", vec![])
        );
        assert_eq!(
            parse_parameterized_model_id("grok-4.6[]"),
            ("grok-4.6[]", vec![])
        );

        // Policy matching: empty allows all, base allows any variant, exact restricts to exact.
        assert!(model_allowed_by_policy("anything", &[]));
        let base_allow = vec!["grok-4.6".to_string(), "gpt-6.3-astra".to_string()];
        assert!(model_allowed_by_policy("grok-4.6", &base_allow));
        assert!(model_allowed_by_policy(
            "grok-4.6[effort=xhigh,fast=false]",
            &base_allow
        ));
        assert!(model_allowed_by_policy(
            "gpt-6.3-astra[effort=high,fast=true]",
            &base_allow
        ));
        assert!(!model_allowed_by_policy(
            "grok-4.7[effort=high]",
            &base_allow
        ));
        // Bare bracket modifier does NOT match base-only policy unless explicitly listed.
        assert!(!model_allowed_by_policy("grok-4.6[1m]", &base_allow));

        let exact_allow = vec!["grok-4.6[effort=high,fast=false]".to_string()];
        assert!(model_allowed_by_policy(
            "grok-4.6[effort=high,fast=false]",
            &exact_allow
        ));
        // Order-insensitive semantic match for parameterized allowlist entries.
        assert!(model_allowed_by_policy(
            "grok-4.6[fast=false,effort=high]",
            &exact_allow
        ));
        assert!(!model_allowed_by_policy(
            "grok-4.6[effort=xhigh,fast=false]",
            &exact_allow
        ));
        assert!(!model_allowed_by_policy("grok-4.6", &exact_allow));

        // Partial constraint allowlist permits combinations satisfying the constrained keys.
        let partial_allow = vec!["grok-4.6[effort=high]".to_string()];
        assert!(model_allowed_by_policy(
            "grok-4.6[effort=high,fast=false]",
            &partial_allow
        ));
        assert!(!model_allowed_by_policy(
            "grok-4.6[effort=low,fast=false]",
            &partial_allow
        ));

        // Reserved keys (`model`, `mode`) and duplicate keys are rejected even under base allowlist.
        assert!(validate_parameterized_model_params("grok-4.6[model=forbidden]").is_err());
        assert!(validate_parameterized_model_params("grok-4.6[MODE=agent]").is_err());
        assert!(validate_parameterized_model_params("grok-4.6[effort=high,EFFORT=low]").is_err());
        assert!(!model_allowed_by_policy(
            "grok-4.6[model=forbidden]",
            &base_allow
        ));
        assert!(!model_allowed_by_policy(
            "grok-4.6[mode=agent]",
            &base_allow
        ));
        assert!(!model_allowed_by_policy("grok-4.6[model=forbidden]", &[]));
    }

    #[test]
    fn filter_discovered_models_by_policy_handles_disjoint_variants_and_optionless_models() {
        let discovered = parse_cursor_list_available_models(&json!({
            "models": [
                {
                    "value": "grok-4.6",
                    "name": "Grok 4.6",
                    "configOptions": [
                        {
                            "id": "effort",
                            "name": "Effort",
                            "category": "thought_level",
                            "currentValue": "medium",
                            "options": [
                                { "value": "low", "name": "Low" },
                                { "value": "high", "name": "High" }
                            ]
                        },
                        {
                            "id": "fast",
                            "name": "Fast",
                            "category": "model_config",
                            "currentValue": "true",
                            "options": [
                                { "value": "false", "name": "Off" },
                                { "value": "true", "name": "Fast" }
                            ]
                        }
                    ]
                },
                {
                    "value": "plain-model",
                    "name": "Plain Model"
                }
            ]
        }));

        // Disjoint multi-variant allowlist must expand into concrete variants (no illegal cross-product)
        // and mark at most one variant `is_default: true`.
        let mut default_discovered = discovered.clone();
        default_discovered[0].is_default = true;
        let disjoint = filter_discovered_models_by_policy(
            default_discovered,
            &[
                "grok-4.6[effort=high,fast=false]".to_string(),
                "grok-4.6[effort=low,fast=true]".to_string(),
            ],
        );
        let ids: Vec<&str> = disjoint.iter().map(|m| m.id.as_str()).collect();
        assert_eq!(
            ids,
            vec![
                "grok-4.6[effort=high,fast=false]",
                "grok-4.6[effort=low,fast=true]"
            ]
        );
        assert!(disjoint.iter().all(|m| m.options.is_empty()));
        assert_eq!(
            disjoint.iter().filter(|m| m.is_default).count(),
            1,
            "disjoint variant expansion must mark at most one concrete variant as default"
        );

        // Aliased & unsupported parameter keys must be rejected fail-closed so policies cannot be bypassed.
        assert!(
            validate_parameterized_model_params(
                "gpt-6.3-astra[effort=low,fast=false,reasoning_effort=xhigh,service_tier=priority]"
            )
            .is_err()
        );
        assert!(
            validate_parameterized_model_params("grok-4.6[effort=low,sandbox=danger-full-access]")
                .is_err()
        );
        assert!(!model_allowed_by_policy(
            "gpt-6.3-astra[effort=low,fast=false,reasoning_effort=xhigh,service_tier=priority]",
            &["gpt-6.3-astra[effort=low,fast=false]".to_string()],
        ));
        assert!(!model_allowed_by_policy(
            "grok-4.6[effort=low,sandbox=danger-full-access]",
            &["grok-4.6[effort=low]".to_string()],
        ));
        assert!(model_allowed_by_policy(
            "grok-4.7[reasoning_effort=high,fast=false]",
            &["grok-4.7[effort=high,service_tier=default]".to_string()],
        ));

        // Pathological high-arity disjoint expansion with oversized IDs must terminate immediately
        // and never exceed MAX_DISCOVERED_MODELS or MAX_MODEL_DISPLAY_NAME_LEN.
        let long_options: Vec<AgentModelCapabilityOption> = (0..6)
            .map(|idx| AgentModelCapabilityOption {
                id: match idx {
                    0 => "effort",
                    1 => "fast",
                    2 => "context",
                    3 => "optimize_for",
                    4 => "thinking",
                    _ => "verbosity",
                }
                .to_string(),
                name: format!("Option {idx}"),
                category: Some("model_config".to_string()),
                default_value: None,
                values: (0..20)
                    .map(|v| AgentModelOptionChoice {
                        value: format!("very_long_option_value_{idx}_{v:02}"),
                        label: format!("Very Long Display Label For Option {idx} Value {v:02}"),
                        description: None,
                    })
                    .collect(),
            })
            .collect();
        let huge_model = AgentModelOption {
            id: "huge-model".to_string(),
            display_name: "Huge Model".to_string(),
            description: None,
            is_default: true,
            options: long_options,
        };
        let bounded = filter_discovered_models_by_policy(
            vec![huge_model],
            &[
                "huge-model[effort=very_long_option_value_0_00,fast=very_long_option_value_1_00]"
                    .to_string(),
                "huge-model[effort=very_long_option_value_0_01,fast=very_long_option_value_1_01]"
                    .to_string(),
            ],
        );
        assert!(bounded.len() <= MAX_DISCOVERED_MODELS);
        assert!(
            bounded
                .iter()
                .all(|m| m.display_name.chars().count() <= MAX_MODEL_DISPLAY_NAME_LEN)
        );

        // `normalize_and_cap_models` must drop reserved/unsupported option IDs and deduplicate
        // aliased option dimensions even for remote `dispatch-host` payloads.
        let sanitized = normalize_and_cap_models(vec![AgentModelOption {
            id: "remote-model".to_string(),
            display_name: "Remote Model".to_string(),
            description: None,
            is_default: false,
            options: vec![
                AgentModelCapabilityOption {
                    id: "mode".to_string(),
                    name: "Mode".to_string(),
                    category: None,
                    default_value: None,
                    values: vec![AgentModelOptionChoice {
                        value: "agent".to_string(),
                        label: "Agent".to_string(),
                        description: None,
                    }],
                },
                AgentModelCapabilityOption {
                    id: "sandbox".to_string(),
                    name: "Sandbox".to_string(),
                    category: None,
                    default_value: None,
                    values: vec![AgentModelOptionChoice {
                        value: "off".to_string(),
                        label: "Off".to_string(),
                        description: None,
                    }],
                },
                AgentModelCapabilityOption {
                    id: "reasoning_effort".to_string(),
                    name: "Effort".to_string(),
                    category: Some("thought_level".to_string()),
                    default_value: Some("high".to_string()),
                    values: vec![AgentModelOptionChoice {
                        value: "high".to_string(),
                        label: "High".to_string(),
                        description: None,
                    }],
                },
                AgentModelCapabilityOption {
                    id: "effort".to_string(),
                    name: "Duplicate Effort Alias".to_string(),
                    category: Some("thought_level".to_string()),
                    default_value: Some("low".to_string()),
                    values: vec![AgentModelOptionChoice {
                        value: "low".to_string(),
                        label: "Low".to_string(),
                        description: None,
                    }],
                },
            ],
        }]);
        assert_eq!(sanitized.len(), 1);
        assert_eq!(sanitized[0].options.len(), 1);
        assert_eq!(sanitized[0].options[0].id, "reasoning_effort");

        // Empty-values option entry must NOT poison `seen_opts` and drop a later valid option for the same dimension.
        let recovered = normalize_and_cap_models(vec![AgentModelOption {
            id: "remote-empty-first".to_string(),
            display_name: "Remote Empty First".to_string(),
            description: None,
            is_default: false,
            options: vec![
                AgentModelCapabilityOption {
                    id: "effort".to_string(),
                    name: "Empty Effort".to_string(),
                    category: Some("thought_level".to_string()),
                    default_value: None,
                    values: Vec::new(),
                },
                AgentModelCapabilityOption {
                    id: "reasoning_effort".to_string(),
                    name: "Valid Effort".to_string(),
                    category: Some("thought_level".to_string()),
                    default_value: Some("high".to_string()),
                    values: vec![AgentModelOptionChoice {
                        value: "high".to_string(),
                        label: "High".to_string(),
                        description: None,
                    }],
                },
            ],
        }]);
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].options.len(), 1);
        assert_eq!(recovered[0].options[0].id, "reasoning_effort");

        // Optionless model targeted only by parameterized entry must be excluded.
        let optionless = filter_discovered_models_by_policy(
            discovered.clone(),
            &["plain-model[effort=high]".to_string()],
        );
        assert!(optionless.is_empty());

        // Unsatisfiable constraint must exclude the model rather than leaking unconstrained base.
        let unsatisfiable =
            filter_discovered_models_by_policy(discovered, &["grok-4.6[effort=bogus]".to_string()]);
        assert!(unsatisfiable.is_empty());
    }

    #[test]
    fn filter_discovered_models_by_policy_keeps_base_model_for_exact_variant_policy() {
        let discovered = parse_cursor_list_available_models(&json!({
            "models": [
                {
                    "value": "grok-4.6",
                    "name": "Grok 4.6",
                    "configOptions": [
                        {
                            "id": "effort",
                            "name": "Effort",
                            "category": "thought_level",
                            "currentValue": "medium",
                            "options": [
                                { "value": "low", "name": "Low" },
                                { "value": "medium", "name": "Medium" },
                                { "value": "high", "name": "High" }
                            ]
                        },
                        {
                            "id": "fast",
                            "name": "Fast",
                            "category": "model_config",
                            "currentValue": "true",
                            "options": [
                                { "value": "false", "name": "Off" },
                                { "value": "true", "name": "Fast\u{200b}\u{200b}" }
                            ]
                        }
                    ]
                },
                {
                    "value": "other-model",
                    "name": "Other Model"
                }
            ]
        }));

        let filtered = filter_discovered_models_by_policy(
            discovered,
            &["grok-4.6[effort=high,fast=false]".to_string()],
        );
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].id, "grok-4.6");
        assert_eq!(filtered[0].options.len(), 2);
        assert_eq!(filtered[0].options[0].values.len(), 1);
        assert_eq!(filtered[0].options[0].values[0].value, "high");
        assert_eq!(
            filtered[0].options[0].default_value.as_deref(),
            Some("high")
        );
        assert_eq!(filtered[0].options[1].values.len(), 1);
        assert_eq!(filtered[0].options[1].values[0].value, "false");
        assert_eq!(
            filtered[0].options[1].default_value.as_deref(),
            Some("false")
        );
    }

    #[test]
    fn parse_cursor_list_available_models_extracts_options_and_strips_zero_width_chars() {
        let val = json!({
            "models": [
                {
                    "value": "auto-smart",
                    "name": "Auto",
                    "configOptions": [
                        {
                            "id": "mode",
                            "name": "Mode",
                            "options": [{ "value": "agent", "name": "Agent" }]
                        },
                        {
                            "id": "optimize_for",
                            "name": "Optimize For",
                            "category": "model_config",
                            "currentValue": "balanced",
                            "options": [
                                { "value": "balanced", "name": "Balanced" },
                                { "value": "speed", "name": "Speed" }
                            ]
                        }
                    ]
                },
                {
                    "value": "grok-4.7",
                    "name": "Grok 4.7",
                    "configOptions": [
                        {
                            "id": "context",
                            "name": "Context",
                            "category": "model_config",
                            "type": "select",
                            "currentValue": "256k",
                            "options": [
                                { "value": "256k", "name": "256K" },
                                { "value": "500k", "name": "500K" }
                            ]
                        },
                        {
                            "id": "reasoning_effort",
                            "name": "Effort",
                            "category": "thought_level",
                            "type": "select",
                            "currentValue": "high",
                            "options": [
                                { "value": "low", "name": "Low" },
                                { "value": "high", "name": "High" },
                                { "value": "xhigh", "name": "Extra High" }
                            ]
                        },
                        {
                            "id": "fast",
                            "name": "Fast",
                            "category": "model_config",
                            "type": "select",
                            "currentValue": "true",
                            "options": [
                                { "value": "false", "name": "Off" },
                                { "value": "true", "name": "Fast\u{200b}\u{200b}" }
                            ]
                        }
                    ]
                }
            ]
        });

        let models = parse_cursor_list_available_models(&val);
        assert_eq!(models.len(), 2);
        assert_eq!(models[0].id, "auto-smart");
        assert!(models[0].is_default);
        assert_eq!(models[0].options.len(), 1);
        assert_eq!(models[0].options[0].id, "optimize_for");

        assert_eq!(models[1].id, "grok-4.7");
        assert!(!models[1].is_default);
        assert_eq!(models[1].options.len(), 3);
        assert_eq!(models[1].options[0].id, "context");
        assert_eq!(models[1].options[0].default_value.as_deref(), Some("256k"));
        assert_eq!(models[1].options[1].id, "reasoning_effort");
        assert_eq!(
            models[1].options[1].category.as_deref(),
            Some("thought_level")
        );
        assert_eq!(models[1].options[2].id, "fast");
        assert_eq!(models[1].options[2].values[1].label, "Fast");
    }

    #[test]
    fn parse_codex_model_list_response_extracts_effort_and_fast_service_tiers() {
        let val = json!({
            "data": [
                {
                    "id": "gpt-6.3-astra",
                    "displayName": "GPT-6.3 Astra",
                    "description": "Frontier reasoning model",
                    "isDefault": true,
                    "defaultReasoningEffort": "medium",
                    "supportedReasoningEfforts": [
                        { "reasoningEffort": "low", "description": "Fast responses" },
                        { "reasoningEffort": "medium", "description": "Balanced" },
                        { "reasoningEffort": "high", "description": "Deep reasoning" },
                        { "reasoningEffort": "xhigh", "description": "Maximum reasoning" },
                        { "reasoningEffort": "ultra" },
                        { "reasoningEffort": "persistent" }
                    ],
                    "serviceTiers": [
                        { "id": "priority", "name": "Fast", "description": "2x speed, increased usage" }
                    ],
                    "defaultServiceTier": null,
                    "additionalSpeedTiers": ["fast"]
                },
                {
                    "id": "o4-mini",
                    "displayName": "o4-mini",
                    "defaultReasoningEffort": "low",
                    "supportedReasoningEfforts": [
                        { "reasoningEffort": "low" },
                        { "reasoningEffort": "high" }
                    ]
                }
            ]
        });

        let models = parse_codex_model_list_response(&val);
        assert_eq!(models.len(), 2);

        let astra = &models[0];
        assert_eq!(astra.id, "gpt-6.3-astra");
        assert!(astra.is_default);
        assert_eq!(astra.options.len(), 2);
        assert_eq!(astra.options[0].id, "effort");
        assert_eq!(astra.options[0].category.as_deref(), Some("thought_level"));
        assert_eq!(astra.options[0].default_value.as_deref(), Some("medium"));
        assert_eq!(astra.options[0].values[3].value, "xhigh");
        assert_eq!(astra.options[0].values[3].label, "Extra High");
        assert_eq!(astra.options[0].values[4].label, "Ultra");
        assert_eq!(astra.options[0].values[5].label, "Persistent");

        assert_eq!(astra.options[1].id, "fast");
        assert_eq!(astra.options[1].name, "Fast Mode");
        assert_eq!(astra.options[1].category.as_deref(), Some("fast_mode"));
        assert_eq!(astra.options[1].default_value.as_deref(), Some("false"));
        assert_eq!(astra.options[1].values.len(), 2);
        assert_eq!(astra.options[1].values[0].value, "false");
        assert_eq!(astra.options[1].values[0].label, "Off");
        assert_eq!(astra.options[1].values[1].value, "true");
        assert_eq!(astra.options[1].values[1].label, "Fast");
        assert_eq!(
            astra.options[1].values[1].description.as_deref(),
            Some("2x speed, increased usage")
        );

        let mini = &models[1];
        assert_eq!(mini.id, "o4-mini");
        assert_eq!(mini.options.len(), 1);
        assert_eq!(mini.options[0].id, "effort");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn probe_acp_available_models_cursor_uses_parameterized_model_picker_and_list_available_models()
     {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().expect("tempdir");
        let script_path = dir.path().join("mock-cursor-param-acp.sh");
        let script = r#"#!/bin/sh
saw_picker=0
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*'"parameterizedModelPicker":true'*)
      saw_picker=1
      printf '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"authMethods":[{"id":"cursor_login"}]}}\n'
      ;;
    *'"method":"authenticate"'*'"methodId":"cursor_login"'*)
      printf '{"jsonrpc":"2.0","id":2,"result":{"authenticated":true}}\n'
      ;;
    *'"method":"cursor/list_available_models"'*)
      if [ "$saw_picker" -eq 1 ]; then
        printf '{"jsonrpc":"2.0","id":3,"result":{"models":[{"value":"grok-4.7","name":"Grok 4.7","configOptions":[{"id":"reasoning_effort","name":"Effort","category":"thought_level","type":"select","currentValue":"high","options":[{"value":"medium","name":"Medium"},{"value":"high","name":"High"}]},{"id":"fast","name":"Fast","category":"model_config","type":"select","currentValue":"true","options":[{"value":"false","name":"Off"},{"value":"true","name":"Fast\u200b"}]}]}]}}\n'
      fi
      ;;
  esac
done
"#;
        std::fs::write(&script_path, script).expect("write script");
        std::fs::set_permissions(&script_path, std::fs::Permissions::from_mode(0o700))
            .expect("chmod");

        let models = probe_acp_available_models(
            RuntimeKind::CursorCloud,
            script_path.to_str().unwrap(),
            &[],
            dir.path(),
            Duration::from_secs(5),
        )
        .await
        .expect("cursor parameterized model probe should succeed");
        assert_eq!(models.len(), 1);
        assert_eq!(models[0].id, "grok-4.7");
        assert_eq!(models[0].options.len(), 2);
        assert_eq!(models[0].options[0].id, "reasoning_effort");
        assert_eq!(models[0].options[1].id, "fast");
        assert_eq!(models[0].options[1].values[1].label, "Fast");
    }
}
