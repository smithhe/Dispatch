//! Parameterized model ID parsing, parameter validation, and allowlist policy filtering.

use std::collections::HashSet;

use crate::hosts::protocol::{
    AgentModelCapabilityOption, AgentModelOption, AgentModelOptionChoice,
};

use super::sanitize::{
    MAX_DISCOVERED_MODELS, MAX_MODEL_DISPLAY_NAME_LEN, MAX_MODEL_ID_LEN, MAX_MODEL_OPTION_CHOICES,
    truncate_chars,
};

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
