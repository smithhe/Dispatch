//! Deduplication, field sanitization, and bounding for discovered models and capability options.

use std::collections::HashSet;

use crate::hosts::protocol::{
    AgentModelCapabilityOption, AgentModelOption, AgentModelOptionChoice,
};

use super::policy::{
    canonical_model_param_dimension, is_reserved_model_param_key, is_supported_model_param_key,
};
use super::sanitize::{
    MAX_DISCOVERED_MODELS, MAX_MODEL_CAPABILITY_OPTIONS, MAX_MODEL_DESCRIPTION_LEN,
    MAX_MODEL_DISPLAY_NAME_LEN, MAX_MODEL_ID_LEN, MAX_MODEL_OPTION_CHOICES, MAX_OPTION_ID_LEN,
    MAX_OPTION_LABEL_LEN, MAX_OPTION_VALUE_LEN, is_invisible_format_char,
    strip_control_and_invisible_chars, truncate_chars,
};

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
