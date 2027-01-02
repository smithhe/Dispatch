//! Structured JSON model parsers for Cursor ACP, generic ACP `session/new`, Codex, and cloud APIs.

use serde_json::Value;

use crate::hosts::protocol::{
    AgentModelCapabilityOption, AgentModelOption, AgentModelOptionChoice,
};

use super::normalize::normalize_and_cap_models;
use super::policy::is_supported_model_param_key;
use super::sanitize::{
    MAX_MODEL_CAPABILITY_OPTIONS, MAX_MODEL_OPTION_CHOICES, strip_control_and_invisible_chars,
};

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
