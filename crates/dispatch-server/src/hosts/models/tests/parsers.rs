use serde_json::json;

use super::super::{
    parse_acp_session_new_models, parse_agy_models_output, parse_codex_model_list_response,
    parse_cursor_list_available_models, parse_cursor_models_output, strip_ansi_codes,
};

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

#[test]
fn strip_ansi_codes_handles_non_ascii_after_esc_without_panic() {
    assert_eq!(strip_ansi_codes("\x1bé"), "é");
    assert_eq!(strip_ansi_codes("\x1b[32mhéllo\x1b[0m\x1b🚀"), "héllo🚀");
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
