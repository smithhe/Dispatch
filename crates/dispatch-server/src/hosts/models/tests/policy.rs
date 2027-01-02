use serde_json::json;

use crate::hosts::protocol::{
    AgentModelCapabilityOption, AgentModelOption, AgentModelOptionChoice,
};

use super::super::sanitize::MAX_MODEL_DISPLAY_NAME_LEN;
use super::super::{
    MAX_DISCOVERED_MODELS, filter_discovered_models_by_policy, model_allowed_by_policy,
    normalize_and_cap_models, parse_cursor_list_available_models, parse_parameterized_model_id,
    validate_parameterized_model_params,
};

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
