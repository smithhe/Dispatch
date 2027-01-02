//! Unit tests for GraphQL subscription root-field parsing and resubscribe inference.

use std::collections::HashSet;

use crate::linear_subscriptions::ResourceKind;

use super::super::catchup_state::{AGENT_SESSION_CATCHUP_RESOURCES, CORE_CATCHUP_RESOURCES};
use super::super::query_parser::{
    extract_single_root_selection_field, inferred_resubscribe_resources,
};
use super::super::types::SubscriptionOperation;

#[test]
fn graphql_block_string_escape_matches_spec_section_2_9_4() {
    // `"""\""""""` contains a single escaped triple-quote followed by closing `"""`.
    let escaped_close =
        r#"subscription Watch($note: String = """\"""""" ) { issueUpdated { id } }"#;
    assert_eq!(
        extract_single_root_selection_field(escaped_close, None),
        Some("issueUpdated")
    );

    // Decoy root field after `\"""` inside a block string must NOT prematurely end the string.
    let decoy_inside_block = r#"subscription Watch($note: String = """prefix \""" } commentCreated { id } """) { issueUpdated { id } }"#;
    assert_eq!(
        extract_single_root_selection_field(decoy_inside_block, None),
        Some("issueUpdated")
    );

    // Regular backslashes inside block strings are literal characters, not 2-byte escapes.
    let literal_backslashes =
        r#"subscription Watch($p: String = """c:\foo\bar\""") { projectUpdated { id } }"#;
    // Note: trailing `\"""` is an escaped triple-quote, so the block string is unclosed -> None.
    assert_eq!(
        extract_single_root_selection_field(literal_backslashes, None),
        None
    );

    let closed_backslashes =
        r#"subscription Watch($p: String = """c:\foo\bar""") { projectUpdated { id } }"#;
    assert_eq!(
        extract_single_root_selection_field(closed_backslashes, None),
        Some("projectUpdated")
    );
}

#[test]
fn inferred_resubscribe_resources_unions_live_observed_resources_for_mismatched_envelopes() {
    // Custom single-root envelope whose GraphQL field name suggests `Issue`, but at runtime
    // delivered `Comment` and `Project` envelope events.
    let mismatched_op = SubscriptionOperation::new(
        "custom-envelope",
        "subscription { issueEnvelope { action type data { id updatedAt } } }",
    );
    let observed: HashSet<ResourceKind> =
        HashSet::from([ResourceKind::Comment, ResourceKind::Project]);
    assert_eq!(
        inferred_resubscribe_resources(
            Some(&mismatched_op),
            Some(&observed),
            CORE_CATCHUP_RESOURCES,
        ),
        vec![
            ResourceKind::Issue,
            ResourceKind::Comment,
            ResourceKind::Project,
        ]
    );

    // Even when static root-field inference maps to an untracked kind (`AgentActivity`),
    // unioning live-observed `AgentSession` keeps catch-up safe on single-op resubscribe.
    let activity_named_op = SubscriptionOperation::new(
        "activity-envelope",
        "subscription { agentActivityEnvelope { action type data { id updatedAt } } }",
    );
    let observed_session: HashSet<ResourceKind> = HashSet::from([ResourceKind::AgentSession]);
    assert_eq!(
        inferred_resubscribe_resources(
            Some(&activity_named_op),
            Some(&observed_session),
            AGENT_SESSION_CATCHUP_RESOURCES,
        ),
        vec![ResourceKind::AgentSession]
    );
}
