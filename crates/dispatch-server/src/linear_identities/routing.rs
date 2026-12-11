//! Inbound `@mention`, `AgentSession`, and agent-delegation routing over `NormalizedLinearEvent`.
//!
//! Preserves human `assignee_id` and agent `delegate_id` as strictly distinct fields on every
//! emitted [`AgentRoutingAction`], ignores unknown handles and internal reviewer seats without
//! emitting bogus routes, and avoids false-positive mentions inside emails or Markdown code blocks.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};

use dispatch_core::{AgentId, OrgId};
use serde::{Deserialize, Serialize};

use crate::linear_subscriptions::{NormalizedLinearEvent, ResourceKind, is_create_action};

use super::LinearIdentityError;
use super::registry::{LinearIdentityRegistry, normalize_mention_handle};

const MAX_TRACKED_ISSUE_STATES: usize = 4_096;

/// Returns `true` when an event action indicates entity deletion/removal.
pub(crate) fn is_delete_or_remove_action(action: &str) -> bool {
    action.eq_ignore_ascii_case("remove")
        || action.eq_ignore_ascii_case("removed")
        || action.eq_ignore_ascii_case("delete")
        || action.eq_ignore_ascii_case("deleted")
}

/// Returns `true` when a Linear `AgentSession.status` value represents a terminal session state.
pub(crate) fn is_terminal_agent_session_status(status: Option<&str>) -> bool {
    let Some(raw) = status.map(str::trim).filter(|s| !s.is_empty()) else {
        return false;
    };
    raw.eq_ignore_ascii_case("complete")
        || raw.eq_ignore_ascii_case("completed")
        || raw.eq_ignore_ascii_case("error")
        || raw.eq_ignore_ascii_case("failed")
        || raw.eq_ignore_ascii_case("canceled")
        || raw.eq_ignore_ascii_case("cancelled")
        || raw.eq_ignore_ascii_case("stale")
}

/// Routed Dispatch action produced from an inbound Linear `AgentSession`, `Comment`, or `Issue` event.
///
/// Every variant preserves `human_assignee_id` and `agent_delegate_id` as distinct fields so
/// downstream orchestration never conflates a human Linear assignee with an agent delegate.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AgentRoutingAction {
    AgentSessionReceived {
        org_id: OrgId,
        agent_id: AgentId,
        session_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        issue_id: Option<String>,
        action: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        prompt_body: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        human_assignee_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent_delegate_id: Option<String>,
    },
    AgentMentioned {
        org_id: OrgId,
        agent_id: AgentId,
        mention_handle: String,
        source_resource: ResourceKind,
        source_entity_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        issue_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        author_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        human_assignee_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent_delegate_id: Option<String>,
    },
    AgentDelegated {
        org_id: OrgId,
        agent_id: AgentId,
        issue_id: String,
        linear_actor_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        human_assignee_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent_delegate_id: Option<String>,
    },
}

/// Extracts normalized lowercase `@mention` handles from Markdown text while ignoring email
/// addresses (e.g. `user@example.com`), fenced code blocks (` ``` ` / `~~~`), and inline code spans.
pub fn extract_mention_handles(text: &str) -> Vec<String> {
    let stripped = strip_markdown_code(text);
    let bytes = stripped.as_bytes();
    let len = bytes.len();
    let mut handles = Vec::new();
    let mut seen = HashSet::new();
    let mut i = 0;

    while i < len {
        if bytes[i] != b'@' {
            i += 1;
            continue;
        }
        // Reject email addresses (`user@example.com`, `a.b+c@corp.io`) and double-`@` prefixes.
        if i > 0 && is_disallowed_preceding_byte(bytes[i - 1]) {
            i += 1;
            continue;
        }
        let start = i + 1;
        if start >= len || !bytes[start].is_ascii_alphanumeric() {
            i += 1;
            continue;
        }
        let mut end = start;
        while end < len && is_handle_char(bytes[end]) {
            end += 1;
        }
        // Trim sentence-ending punctuation (`.`) without breaking interior dots like `qa.bot`.
        let candidate = stripped[start..end].trim_end_matches('.');
        // If immediately followed by `@` (e.g. `@foo@bar`), skip to avoid malformed address fragments.
        if end < len && bytes[end] == b'@' {
            i = end;
            continue;
        }
        if let Ok(normalized) = normalize_mention_handle(candidate)
            && seen.insert(normalized.clone())
        {
            handles.push(normalized);
        }
        i = end;
    }

    handles
}

fn is_disallowed_preceding_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-' | b'+' | b'%' | b'@')
}

fn is_handle_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-')
}

/// Strips Markdown fenced code blocks (triple backticks or tildes) and inline code spans,
/// replacing stripped segments with whitespace so adjacent tokens never merge.
fn strip_markdown_code(input: &str) -> String {
    let mut without_fences = String::with_capacity(input.len());
    let mut active_fence: Option<(u8, usize)> = None;

    for line in input.split_inclusive('\n') {
        let trimmed_start = line.trim_start_matches([' ', '\t']);
        if let Some((fence_byte, fence_len)) = active_fence {
            if is_closing_fence(trimmed_start, fence_byte, fence_len) {
                active_fence = None;
            }
            without_fences.push('\n');
            continue;
        }
        if let Some((fence_byte, fence_len)) = parse_opening_fence(trimmed_start) {
            active_fence = Some((fence_byte, fence_len));
            without_fences.push('\n');
            continue;
        }
        without_fences.push_str(line);
    }

    // Strip inline backtick code spans (`code` or ``code``).
    let mut out = String::with_capacity(without_fences.len());
    let bytes = without_fences.as_bytes();
    let len = bytes.len();
    let mut i = 0;

    while i < len {
        if bytes[i] == b'`' {
            let run_start = i;
            while i < len && bytes[i] == b'`' {
                i += 1;
            }
            let tick_count = i - run_start;
            // Find matching closing backtick run of the exact same length.
            let mut search = i;
            let mut closed_at = None;
            while search < len {
                if bytes[search] == b'`' {
                    let close_start = search;
                    while search < len && bytes[search] == b'`' {
                        search += 1;
                    }
                    if search - close_start == tick_count {
                        closed_at = Some(search);
                        break;
                    }
                } else {
                    search += 1;
                }
            }
            if let Some(after_close) = closed_at {
                out.push(' ');
                i = after_close;
            } else {
                // Unmatched backticks: keep literal text after them.
                out.push_str(&without_fences[run_start..i]);
            }
        } else {
            let ch = without_fences[i..].chars().next().expect("valid utf-8");
            out.push(ch);
            i += ch.len_utf8();
        }
    }

    out
}

fn parse_opening_fence(trimmed: &str) -> Option<(u8, usize)> {
    let first = *trimmed.as_bytes().first()?;
    if first != b'`' && first != b'~' {
        return None;
    }
    let count = trimmed.bytes().take_while(|&b| b == first).count();
    if count < 3 {
        return None;
    }
    // CommonMark: backtick info strings cannot contain backticks.
    let info = trimmed[count..].trim_end_matches(['\r', '\n']);
    if first == b'`' && info.contains('`') {
        return None;
    }
    Some((first, count))
}

fn is_closing_fence(trimmed: &str, fence_byte: u8, min_len: usize) -> bool {
    let count = trimmed.bytes().take_while(|&b| b == fence_byte).count();
    if count < min_len {
        return false;
    }
    trimmed[count..].trim().is_empty()
}

#[derive(Debug, Default, Clone)]
struct ObservedIssueState {
    last_delegate_id: Option<String>,
    last_description_mentions: HashSet<String>,
}

#[derive(Debug, Default)]
struct IssueRouteStateCache {
    entries: HashMap<(OrgId, String), ObservedIssueState>,
    order: VecDeque<(OrgId, String)>,
}

impl IssueRouteStateCache {
    fn get(&self, key: &(OrgId, String)) -> Option<&ObservedIssueState> {
        self.entries.get(key)
    }

    fn upsert(&mut self, key: (OrgId, String), value: ObservedIssueState) {
        if !self.entries.contains_key(&key) {
            while self.entries.len() >= MAX_TRACKED_ISSUE_STATES {
                let Some(oldest) = self.order.pop_front() else {
                    break;
                };
                self.entries.remove(&oldest);
            }
            self.order.push_back(key.clone());
        }
        self.entries.insert(key, value);
    }
}

/// Routes inbound Linear `NormalizedLinearEvent`s (`AgentSession`, `Comment`, `Issue`) to
/// registered, enabled addressable organizational agents in an organization.
#[derive(Clone)]
pub struct LinearEventRouter {
    registry: LinearIdentityRegistry,
    issue_states: Arc<Mutex<IssueRouteStateCache>>,
}

impl LinearEventRouter {
    pub fn new(registry: LinearIdentityRegistry) -> Self {
        Self {
            registry,
            issue_states: Arc::new(Mutex::new(IssueRouteStateCache::default())),
        }
    }

    /// Resolves all routing actions for `event` within `org_id`.
    ///
    /// Unknown handles, disabled identities, deletion events, terminal `AgentSession` states,
    /// unchanged issue updates, and internal reviewer seats are silently ignored without emitting
    /// bogus routes.
    pub async fn route_event(
        &self,
        org_id: &OrgId,
        event: &NormalizedLinearEvent,
    ) -> Result<Vec<AgentRoutingAction>, LinearIdentityError> {
        if is_delete_or_remove_action(&event.action) {
            return Ok(Vec::new());
        }
        match event.resource {
            ResourceKind::AgentSession => self.route_agent_session(org_id, event).await,
            ResourceKind::Comment => self.route_comment(org_id, event).await,
            ResourceKind::Issue => self.route_issue(org_id, event).await,
            ResourceKind::Project | ResourceKind::AgentActivity | ResourceKind::Unknown => {
                Ok(Vec::new())
            }
        }
    }

    async fn route_agent_session(
        &self,
        org_id: &OrgId,
        event: &NormalizedLinearEvent,
    ) -> Result<Vec<AgentRoutingAction>, LinearIdentityError> {
        let Some(snapshot) = event.agent_session.as_ref() else {
            return Ok(Vec::new());
        };
        if is_terminal_agent_session_status(snapshot.status.as_deref()) {
            return Ok(Vec::new());
        }
        let mut actions = Vec::new();
        let mut primary_agent_id: Option<AgentId> = None;

        // Resolve target agent from explicit `appUserId` / `actorId`; fall back to `delegateId`
        // only when neither explicit session target field is present so sessions addressed to an
        // unknown or internal actor are never misrouted to a different delegated agent.
        let candidate_actors: Vec<&str> =
            if snapshot.app_user_id.is_some() || snapshot.actor_id.is_some() {
                [
                    snapshot.app_user_id.as_deref(),
                    snapshot.actor_id.as_deref(),
                ]
                .into_iter()
                .flatten()
                .collect()
            } else {
                snapshot.delegate_id.as_deref().into_iter().collect()
            };

        for candidate_actor in candidate_actors {
            if let Some(identity) = self.registry.get_by_actor(org_id, candidate_actor).await?
                && identity.enabled
            {
                primary_agent_id = Some(identity.agent_id.clone());
                actions.push(AgentRoutingAction::AgentSessionReceived {
                    org_id: org_id.clone(),
                    agent_id: identity.agent_id,
                    session_id: event.entity_id.clone(),
                    issue_id: snapshot.issue_id.clone(),
                    action: event.action.clone(),
                    prompt_body: snapshot.prompt_body.clone(),
                    human_assignee_id: snapshot.assignee_id.clone(),
                    agent_delegate_id: snapshot.delegate_id.clone(),
                });
                break;
            }
        }

        // Only route secondary `@mentions` inside the session prompt when the session itself
        // targets a registered, enabled Dispatch agent (never from foreign/disabled sessions).
        if let Some(ref primary) = primary_agent_id
            && let Some(prompt) = snapshot.prompt_body.as_deref()
        {
            for handle in extract_mention_handles(prompt) {
                if let Some(identity) = self.registry.get_by_mention_handle(org_id, &handle).await?
                    && identity.enabled
                    && &identity.agent_id != primary
                {
                    actions.push(AgentRoutingAction::AgentMentioned {
                        org_id: org_id.clone(),
                        agent_id: identity.agent_id,
                        mention_handle: identity.mention_handle,
                        source_resource: ResourceKind::AgentSession,
                        source_entity_id: event.entity_id.clone(),
                        issue_id: snapshot.issue_id.clone(),
                        author_id: None,
                        human_assignee_id: snapshot.assignee_id.clone(),
                        agent_delegate_id: snapshot.delegate_id.clone(),
                    });
                }
            }
        }

        Ok(actions)
    }

    async fn route_comment(
        &self,
        org_id: &OrgId,
        event: &NormalizedLinearEvent,
    ) -> Result<Vec<AgentRoutingAction>, LinearIdentityError> {
        let Some(comment) = event.comment.as_ref() else {
            return Ok(Vec::new());
        };
        let Some(body) = comment.body.as_deref() else {
            return Ok(Vec::new());
        };

        let mut actions = Vec::new();
        for handle in extract_mention_handles(body) {
            let Some(identity) = self.registry.get_by_mention_handle(org_id, &handle).await? else {
                continue;
            };
            if !identity.enabled {
                continue;
            }
            // Prevent self-mention loops when an agent references its own handle in a comment.
            if comment.author_id.as_deref() == Some(identity.linear_actor_id.as_str()) {
                continue;
            }
            actions.push(AgentRoutingAction::AgentMentioned {
                org_id: org_id.clone(),
                agent_id: identity.agent_id,
                mention_handle: identity.mention_handle,
                source_resource: ResourceKind::Comment,
                source_entity_id: event.entity_id.clone(),
                issue_id: comment.issue_id.clone(),
                author_id: comment.author_id.clone(),
                human_assignee_id: comment.issue_assignee_id.clone(),
                agent_delegate_id: comment.issue_delegate_id.clone(),
            });
        }

        Ok(actions)
    }

    async fn route_issue(
        &self,
        org_id: &OrgId,
        event: &NormalizedLinearEvent,
    ) -> Result<Vec<AgentRoutingAction>, LinearIdentityError> {
        let Some(issue) = event.issue.as_ref() else {
            return Ok(Vec::new());
        };

        let is_create = is_create_action(&event.action);
        let state_key = (org_id.clone(), event.entity_id.clone());
        let prev_state = self
            .issue_states
            .lock()
            .expect("lock poisoned")
            .get(&state_key)
            .cloned();

        let current_mentions: Vec<String> = issue
            .description
            .as_deref()
            .map(extract_mention_handles)
            .unwrap_or_default();

        // Only emit `AgentDelegated` on issue creation, when `updatedFrom` confirms a delegate
        // transition, or when `delegate_id` changed relative to this router's last observed state.
        let should_route_delegate = if is_create {
            issue.delegate_id.is_some()
        } else if issue.has_updated_from {
            issue.updated_from_delegate && issue.delegate_id.is_some()
        } else {
            issue.delegate_id.is_some()
                && prev_state
                    .as_ref()
                    .is_none_or(|prev| prev.last_delegate_id != issue.delegate_id)
        };

        let mentions_to_emit: Vec<String> = if is_create {
            current_mentions.clone()
        } else if issue.has_updated_from && !issue.updated_from_description {
            Vec::new()
        } else {
            match prev_state.as_ref() {
                Some(prev) => current_mentions
                    .iter()
                    .filter(|h| !prev.last_description_mentions.contains(h.as_str()))
                    .cloned()
                    .collect(),
                None => current_mentions.clone(),
            }
        };

        // Update tracked issue state so subsequent unrelated edits never re-fire unchanged routes.
        let mut next_state = prev_state.unwrap_or_default();
        if issue.has_delegate_field || issue.delegate_id.is_some() {
            next_state.last_delegate_id = issue.delegate_id.clone();
        }
        if issue.has_description_field || issue.description.is_some() {
            next_state.last_description_mentions = current_mentions.into_iter().collect();
        }
        self.issue_states
            .lock()
            .expect("lock poisoned")
            .upsert(state_key, next_state);

        let mut actions = Vec::new();

        // Agent delegation is resolved STRICTLY from `delegate_id`, never `assignee_id`.
        if should_route_delegate
            && let Some(delegate_actor_id) = issue.delegate_id.as_deref()
            && let Some(identity) = self
                .registry
                .get_by_actor(org_id, delegate_actor_id)
                .await?
            && identity.enabled
        {
            actions.push(AgentRoutingAction::AgentDelegated {
                org_id: org_id.clone(),
                agent_id: identity.agent_id,
                issue_id: event.entity_id.clone(),
                linear_actor_id: identity.linear_actor_id,
                human_assignee_id: issue.assignee_id.clone(),
                agent_delegate_id: issue.delegate_id.clone(),
            });
        }

        for handle in mentions_to_emit {
            if let Some(identity) = self.registry.get_by_mention_handle(org_id, &handle).await?
                && identity.enabled
            {
                actions.push(AgentRoutingAction::AgentMentioned {
                    org_id: org_id.clone(),
                    agent_id: identity.agent_id,
                    mention_handle: identity.mention_handle,
                    source_resource: ResourceKind::Issue,
                    source_entity_id: event.entity_id.clone(),
                    issue_id: Some(event.entity_id.clone()),
                    author_id: None,
                    human_assignee_id: issue.assignee_id.clone(),
                    agent_delegate_id: issue.delegate_id.clone(),
                });
            }
        }

        Ok(actions)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_valid_mentions_while_ignoring_emails_and_code_blocks() {
        let markdown = r#"
Hello @Planner and @QA.Bot_1! Please coordinate with @planner.
Contact owner@example.com or first.last+tag@corp.example for billing.
Inline code `@ignored-inline` and ``double `@also-ignored` ticks``.

```rust
// @ignored-in-fenced-block
let email = "dev@example.org";
```

~~~text
@ignored-in-tilde-fence
~~~

Final ping to (@Ops-Lead).
"#;

        let handles = extract_mention_handles(markdown);
        assert_eq!(handles, vec!["planner", "qa.bot_1", "ops-lead"]);
    }
}
