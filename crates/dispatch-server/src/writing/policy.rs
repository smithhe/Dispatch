//! Audience routing policy, attribution context, structural preservation guards, and fallback
//! tagging for the central writing pipeline.

use std::collections::BTreeMap;
use std::sync::LazyLock;

use dispatch_core::{AgentId, TicketId};
use regex::Regex;
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Human-facing output channels routed through the central writing pipeline.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HumanChannel {
    /// Operator-facing Decision Inbox clarification questions and approval cards.
    DecisionInboxCard,
    /// Human-involved Linear issue comments attributed to an addressable agent.
    LinearHumanComment,
    /// Direct owner notifications and escalations.
    OwnerNotification,
}

impl HumanChannel {
    /// Stable lowercase identifier used in stage prompt context and telemetry.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DecisionInboxCard => "decision_inbox_card",
            Self::LinearHumanComment => "linear_human_comment",
            Self::OwnerNotification => "owner_notification",
        }
    }
}

/// Strict audience classification governing whether the writing pipeline runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "scope", content = "channel", rename_all = "snake_case")]
pub enum AudienceScope {
    /// Human-facing communication: MUST run through the writing pipeline (with fail-open fallback).
    HumanFacing(HumanChannel),
    /// Internal agent-to-agent consultations, worker telemetry/progress notes, and system logs:
    /// STRICTLY EXEMPT (zero harness calls, passed through verbatim).
    AgentOnly,
}

impl AudienceScope {
    /// Returns `true` iff this message must pass through the writing pipeline.
    pub const fn requires_writing_pipeline(self) -> bool {
        matches!(self, Self::HumanFacing(_))
    }

    /// Returns the [`HumanChannel`] when human-facing, or `None` for [`Self::AgentOnly`].
    pub const fn human_channel(self) -> Option<HumanChannel> {
        match self {
            Self::HumanFacing(channel) => Some(channel),
            Self::AgentOnly => None,
        }
    }
}

/// Read-only author and entity attribution metadata attached to a writing request.
///
/// The writing pipeline rewrites **only** prose body text and NEVER modifies or forges these
/// attribution fields; callers continue to persist and transmit the authentic `AgentId` and
/// Linear `actor=app` identity outside the rewritten body.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AttributionContext {
    pub agent_id: Option<AgentId>,
    pub linear_actor_id: Option<String>,
    pub ticket_id: Option<TicketId>,
    pub channel_label: Option<String>,
}

impl AttributionContext {
    pub fn for_agent(agent_id: AgentId) -> Self {
        Self {
            agent_id: Some(agent_id),
            ..Self::default()
        }
    }

    pub fn with_linear_actor(mut self, actor_id: impl Into<String>) -> Self {
        let trimmed = actor_id.into().trim().to_string();
        if !trimmed.is_empty() {
            self.linear_actor_id = Some(trimmed);
        }
        self
    }

    pub fn with_ticket(mut self, ticket_id: TicketId) -> Self {
        self.ticket_id = Some(ticket_id);
        self
    }

    pub fn with_channel_label(mut self, label: impl Into<String>) -> Self {
        let trimmed = label.into().trim().to_string();
        if !trimmed.is_empty() {
            self.channel_label = Some(trimmed);
        }
        self
    }
}

/// Validation errors raised when a writing stage returns empty, refused, bloated, or structurally
/// corrupted output.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum OutputValidationError {
    #[error("writing stage returned empty output")]
    Empty,
    #[error("writing stage output contained disallowed control characters")]
    CorruptedControlChars,
    #[error(
        "writing stage output size ({actual_bytes} bytes) exceeded safe bound ({max_bytes} bytes)"
    )]
    ExcessiveBloat {
        actual_bytes: usize,
        max_bytes: usize,
    },
    #[error("writing stage output appeared to be a model refusal")]
    RefusalDetected,
    #[error("writing stage altered or dropped a required fenced code block")]
    CodeBlockMangled,
    #[error("writing stage dropped or altered required URL `{url}`")]
    UrlMissing { url: String },
    #[error("writing stage dropped or altered required reference `{reference}`")]
    ReferenceMissing { reference: String },
}

/// Captured structural invariants from the redacted input text that every writing stage MUST
/// preserve verbatim.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StructuralSnapshot {
    input_bytes: usize,
    fenced_code_blocks: BTreeMap<String, usize>,
    urls: Vec<String>,
    references: Vec<String>,
    input_had_refusal_phrase: bool,
}

static URL_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?i)\b(?:https?|tauri|dispatch)://[^\s<>"'`]+"#).expect("valid URL regex")
});

static ISSUE_KEY_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\b[A-Z][A-Z0-9]{1,9}-\d+\b").expect("valid issue key regex"));

static DISPATCH_ID_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\b(?:tkt|crd|qst|cns|exec|goal|agt|org|prj|art)_[A-Za-z0-9_-]{4,}\b")
        .expect("valid dispatch id regex")
});

static HASH_REF_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?:^|[\s(\[])(#[1-9]\d{0,7})\b").expect("valid PR/issue hash regex")
});

static MENTION_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?:^|[\s(\[,:])(@[A-Za-z0-9][A-Za-z0-9._-]{0,63})\b")
        .expect("valid mention handle regex")
});

const REFUSAL_PATTERNS: &[&str] = &[
    "i cannot assist",
    "i can't assist",
    "i am unable to assist",
    "i'm unable to assist",
    "i cannot fulfill this request",
    "i can't fulfill this request",
    "i'm sorry, i can't",
    "i'm sorry, but i cannot",
    "i apologize, but i cannot",
    "as an ai language model",
    "as a large language model",
];

impl StructuralSnapshot {
    /// Captures all fenced code blocks, URLs, ticket/PR/entity references, and mentions from
    /// redacted input prose.
    pub fn capture(input: &str) -> Self {
        let (code_blocks, prose_only) = extract_fenced_code_blocks(input);

        let mut fenced_code_blocks = BTreeMap::new();
        for block in code_blocks {
            *fenced_code_blocks.entry(block).or_insert(0) += 1;
        }

        let mut urls = Vec::new();
        for m in URL_RE.find_iter(&prose_only) {
            let cleaned = trim_trailing_url_punctuation(m.as_str());
            if !cleaned.is_empty() && !urls.iter().any(|u| u == cleaned) {
                urls.push(cleaned.to_string());
            }
        }

        // Remove URL substrings before scanning for issue keys / hash refs so URL fragments
        // (`#section`, `/ABC-123`) are checked via exact URL preservation rather than duplicated.
        let mut prose_without_urls = prose_only.clone();
        for url in &urls {
            prose_without_urls = prose_without_urls.replace(url, " ");
        }

        let mut references = Vec::new();
        for m in ISSUE_KEY_RE.find_iter(&prose_without_urls) {
            push_unique(&mut references, m.as_str());
        }
        for m in DISPATCH_ID_RE.find_iter(&prose_without_urls) {
            push_unique(&mut references, m.as_str());
        }
        for cap in HASH_REF_RE.captures_iter(&prose_without_urls) {
            if let Some(token) = cap.get(1) {
                push_unique(&mut references, token.as_str());
            }
        }
        for cap in MENTION_RE.captures_iter(&prose_without_urls) {
            if let Some(token) = cap.get(1) {
                push_unique(&mut references, token.as_str());
            }
        }

        Self {
            input_bytes: input.len(),
            fenced_code_blocks,
            urls,
            references,
            input_had_refusal_phrase: contains_refusal_phrase(input),
        }
    }

    /// Validates a stage's refined output against the captured invariants.
    pub fn validate_output(
        &self,
        raw_output: &str,
        max_input_bytes: usize,
    ) -> Result<String, OutputValidationError> {
        let trimmed = raw_output.trim();
        if trimmed.is_empty() {
            return Err(OutputValidationError::Empty);
        }

        if trimmed
            .chars()
            .any(|c| c.is_control() && !matches!(c, '\n' | '\r' | '\t'))
        {
            return Err(OutputValidationError::CorruptedControlChars);
        }

        let max_bytes = max_safe_output_bytes(self.input_bytes, max_input_bytes);
        if trimmed.len() > max_bytes {
            return Err(OutputValidationError::ExcessiveBloat {
                actual_bytes: trimmed.len(),
                max_bytes,
            });
        }

        if !self.input_had_refusal_phrase && contains_refusal_phrase(trimmed) {
            return Err(OutputValidationError::RefusalDetected);
        }

        if !self.fenced_code_blocks.is_empty() {
            let (out_blocks, _) = extract_fenced_code_blocks(trimmed);
            let mut out_counts: BTreeMap<String, usize> = BTreeMap::new();
            for block in out_blocks {
                *out_counts.entry(block).or_insert(0) += 1;
            }
            for (expected_block, expected_count) in &self.fenced_code_blocks {
                let actual_count = out_counts.get(expected_block).copied().unwrap_or(0);
                if actual_count < *expected_count {
                    return Err(OutputValidationError::CodeBlockMangled);
                }
            }
        }

        for url in &self.urls {
            if !trimmed.contains(url.as_str()) {
                return Err(OutputValidationError::UrlMissing { url: url.clone() });
            }
        }

        for reference in &self.references {
            if !contains_reference_token(trimmed, reference) {
                return Err(OutputValidationError::ReferenceMissing {
                    reference: reference.clone(),
                });
            }
        }

        Ok(trimmed.to_string())
    }
}

/// Appends a visible `fallback_tag` to `text` without ever double-appending if the tag is
/// already present.
///
/// Returns `(resulting_text, tag_appended)`.
pub fn append_fallback_tag(text: &str, tag: &str) -> (String, bool) {
    let trimmed_tag = tag.trim();
    if trimmed_tag.is_empty() {
        return (text.to_string(), false);
    }

    let trimmed_text = text.trim_end();
    if has_fallback_tag(trimmed_text, trimmed_tag) {
        return (text.to_string(), false);
    }

    if trimmed_text.is_empty() {
        return (trimmed_tag.to_string(), true);
    }

    (format!("{trimmed_text}\n\n{trimmed_tag}"), true)
}

fn has_fallback_tag(text: &str, tag: &str) -> bool {
    if text == tag || text.ends_with(tag) {
        return true;
    }
    text.lines().any(|line| line.trim() == tag)
}

fn max_safe_output_bytes(input_bytes: usize, max_input_bytes: usize) -> usize {
    let scaled = input_bytes
        .saturating_mul(3)
        .max(input_bytes.saturating_add(2048));
    let absolute_cap = max_input_bytes.saturating_mul(2).max(4096);
    scaled.min(absolute_cap)
}

fn contains_refusal_phrase(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    REFUSAL_PATTERNS.iter().any(|p| lower.contains(p))
}

fn push_unique(vec: &mut Vec<String>, item: &str) {
    if !vec.iter().any(|existing| existing == item) {
        vec.push(item.to_string());
    }
}

fn trim_trailing_url_punctuation(raw: &str) -> &str {
    let mut url = raw;
    loop {
        if let Some(stripped) = url.strip_suffix(['.', ',', ';', ':', '!', '?']) {
            url = stripped;
            continue;
        }
        if let Some(stripped) = url.strip_suffix(')') {
            let opens = stripped.chars().filter(|&c| c == '(').count();
            let closes = stripped.chars().filter(|&c| c == ')').count();
            if closes >= opens {
                url = stripped;
                continue;
            }
        }
        if let Some(stripped) = url.strip_suffix(']') {
            let opens = stripped.chars().filter(|&c| c == '[').count();
            let closes = stripped.chars().filter(|&c| c == ']').count();
            if closes >= opens {
                url = stripped;
                continue;
            }
        }
        break;
    }
    url
}

fn contains_reference_token(haystack: &str, token: &str) -> bool {
    let mut search_from = 0;
    while let Some(rel_idx) = haystack[search_from..].find(token) {
        let start = search_from + rel_idx;
        let end = start + token.len();
        let before_ok = haystack[..start]
            .chars()
            .next_back()
            .is_none_or(|c| !c.is_ascii_alphanumeric() && c != '_');
        let after_ok = haystack[end..]
            .chars()
            .next()
            .is_none_or(|c| !c.is_ascii_alphanumeric() && c != '_');
        if before_ok && after_ok {
            return true;
        }
        search_from = end;
    }
    false
}

/// Extracts all CommonMark-style fenced code blocks (```` ``` ```` or `~~~`, fence length >= 3)
/// normalized with `\n` line endings, returning `(code_blocks, prose_without_code_blocks)`.
fn extract_fenced_code_blocks(input: &str) -> (Vec<String>, String) {
    let mut blocks = Vec::new();
    let mut prose = String::with_capacity(input.len());

    let mut in_fence: Option<(char, usize)> = None;
    let mut current_block = String::new();

    for raw_line in input.split_inclusive('\n') {
        let line_no_nl = raw_line.trim_end_matches(['\r', '\n']);
        let trimmed_start = line_no_nl.trim_start_matches(' ');
        let leading_spaces = line_no_nl.len() - trimmed_start.len();

        if let Some((fence_char, fence_len)) = in_fence {
            current_block.push_str(line_no_nl);
            current_block.push('\n');

            if leading_spaces <= 3 && is_closing_fence(trimmed_start, fence_char, fence_len) {
                blocks.push(current_block.trim_end_matches('\n').to_string());
                current_block.clear();
                in_fence = None;
            }
        } else if leading_spaces <= 3
            && let Some((fence_char, fence_len)) = parse_opening_fence(trimmed_start)
        {
            in_fence = Some((fence_char, fence_len));
            current_block.clear();
            current_block.push_str(line_no_nl);
            current_block.push('\n');
        } else {
            prose.push_str(raw_line);
        }
    }

    if in_fence.is_some() && !current_block.is_empty() {
        // Unclosed fence at EOF: still preserve verbatim.
        blocks.push(current_block.trim_end_matches('\n').to_string());
    }

    (blocks, prose)
}

fn parse_opening_fence(trimmed_start: &str) -> Option<(char, usize)> {
    let first = trimmed_start.chars().next()?;
    if first != '`' && first != '~' {
        return None;
    }
    let count = trimmed_start.chars().take_while(|&c| c == first).count();
    if count < 3 {
        return None;
    }
    let rest = &trimmed_start[count..];
    if first == '`' && rest.contains('`') {
        // CommonMark info strings for backtick fences cannot contain backticks (inline code span).
        return None;
    }
    Some((first, count))
}

fn is_closing_fence(trimmed_start: &str, fence_char: char, min_len: usize) -> bool {
    let count = trimmed_start
        .chars()
        .take_while(|&c| c == fence_char)
        .count();
    count >= min_len && trimmed_start[count..].trim().is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn audience_scope_distinguishes_human_and_agent_only() {
        assert!(
            AudienceScope::HumanFacing(HumanChannel::DecisionInboxCard).requires_writing_pipeline()
        );
        assert!(
            AudienceScope::HumanFacing(HumanChannel::LinearHumanComment)
                .requires_writing_pipeline()
        );
        assert!(
            AudienceScope::HumanFacing(HumanChannel::OwnerNotification).requires_writing_pipeline()
        );
        assert!(!AudienceScope::AgentOnly.requires_writing_pipeline());
    }

    #[test]
    fn structural_snapshot_enforces_code_blocks_urls_and_refs() {
        let input = "Hey @ops-lead, please check ENG-42 and PR #19 for tkt_abc12345 at https://example.com/pr/19.\n\n```rust\nlet x = 42;\n```\n";
        let snap = StructuralSnapshot::capture(input);

        // Valid rewrite preserving all invariants.
        let valid = "Please review ENG-42 and PR #19 for tkt_abc12345 (@ops-lead): https://example.com/pr/19\n\n```rust\nlet x = 42;\n```";
        assert!(snap.validate_output(valid, 32 * 1024).is_ok());

        // Mangled code block rejected.
        let bad_code = "Please review ENG-42 and PR #19 for tkt_abc12345 (@ops-lead): https://example.com/pr/19\n\n```rust\nlet x = 99;\n```";
        assert_eq!(
            snap.validate_output(bad_code, 32 * 1024),
            Err(OutputValidationError::CodeBlockMangled)
        );

        // Dropped URL rejected.
        let bad_url = "Please review ENG-42 and PR #19 for tkt_abc12345 (@ops-lead).\n\n```rust\nlet x = 42;\n```";
        assert!(matches!(
            snap.validate_output(bad_url, 32 * 1024),
            Err(OutputValidationError::UrlMissing { .. })
        ));

        // Dropped ticket reference rejected.
        let bad_ref = "Please review PR #19 for tkt_abc12345 (@ops-lead): https://example.com/pr/19\n\n```rust\nlet x = 42;\n```";
        assert!(matches!(
            snap.validate_output(bad_ref, 32 * 1024),
            Err(OutputValidationError::ReferenceMissing { .. })
        ));

        // Refusal rejected.
        assert_eq!(
            snap.validate_output("I'm sorry, I can't assist with that.", 32 * 1024),
            Err(OutputValidationError::RefusalDetected)
        );

        // Empty rejected.
        assert_eq!(
            snap.validate_output("   \n ", 32 * 1024),
            Err(OutputValidationError::Empty)
        );
    }

    #[test]
    fn fallback_tag_never_double_appends() {
        let (tagged, appended) = append_fallback_tag("Need a quick decision.", "[unrefined]");
        assert!(appended);
        assert_eq!(tagged, "Need a quick decision.\n\n[unrefined]");

        let (second, second_appended) = append_fallback_tag(&tagged, "[unrefined]");
        assert!(!second_appended);
        assert_eq!(second, tagged);
    }
}
