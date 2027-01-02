//! Input validation bounds, scope binding checks, and default title helpers for chat.

use crate::ids::{ProductId, ProjectId, TicketId};

use super::autonomy::ChatAutonomyMode;
use super::error::ChatError;
use super::session::ChatScopeKind;

/// Maximum length in characters for an interactive agent chat session title.
pub const MAX_CHAT_SESSION_TITLE_LEN: usize = 160;

/// Maximum length in UTF-8 bytes (and therefore characters) for a single chat message body.
pub const MAX_CHAT_MESSAGE_CONTENT_LEN: usize = 8192;

/// Maximum length in characters for a chat session Git base ref.
pub const MAX_CHAT_BASE_REF_LEN: usize = 200;

/// Validates that an optional session-level `autonomy_override` strictly steps down (or matches)
/// the hired agent's `agent_mode` and never escalates privileges.
pub fn validate_session_autonomy_override(
    agent_mode: ChatAutonomyMode,
    requested_override: ChatAutonomyMode,
) -> Result<ChatAutonomyMode, ChatError> {
    if !agent_mode.allows_step_down_to(requested_override) {
        return Err(ChatError::AutonomyEscalation {
            agent_mode,
            requested_mode: requested_override,
        });
    }
    Ok(requested_override)
}

/// Validates a Git base ref name attached to an opt-in repo-bound chat session.
///
/// Rejects NUL/control characters, whitespace, flag-like leading `-`, path traversal (`..`),
/// leading/trailing `/`, and `.lock` suffixes so the ref is safe to pass to Git CLI commands.
pub fn validate_chat_base_ref(raw: &str) -> Result<String, ChatError> {
    if raw.contains('\0') {
        return Err(ChatError::InvalidCharacters {
            field: "chat base_ref",
        });
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ChatError::EmptyField {
            field: "chat base_ref",
        });
    }
    if trimmed.len() > MAX_CHAT_BASE_REF_LEN {
        return Err(ChatError::TooLong {
            field: "chat base_ref",
            max: MAX_CHAT_BASE_REF_LEN,
        });
    }
    let segments_valid = trimmed.split('/').all(|seg| {
        !seg.is_empty() && !seg.starts_with('.') && !seg.ends_with('.') && !seg.ends_with(".lock")
    });
    let valid = !trimmed.starts_with('-')
        && !trimmed.starts_with('/')
        && !trimmed.ends_with('/')
        && !trimmed.contains("..")
        && !trimmed.contains("//")
        && !trimmed.contains("@{")
        && segments_valid
        && trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-' | b'/'));
    if !valid {
        return Err(ChatError::InvalidBaseRef(trimmed.to_string()));
    }
    Ok(trimmed.to_string())
}

/// Validates and trims a chat session title (1..=[`MAX_CHAT_SESSION_TITLE_LEN`] characters).
///
/// Rejects NUL bytes and ASCII/Unicode control characters so titles remain single-line and
/// PostgreSQL UTF-8 safe.
pub fn validate_chat_session_title(raw: &str) -> Result<String, ChatError> {
    if raw.contains('\0') {
        return Err(ChatError::InvalidCharacters {
            field: "chat session title",
        });
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ChatError::EmptyField {
            field: "chat session title",
        });
    }
    if trimmed.chars().any(char::is_control) {
        return Err(ChatError::InvalidCharacters {
            field: "chat session title",
        });
    }
    if trimmed.chars().count() > MAX_CHAT_SESSION_TITLE_LEN {
        return Err(ChatError::TooLong {
            field: "chat session title",
            max: MAX_CHAT_SESSION_TITLE_LEN,
        });
    }
    Ok(trimmed.to_string())
}

/// Validates and trims chat message content (non-empty, NUL-free, bounded to
/// [`MAX_CHAT_MESSAGE_CONTENT_LEN`] UTF-8 bytes and characters).
pub fn validate_chat_message_content(raw: &str) -> Result<String, ChatError> {
    if raw.contains('\0') {
        return Err(ChatError::InvalidCharacters {
            field: "chat message content",
        });
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ChatError::EmptyField {
            field: "chat message content",
        });
    }
    if trimmed.len() > MAX_CHAT_MESSAGE_CONTENT_LEN
        || trimmed.chars().count() > MAX_CHAT_MESSAGE_CONTENT_LEN
    {
        return Err(ChatError::TooLong {
            field: "chat message content",
            max: MAX_CHAT_MESSAGE_CONTENT_LEN,
        });
    }
    Ok(trimmed.to_string())
}

/// Validates that optional entity scope foreign keys strictly match `scope_kind`.
pub fn validate_chat_scope_binding(
    scope_kind: ChatScopeKind,
    product_id: Option<&ProductId>,
    project_id: Option<&ProjectId>,
    ticket_id: Option<&TicketId>,
) -> Result<(), ChatError> {
    match scope_kind {
        ChatScopeKind::Workspace => {
            if product_id.is_some() || project_id.is_some() || ticket_id.is_some() {
                return Err(ChatError::InvalidScopeBinding(
                    "workspace-scoped chat sessions must not specify product_id, project_id, or ticket_id",
                ));
            }
        }
        ChatScopeKind::Product => {
            if product_id.is_none() || project_id.is_some() || ticket_id.is_some() {
                return Err(ChatError::InvalidScopeBinding(
                    "product-scoped chat sessions require product_id and must not specify project_id or ticket_id",
                ));
            }
        }
        ChatScopeKind::Project => {
            if product_id.is_none() || project_id.is_none() || ticket_id.is_some() {
                return Err(ChatError::InvalidScopeBinding(
                    "project-scoped chat sessions require product_id and project_id and must not specify ticket_id",
                ));
            }
        }
        ChatScopeKind::Ticket => {
            if product_id.is_none() || project_id.is_none() || ticket_id.is_none() {
                return Err(ChatError::InvalidScopeBinding(
                    "ticket-scoped chat sessions require product_id, project_id, and ticket_id",
                ));
            }
        }
    }
    Ok(())
}

/// Builds a bounded default chat session title when the caller omits `title`.
pub fn default_chat_session_title(agent_name: &str, scope_label: Option<&str>) -> String {
    let sanitize = |raw: &str| -> String {
        raw.chars()
            .map(|c| if c.is_control() { ' ' } else { c })
            .collect::<String>()
            .trim()
            .to_string()
    };
    let agent_clean = sanitize(agent_name);
    let agent_part = if agent_clean.is_empty() {
        "Agent"
    } else {
        agent_clean.as_str()
    };
    let scope_clean = scope_label.map(sanitize).filter(|s| !s.is_empty());
    let candidate = match scope_clean.as_deref() {
        Some(label) => format!("{label} · {agent_part}"),
        None => format!("Chat with {agent_part}"),
    };
    let trimmed: String = candidate
        .chars()
        .take(MAX_CHAT_SESSION_TITLE_LEN)
        .collect::<String>()
        .trim()
        .to_string();
    if trimmed.is_empty() {
        "Agent Chat".to_string()
    } else {
        trimmed
    }
}
