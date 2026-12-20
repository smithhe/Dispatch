use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use thiserror::Error;
use utoipa::ToSchema;

use crate::ids::{ProductId, ProjectId, TicketId};

/// Maximum length in characters for an interactive agent chat session title.
pub const MAX_CHAT_SESSION_TITLE_LEN: usize = 160;

/// Maximum length in UTF-8 bytes (and therefore characters) for a single chat message body.
pub const MAX_CHAT_MESSAGE_CONTENT_LEN: usize = 8192;

/// Validation errors returned when constructing or mutating interactive agent chat entities.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum ChatError {
    #[error("{field} must not be empty")]
    EmptyField { field: &'static str },
    #[error("{field} exceeds maximum length of {max}")]
    TooLong { field: &'static str, max: usize },
    #[error("unknown chat scope kind `{0}`")]
    InvalidScopeKind(String),
    #[error("unknown chat session status `{0}`")]
    InvalidSessionStatus(String),
    #[error("unknown chat message role `{0}`")]
    InvalidMessageRole(String),
    #[error("unknown chat message status `{0}`")]
    InvalidMessageStatus(String),
    #[error("{field} contains disallowed control characters")]
    InvalidCharacters { field: &'static str },
    #[error("{0}")]
    InvalidScopeBinding(&'static str),
}

/// Entity scope kind attached to a persistent interactive agent chat session.
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    ToSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum ChatScopeKind {
    #[default]
    Workspace,
    Product,
    Project,
    Ticket,
}

impl ChatScopeKind {
    pub const ALL: [Self; 4] = [Self::Workspace, Self::Product, Self::Project, Self::Ticket];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Workspace => "workspace",
            Self::Product => "product",
            Self::Project => "project",
            Self::Ticket => "ticket",
        }
    }
}

impl fmt::Display for ChatScopeKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ChatScopeKind {
    type Err = ChatError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "workspace" => Ok(Self::Workspace),
            "product" => Ok(Self::Product),
            "project" => Ok(Self::Project),
            "ticket" => Ok(Self::Ticket),
            other => Err(ChatError::InvalidScopeKind(other.to_string())),
        }
    }
}

/// Lifecycle status of an interactive agent chat session.
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    ToSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum ChatSessionStatus {
    #[default]
    Active,
    Archived,
}

impl ChatSessionStatus {
    pub const ALL: [Self; 2] = [Self::Active, Self::Archived];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Archived => "archived",
        }
    }

    pub const fn is_archived(self) -> bool {
        matches!(self, Self::Archived)
    }
}

impl fmt::Display for ChatSessionStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ChatSessionStatus {
    type Err = ChatError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "active" => Ok(Self::Active),
            "archived" => Ok(Self::Archived),
            other => Err(ChatError::InvalidSessionStatus(other.to_string())),
        }
    }
}

/// Participant role of a persisted interactive agent chat message.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, ToSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum ChatMessageRole {
    Owner,
    Agent,
    System,
}

impl ChatMessageRole {
    pub const ALL: [Self; 3] = [Self::Owner, Self::Agent, Self::System];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Owner => "owner",
            Self::Agent => "agent",
            Self::System => "system",
        }
    }
}

impl fmt::Display for ChatMessageRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ChatMessageRole {
    type Err = ChatError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "owner" => Ok(Self::Owner),
            "agent" => Ok(Self::Agent),
            "system" => Ok(Self::System),
            other => Err(ChatError::InvalidMessageRole(other.to_string())),
        }
    }
}

/// Delivery/completion status of a persisted interactive agent chat message.
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    ToSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum ChatMessageStatus {
    #[default]
    Completed,
    Unavailable,
    Error,
}

impl ChatMessageStatus {
    pub const ALL: [Self; 3] = [Self::Completed, Self::Unavailable, Self::Error];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Unavailable => "unavailable",
            Self::Error => "error",
        }
    }
}

impl fmt::Display for ChatMessageStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ChatMessageStatus {
    type Err = ChatError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "completed" => Ok(Self::Completed),
            "unavailable" => Ok(Self::Unavailable),
            "error" => Ok(Self::Error),
            other => Err(ChatError::InvalidMessageStatus(other.to_string())),
        }
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chat_enums_roundtrip_json_and_from_str() {
        for kind in ChatScopeKind::ALL {
            let s = kind.as_str();
            assert_eq!(ChatScopeKind::from_str(s).unwrap(), kind);
            let json = serde_json::to_string(&kind).unwrap();
            assert_eq!(serde_json::from_str::<ChatScopeKind>(&json).unwrap(), kind);
        }
        assert!(ChatScopeKind::from_str("unknown").is_err());

        for status in ChatSessionStatus::ALL {
            let s = status.as_str();
            assert_eq!(ChatSessionStatus::from_str(s).unwrap(), status);
            let json = serde_json::to_string(&status).unwrap();
            assert_eq!(
                serde_json::from_str::<ChatSessionStatus>(&json).unwrap(),
                status
            );
        }
        assert!(ChatSessionStatus::Archived.is_archived());
        assert!(!ChatSessionStatus::Active.is_archived());
        assert!(ChatSessionStatus::from_str("deleted").is_err());

        for role in ChatMessageRole::ALL {
            let s = role.as_str();
            assert_eq!(ChatMessageRole::from_str(s).unwrap(), role);
            let json = serde_json::to_string(&role).unwrap();
            assert_eq!(
                serde_json::from_str::<ChatMessageRole>(&json).unwrap(),
                role
            );
        }
        assert!(ChatMessageRole::from_str("tool").is_err());

        for status in ChatMessageStatus::ALL {
            let s = status.as_str();
            assert_eq!(ChatMessageStatus::from_str(s).unwrap(), status);
            let json = serde_json::to_string(&status).unwrap();
            assert_eq!(
                serde_json::from_str::<ChatMessageStatus>(&json).unwrap(),
                status
            );
        }
        assert!(ChatMessageStatus::from_str("pending").is_err());
    }

    #[test]
    fn title_content_and_scope_binding_validations_enforce_bounds() {
        assert_eq!(
            validate_chat_session_title("  Release Readiness  ").unwrap(),
            "Release Readiness"
        );
        assert!(matches!(
            validate_chat_session_title("   "),
            Err(ChatError::EmptyField { .. })
        ));
        assert!(matches!(
            validate_chat_session_title(&"a".repeat(MAX_CHAT_SESSION_TITLE_LEN + 1)),
            Err(ChatError::TooLong { .. })
        ));
        assert!(matches!(
            validate_chat_session_title("Bad\0Title"),
            Err(ChatError::InvalidCharacters { .. })
        ));
        assert!(matches!(
            validate_chat_session_title("Line1\nLine2"),
            Err(ChatError::InvalidCharacters { .. })
        ));

        assert_eq!(
            validate_chat_message_content("  Check blockers\nplease  ").unwrap(),
            "Check blockers\nplease"
        );
        assert!(matches!(
            validate_chat_message_content("bad\0body"),
            Err(ChatError::InvalidCharacters { .. })
        ));
        assert!(matches!(
            validate_chat_message_content("\n\t  "),
            Err(ChatError::EmptyField { .. })
        ));
        assert!(matches!(
            validate_chat_message_content(&"x".repeat(MAX_CHAT_MESSAGE_CONTENT_LEN + 1)),
            Err(ChatError::TooLong { .. })
        ));

        let prod = ProductId::new("prod_core").unwrap();
        let proj = ProjectId::new("proj_1").unwrap();
        let tkt = TicketId::new("tkt_1").unwrap();

        assert!(validate_chat_scope_binding(ChatScopeKind::Workspace, None, None, None).is_ok());
        assert!(
            validate_chat_scope_binding(ChatScopeKind::Workspace, Some(&prod), None, None).is_err()
        );
        assert!(
            validate_chat_scope_binding(ChatScopeKind::Product, Some(&prod), None, None).is_ok()
        );
        assert!(validate_chat_scope_binding(ChatScopeKind::Product, None, None, None).is_err());
        assert!(
            validate_chat_scope_binding(ChatScopeKind::Product, Some(&prod), Some(&proj), None)
                .is_err()
        );
        assert!(
            validate_chat_scope_binding(ChatScopeKind::Project, Some(&prod), Some(&proj), None)
                .is_ok()
        );
        assert!(
            validate_chat_scope_binding(
                ChatScopeKind::Project,
                Some(&prod),
                Some(&proj),
                Some(&tkt)
            )
            .is_err()
        );
        assert!(
            validate_chat_scope_binding(
                ChatScopeKind::Ticket,
                Some(&prod),
                Some(&proj),
                Some(&tkt)
            )
            .is_ok()
        );
        assert!(
            validate_chat_scope_binding(ChatScopeKind::Ticket, Some(&prod), None, Some(&tkt))
                .is_err()
        );

        assert_eq!(
            default_chat_session_title("Codex Builder", None),
            "Chat with Codex Builder"
        );
        assert_eq!(
            default_chat_session_title("Codex Builder", Some("Dispatch Core")),
            "Dispatch Core · Codex Builder"
        );
        let long_title = default_chat_session_title(&"A".repeat(200), Some(&"P".repeat(200)));
        assert!(long_title.chars().count() <= MAX_CHAT_SESSION_TITLE_LEN);
        assert!(validate_chat_session_title(&long_title).is_ok());
    }
}
