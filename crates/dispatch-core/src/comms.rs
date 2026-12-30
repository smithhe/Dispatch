use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use thiserror::Error;
use utoipa::ToSchema;

use crate::ids::AgentId;

/// Maximum length in characters for an agent communication room title.
pub const MAX_COMMS_ROOM_TITLE_LEN: usize = 160;

/// Maximum length in characters for an agent communication room topic.
pub const MAX_COMMS_ROOM_TOPIC_LEN: usize = 1000;

/// Maximum length in UTF-8 bytes (and characters) for a single room message body.
pub const MAX_COMMS_MESSAGE_CONTENT_LEN: usize = 8192;

/// Hard maximum number of `@mentions` allowed in a single room message to prevent fan-out storms.
pub const MAX_COMMS_MENTIONS_PER_MESSAGE: usize = 3;

/// Default automatic pause threshold for agent-to-agent turns in a room.
pub const DEFAULT_COMMS_ROOM_TURN_LIMIT: i32 = 60;

/// Turn budget increment applied when the owner clicks Continue on a turn-limited room.
pub const COMMS_ROOM_CONTINUE_TURN_INCREMENT: i32 = 20;

/// Upper bound on room turn limit allowed per room.
pub const MAX_COMMS_ROOM_TURN_LIMIT: i32 = 200;

/// Maximum number of non-closed multi-agent communication rooms a single agent may create.
pub const MAX_ACTIVE_COMMS_ROOMS_PER_AGENT: usize = 10;

/// Validation errors for structured agent-to-agent communication rooms.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum CommsError {
    #[error("{field} must not be empty")]
    EmptyField { field: &'static str },
    #[error("{field} exceeds maximum length of {max}")]
    TooLong { field: &'static str, max: usize },
    #[error("{field} contains disallowed control characters")]
    InvalidCharacters { field: &'static str },
    #[error("unknown comms room kind `{0}`")]
    InvalidRoomKind(String),
    #[error("unknown comms room status `{0}`")]
    InvalidRoomStatus(String),
    #[error("unknown comms message sender kind `{0}`")]
    InvalidSenderKind(String),
    #[error("unknown comms turn status `{0}`")]
    InvalidTurnStatus(String),
    #[error("a room message may mention at most {max} agents (received {count})")]
    TooManyMentions { max: usize, count: usize },
    #[error("room turn limit must be between 1 and {max}")]
    InvalidTurnLimit { max: i32 },
}

/// Organizational scope of an agent communication room.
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
pub enum CommsRoomKind {
    #[default]
    IntraTeam,
    CrossTeam,
}

impl CommsRoomKind {
    pub const ALL: [Self; 2] = [Self::IntraTeam, Self::CrossTeam];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::IntraTeam => "intra_team",
            Self::CrossTeam => "cross_team",
        }
    }
}

impl fmt::Display for CommsRoomKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for CommsRoomKind {
    type Err = CommsError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "intra_team" => Ok(Self::IntraTeam),
            "cross_team" => Ok(Self::CrossTeam),
            other => Err(CommsError::InvalidRoomKind(other.to_string())),
        }
    }
}

/// Lifecycle state of an agent communication room.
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
pub enum CommsRoomStatus {
    #[default]
    Active,
    Paused,
    NeedsOwnerInput,
    Closed,
}

impl CommsRoomStatus {
    pub const ALL: [Self; 4] = [
        Self::Active,
        Self::Paused,
        Self::NeedsOwnerInput,
        Self::Closed,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Paused => "paused",
            Self::NeedsOwnerInput => "needs_owner_input",
            Self::Closed => "closed",
        }
    }

    pub const fn is_active(self) -> bool {
        matches!(self, Self::Active)
    }

    pub const fn is_closed(self) -> bool {
        matches!(self, Self::Closed)
    }
}

impl fmt::Display for CommsRoomStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for CommsRoomStatus {
    type Err = CommsError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "active" => Ok(Self::Active),
            "paused" => Ok(Self::Paused),
            "needs_owner_input" => Ok(Self::NeedsOwnerInput),
            "closed" => Ok(Self::Closed),
            other => Err(CommsError::InvalidRoomStatus(other.to_string())),
        }
    }
}

/// Author category of a persisted message inside an agent communication room.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, ToSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum CommsMessageSenderKind {
    Agent,
    Owner,
    System,
}

impl CommsMessageSenderKind {
    pub const ALL: [Self; 3] = [Self::Agent, Self::Owner, Self::System];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Agent => "agent",
            Self::Owner => "owner",
            Self::System => "system",
        }
    }
}

impl fmt::Display for CommsMessageSenderKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for CommsMessageSenderKind {
    type Err = CommsError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "agent" => Ok(Self::Agent),
            "owner" => Ok(Self::Owner),
            "system" => Ok(Self::System),
            other => Err(CommsError::InvalidSenderKind(other.to_string())),
        }
    }
}

/// Durable execution status of an `@mention`-triggered room turn.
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
pub enum CommsTurnStatus {
    #[default]
    Queued,
    Running,
    Completed,
    Failed,
    Interrupted,
    Cancelled,
}

impl CommsTurnStatus {
    pub const ALL: [Self; 6] = [
        Self::Queued,
        Self::Running,
        Self::Completed,
        Self::Failed,
        Self::Interrupted,
        Self::Cancelled,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Interrupted => "interrupted",
            Self::Cancelled => "cancelled",
        }
    }

    pub const fn is_active(self) -> bool {
        matches!(self, Self::Queued | Self::Running)
    }

    pub const fn is_terminal(self) -> bool {
        !self.is_active()
    }
}

impl fmt::Display for CommsTurnStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for CommsTurnStatus {
    type Err = CommsError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "queued" => Ok(Self::Queued),
            "running" => Ok(Self::Running),
            "completed" => Ok(Self::Completed),
            "failed" => Ok(Self::Failed),
            "interrupted" => Ok(Self::Interrupted),
            "cancelled" => Ok(Self::Cancelled),
            other => Err(CommsError::InvalidTurnStatus(other.to_string())),
        }
    }
}

/// Validates and trims an agent communication room title.
pub fn validate_comms_room_title(raw: &str) -> Result<String, CommsError> {
    if raw.contains('\0') {
        return Err(CommsError::InvalidCharacters {
            field: "room title",
        });
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(CommsError::EmptyField {
            field: "room title",
        });
    }
    if trimmed.chars().any(char::is_control) {
        return Err(CommsError::InvalidCharacters {
            field: "room title",
        });
    }
    if trimmed.chars().count() > MAX_COMMS_ROOM_TITLE_LEN {
        return Err(CommsError::TooLong {
            field: "room title",
            max: MAX_COMMS_ROOM_TITLE_LEN,
        });
    }
    Ok(trimmed.to_string())
}

/// Validates and trims an optional room topic (may be empty, must be NUL-free and bounded).
pub fn validate_comms_room_topic(raw: &str) -> Result<String, CommsError> {
    if raw.contains('\0') {
        return Err(CommsError::InvalidCharacters {
            field: "room topic",
        });
    }
    let trimmed = raw.trim();
    if trimmed.chars().count() > MAX_COMMS_ROOM_TOPIC_LEN {
        return Err(CommsError::TooLong {
            field: "room topic",
            max: MAX_COMMS_ROOM_TOPIC_LEN,
        });
    }
    Ok(trimmed.to_string())
}

/// Validates and trims a room message body.
pub fn validate_comms_message_content(raw: &str) -> Result<String, CommsError> {
    if raw.contains('\0') {
        return Err(CommsError::InvalidCharacters {
            field: "room message content",
        });
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(CommsError::EmptyField {
            field: "room message content",
        });
    }
    if trimmed.len() > MAX_COMMS_MESSAGE_CONTENT_LEN
        || trimmed.chars().count() > MAX_COMMS_MESSAGE_CONTENT_LEN
    {
        return Err(CommsError::TooLong {
            field: "room message content",
            max: MAX_COMMS_MESSAGE_CONTENT_LEN,
        });
    }
    Ok(trimmed.to_string())
}

/// Validates that a room message specifies at most [`MAX_COMMS_MENTIONS_PER_MESSAGE`] mentions,
/// returning deduplicated mentions in their original order.
pub fn validate_comms_mentions(mentions: &[AgentId]) -> Result<Vec<AgentId>, CommsError> {
    if mentions.len() > MAX_COMMS_MENTIONS_PER_MESSAGE {
        return Err(CommsError::TooManyMentions {
            max: MAX_COMMS_MENTIONS_PER_MESSAGE,
            count: mentions.len(),
        });
    }
    let mut deduped = Vec::with_capacity(mentions.len());
    for id in mentions {
        if !deduped.contains(id) {
            deduped.push(id.clone());
        }
    }
    Ok(deduped)
}

/// Validates an explicit turn limit override for a room.
pub fn validate_comms_turn_limit(limit: i32) -> Result<i32, CommsError> {
    if !(1..=MAX_COMMS_ROOM_TURN_LIMIT).contains(&limit) {
        return Err(CommsError::InvalidTurnLimit {
            max: MAX_COMMS_ROOM_TURN_LIMIT,
        });
    }
    Ok(limit)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn comms_enums_roundtrip_strings() {
        for kind in CommsRoomKind::ALL {
            assert_eq!(kind.as_str().parse::<CommsRoomKind>().unwrap(), kind);
        }
        for status in CommsRoomStatus::ALL {
            assert_eq!(status.as_str().parse::<CommsRoomStatus>().unwrap(), status);
        }
        for sender in CommsMessageSenderKind::ALL {
            assert_eq!(
                sender.as_str().parse::<CommsMessageSenderKind>().unwrap(),
                sender
            );
        }
        for ts in CommsTurnStatus::ALL {
            assert_eq!(ts.as_str().parse::<CommsTurnStatus>().unwrap(), ts);
        }
        assert!(CommsTurnStatus::Queued.is_active());
        assert!(CommsTurnStatus::Running.is_active());
        assert!(CommsTurnStatus::Completed.is_terminal());
        assert!(CommsTurnStatus::Cancelled.is_terminal());
    }

    #[test]
    fn mentions_validator_enforces_max_three_and_deduplicates() {
        let a = AgentId::new("agent_a").unwrap();
        let b = AgentId::new("agent_b").unwrap();
        let c = AgentId::new("agent_c").unwrap();
        let d = AgentId::new("agent_d").unwrap();

        assert_eq!(validate_comms_mentions(&[]).unwrap(), Vec::<AgentId>::new());
        assert_eq!(
            validate_comms_mentions(&[a.clone(), b.clone(), c.clone()]).unwrap(),
            vec![a.clone(), b.clone(), c.clone()]
        );
        assert_eq!(
            validate_comms_mentions(&[a.clone(), a.clone()]).unwrap(),
            vec![a.clone()]
        );
        assert_eq!(
            validate_comms_mentions(&[a, b, c, d]),
            Err(CommsError::TooManyMentions { max: 3, count: 4 })
        );
    }

    #[test]
    fn comms_room_default_constants_match_expected_limits() {
        assert_eq!(DEFAULT_COMMS_ROOM_TURN_LIMIT, 60);
        assert_eq!(COMMS_ROOM_CONTINUE_TURN_INCREMENT, 20);
        assert_eq!(MAX_COMMS_MENTIONS_PER_MESSAGE, 3);
        assert_eq!(MAX_COMMS_ROOM_TURN_LIMIT, 200);
        assert_eq!(
            validate_comms_turn_limit(DEFAULT_COMMS_ROOM_TURN_LIMIT).unwrap(),
            60
        );
    }

    #[test]
    fn title_topic_and_content_validators_reject_invalid_inputs() {
        assert_eq!(
            validate_comms_room_title("  Release Sync  ").unwrap(),
            "Release Sync"
        );
        assert!(validate_comms_room_title("   ").is_err());
        assert!(validate_comms_room_title("line1\nline2").is_err());
        assert!(validate_comms_room_title(&"a".repeat(MAX_COMMS_ROOM_TITLE_LEN + 1)).is_err());

        assert_eq!(validate_comms_room_topic("   ").unwrap(), "");
        assert!(validate_comms_room_topic("bad\0topic").is_err());
        assert!(validate_comms_room_topic(&"t".repeat(MAX_COMMS_ROOM_TOPIC_LEN + 1)).is_err());

        assert!(validate_comms_message_content("").is_err());
        assert!(validate_comms_message_content("hello\0world").is_err());
        assert!(validate_comms_turn_limit(0).is_err());
        assert!(validate_comms_turn_limit(MAX_COMMS_ROOM_TURN_LIMIT + 1).is_err());
        assert_eq!(validate_comms_turn_limit(20).unwrap(), 20);
    }
}
