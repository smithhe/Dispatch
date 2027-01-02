//! Chat message participant role and completion status types.

use std::fmt;

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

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
