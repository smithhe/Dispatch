//! Validation and parsing error types for interactive agent chat entities.

use thiserror::Error;

use super::autonomy::ChatAutonomyMode;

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
    #[error("unknown chat autonomy mode `{0}`")]
    InvalidAutonomyMode(String),
    #[error("unknown chat turn mode `{0}`")]
    InvalidTurnMode(String),
    #[error("unknown chat turn status `{0}`")]
    InvalidTurnStatus(String),
    #[error("unknown chat turn event kind `{0}`")]
    InvalidTurnEventKind(String),
    #[error(
        "chat session autonomy override `{requested_mode}` cannot exceed agent autonomy mode `{agent_mode}`"
    )]
    AutonomyEscalation {
        agent_mode: ChatAutonomyMode,
        requested_mode: ChatAutonomyMode,
    },
    #[error("{field} contains disallowed control characters")]
    InvalidCharacters { field: &'static str },
    #[error("invalid chat base ref `{0}`")]
    InvalidBaseRef(String),
    #[error("{0}")]
    InvalidScopeBinding(&'static str),
}
