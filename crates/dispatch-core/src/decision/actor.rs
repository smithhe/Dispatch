//! Validated operator identifiers and typed Decision Inbox actor identities.

use serde::{Deserialize, Serialize};

use crate::ids::AgentId;

use super::error::DecisionError;

/// Validated, trimmed human operator identifier (printable ASCII without control characters,
/// interior whitespace, or non-ASCII characters).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct OperatorId(String);

impl OperatorId {
    pub fn new(raw: impl Into<String>) -> Result<Self, DecisionError> {
        let raw = raw.into();
        if raw.bytes().any(|b| b.is_ascii_control() || !b.is_ascii()) {
            return Err(DecisionError::InvalidOperatorId);
        }
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(DecisionError::EmptyField {
                field: "resolved_by",
            });
        }
        if !trimmed.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(DecisionError::InvalidOperatorId);
        }
        Ok(Self(trimmed.to_string()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for OperatorId {
    type Error = DecisionError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl std::fmt::Display for OperatorId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Deserialize)]
#[serde(
    tag = "actor_kind",
    content = "id",
    rename_all = "snake_case",
    deny_unknown_fields
)]
enum RawDecisionActor {
    Operator(OperatorId),
    Agent(AgentId),
}

/// Typed actor resolving a Decision Inbox card.
///
/// Approvals, clarifications, rejections, and unknown-outcome hold reconciliations strictly
/// require a human [`DecisionActor::Operator`]; agents cannot approve or reconcile cards.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "actor_kind",
    content = "id",
    rename_all = "snake_case",
    try_from = "RawDecisionActor"
)]
pub enum DecisionActor {
    Operator(OperatorId),
    Agent(AgentId),
}

impl TryFrom<RawDecisionActor> for DecisionActor {
    type Error = DecisionError;

    fn try_from(raw: RawDecisionActor) -> Result<Self, Self::Error> {
        match raw {
            RawDecisionActor::Operator(id) => Ok(Self::Operator(id)),
            RawDecisionActor::Agent(id) => Ok(Self::Agent(id)),
        }
    }
}

impl DecisionActor {
    pub fn operator(id: impl Into<String>) -> Result<Self, DecisionError> {
        Ok(Self::Operator(OperatorId::new(id)?))
    }

    pub fn agent(id: AgentId) -> Self {
        Self::Agent(id)
    }

    pub(super) fn validate(&self) -> Result<(), DecisionError> {
        match self {
            Self::Operator(_) | Self::Agent(_) => Ok(()),
        }
    }

    pub fn as_str(&self) -> &str {
        match self {
            Self::Operator(id) => id.as_str(),
            Self::Agent(id) => id.as_str(),
        }
    }
}
