//! Chat session scope kinds and lifecycle status types.

use std::fmt;

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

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
