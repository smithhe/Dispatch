//! Persistent agent lifecycle status and delegation-kernel conversions.

use dispatch_kernels::domain::org_delegation as kernels;
use serde::{Deserialize, Serialize};

/// Lifecycle status of a persistent agent in the roster.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentStatus {
    #[default]
    Active,
    Paused,
    Disabled,
}

impl AgentStatus {
    pub(crate) const fn to_kernel(self) -> kernels::AgentStatus {
        match self {
            Self::Active => kernels::AgentStatus::Active,
            Self::Paused => kernels::AgentStatus::Paused,
            Self::Disabled => kernels::AgentStatus::Disabled,
        }
    }

    pub(crate) const fn from_kernel(value: kernels::AgentStatus) -> Self {
        match value {
            kernels::AgentStatus::Active => Self::Active,
            kernels::AgentStatus::Paused => Self::Paused,
            kernels::AgentStatus::Disabled => Self::Disabled,
        }
    }
}
