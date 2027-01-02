//! Repository identifiers, operational environment tiers, and target environment types.

use std::fmt;

use dispatch_kernels::domain::policy_scope as kernels;
use serde::{Deserialize, Serialize, Serializer};
use utoipa::ToSchema;

use crate::domain::ActionType;

/// Canonical lowercase `<owner>/<repo>` repository identifier.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, ToSchema)]
#[serde(try_from = "String")]
#[schema(value_type = String, min_length = 3, max_length = 140)]
pub struct RepoIdentifier(String);

impl RepoIdentifier {
    pub(super) fn from_canonical(canonical: String) -> Self {
        Self(canonical)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn owner(&self) -> &str {
        self.0.split_once('/').map_or("", |(owner, _)| owner)
    }

    pub fn repo(&self) -> &str {
        self.0.split_once('/').map_or("", |(_, repo)| repo)
    }
}

impl Serialize for RepoIdentifier {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}

impl fmt::Display for RepoIdentifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Explicit operational tier of a [`TargetEnvironment`], replacing string-prefix heuristics.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, ToSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum EnvironmentTier {
    Development,
    Staging,
    Production,
}

impl EnvironmentTier {
    pub const ALL: [Self; 3] = [Self::Development, Self::Staging, Self::Production];

    pub(crate) const fn to_kernel(self) -> kernels::EnvironmentTier {
        match self {
            Self::Development => kernels::EnvironmentTier::Development,
            Self::Staging => kernels::EnvironmentTier::Staging,
            Self::Production => kernels::EnvironmentTier::Production,
        }
    }

    pub(crate) const fn from_kernel(value: kernels::EnvironmentTier) -> Self {
        match value {
            kernels::EnvironmentTier::Development => Self::Development,
            kernels::EnvironmentTier::Staging => Self::Staging,
            kernels::EnvironmentTier::Production => Self::Production,
        }
    }

    pub const fn as_str(self) -> &'static str {
        self.to_kernel().as_str()
    }

    pub const fn is_production(self) -> bool {
        self.to_kernel().is_production()
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RawTargetEnvironment {
    pub(super) name: String,
    pub(super) tier: EnvironmentTier,
}

/// Canonical lowercase target environment name paired with an explicit [`EnvironmentTier`].
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, ToSchema)]
#[serde(try_from = "RawTargetEnvironment")]
pub struct TargetEnvironment {
    name: String,
    tier: EnvironmentTier,
}

impl TargetEnvironment {
    pub(super) fn from_canonical(name: String, tier: EnvironmentTier) -> Self {
        Self { name, tier }
    }

    pub fn local() -> Self {
        Self {
            name: "local".to_string(),
            tier: EnvironmentTier::Development,
        }
    }

    pub fn development() -> Self {
        Self {
            name: "development".to_string(),
            tier: EnvironmentTier::Development,
        }
    }

    pub fn staging() -> Self {
        Self {
            name: "staging".to_string(),
            tier: EnvironmentTier::Staging,
        }
    }

    pub fn production() -> Self {
        Self {
            name: "production".to_string(),
            tier: EnvironmentTier::Production,
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn as_str(&self) -> &str {
        &self.name
    }

    pub const fn tier(&self) -> EnvironmentTier {
        self.tier
    }

    pub const fn is_production(&self) -> bool {
        self.tier.is_production()
    }

    /// Returns true when `action` is permitted to target this environment's [`EnvironmentTier`].
    ///
    /// - [`ActionType::DeployProduction`] requires [`EnvironmentTier::Production`].
    /// - [`ActionType::DeployStaging`] requires a non-production tier
    ///   ([`EnvironmentTier::Development`] or [`EnvironmentTier::Staging`]).
    /// - Other actions may target any environment tier permitted by the policy scope.
    pub const fn allows_action(&self, action: ActionType) -> bool {
        self.tier.to_kernel().allows_action(action.to_kernel())
    }
}

impl fmt::Display for TargetEnvironment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ({})", self.name, self.tier.as_str())
    }
}
