//! Validated parsing and deserialization for repository and target environment identifiers.

use std::str::FromStr;

use super::error::PolicyError;
use super::targets::{EnvironmentTier, RawTargetEnvironment, RepoIdentifier, TargetEnvironment};

impl RepoIdentifier {
    pub fn parse(raw: impl AsRef<str>) -> Result<Self, PolicyError> {
        let s = raw.as_ref();
        let Some((owner, repo)) = s.split_once('/') else {
            return Err(PolicyError::InvalidRepository);
        };
        if repo.contains('/') {
            return Err(PolicyError::InvalidRepository);
        }
        let valid_owner = !owner.is_empty()
            && owner.len() <= 39
            && !owner.starts_with('-')
            && !owner.ends_with('-')
            && owner
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-');
        let valid_repo = !repo.is_empty()
            && repo.len() <= 100
            && repo != "."
            && repo != ".."
            && repo
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));

        if !valid_owner || !valid_repo {
            return Err(PolicyError::InvalidRepository);
        }

        Ok(Self::from_canonical(format!(
            "{}/{}",
            owner.to_ascii_lowercase(),
            repo.to_ascii_lowercase()
        )))
    }
}

impl TryFrom<String> for RepoIdentifier {
    type Error = PolicyError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(value)
    }
}

impl FromStr for RepoIdentifier {
    type Err = PolicyError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl TryFrom<RawTargetEnvironment> for TargetEnvironment {
    type Error = PolicyError;

    fn try_from(raw: RawTargetEnvironment) -> Result<Self, Self::Error> {
        Self::new(raw.name, raw.tier)
    }
}

impl TargetEnvironment {
    /// Constructs a validated target environment with an explicit [`EnvironmentTier`].
    pub fn new(raw: impl AsRef<str>, tier: EnvironmentTier) -> Result<Self, PolicyError> {
        let lower = raw.as_ref().to_ascii_lowercase();
        let bytes = lower.as_bytes();
        let valid = !bytes.is_empty()
            && bytes.len() <= 64
            && bytes[0].is_ascii_alphanumeric()
            && bytes[bytes.len() - 1].is_ascii_alphanumeric()
            && bytes.iter().all(|b| {
                b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_' | b'.')
            });
        if !valid {
            return Err(PolicyError::InvalidEnvironment);
        }
        Ok(Self::from_canonical(lower, tier))
    }
}
