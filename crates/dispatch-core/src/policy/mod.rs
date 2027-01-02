//! Policy scopes, repository and environment targets, narrowing rules, and authorization checks.

mod authorization;
mod error;
mod narrowing;
mod parsing;
mod product;
mod project;
mod scope;
mod subtask;
mod targets;

pub use self::authorization::ScopeCheck;
pub use self::error::PolicyError;
pub use self::product::ProductPolicy;
pub use self::project::ProjectScope;
pub use self::scope::PolicyScope;
pub use self::subtask::SubtaskScope;
pub use self::targets::{EnvironmentTier, RepoIdentifier, TargetEnvironment};

#[cfg(test)]
mod tests;
