use std::collections::BTreeSet;
use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize, Serializer};
use thiserror::Error;

use crate::domain::ActionType;
use crate::guardrails::{ExecutionGuardrails, GoalGuardrails};
use crate::ids::{GoalId, ProjectId, TicketId};

/// Errors returned by repository, environment, and policy scope boundary validation.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum PolicyError {
    #[error(
        "repository identifier must be formatted as `<owner>/<repo>` with valid ASCII segments"
    )]
    InvalidRepository,
    #[error("target environment must be 1..=64 lowercase ASCII identifier characters")]
    InvalidEnvironment,
    #[error(
        "scope widening rejected (repos: {unauthorized_repositories:?}, envs: {unauthorized_environments:?}, actions: {unauthorized_actions:?})"
    )]
    ScopeWidened {
        unauthorized_repositories: BTreeSet<RepoIdentifier>,
        unauthorized_environments: BTreeSet<TargetEnvironment>,
        unauthorized_actions: BTreeSet<ActionType>,
    },
    #[error("scope belongs to project {actual}, expected {expected}")]
    ProjectMismatch {
        expected: ProjectId,
        actual: ProjectId,
    },
    #[error("subtask scope belongs to goal {actual}, expected {expected}")]
    GoalMismatch { expected: GoalId, actual: GoalId },
    #[error("action {0:?} is outside the allowed policy scope")]
    ActionNotAllowed(ActionType),
    #[error("repository {0} is outside the allowed policy scope")]
    RepositoryNotAllowed(RepoIdentifier),
    #[error("target environment {0} is outside the allowed policy scope")]
    EnvironmentNotAllowed(TargetEnvironment),
}

/// Canonical lowercase `<owner>/<repo>` repository identifier.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize)]
#[serde(try_from = "String")]
pub struct RepoIdentifier(String);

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

        Ok(Self(format!(
            "{}/{}",
            owner.to_ascii_lowercase(),
            repo.to_ascii_lowercase()
        )))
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

impl fmt::Display for RepoIdentifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Canonical lowercase target environment name (e.g. `local`, `development`, `staging`, `production`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize)]
#[serde(try_from = "String")]
pub struct TargetEnvironment(String);

impl TargetEnvironment {
    pub fn parse(raw: impl AsRef<str>) -> Result<Self, PolicyError> {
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
        Ok(Self(lower))
    }

    pub fn local() -> Self {
        Self("local".to_string())
    }

    pub fn development() -> Self {
        Self("development".to_string())
    }

    pub fn staging() -> Self {
        Self("staging".to_string())
    }

    pub fn production() -> Self {
        Self("production".to_string())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Serialize for TargetEnvironment {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}

impl TryFrom<String> for TargetEnvironment {
    type Error = PolicyError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(value)
    }
}

impl FromStr for TargetEnvironment {
    type Err = PolicyError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl fmt::Display for TargetEnvironment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Policy scope boundary governing allowed repositories, target environments, and action types.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PolicyScope {
    #[serde(default)]
    repositories: BTreeSet<RepoIdentifier>,
    #[serde(default)]
    environments: BTreeSet<TargetEnvironment>,
    #[serde(default)]
    actions: BTreeSet<ActionType>,
}

/// Concrete operation checked against a [`PolicyScope`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopeCheck {
    pub action: ActionType,
    pub repository: Option<RepoIdentifier>,
    pub environment: Option<TargetEnvironment>,
}

impl PolicyScope {
    pub fn new(
        repositories: impl IntoIterator<Item = RepoIdentifier>,
        environments: impl IntoIterator<Item = TargetEnvironment>,
        actions: impl IntoIterator<Item = ActionType>,
    ) -> Self {
        Self {
            repositories: repositories.into_iter().collect(),
            environments: environments.into_iter().collect(),
            actions: actions.into_iter().collect(),
        }
    }

    pub fn repositories(&self) -> &BTreeSet<RepoIdentifier> {
        &self.repositories
    }

    pub fn environments(&self) -> &BTreeSet<TargetEnvironment> {
        &self.environments
    }

    pub fn actions(&self) -> &BTreeSet<ActionType> {
        &self.actions
    }

    /// Returns true when every repository, environment, and action in `self` is permitted by `parent`.
    pub fn is_subset_of(&self, parent: &Self) -> bool {
        self.repositories.is_subset(&parent.repositories)
            && self.environments.is_subset(&parent.environments)
            && self.actions.is_subset(&parent.actions)
    }

    /// Validates that `self` narrows (or equals) `parent` across all three scope dimensions.
    ///
    /// Fails closed with exact unauthorized entries if any dimension widens beyond `parent`.
    pub fn validate_narrowing(&self, parent: &Self) -> Result<(), PolicyError> {
        let unauthorized_repositories: BTreeSet<_> = self
            .repositories
            .difference(&parent.repositories)
            .cloned()
            .collect();
        let unauthorized_environments: BTreeSet<_> = self
            .environments
            .difference(&parent.environments)
            .cloned()
            .collect();
        let unauthorized_actions: BTreeSet<_> =
            self.actions.difference(&parent.actions).copied().collect();

        if !unauthorized_repositories.is_empty()
            || !unauthorized_environments.is_empty()
            || !unauthorized_actions.is_empty()
        {
            return Err(PolicyError::ScopeWidened {
                unauthorized_repositories,
                unauthorized_environments,
                unauthorized_actions,
            });
        }
        Ok(())
    }

    /// Returns the intersection of two policy scopes (the tightest shared boundary).
    pub fn intersect(&self, other: &Self) -> Self {
        Self {
            repositories: self
                .repositories
                .intersection(&other.repositories)
                .cloned()
                .collect(),
            environments: self
                .environments
                .intersection(&other.environments)
                .cloned()
                .collect(),
            actions: self.actions.intersection(&other.actions).copied().collect(),
        }
    }

    /// Verifies that a concrete action/repo/environment request lies inside this scope.
    pub fn authorizes(&self, check: &ScopeCheck) -> Result<(), PolicyError> {
        if !self.actions.contains(&check.action) {
            return Err(PolicyError::ActionNotAllowed(check.action));
        }
        if let Some(ref repo) = check.repository
            && !self.repositories.contains(repo)
        {
            return Err(PolicyError::RepositoryNotAllowed(repo.clone()));
        }
        if let Some(ref env) = check.environment
            && !self.environments.contains(env)
        {
            return Err(PolicyError::EnvironmentNotAllowed(env.clone()));
        }
        Ok(())
    }
}

/// Top-level policy ceiling configured for a project.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectPolicy {
    pub project_id: ProjectId,
    pub scope: PolicyScope,
    #[serde(default)]
    pub execution_guardrails: ExecutionGuardrails,
    #[serde(default)]
    pub goal_guardrails: GoalGuardrails,
}

impl ProjectPolicy {
    pub fn new(project_id: ProjectId, scope: PolicyScope) -> Self {
        Self {
            project_id,
            scope,
            execution_guardrails: ExecutionGuardrails::default(),
            goal_guardrails: GoalGuardrails::default(),
        }
    }
}

/// Policy scope derived for a goal under a [`ProjectPolicy`].
///
/// Invariant: a goal's scope must always be a subset of (or equal to) its parent project's scope.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GoalScope {
    goal_id: GoalId,
    project_id: ProjectId,
    scope: PolicyScope,
}

impl GoalScope {
    /// Derives a validated goal scope that narrows (or matches) `project.scope`.
    pub fn derive(
        goal_id: GoalId,
        project: &ProjectPolicy,
        requested: PolicyScope,
    ) -> Result<Self, PolicyError> {
        requested.validate_narrowing(&project.scope)?;
        Ok(Self {
            goal_id,
            project_id: project.project_id.clone(),
            scope: requested,
        })
    }

    /// Re-validates this goal scope against a project policy (e.g. after deserialization or policy edits).
    pub fn validate_against_project(&self, project: &ProjectPolicy) -> Result<(), PolicyError> {
        if self.project_id != project.project_id {
            return Err(PolicyError::ProjectMismatch {
                expected: project.project_id.clone(),
                actual: self.project_id.clone(),
            });
        }
        self.scope.validate_narrowing(&project.scope)
    }

    pub fn goal_id(&self) -> &GoalId {
        &self.goal_id
    }

    pub fn project_id(&self) -> &ProjectId {
        &self.project_id
    }

    pub fn scope(&self) -> &PolicyScope {
        &self.scope
    }
}

/// Policy scope derived for a ticket/subtask under a [`GoalScope`] or parent [`SubtaskScope`].
///
/// Invariant: decomposing work into subtasks may narrow or preserve scope, never widen it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubtaskScope {
    ticket_id: TicketId,
    goal_id: GoalId,
    project_id: ProjectId,
    scope: PolicyScope,
}

impl SubtaskScope {
    /// Derives a validated subtask scope that narrows (or matches) `goal.scope()`.
    pub fn derive(
        ticket_id: TicketId,
        goal: &GoalScope,
        requested: PolicyScope,
    ) -> Result<Self, PolicyError> {
        requested.validate_narrowing(&goal.scope)?;
        Ok(Self {
            ticket_id,
            goal_id: goal.goal_id.clone(),
            project_id: goal.project_id.clone(),
            scope: requested,
        })
    }

    /// Derives a nested child subtask scope from this subtask, preventing widening at any depth.
    pub fn narrow_child(
        &self,
        child_ticket_id: TicketId,
        requested: PolicyScope,
    ) -> Result<Self, PolicyError> {
        requested.validate_narrowing(&self.scope)?;
        Ok(Self {
            ticket_id: child_ticket_id,
            goal_id: self.goal_id.clone(),
            project_id: self.project_id.clone(),
            scope: requested,
        })
    }

    /// Re-validates this subtask scope against its parent goal scope.
    pub fn validate_against_goal(&self, goal: &GoalScope) -> Result<(), PolicyError> {
        if self.project_id != goal.project_id {
            return Err(PolicyError::ProjectMismatch {
                expected: goal.project_id.clone(),
                actual: self.project_id.clone(),
            });
        }
        if self.goal_id != goal.goal_id {
            return Err(PolicyError::GoalMismatch {
                expected: goal.goal_id.clone(),
                actual: self.goal_id.clone(),
            });
        }
        self.scope.validate_narrowing(&goal.scope)
    }

    pub fn ticket_id(&self) -> &TicketId {
        &self.ticket_id
    }

    pub fn goal_id(&self) -> &GoalId {
        &self.goal_id
    }

    pub fn project_id(&self) -> &ProjectId {
        &self.project_id
    }

    pub fn scope(&self) -> &PolicyScope {
        &self.scope
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_project_policy() -> ProjectPolicy {
        let scope = PolicyScope::new(
            [
                RepoIdentifier::parse("Acme/Dispatch").unwrap(),
                RepoIdentifier::parse("acme/docs").unwrap(),
            ],
            [
                TargetEnvironment::development(),
                TargetEnvironment::staging(),
            ],
            [
                ActionType::ReadRepo,
                ActionType::CreateBranch,
                ActionType::PushCode,
                ActionType::OpenPullRequest,
                ActionType::RunTests,
                ActionType::DeployStaging,
            ],
        );
        ProjectPolicy::new(ProjectId::new("proj_dispatch").unwrap(), scope)
    }

    #[test]
    fn repo_and_environment_identifiers_normalize_and_reject_invalid() {
        let repo = RepoIdentifier::parse("ExampleOrg/My-Repo.rs").unwrap();
        assert_eq!(repo.as_str(), "exampleorg/my-repo.rs");
        assert_eq!(repo.owner(), "exampleorg");
        assert_eq!(repo.repo(), "my-repo.rs");

        for bad in [
            "noslash",
            "a/b/c",
            "-bad/repo",
            "owner/..",
            "owner/.",
            "owner/bad repo",
        ] {
            assert_eq!(
                RepoIdentifier::parse(bad),
                Err(PolicyError::InvalidRepository)
            );
        }

        let env = TargetEnvironment::parse("Staging-US-1").unwrap();
        assert_eq!(env.as_str(), "staging-us-1");
        for bad in ["", "-bad", "bad-", "has space", "a/b"] {
            assert_eq!(
                TargetEnvironment::parse(bad),
                Err(PolicyError::InvalidEnvironment)
            );
        }
    }

    #[test]
    fn goal_and_subtask_decomposition_allows_narrowing_and_rejects_widening() {
        let project = sample_project_policy();

        // Goal narrows project scope to one repo, staging only, and PR actions.
        let goal_scope = GoalScope::derive(
            GoalId::new("goal_1").unwrap(),
            &project,
            PolicyScope::new(
                [RepoIdentifier::parse("acme/dispatch").unwrap()],
                [TargetEnvironment::staging()],
                [
                    ActionType::ReadRepo,
                    ActionType::CreateBranch,
                    ActionType::PushCode,
                    ActionType::RunTests,
                ],
            ),
        )
        .expect("narrowed goal scope valid");

        // Subtask narrows further to read + tests only.
        let subtask_scope = SubtaskScope::derive(
            TicketId::new("ticket_1").unwrap(),
            &goal_scope,
            PolicyScope::new(
                [RepoIdentifier::parse("acme/dispatch").unwrap()],
                [],
                [ActionType::ReadRepo, ActionType::RunTests],
            ),
        )
        .expect("narrowed subtask scope valid");

        // Nested child subtask cannot widen back to PushCode (even though goal allowed PushCode!).
        let err = subtask_scope
            .narrow_child(
                TicketId::new("ticket_1a").unwrap(),
                PolicyScope::new(
                    [RepoIdentifier::parse("acme/dispatch").unwrap()],
                    [],
                    [ActionType::ReadRepo, ActionType::PushCode],
                ),
            )
            .expect_err("child cannot widen beyond parent subtask");
        assert_eq!(
            err,
            PolicyError::ScopeWidened {
                unauthorized_repositories: BTreeSet::new(),
                unauthorized_environments: BTreeSet::new(),
                unauthorized_actions: BTreeSet::from([ActionType::PushCode]),
            }
        );

        // Goal cannot widen into production, another repo, or ModifyInfrastructure.
        let bad_repo = RepoIdentifier::parse("acme/secrets").unwrap();
        let err = GoalScope::derive(
            GoalId::new("goal_2").unwrap(),
            &project,
            PolicyScope::new(
                [bad_repo.clone()],
                [TargetEnvironment::production()],
                [ActionType::ModifyInfrastructure],
            ),
        )
        .expect_err("widening across all dimensions must fail");
        assert_eq!(
            err,
            PolicyError::ScopeWidened {
                unauthorized_repositories: BTreeSet::from([bad_repo]),
                unauthorized_environments: BTreeSet::from([TargetEnvironment::production()]),
                unauthorized_actions: BTreeSet::from([ActionType::ModifyInfrastructure]),
            }
        );
    }

    #[test]
    fn scope_authorizes_and_intersects_cleanly() {
        let project = sample_project_policy();
        let allowed_check = ScopeCheck {
            action: ActionType::DeployStaging,
            repository: Some(RepoIdentifier::parse("acme/dispatch").unwrap()),
            environment: Some(TargetEnvironment::staging()),
        };
        project.scope.authorizes(&allowed_check).expect("allowed");

        let denied_env = ScopeCheck {
            action: ActionType::DeployStaging,
            repository: Some(RepoIdentifier::parse("acme/dispatch").unwrap()),
            environment: Some(TargetEnvironment::production()),
        };
        assert_eq!(
            project.scope.authorizes(&denied_env),
            Err(PolicyError::EnvironmentNotAllowed(
                TargetEnvironment::production()
            ))
        );

        let other = PolicyScope::new(
            [RepoIdentifier::parse("acme/dispatch").unwrap()],
            [
                TargetEnvironment::staging(),
                TargetEnvironment::production(),
            ],
            [ActionType::ReadRepo, ActionType::ModifyInfrastructure],
        );
        let intersection = project.scope.intersect(&other);
        assert!(intersection.is_subset_of(&project.scope));
        assert!(intersection.is_subset_of(&other));
        assert_eq!(
            intersection.actions(),
            &BTreeSet::from([ActionType::ReadRepo])
        );
    }
}
