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
    #[error(
        "target environment must be 1..=64 ASCII alphanumeric, '-', '_', or '.' characters starting and ending with an alphanumeric character"
    )]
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
    #[error("subtask {0} cannot declare itself as its own parent")]
    SelfParentSubtask(TicketId),
    #[error("subtask {ticket_id} expects parent ticket {expected:?}, got {actual:?}")]
    ParentSubtaskMismatch {
        ticket_id: TicketId,
        expected: Option<TicketId>,
        actual: Option<TicketId>,
    },
    #[error(
        "nested subtask {ticket_id} has parent {parent_ticket_id} and must be validated via validate_against_parent()"
    )]
    RequiresParentSubtaskValidation {
        ticket_id: TicketId,
        parent_ticket_id: TicketId,
    },
    #[error("action {0:?} is outside the allowed policy scope")]
    ActionNotAllowed(ActionType),
    #[error("action {0:?} requires an explicit repository target")]
    MissingRepositoryTarget(ActionType),
    #[error("action {0:?} requires an explicit environment target")]
    MissingEnvironmentTarget(ActionType),
    #[error("action {action:?} cannot target environment {environment}")]
    ActionEnvironmentMismatch {
        action: ActionType,
        environment: TargetEnvironment,
    },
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

    /// Returns true when this environment name designates a production tier: any
    /// delimiter-separated `prod` / `production` (or numbered `prod1` / `production2`) segment
    /// not immediately preceded by `non`, `pre`, or `not` (with consecutive delimiters collapsed).
    pub fn is_production_like(&self) -> bool {
        let segments: Vec<&str> = self
            .0
            .split(['-', '_', '.'])
            .filter(|seg| !seg.is_empty())
            .collect();
        segments.iter().enumerate().any(|(i, &seg)| {
            is_prod_segment(seg) && (i == 0 || !matches!(segments[i - 1], "non" | "pre" | "not"))
        })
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

fn is_prod_segment(seg: &str) -> bool {
    if let Some(suffix) = seg.strip_prefix("production") {
        return suffix.is_empty() || suffix.bytes().all(|b| b.is_ascii_digit());
    }
    if let Some(suffix) = seg.strip_prefix("prod") {
        return suffix.is_empty() || suffix.bytes().all(|b| b.is_ascii_digit());
    }
    false
}

/// Policy scope boundary governing allowed repositories, target environments, and action types.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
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
    ///
    /// Fails closed when an action requires a repository or target environment that was omitted,
    /// or when a deploy action targets an incompatible environment (e.g. `DeployStaging` targeting
    /// `production`, or `DeployProduction` targeting a non-production environment).
    pub fn authorizes(&self, check: &ScopeCheck) -> Result<(), PolicyError> {
        if !self.actions.contains(&check.action) {
            return Err(PolicyError::ActionNotAllowed(check.action));
        }

        if check.action.requires_repository() && check.repository.is_none() {
            return Err(PolicyError::MissingRepositoryTarget(check.action));
        }
        if let Some(ref repo) = check.repository
            && !self.repositories.contains(repo)
        {
            return Err(PolicyError::RepositoryNotAllowed(repo.clone()));
        }

        if check.action.requires_environment() && check.environment.is_none() {
            return Err(PolicyError::MissingEnvironmentTarget(check.action));
        }
        if let Some(ref env) = check.environment {
            let env_compatible = match check.action {
                ActionType::DeployProduction => env.is_production_like(),
                ActionType::DeployStaging => !env.is_production_like(),
                _ => true,
            };
            if !env_compatible {
                return Err(PolicyError::ActionEnvironmentMismatch {
                    action: check.action,
                    environment: env.clone(),
                });
            }
            if !self.environments.contains(env) {
                return Err(PolicyError::EnvironmentNotAllowed(env.clone()));
            }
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
#[serde(deny_unknown_fields)]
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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSubtaskScope {
    ticket_id: TicketId,
    goal_id: GoalId,
    project_id: ProjectId,
    ancestor_ticket_ids: Vec<TicketId>,
    scope: PolicyScope,
}

/// Policy scope derived for a ticket/subtask under a [`GoalScope`] or parent [`SubtaskScope`].
///
/// Invariant: decomposing work into subtasks may narrow or preserve scope, never widen it.
/// Nested subtasks retain their full `ancestor_ticket_ids` chain (ordered from immediate parent
/// up to the top-level subtask). When restoring persisted subtasks, callers should use
/// [`Self::validate_restored`] / [`Self::validate_chain`] with the authoritative persisted
/// parent chain rather than trusting `ancestor_ticket_ids` in isolation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawSubtaskScope")]
pub struct SubtaskScope {
    ticket_id: TicketId,
    goal_id: GoalId,
    project_id: ProjectId,
    ancestor_ticket_ids: Vec<TicketId>,
    scope: PolicyScope,
}

impl TryFrom<RawSubtaskScope> for SubtaskScope {
    type Error = PolicyError;

    fn try_from(raw: RawSubtaskScope) -> Result<Self, Self::Error> {
        let mut seen = BTreeSet::new();
        seen.insert(&raw.ticket_id);
        for ancestor in &raw.ancestor_ticket_ids {
            if !seen.insert(ancestor) {
                return Err(PolicyError::SelfParentSubtask(raw.ticket_id));
            }
        }
        Ok(Self {
            ticket_id: raw.ticket_id,
            goal_id: raw.goal_id,
            project_id: raw.project_id,
            ancestor_ticket_ids: raw.ancestor_ticket_ids,
            scope: raw.scope,
        })
    }
}

impl SubtaskScope {
    /// Derives a validated top-level subtask scope that narrows (or matches) `goal.scope()`.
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
            ancestor_ticket_ids: Vec::new(),
            scope: requested,
        })
    }

    /// Derives a nested child subtask scope from this subtask, preventing widening at any depth
    /// and recording the complete ancestor chain (`[self.ticket_id, ..self.ancestor_ticket_ids]`).
    pub fn narrow_child(
        &self,
        child_ticket_id: TicketId,
        requested: PolicyScope,
    ) -> Result<Self, PolicyError> {
        if child_ticket_id == self.ticket_id || self.ancestor_ticket_ids.contains(&child_ticket_id)
        {
            return Err(PolicyError::SelfParentSubtask(child_ticket_id));
        }
        requested.validate_narrowing(&self.scope)?;
        let mut ancestor_ticket_ids = Vec::with_capacity(self.ancestor_ticket_ids.len() + 1);
        ancestor_ticket_ids.push(self.ticket_id.clone());
        ancestor_ticket_ids.extend(self.ancestor_ticket_ids.iter().cloned());
        Ok(Self {
            ticket_id: child_ticket_id,
            goal_id: self.goal_id.clone(),
            project_id: self.project_id.clone(),
            ancestor_ticket_ids,
            scope: requested,
        })
    }

    /// Re-validates a top-level (non-nested) subtask scope against its parent goal scope.
    ///
    /// Nested subtasks with `parent_ticket_id().is_some()` are rejected here so callers cannot
    /// skip immediate-parent narrowing validation; use [`Self::validate_against_parent`],
    /// [`Self::validate_against_parent_and_goal`], or [`Self::validate_chain`].
    pub fn validate_against_goal(&self, goal: &GoalScope) -> Result<(), PolicyError> {
        if let Some(parent_ticket_id) = self.parent_ticket_id() {
            return Err(PolicyError::RequiresParentSubtaskValidation {
                ticket_id: self.ticket_id.clone(),
                parent_ticket_id: parent_ticket_id.clone(),
            });
        }
        self.validate_goal_binding(goal)
    }

    /// Re-validates a nested subtask scope against its immediate parent [`SubtaskScope`].
    pub fn validate_against_parent(&self, parent: &SubtaskScope) -> Result<(), PolicyError> {
        if self.project_id != parent.project_id {
            return Err(PolicyError::ProjectMismatch {
                expected: parent.project_id.clone(),
                actual: self.project_id.clone(),
            });
        }
        if self.goal_id != parent.goal_id {
            return Err(PolicyError::GoalMismatch {
                expected: parent.goal_id.clone(),
                actual: self.goal_id.clone(),
            });
        }
        let mut expected_ancestors = Vec::with_capacity(parent.ancestor_ticket_ids.len() + 1);
        expected_ancestors.push(parent.ticket_id.clone());
        expected_ancestors.extend(parent.ancestor_ticket_ids.iter().cloned());
        if self.ancestor_ticket_ids != expected_ancestors {
            return Err(PolicyError::ParentSubtaskMismatch {
                ticket_id: self.ticket_id.clone(),
                expected: Some(parent.ticket_id.clone()),
                actual: self.parent_ticket_id().cloned(),
            });
        }
        self.scope.validate_narrowing(&parent.scope)
    }

    /// Re-validates a direct child subtask against both its top-level parent subtask and root goal.
    ///
    /// For multi-level nesting (depth >= 2), use [`Self::validate_chain`] so every ancestor edge
    /// up to `goal` is verified.
    pub fn validate_against_parent_and_goal(
        &self,
        parent: &SubtaskScope,
        goal: &GoalScope,
    ) -> Result<(), PolicyError> {
        self.validate_against_parent(parent)?;
        parent.validate_against_goal(goal)?;
        self.validate_goal_binding(goal)
    }

    /// Re-validates a restored subtask against its authoritative persisted ancestor chain
    /// (ordered from immediate parent up to the top-level subtask; pass `&[]` only when the
    /// authoritative ticket hierarchy confirms this ticket is top-level) and root [`GoalScope`].
    ///
    /// Fails closed if a persisted payload tampered with `ancestor_ticket_ids` (including trying
    /// to clear `ancestor_ticket_ids` to `[]` for a nested ticket).
    pub fn validate_restored(
        &self,
        authoritative_ancestors: &[&SubtaskScope],
        goal: &GoalScope,
    ) -> Result<(), PolicyError> {
        self.validate_chain(authoritative_ancestors, goal)
    }

    /// Re-validates a nested subtask across its full ancestor chain (ordered from immediate parent
    /// up to the top-level subtask) and root [`GoalScope`], verifying narrowing on every edge.
    pub fn validate_chain(
        &self,
        ancestors: &[&SubtaskScope],
        goal: &GoalScope,
    ) -> Result<(), PolicyError> {
        if ancestors.is_empty() {
            return self.validate_against_goal(goal);
        }
        let mut current = self;
        for &parent in ancestors {
            current.validate_against_parent(parent)?;
            current = parent;
        }
        current.validate_against_goal(goal)
    }

    fn validate_goal_binding(&self, goal: &GoalScope) -> Result<(), PolicyError> {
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

    pub fn parent_ticket_id(&self) -> Option<&TicketId> {
        self.ancestor_ticket_ids.first()
    }

    /// Returns the full ancestor ticket chain ordered from immediate parent up to the root subtask.
    pub fn ancestor_ticket_ids(&self) -> &[TicketId] {
        &self.ancestor_ticket_ids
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

        // Restored nested subtask must be validated against its immediate parent, not just goal.
        let nested_child = subtask_scope
            .narrow_child(
                TicketId::new("ticket_1b").unwrap(),
                PolicyScope::new(
                    [RepoIdentifier::parse("acme/dispatch").unwrap()],
                    [],
                    [ActionType::ReadRepo],
                ),
            )
            .expect("valid nested child");
        assert_eq!(
            nested_child.parent_ticket_id(),
            Some(&TicketId::new("ticket_1").unwrap())
        );
        assert_eq!(
            nested_child.validate_against_goal(&goal_scope),
            Err(PolicyError::RequiresParentSubtaskValidation {
                ticket_id: TicketId::new("ticket_1b").unwrap(),
                parent_ticket_id: TicketId::new("ticket_1").unwrap(),
            })
        );
        nested_child
            .validate_against_parent_and_goal(&subtask_scope, &goal_scope)
            .expect("parent-aware restore validation passes");

        // Tampered restored child that widens back to PushCode (allowed by goal, denied by parent)
        // is caught by validate_against_parent().
        let tampered_json = r#"{
            "ticket_id": "ticket_1b",
            "goal_id": "goal_1",
            "project_id": "proj_dispatch",
            "ancestor_ticket_ids": ["ticket_1"],
            "scope": {
                "repositories": ["acme/dispatch"],
                "environments": [],
                "actions": ["read_repo", "push_code"]
            }
        }"#;
        let restored: SubtaskScope = serde_json::from_str(tampered_json).unwrap();
        assert_eq!(
            restored.validate_against_parent(&subtask_scope),
            Err(PolicyError::ScopeWidened {
                unauthorized_repositories: BTreeSet::new(),
                unauthorized_environments: BTreeSet::new(),
                unauthorized_actions: BTreeSet::from([ActionType::PushCode]),
            })
        );

        // Omitting `ancestor_ticket_ids` or passing an unknown legacy field fails closed on deserialize.
        let missing_ancestors_json = r#"{
            "ticket_id": "ticket_1b",
            "goal_id": "goal_1",
            "project_id": "proj_dispatch",
            "scope": {
                "repositories": ["acme/dispatch"],
                "environments": [],
                "actions": ["read_repo"]
            }
        }"#;
        assert!(serde_json::from_str::<SubtaskScope>(missing_ancestors_json).is_err());

        // Tampered payload with emptied `ancestor_ticket_ids: []` is caught by `validate_restored`
        // when the caller supplies the authoritative persisted parent chain.
        let emptied_ancestors_json = r#"{
            "ticket_id": "ticket_1b",
            "goal_id": "goal_1",
            "project_id": "proj_dispatch",
            "ancestor_ticket_ids": [],
            "scope": {
                "repositories": ["acme/dispatch"],
                "environments": [],
                "actions": ["read_repo", "push_code"]
            }
        }"#;
        let tampered_top: SubtaskScope = serde_json::from_str(emptied_ancestors_json).unwrap();
        assert_eq!(
            tampered_top.validate_restored(&[&subtask_scope], &goal_scope),
            Err(PolicyError::ParentSubtaskMismatch {
                ticket_id: TicketId::new("ticket_1b").unwrap(),
                expected: Some(TicketId::new("ticket_1").unwrap()),
                actual: None,
            })
        );

        // Multi-level ancestor chain validation verifies every edge up to the root goal.
        let grandchild = nested_child
            .narrow_child(
                TicketId::new("ticket_1c").unwrap(),
                PolicyScope::new(
                    [RepoIdentifier::parse("acme/dispatch").unwrap()],
                    [],
                    [ActionType::ReadRepo],
                ),
            )
            .expect("valid grandchild");
        assert!(matches!(
            grandchild.validate_against_parent_and_goal(&nested_child, &goal_scope),
            Err(PolicyError::RequiresParentSubtaskValidation { .. })
        ));
        assert_eq!(
            grandchild.ancestor_ticket_ids(),
            &[
                TicketId::new("ticket_1b").unwrap(),
                TicketId::new("ticket_1").unwrap(),
            ]
        );
        grandchild
            .validate_chain(&[&nested_child, &subtask_scope], &goal_scope)
            .expect("full ancestor chain validates");

        // Self-parenting subtask is rejected on both narrow_child and deserialization.
        assert_eq!(
            subtask_scope.narrow_child(
                TicketId::new("ticket_1").unwrap(),
                subtask_scope.scope().clone()
            ),
            Err(PolicyError::SelfParentSubtask(
                TicketId::new("ticket_1").unwrap()
            ))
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
            Err(PolicyError::ActionEnvironmentMismatch {
                action: ActionType::DeployStaging,
                environment: TargetEnvironment::production(),
            })
        );

        // Omitting required repository or environment targets fails closed (including RunTests).
        let missing_repo = ScopeCheck {
            action: ActionType::PushCode,
            repository: None,
            environment: None,
        };
        assert_eq!(
            project.scope.authorizes(&missing_repo),
            Err(PolicyError::MissingRepositoryTarget(ActionType::PushCode))
        );
        assert_eq!(
            project.scope.authorizes(&ScopeCheck {
                action: ActionType::RunTests,
                repository: None,
                environment: None,
            }),
            Err(PolicyError::MissingRepositoryTarget(ActionType::RunTests))
        );
        let missing_env = ScopeCheck {
            action: ActionType::DeployStaging,
            repository: Some(RepoIdentifier::parse("acme/dispatch").unwrap()),
            environment: None,
        };
        assert_eq!(
            project.scope.authorizes(&missing_env),
            Err(PolicyError::MissingEnvironmentTarget(
                ActionType::DeployStaging
            ))
        );

        // Production-like detection covers prefixes, suffixes, infixes, numbered tiers, and
        // compound names containing an unnegated prod segment, while excluding explicit
        // non-production names (including repeated delimiters like `non--prod` / `pre-.production`).
        let prod_eu = TargetEnvironment::parse("production-eu").unwrap();
        let prod_short = TargetEnvironment::parse("prod").unwrap();
        let us_east_prod = TargetEnvironment::parse("us-east-prod").unwrap();
        let app_prod = TargetEnvironment::parse("app.prod").unwrap();
        let prod1 = TargetEnvironment::parse("prod1").unwrap();
        let prod_preprod_sync = TargetEnvironment::parse("production-preprod-sync").unwrap();
        let non_prod_prod = TargetEnvironment::parse("non-prod-prod").unwrap();
        let non_prod = TargetEnvironment::parse("non-prod").unwrap();
        let non_double_prod = TargetEnvironment::parse("non--prod").unwrap();
        let pre_dot_production = TargetEnvironment::parse("pre-.production").unwrap();
        let pre_prod = TargetEnvironment::parse("pre-prod").unwrap();
        let wide_deploy = PolicyScope::new(
            [],
            [
                TargetEnvironment::staging(),
                TargetEnvironment::production(),
                prod_eu.clone(),
                prod_short.clone(),
                us_east_prod.clone(),
                app_prod.clone(),
                prod1.clone(),
                prod_preprod_sync.clone(),
                non_prod_prod.clone(),
                non_prod.clone(),
                non_double_prod.clone(),
                pre_dot_production.clone(),
                pre_prod.clone(),
            ],
            [ActionType::DeployStaging, ActionType::DeployProduction],
        );
        for prod_env in [
            TargetEnvironment::production(),
            prod_eu,
            prod_short,
            us_east_prod,
            app_prod,
            prod1,
            prod_preprod_sync,
            non_prod_prod,
        ] {
            assert_eq!(
                wide_deploy.authorizes(&ScopeCheck {
                    action: ActionType::DeployStaging,
                    repository: None,
                    environment: Some(prod_env.clone()),
                }),
                Err(PolicyError::ActionEnvironmentMismatch {
                    action: ActionType::DeployStaging,
                    environment: prod_env.clone(),
                })
            );
            wide_deploy
                .authorizes(&ScopeCheck {
                    action: ActionType::DeployProduction,
                    repository: None,
                    environment: Some(prod_env),
                })
                .expect("DeployProduction allowed for production-like environment");
        }
        for non_prod_env in [
            TargetEnvironment::staging(),
            non_prod,
            non_double_prod,
            pre_dot_production,
            pre_prod,
        ] {
            wide_deploy
                .authorizes(&ScopeCheck {
                    action: ActionType::DeployStaging,
                    repository: None,
                    environment: Some(non_prod_env.clone()),
                })
                .expect("DeployStaging allowed for non-production environment");
            assert_eq!(
                wide_deploy.authorizes(&ScopeCheck {
                    action: ActionType::DeployProduction,
                    repository: None,
                    environment: Some(non_prod_env.clone()),
                }),
                Err(PolicyError::ActionEnvironmentMismatch {
                    action: ActionType::DeployProduction,
                    environment: non_prod_env,
                })
            );
        }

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

        // PolicyScope and GoalScope reject unknown fields on deserialization.
        assert!(serde_json::from_str::<PolicyScope>(r#"{"actions":[],"extra":true}"#).is_err());
        assert!(
            serde_json::from_str::<GoalScope>(
                r#"{"goal_id":"g1","project_id":"p1","scope":{},"extra":1}"#
            )
            .is_err()
        );
    }
}
