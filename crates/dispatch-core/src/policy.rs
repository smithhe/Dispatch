use std::collections::BTreeSet;
use std::fmt;
use std::str::FromStr;

use dispatch_kernels::domain::policy_scope as kernels;
use serde::{Deserialize, Serialize, Serializer};
use thiserror::Error;
use utoipa::ToSchema;

use crate::domain::ActionType;
use crate::guardrails::{ExecutionGuardrails, ProjectGuardrails};
use crate::ids::{OrgId, ProductId, ProjectId, TicketId};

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
        "policy scope contains conflicting environment tiers for `{name}`: {first:?} vs {second:?}"
    )]
    ConflictingEnvironmentTier {
        name: String,
        first: EnvironmentTier,
        second: EnvironmentTier,
    },
    #[error(
        "scope widening rejected (repos: {unauthorized_repositories:?}, envs: {unauthorized_environments:?}, actions: {unauthorized_actions:?})"
    )]
    ScopeWidened {
        unauthorized_repositories: BTreeSet<RepoIdentifier>,
        unauthorized_environments: BTreeSet<TargetEnvironment>,
        unauthorized_actions: BTreeSet<ActionType>,
    },
    #[error("scope belongs to organization {actual}, expected {expected}")]
    OrgMismatch { expected: OrgId, actual: OrgId },
    #[error("scope belongs to product {actual}, expected {expected}")]
    ProductMismatch {
        expected: ProductId,
        actual: ProductId,
    },
    #[error("subtask scope belongs to project {actual}, expected {expected}")]
    ProjectMismatch {
        expected: ProjectId,
        actual: ProjectId,
    },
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
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, ToSchema)]
#[serde(try_from = "String")]
#[schema(value_type = String, min_length = 3, max_length = 140)]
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
struct RawTargetEnvironment {
    name: String,
    tier: EnvironmentTier,
}

/// Canonical lowercase target environment name paired with an explicit [`EnvironmentTier`].
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, ToSchema)]
#[serde(try_from = "RawTargetEnvironment")]
pub struct TargetEnvironment {
    name: String,
    tier: EnvironmentTier,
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
        Ok(Self { name: lower, tier })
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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawPolicyScope {
    #[serde(default)]
    repositories: BTreeSet<RepoIdentifier>,
    #[serde(default)]
    environments: BTreeSet<TargetEnvironment>,
    #[serde(default)]
    actions: BTreeSet<ActionType>,
}

/// Policy scope boundary governing allowed repositories, target environments, and action types.
///
/// Invariant: every environment `name` inside `environments` maps to a single [`EnvironmentTier`]
/// (conflicting tiers for the same environment name are rejected at construction and
/// deserialization).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(try_from = "RawPolicyScope")]
pub struct PolicyScope {
    repositories: BTreeSet<RepoIdentifier>,
    environments: BTreeSet<TargetEnvironment>,
    actions: BTreeSet<ActionType>,
}

impl TryFrom<RawPolicyScope> for PolicyScope {
    type Error = PolicyError;

    fn try_from(raw: RawPolicyScope) -> Result<Self, Self::Error> {
        Self::new(raw.repositories, raw.environments, raw.actions)
    }
}

fn validate_unique_environment_names(
    environments: &BTreeSet<TargetEnvironment>,
) -> Result<(), PolicyError> {
    let bindings: Vec<kernels::EnvBinding<&str>> = environments
        .iter()
        .map(|env| kernels::EnvBinding {
            key: env.name(),
            tier: env.tier().to_kernel(),
        })
        .collect();
    if let Err((first_idx, second_idx)) = kernels::check_unique_env_tiers(&bindings) {
        return Err(PolicyError::ConflictingEnvironmentTier {
            name: bindings[first_idx].key.to_string(),
            first: EnvironmentTier::from_kernel(bindings[first_idx].tier),
            second: EnvironmentTier::from_kernel(bindings[second_idx].tier),
        });
    }
    Ok(())
}

fn actions_to_mask(actions: &BTreeSet<ActionType>) -> u16 {
    let mut mask = 0u16;
    for &action in actions {
        mask |= action.to_kernel().bit();
    }
    mask
}

fn actions_from_mask(mask: u16) -> BTreeSet<ActionType> {
    ActionType::ALL
        .iter()
        .copied()
        .filter(|action| (mask & action.to_kernel().bit()) != 0)
        .collect()
}

fn build_scope_widened_error(
    child: &PolicyScope,
    parent_repos: &[&RepoIdentifier],
    parent_envs: &[kernels::EnvBinding<&str>],
    unauthorized_actions_mask: u16,
) -> PolicyError {
    let unauthorized_repositories: BTreeSet<RepoIdentifier> = child
        .repositories
        .iter()
        .filter(|repo| !kernels::slice_contains(parent_repos, repo))
        .cloned()
        .collect();
    let unauthorized_environments: BTreeSet<TargetEnvironment> = child
        .environments
        .iter()
        .filter(|env| {
            !kernels::env_binding_allowed(
                &kernels::EnvBinding {
                    key: env.name(),
                    tier: env.tier().to_kernel(),
                },
                parent_envs,
            )
        })
        .cloned()
        .collect();
    let unauthorized_actions = actions_from_mask(unauthorized_actions_mask);
    PolicyError::ScopeWidened {
        unauthorized_repositories,
        unauthorized_environments,
        unauthorized_actions,
    }
}

fn validate_org_and_scope_narrowing(
    child_org: &OrgId,
    parent_org: &OrgId,
    child_scope: &PolicyScope,
    parent_scope: &PolicyScope,
) -> Result<(), PolicyError> {
    let child_repos: Vec<&RepoIdentifier> = child_scope.repositories.iter().collect();
    let parent_repos: Vec<&RepoIdentifier> = parent_scope.repositories.iter().collect();
    let child_envs: Vec<kernels::EnvBinding<&str>> = child_scope
        .environments
        .iter()
        .map(|env| kernels::EnvBinding {
            key: env.name(),
            tier: env.tier().to_kernel(),
        })
        .collect();
    let parent_envs: Vec<kernels::EnvBinding<&str>> = parent_scope
        .environments
        .iter()
        .map(|env| kernels::EnvBinding {
            key: env.name(),
            tier: env.tier().to_kernel(),
        })
        .collect();

    match kernels::check_scope_narrowing(
        child_org,
        parent_org,
        &child_repos,
        &parent_repos,
        &child_envs,
        &parent_envs,
        actions_to_mask(&child_scope.actions),
        actions_to_mask(&parent_scope.actions),
    ) {
        Ok(()) => Ok(()),
        Err(kernels::ScopeNarrowingError::OrgMismatch) => Err(PolicyError::OrgMismatch {
            expected: parent_org.clone(),
            actual: child_org.clone(),
        }),
        Err(kernels::ScopeNarrowingError::ScopeWidened {
            unauthorized_actions_mask,
            ..
        }) => Err(build_scope_widened_error(
            child_scope,
            &parent_repos,
            &parent_envs,
            unauthorized_actions_mask,
        )),
    }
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
    ) -> Result<Self, PolicyError> {
        let environments: BTreeSet<TargetEnvironment> = environments.into_iter().collect();
        validate_unique_environment_names(&environments)?;
        Ok(Self {
            repositories: repositories.into_iter().collect(),
            environments,
            actions: actions.into_iter().collect(),
        })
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
        let child_repos: Vec<&RepoIdentifier> = self.repositories.iter().collect();
        let parent_repos: Vec<&RepoIdentifier> = parent.repositories.iter().collect();
        let child_envs: Vec<kernels::EnvBinding<&str>> = self
            .environments
            .iter()
            .map(|env| kernels::EnvBinding {
                key: env.name(),
                tier: env.tier().to_kernel(),
            })
            .collect();
        let parent_envs: Vec<kernels::EnvBinding<&str>> = parent
            .environments
            .iter()
            .map(|env| kernels::EnvBinding {
                key: env.name(),
                tier: env.tier().to_kernel(),
            })
            .collect();

        kernels::check_policy_scope_narrowing(
            &child_repos,
            &parent_repos,
            &child_envs,
            &parent_envs,
            actions_to_mask(&self.actions),
            actions_to_mask(&parent.actions),
        )
        .is_ok()
    }

    /// Validates that `self` narrows (or equals) `parent` across all three scope dimensions.
    ///
    /// Fails closed with exact unauthorized entries if any dimension widens beyond `parent`.
    pub fn validate_narrowing(&self, parent: &Self) -> Result<(), PolicyError> {
        let child_repos: Vec<&RepoIdentifier> = self.repositories.iter().collect();
        let parent_repos: Vec<&RepoIdentifier> = parent.repositories.iter().collect();
        let child_envs: Vec<kernels::EnvBinding<&str>> = self
            .environments
            .iter()
            .map(|env| kernels::EnvBinding {
                key: env.name(),
                tier: env.tier().to_kernel(),
            })
            .collect();
        let parent_envs: Vec<kernels::EnvBinding<&str>> = parent
            .environments
            .iter()
            .map(|env| kernels::EnvBinding {
                key: env.name(),
                tier: env.tier().to_kernel(),
            })
            .collect();

        match kernels::check_policy_scope_narrowing(
            &child_repos,
            &parent_repos,
            &child_envs,
            &parent_envs,
            actions_to_mask(&self.actions),
            actions_to_mask(&parent.actions),
        ) {
            Ok(()) => Ok(()),
            Err(kernels::ScopeNarrowingError::ScopeWidened {
                unauthorized_actions_mask,
                ..
            }) => Err(build_scope_widened_error(
                self,
                &parent_repos,
                &parent_envs,
                unauthorized_actions_mask,
            )),
            Err(kernels::ScopeNarrowingError::OrgMismatch) => {
                unreachable!("policy-only narrowing check never returns OrgMismatch")
            }
        }
    }

    /// Returns the intersection of two policy scopes (the tightest shared boundary).
    pub fn intersect(&self, other: &Self) -> Self {
        let other_repos: Vec<&RepoIdentifier> = other.repositories.iter().collect();
        let other_envs: Vec<kernels::EnvBinding<&str>> = other
            .environments
            .iter()
            .map(|env| kernels::EnvBinding {
                key: env.name(),
                tier: env.tier().to_kernel(),
            })
            .collect();
        let shared_actions = kernels::intersect_action_masks(
            actions_to_mask(&self.actions),
            actions_to_mask(&other.actions),
        );
        Self {
            repositories: self
                .repositories
                .iter()
                .filter(|repo| kernels::slice_contains(&other_repos, repo))
                .cloned()
                .collect(),
            environments: self
                .environments
                .iter()
                .filter(|env| {
                    kernels::env_binding_allowed(
                        &kernels::EnvBinding {
                            key: env.name(),
                            tier: env.tier().to_kernel(),
                        },
                        &other_envs,
                    )
                })
                .cloned()
                .collect(),
            actions: actions_from_mask(shared_actions),
        }
    }

    /// Verifies that a concrete action/repo/environment request lies inside this scope.
    ///
    /// Fails closed when an action requires a repository or target environment that was omitted,
    /// or when a deploy action targets an incompatible environment (e.g. `DeployStaging` targeting
    /// `production`, or `DeployProduction` targeting a non-production environment).
    pub fn authorizes(&self, check: &ScopeCheck) -> Result<(), PolicyError> {
        let ctx = kernels::ScopeAuthorizationContext {
            action: check.action.to_kernel(),
            action_in_scope: self.actions.contains(&check.action),
            has_repository: check.repository.is_some(),
            repository_in_scope: check
                .repository
                .as_ref()
                .is_some_and(|repo| self.repositories.contains(repo)),
            environment_tier: check.environment.as_ref().map(|env| env.tier().to_kernel()),
            environment_in_scope: check
                .environment
                .as_ref()
                .is_some_and(|env| self.environments.contains(env)),
        };

        match kernels::check_scope_authorization(ctx) {
            Ok(()) => Ok(()),
            Err(kernels::ScopeAuthorizationError::ActionNotAllowed) => {
                Err(PolicyError::ActionNotAllowed(check.action))
            }
            Err(kernels::ScopeAuthorizationError::MissingRepositoryTarget) => {
                Err(PolicyError::MissingRepositoryTarget(check.action))
            }
            Err(kernels::ScopeAuthorizationError::RepositoryNotAllowed) => {
                Err(PolicyError::RepositoryNotAllowed(
                    check
                        .repository
                        .clone()
                        .expect("RepositoryNotAllowed implies repository is Some"),
                ))
            }
            Err(kernels::ScopeAuthorizationError::MissingEnvironmentTarget) => {
                Err(PolicyError::MissingEnvironmentTarget(check.action))
            }
            Err(kernels::ScopeAuthorizationError::ActionEnvironmentMismatch) => {
                Err(PolicyError::ActionEnvironmentMismatch {
                    action: check.action,
                    environment: check
                        .environment
                        .clone()
                        .expect("ActionEnvironmentMismatch implies environment is Some"),
                })
            }
            Err(kernels::ScopeAuthorizationError::EnvironmentNotAllowed) => {
                Err(PolicyError::EnvironmentNotAllowed(
                    check
                        .environment
                        .clone()
                        .expect("EnvironmentNotAllowed implies environment is Some"),
                ))
            }
        }
    }
}

/// Top-level policy ceiling configured for a product within an organization.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ProductPolicy {
    pub org_id: OrgId,
    pub product_id: ProductId,
    pub scope: PolicyScope,
    #[serde(default)]
    pub execution_guardrails: ExecutionGuardrails,
    #[serde(default)]
    pub project_guardrails: ProjectGuardrails,
}

impl ProductPolicy {
    pub fn new(org_id: OrgId, product_id: ProductId, scope: PolicyScope) -> Self {
        Self {
            org_id,
            product_id,
            scope,
            execution_guardrails: ExecutionGuardrails::default(),
            project_guardrails: ProjectGuardrails::default(),
        }
    }
}

/// Policy scope derived for a project under a [`ProductPolicy`].
///
/// Invariant: a project's scope must always belong to the same organization and product and be a
/// subset of (or equal to) its parent product's scope.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ProjectScope {
    org_id: OrgId,
    project_id: ProjectId,
    product_id: ProductId,
    scope: PolicyScope,
}

impl ProjectScope {
    /// Derives a validated project scope that narrows (or matches) `product.scope`.
    pub fn derive(
        project_id: ProjectId,
        product: &ProductPolicy,
        requested: PolicyScope,
    ) -> Result<Self, PolicyError> {
        requested.validate_narrowing(&product.scope)?;
        Ok(Self {
            org_id: product.org_id.clone(),
            project_id,
            product_id: product.product_id.clone(),
            scope: requested,
        })
    }

    /// Re-validates this project scope against a product policy (e.g. after deserialization or policy edits).
    pub fn validate_against_product(&self, product: &ProductPolicy) -> Result<(), PolicyError> {
        if self.org_id == product.org_id && self.product_id != product.product_id {
            return Err(PolicyError::ProductMismatch {
                expected: product.product_id.clone(),
                actual: self.product_id.clone(),
            });
        }
        validate_org_and_scope_narrowing(&self.org_id, &product.org_id, &self.scope, &product.scope)
    }

    pub fn org_id(&self) -> &OrgId {
        &self.org_id
    }

    pub fn project_id(&self) -> &ProjectId {
        &self.project_id
    }

    pub fn product_id(&self) -> &ProductId {
        &self.product_id
    }

    pub fn scope(&self) -> &PolicyScope {
        &self.scope
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSubtaskScope {
    org_id: OrgId,
    ticket_id: TicketId,
    project_id: ProjectId,
    product_id: ProductId,
    ancestor_ticket_ids: Vec<TicketId>,
    scope: PolicyScope,
}

/// Policy scope derived for a ticket/subtask under a [`ProjectScope`] or parent [`SubtaskScope`].
///
/// Invariant: decomposing work into subtasks preserves organization/product/project binding and may
/// narrow or preserve scope, never widen it. Nested subtasks retain their full
/// `ancestor_ticket_ids` chain (ordered from immediate parent up to the top-level subtask). When
/// restoring persisted subtasks, callers should use [`Self::validate_restored`] /
/// [`Self::validate_chain`] with the authoritative persisted parent chain rather than trusting
/// `ancestor_ticket_ids` in isolation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(try_from = "RawSubtaskScope")]
pub struct SubtaskScope {
    org_id: OrgId,
    ticket_id: TicketId,
    project_id: ProjectId,
    product_id: ProductId,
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
            org_id: raw.org_id,
            ticket_id: raw.ticket_id,
            project_id: raw.project_id,
            product_id: raw.product_id,
            ancestor_ticket_ids: raw.ancestor_ticket_ids,
            scope: raw.scope,
        })
    }
}

impl SubtaskScope {
    /// Derives a validated top-level subtask scope that narrows (or matches) `project.scope()`.
    pub fn derive(
        ticket_id: TicketId,
        project: &ProjectScope,
        requested: PolicyScope,
    ) -> Result<Self, PolicyError> {
        requested.validate_narrowing(&project.scope)?;
        Ok(Self {
            org_id: project.org_id.clone(),
            ticket_id,
            project_id: project.project_id.clone(),
            product_id: project.product_id.clone(),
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
            org_id: self.org_id.clone(),
            ticket_id: child_ticket_id,
            project_id: self.project_id.clone(),
            product_id: self.product_id.clone(),
            ancestor_ticket_ids,
            scope: requested,
        })
    }

    /// Re-validates a top-level (non-nested) subtask scope against its parent project scope.
    ///
    /// Nested subtasks with `parent_ticket_id().is_some()` are rejected here so callers cannot
    /// skip immediate-parent narrowing validation; use [`Self::validate_against_parent`],
    /// [`Self::validate_against_parent_and_project`], or [`Self::validate_chain`].
    pub fn validate_against_project(&self, project: &ProjectScope) -> Result<(), PolicyError> {
        if let Some(parent_ticket_id) = self.parent_ticket_id() {
            return Err(PolicyError::RequiresParentSubtaskValidation {
                ticket_id: self.ticket_id.clone(),
                parent_ticket_id: parent_ticket_id.clone(),
            });
        }
        self.validate_project_binding(project)
    }

    /// Re-validates a nested subtask scope against its immediate parent [`SubtaskScope`].
    pub fn validate_against_parent(&self, parent: &SubtaskScope) -> Result<(), PolicyError> {
        if self.org_id == parent.org_id {
            if self.product_id != parent.product_id {
                return Err(PolicyError::ProductMismatch {
                    expected: parent.product_id.clone(),
                    actual: self.product_id.clone(),
                });
            }
            if self.project_id != parent.project_id {
                return Err(PolicyError::ProjectMismatch {
                    expected: parent.project_id.clone(),
                    actual: self.project_id.clone(),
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
        }
        validate_org_and_scope_narrowing(&self.org_id, &parent.org_id, &self.scope, &parent.scope)
    }

    /// Re-validates a direct child subtask against both its top-level parent subtask and root project.
    ///
    /// For multi-level nesting (depth >= 2), use [`Self::validate_chain`] so every ancestor edge
    /// up to `project` is verified.
    pub fn validate_against_parent_and_project(
        &self,
        parent: &SubtaskScope,
        project: &ProjectScope,
    ) -> Result<(), PolicyError> {
        self.validate_against_parent(parent)?;
        parent.validate_against_project(project)?;
        self.validate_project_binding(project)
    }

    /// Re-validates a restored subtask against its authoritative persisted ancestor chain
    /// (ordered from immediate parent up to the top-level subtask; pass `&[]` only when the
    /// authoritative ticket hierarchy confirms this ticket is top-level) and root [`ProjectScope`].
    ///
    /// Fails closed if a persisted payload tampered with `ancestor_ticket_ids` (including trying
    /// to clear `ancestor_ticket_ids` to `[]` for a nested ticket).
    pub fn validate_restored(
        &self,
        authoritative_ancestors: &[&SubtaskScope],
        project: &ProjectScope,
    ) -> Result<(), PolicyError> {
        self.validate_chain(authoritative_ancestors, project)
    }

    /// Re-validates a nested subtask across its full ancestor chain (ordered from immediate parent
    /// up to the top-level subtask) and root [`ProjectScope`], verifying narrowing on every edge.
    pub fn validate_chain(
        &self,
        ancestors: &[&SubtaskScope],
        project: &ProjectScope,
    ) -> Result<(), PolicyError> {
        if ancestors.is_empty() {
            return self.validate_against_project(project);
        }
        let mut current = self;
        for &parent in ancestors {
            current.validate_against_parent(parent)?;
            current = parent;
        }
        current.validate_against_project(project)
    }

    fn validate_project_binding(&self, project: &ProjectScope) -> Result<(), PolicyError> {
        if self.org_id == project.org_id {
            if self.product_id != project.product_id {
                return Err(PolicyError::ProductMismatch {
                    expected: project.product_id.clone(),
                    actual: self.product_id.clone(),
                });
            }
            if self.project_id != project.project_id {
                return Err(PolicyError::ProjectMismatch {
                    expected: project.project_id.clone(),
                    actual: self.project_id.clone(),
                });
            }
        }
        validate_org_and_scope_narrowing(&self.org_id, &project.org_id, &self.scope, &project.scope)
    }

    pub fn org_id(&self) -> &OrgId {
        &self.org_id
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

    pub fn project_id(&self) -> &ProjectId {
        &self.project_id
    }

    pub fn product_id(&self) -> &ProductId {
        &self.product_id
    }

    pub fn scope(&self) -> &PolicyScope {
        &self.scope
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_product_policy() -> ProductPolicy {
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
        )
        .unwrap();
        ProductPolicy::new(
            OrgId::new("org_acme").unwrap(),
            ProductId::new("prod_dispatch").unwrap(),
            scope,
        )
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

        let env = TargetEnvironment::new("Staging-US-1", EnvironmentTier::Staging).unwrap();
        assert_eq!(env.name(), "staging-us-1");
        assert_eq!(env.as_str(), "staging-us-1");
        assert_eq!(env.tier(), EnvironmentTier::Staging);
        assert!(!env.is_production());
        for bad in ["", "-bad", "bad-", "has space", "a/b"] {
            assert_eq!(
                TargetEnvironment::new(bad, EnvironmentTier::Staging),
                Err(PolicyError::InvalidEnvironment)
            );
        }
    }

    #[test]
    fn project_and_subtask_decomposition_allows_narrowing_and_rejects_widening() {
        let product = sample_product_policy();

        // Project narrows product scope to one repo, staging only, and PR actions.
        let project_scope = ProjectScope::derive(
            ProjectId::new("proj_1").unwrap(),
            &product,
            PolicyScope::new(
                [RepoIdentifier::parse("acme/dispatch").unwrap()],
                [TargetEnvironment::staging()],
                [
                    ActionType::ReadRepo,
                    ActionType::CreateBranch,
                    ActionType::PushCode,
                    ActionType::RunTests,
                ],
            )
            .unwrap(),
        )
        .expect("narrowed project scope valid");

        // Subtask narrows further to read + tests only.
        let subtask_scope = SubtaskScope::derive(
            TicketId::new("ticket_1").unwrap(),
            &project_scope,
            PolicyScope::new(
                [RepoIdentifier::parse("acme/dispatch").unwrap()],
                [],
                [ActionType::ReadRepo, ActionType::RunTests],
            )
            .unwrap(),
        )
        .expect("narrowed subtask scope valid");

        // Nested child subtask cannot widen back to PushCode (even though project allowed PushCode!).
        let err = subtask_scope
            .narrow_child(
                TicketId::new("ticket_1a").unwrap(),
                PolicyScope::new(
                    [RepoIdentifier::parse("acme/dispatch").unwrap()],
                    [],
                    [ActionType::ReadRepo, ActionType::PushCode],
                )
                .unwrap(),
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

        // Restored nested subtask must be validated against its immediate parent, not just project.
        let nested_child = subtask_scope
            .narrow_child(
                TicketId::new("ticket_1b").unwrap(),
                PolicyScope::new(
                    [RepoIdentifier::parse("acme/dispatch").unwrap()],
                    [],
                    [ActionType::ReadRepo],
                )
                .unwrap(),
            )
            .expect("valid nested child");
        assert_eq!(
            nested_child.parent_ticket_id(),
            Some(&TicketId::new("ticket_1").unwrap())
        );
        assert_eq!(
            nested_child.validate_against_project(&project_scope),
            Err(PolicyError::RequiresParentSubtaskValidation {
                ticket_id: TicketId::new("ticket_1b").unwrap(),
                parent_ticket_id: TicketId::new("ticket_1").unwrap(),
            })
        );
        nested_child
            .validate_against_parent_and_project(&subtask_scope, &project_scope)
            .expect("parent-aware restore validation passes");

        // Tampered restored child that widens back to PushCode (allowed by project, denied by parent)
        // is caught by validate_against_parent().
        let tampered_json = r#"{
            "org_id": "org_acme",
            "ticket_id": "ticket_1b",
            "project_id": "proj_1",
            "product_id": "prod_dispatch",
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

        // Omitting `ancestor_ticket_ids` or `org_id` fails closed on deserialize.
        let missing_ancestors_json = r#"{
            "org_id": "org_acme",
            "ticket_id": "ticket_1b",
            "project_id": "proj_1",
            "product_id": "prod_dispatch",
            "scope": {
                "repositories": ["acme/dispatch"],
                "environments": [],
                "actions": ["read_repo"]
            }
        }"#;
        assert!(serde_json::from_str::<SubtaskScope>(missing_ancestors_json).is_err());

        let missing_org_subtask_json = r#"{
            "ticket_id": "ticket_1b",
            "project_id": "proj_1",
            "product_id": "prod_dispatch",
            "ancestor_ticket_ids": [],
            "scope": {
                "repositories": ["acme/dispatch"],
                "environments": [],
                "actions": ["read_repo"]
            }
        }"#;
        assert!(serde_json::from_str::<SubtaskScope>(missing_org_subtask_json).is_err());

        let missing_org_project_json = r#"{
            "project_id": "proj_1",
            "product_id": "prod_dispatch",
            "scope": {
                "repositories": ["acme/dispatch"],
                "environments": [],
                "actions": ["read_repo"]
            }
        }"#;
        assert!(serde_json::from_str::<ProjectScope>(missing_org_project_json).is_err());

        let missing_org_product_json = r#"{
            "product_id": "prod_dispatch",
            "scope": {
                "repositories": ["acme/dispatch"],
                "environments": [],
                "actions": ["read_repo"]
            }
        }"#;
        assert!(serde_json::from_str::<ProductPolicy>(missing_org_product_json).is_err());

        // Tampered payload with emptied `ancestor_ticket_ids: []` is caught by `validate_restored`
        // when the caller supplies the authoritative persisted parent chain.
        let emptied_ancestors_json = r#"{
            "org_id": "org_acme",
            "ticket_id": "ticket_1b",
            "project_id": "proj_1",
            "product_id": "prod_dispatch",
            "ancestor_ticket_ids": [],
            "scope": {
                "repositories": ["acme/dispatch"],
                "environments": [],
                "actions": ["read_repo", "push_code"]
            }
        }"#;
        let tampered_top: SubtaskScope = serde_json::from_str(emptied_ancestors_json).unwrap();
        assert_eq!(
            tampered_top.validate_restored(&[&subtask_scope], &project_scope),
            Err(PolicyError::ParentSubtaskMismatch {
                ticket_id: TicketId::new("ticket_1b").unwrap(),
                expected: Some(TicketId::new("ticket_1").unwrap()),
                actual: None,
            })
        );

        // Multi-level ancestor chain validation verifies every edge up to the root project.
        let grandchild = nested_child
            .narrow_child(
                TicketId::new("ticket_1c").unwrap(),
                PolicyScope::new(
                    [RepoIdentifier::parse("acme/dispatch").unwrap()],
                    [],
                    [ActionType::ReadRepo],
                )
                .unwrap(),
            )
            .expect("valid grandchild");
        assert!(matches!(
            grandchild.validate_against_parent_and_project(&nested_child, &project_scope),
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
            .validate_chain(&[&nested_child, &subtask_scope], &project_scope)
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

        // Project cannot widen into production, another repo, or ModifyInfrastructure.
        let bad_repo = RepoIdentifier::parse("acme/secrets").unwrap();
        let err = ProjectScope::derive(
            ProjectId::new("proj_2").unwrap(),
            &product,
            PolicyScope::new(
                [bad_repo.clone()],
                [TargetEnvironment::production()],
                [ActionType::ModifyInfrastructure],
            )
            .unwrap(),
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
        let product = sample_product_policy();
        let allowed_check = ScopeCheck {
            action: ActionType::DeployStaging,
            repository: Some(RepoIdentifier::parse("acme/dispatch").unwrap()),
            environment: Some(TargetEnvironment::staging()),
        };
        product.scope.authorizes(&allowed_check).expect("allowed");

        let denied_env = ScopeCheck {
            action: ActionType::DeployStaging,
            repository: Some(RepoIdentifier::parse("acme/dispatch").unwrap()),
            environment: Some(TargetEnvironment::production()),
        };
        assert_eq!(
            product.scope.authorizes(&denied_env),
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
            product.scope.authorizes(&missing_repo),
            Err(PolicyError::MissingRepositoryTarget(ActionType::PushCode))
        );
        assert_eq!(
            product.scope.authorizes(&ScopeCheck {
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
            product.scope.authorizes(&missing_env),
            Err(PolicyError::MissingEnvironmentTarget(
                ActionType::DeployStaging
            ))
        );

        // Explicit `EnvironmentTier` classification handles arbitrary environment names without
        // regex/prefix heuristics (`prd`, `prd-us-east`, `live`, `prodblue`, `pre-prod`, etc.).
        let prd = TargetEnvironment::new("prd", EnvironmentTier::Production).unwrap();
        let prd_us_east =
            TargetEnvironment::new("prd-us-east", EnvironmentTier::Production).unwrap();
        let live = TargetEnvironment::new("live", EnvironmentTier::Production).unwrap();
        let prodblue = TargetEnvironment::new("prodblue", EnvironmentTier::Production).unwrap();
        let pre_prod = TargetEnvironment::new("pre-prod", EnvironmentTier::Staging).unwrap();
        let staging_eu = TargetEnvironment::new("staging-eu", EnvironmentTier::Staging).unwrap();
        let dev_mirror =
            TargetEnvironment::new("dev-prod-mirror", EnvironmentTier::Development).unwrap();
        let wide_deploy = PolicyScope::new(
            [],
            [
                TargetEnvironment::local(),
                TargetEnvironment::development(),
                TargetEnvironment::staging(),
                TargetEnvironment::production(),
                prd.clone(),
                prd_us_east.clone(),
                live.clone(),
                prodblue.clone(),
                pre_prod.clone(),
                staging_eu.clone(),
                dev_mirror.clone(),
            ],
            [ActionType::DeployStaging, ActionType::DeployProduction],
        )
        .unwrap();
        for prod_env in [
            TargetEnvironment::production(),
            prd,
            prd_us_east,
            live,
            prodblue,
        ] {
            assert!(prod_env.is_production());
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
                .expect("DeployProduction allowed for Production tier environment");
        }
        for non_prod_env in [
            TargetEnvironment::local(),
            TargetEnvironment::development(),
            TargetEnvironment::staging(),
            pre_prod,
            staging_eu,
            dev_mirror,
        ] {
            assert!(!non_prod_env.is_production());
            wide_deploy
                .authorizes(&ScopeCheck {
                    action: ActionType::DeployStaging,
                    repository: None,
                    environment: Some(non_prod_env.clone()),
                })
                .expect("DeployStaging allowed for Development/Staging tier environment");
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

        // Tier spoofing protection: same environment name with a different tier is NOT allowed,
        // and a single PolicyScope cannot classify the same environment name under two tiers.
        let canary_staging = TargetEnvironment::new("canary", EnvironmentTier::Staging).unwrap();
        let canary_prod = TargetEnvironment::new("canary", EnvironmentTier::Production).unwrap();
        assert_eq!(
            PolicyScope::new([], [canary_staging.clone(), canary_prod.clone()], []),
            Err(PolicyError::ConflictingEnvironmentTier {
                name: "canary".to_string(),
                first: EnvironmentTier::Staging,
                second: EnvironmentTier::Production,
            })
        );
        assert!(
            serde_json::from_str::<PolicyScope>(
                r#"{
                    "repositories": [],
                    "environments": [
                        {"name": "prod", "tier": "production"},
                        {"name": "prod", "tier": "staging"}
                    ],
                    "actions": ["deploy_staging"]
                }"#
            )
            .is_err()
        );
        let staging_only = PolicyScope::new(
            [],
            [canary_staging],
            [ActionType::DeployStaging, ActionType::DeployProduction],
        )
        .unwrap();
        assert_eq!(
            staging_only.authorizes(&ScopeCheck {
                action: ActionType::DeployProduction,
                repository: None,
                environment: Some(canary_prod.clone()),
            }),
            Err(PolicyError::EnvironmentNotAllowed(canary_prod.clone()))
        );
        assert!(
            PolicyScope::new([], [canary_prod], [ActionType::DeployProduction])
                .unwrap()
                .validate_narrowing(&staging_only)
                .is_err()
        );

        // TargetEnvironment serde enforces explicit tier, normalizes name, and denies unknown fields.
        let encoded_env = serde_json::to_string(
            &TargetEnvironment::new("Prd-US-East", EnvironmentTier::Production).unwrap(),
        )
        .unwrap();
        assert_eq!(encoded_env, r#"{"name":"prd-us-east","tier":"production"}"#);
        let decoded_env: TargetEnvironment = serde_json::from_str(&encoded_env).unwrap();
        assert_eq!(decoded_env.name(), "prd-us-east");
        assert_eq!(decoded_env.tier(), EnvironmentTier::Production);
        assert!(serde_json::from_str::<TargetEnvironment>(r#""production""#).is_err());
        assert!(serde_json::from_str::<TargetEnvironment>(r#"{"name":"production"}"#).is_err());
        assert!(
            serde_json::from_str::<TargetEnvironment>(
                r#"{"name":"production","tier":"production","extra":true}"#
            )
            .is_err()
        );

        let other = PolicyScope::new(
            [RepoIdentifier::parse("acme/dispatch").unwrap()],
            [
                TargetEnvironment::staging(),
                TargetEnvironment::production(),
            ],
            [ActionType::ReadRepo, ActionType::ModifyInfrastructure],
        )
        .unwrap();
        let intersection = product.scope.intersect(&other);
        assert!(intersection.is_subset_of(&product.scope));
        assert!(intersection.is_subset_of(&other));
        assert_eq!(
            intersection.actions(),
            &BTreeSet::from([ActionType::ReadRepo])
        );

        // PolicyScope, ProductPolicy, and ProjectScope reject unknown fields on deserialization.
        assert!(serde_json::from_str::<PolicyScope>(r#"{"actions":[],"extra":true}"#).is_err());
        assert!(
            serde_json::from_str::<ProductPolicy>(
                r#"{"org_id":"o1","product_id":"p1","scope":{},"extra":1}"#
            )
            .is_err()
        );
        assert!(
            serde_json::from_str::<ProjectScope>(
                r#"{"org_id":"o1","project_id":"g1","product_id":"p1","scope":{},"extra":1}"#
            )
            .is_err()
        );
    }

    #[test]
    fn org_id_binding_propagates_and_rejects_cross_org_narrowing_or_tampering() {
        let product = sample_product_policy();
        let org_acme = OrgId::new("org_acme").unwrap();
        let org_other = OrgId::new("org_other").unwrap();

        let project = ProjectScope::derive(
            ProjectId::new("project_org").unwrap(),
            &product,
            product.scope.clone(),
        )
        .unwrap();
        assert_eq!(project.org_id(), &org_acme);
        project.validate_against_product(&product).unwrap();

        let parent = SubtaskScope::derive(
            TicketId::new("t_parent").unwrap(),
            &project,
            product.scope.clone(),
        )
        .unwrap();
        assert_eq!(parent.org_id(), &org_acme);
        parent.validate_against_project(&project).unwrap();

        let child = parent
            .narrow_child(TicketId::new("t_child").unwrap(), product.scope.clone())
            .unwrap();
        assert_eq!(child.org_id(), &org_acme);
        child.validate_chain(&[&parent], &project).unwrap();

        // Cross-org ProductPolicy rejects ProjectScope belonging to a different org.
        let other_product = ProductPolicy::new(
            org_other.clone(),
            product.product_id.clone(),
            product.scope.clone(),
        );
        assert_eq!(
            project.validate_against_product(&other_product),
            Err(PolicyError::OrgMismatch {
                expected: org_other.clone(),
                actual: org_acme.clone(),
            })
        );

        // Cross-org ProjectScope rejects SubtaskScope belonging to a different org.
        let other_project = ProjectScope::derive(
            ProjectId::new("project_org").unwrap(),
            &other_product,
            other_product.scope.clone(),
        )
        .unwrap();
        assert_eq!(
            parent.validate_against_project(&other_project),
            Err(PolicyError::OrgMismatch {
                expected: org_other.clone(),
                actual: org_acme.clone(),
            })
        );

        // Tampered child SubtaskScope claiming another org fails parent validation.
        let tampered_child_json = r#"{
            "org_id": "org_other",
            "ticket_id": "t_child",
            "project_id": "project_org",
            "product_id": "prod_dispatch",
            "ancestor_ticket_ids": ["t_parent"],
            "scope": {
                "repositories": ["acme/dispatch"],
                "environments": [],
                "actions": ["read_repo"]
            }
        }"#;
        let tampered_child: SubtaskScope = serde_json::from_str(tampered_child_json).unwrap();
        assert_eq!(
            tampered_child.validate_against_parent(&parent),
            Err(PolicyError::OrgMismatch {
                expected: org_acme,
                actual: org_other,
            })
        );
    }
}
