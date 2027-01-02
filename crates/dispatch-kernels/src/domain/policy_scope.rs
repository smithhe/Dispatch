//! Pure, allocation-free action taxonomy, `EnvironmentTier` x `ActionType` compatibility
//! matrix, 3-axis policy scope narrowing, and concrete scope authorization decision kernels.

/// Canonical action types governed by product policy scopes and agent permissions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ActionType {
    ReadRepo,
    CreateBranch,
    PushCode,
    OpenPullRequest,
    CommentPullRequest,
    MergePullRequest,
    RunTests,
    DeployStaging,
    DeployProduction,
    ModifyInfrastructure,
    ManageTickets,
}

impl ActionType {
    pub const ALL: [Self; 11] = [
        Self::ReadRepo,
        Self::CreateBranch,
        Self::PushCode,
        Self::OpenPullRequest,
        Self::CommentPullRequest,
        Self::MergePullRequest,
        Self::RunTests,
        Self::DeployStaging,
        Self::DeployProduction,
        Self::ModifyInfrastructure,
        Self::ManageTickets,
    ];

    /// Bitmask covering all 11 canonical [`ActionType`] variants, derived directly from
    /// [`Self::ALL`] and [`Self::bit`].
    pub const ALL_MASK: u16 = {
        let mut mask = 0u16;
        let mut i = 0;
        while i < Self::ALL.len() {
            mask |= Self::ALL[i].bit();
            i += 1;
        }
        mask
    };

    /// Bitmask covering all privileged [`ActionType`] variants (`MergePullRequest`,
    /// `DeployProduction`, `ModifyInfrastructure`), derived directly from [`Self::is_privileged`].
    pub const PRIVILEGED_MASK: u16 = {
        let mut mask = 0u16;
        let mut i = 0;
        while i < Self::ALL.len() {
            if Self::ALL[i].is_privileged() {
                mask |= Self::ALL[i].bit();
            }
            i += 1;
        }
        mask
    };

    /// Returns the first canonical [`ActionType`] whose bit is set in `mask` (lowest bit first,
    /// matching [`Self::ALL`] and `Ord` ordering), or `None` if no valid action bit is set.
    pub const fn from_lowest_bit(mask: u16) -> Option<Self> {
        let valid = mask & Self::ALL_MASK;
        if valid == 0 {
            return None;
        }
        let idx = valid.trailing_zeros() as usize;
        if idx < Self::ALL.len() {
            Some(Self::ALL[idx])
        } else {
            None
        }
    }

    /// Returns the unique single-bit mask for this action.
    pub const fn bit(self) -> u16 {
        match self {
            Self::ReadRepo => 1 << 0,
            Self::CreateBranch => 1 << 1,
            Self::PushCode => 1 << 2,
            Self::OpenPullRequest => 1 << 3,
            Self::CommentPullRequest => 1 << 4,
            Self::MergePullRequest => 1 << 5,
            Self::RunTests => 1 << 6,
            Self::DeployStaging => 1 << 7,
            Self::DeployProduction => 1 << 8,
            Self::ModifyInfrastructure => 1 << 9,
            Self::ManageTickets => 1 << 10,
        }
    }

    /// Returns true when this action mutates infrastructure and requires exact-plan SHA approval.
    pub const fn requires_exact_plan_approval(self) -> bool {
        matches!(self, Self::ModifyInfrastructure)
    }

    /// Returns true when this action targets a repository and therefore requires an explicit
    /// repository target during policy authorization.
    pub const fn requires_repository(self) -> bool {
        matches!(
            self,
            Self::ReadRepo
                | Self::CreateBranch
                | Self::PushCode
                | Self::OpenPullRequest
                | Self::CommentPullRequest
                | Self::MergePullRequest
                | Self::RunTests
        )
    }

    /// Returns true when this action targets a deployment or infrastructure environment and
    /// therefore requires an explicit environment target during policy authorization.
    pub const fn requires_environment(self) -> bool {
        matches!(
            self,
            Self::DeployStaging | Self::DeployProduction | Self::ModifyInfrastructure
        )
    }

    /// Returns true when this action mutates code, infrastructure, or deployment state.
    pub const fn is_mutating(self) -> bool {
        !matches!(self, Self::ReadRepo | Self::RunTests)
    }

    /// Returns true when this action is high-impact (`MergePullRequest`, `DeployProduction`, or
    /// `ModifyInfrastructure`) and therefore cannot be delegated purely via supervisory
    /// [`ActionType::ManageTickets`] permission without the delegator also holding the action.
    pub const fn is_privileged(self) -> bool {
        match self {
            Self::MergePullRequest | Self::DeployProduction | Self::ModifyInfrastructure => true,
            Self::ReadRepo
            | Self::CreateBranch
            | Self::PushCode
            | Self::OpenPullRequest
            | Self::CommentPullRequest
            | Self::RunTests
            | Self::DeployStaging
            | Self::ManageTickets => false,
        }
    }
}

/// Explicit operational tier of a target environment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum EnvironmentTier {
    Development,
    Staging,
    Production,
}

impl EnvironmentTier {
    pub const ALL: [Self; 3] = [Self::Development, Self::Staging, Self::Production];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Development => "development",
            Self::Staging => "staging",
            Self::Production => "production",
        }
    }

    pub const fn is_production(self) -> bool {
        matches!(self, Self::Production)
    }

    /// Returns true when `action` is permitted to target this operational tier.
    ///
    /// - [`ActionType::DeployProduction`] requires [`EnvironmentTier::Production`].
    /// - [`ActionType::DeployStaging`] requires [`EnvironmentTier::Development`] or
    ///   [`EnvironmentTier::Staging`].
    /// - All other actions may target any tier permitted by the policy scope.
    pub const fn allows_action(self, action: ActionType) -> bool {
        match action {
            ActionType::DeployProduction => matches!(self, Self::Production),
            ActionType::DeployStaging => matches!(self, Self::Development | Self::Staging),
            _ => true,
        }
    }
}

/// Pure `Copy` environment identity paired with its explicit [`EnvironmentTier`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EnvBinding<K> {
    pub key: K,
    pub tier: EnvironmentTier,
}

/// Linear membership check over a slice (allocation-free and CBMC-friendly).
pub fn slice_contains<T: PartialEq>(haystack: &[T], needle: &T) -> bool {
    let mut i = 0;
    while i < haystack.len() {
        if &haystack[i] == needle {
            return true;
        }
        i += 1;
    }
    false
}

/// Returns `true` iff `parent_envs` contains an environment with BOTH the exact same `key`
/// and the exact same [`EnvironmentTier`] as `child` (preventing tier spoofing).
pub fn env_binding_allowed<K: PartialEq>(
    child: &EnvBinding<K>,
    parent_envs: &[EnvBinding<K>],
) -> bool {
    let mut i = 0;
    while i < parent_envs.len() {
        if parent_envs[i].key == child.key && parent_envs[i].tier == child.tier {
            return true;
        }
        i += 1;
    }
    false
}

/// Checks that no two entries in `envs` share the same key with conflicting [`EnvironmentTier`]s.
///
/// Returns `Err((first_index, second_index))` on the first conflicting pair found.
pub fn check_unique_env_tiers<K: PartialEq>(envs: &[EnvBinding<K>]) -> Result<(), (usize, usize)> {
    let mut i = 0;
    while i < envs.len() {
        let mut j = i + 1;
        while j < envs.len() {
            if envs[i].key == envs[j].key && envs[i].tier != envs[j].tier {
                return Err((i, j));
            }
            j += 1;
        }
        i += 1;
    }
    Ok(())
}

/// Computes the tightest shared action bitmask between two policy scopes.
pub const fn intersect_action_masks(a: u16, b: u16) -> u16 {
    (a & b) & ActionType::ALL_MASK
}

/// Failure modes returned by [`check_policy_scope_narrowing`] and [`check_scope_narrowing`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScopeNarrowingError {
    OrgMismatch,
    ScopeWidened {
        has_unauthorized_repos: bool,
        has_unauthorized_envs: bool,
        unauthorized_actions_mask: u16,
    },
}

/// Validates 3-axis scope narrowing (`repositories`, tier-tagged `environments`, and `actions`
/// bitmask) without organization binding.
///
/// Fails closed if any repository, `(environment, tier)` binding, or action in the child scope
/// is absent from the parent scope.
pub fn check_policy_scope_narrowing<R: PartialEq, E: PartialEq>(
    child_repos: &[R],
    parent_repos: &[R],
    child_envs: &[EnvBinding<E>],
    parent_envs: &[EnvBinding<E>],
    child_actions_mask: u16,
    parent_actions_mask: u16,
) -> Result<(), ScopeNarrowingError> {
    let mut has_unauthorized_repos = false;
    let mut i = 0;
    while i < child_repos.len() {
        if !slice_contains(parent_repos, &child_repos[i]) {
            has_unauthorized_repos = true;
            break;
        }
        i += 1;
    }

    let mut has_unauthorized_envs = false;
    let mut j = 0;
    while j < child_envs.len() {
        if !env_binding_allowed(&child_envs[j], parent_envs) {
            has_unauthorized_envs = true;
            break;
        }
        j += 1;
    }

    let unauthorized_actions_mask =
        (child_actions_mask & ActionType::ALL_MASK) & !(parent_actions_mask & ActionType::ALL_MASK);

    if has_unauthorized_repos || has_unauthorized_envs || unauthorized_actions_mask != 0 {
        return Err(ScopeNarrowingError::ScopeWidened {
            has_unauthorized_repos,
            has_unauthorized_envs,
            unauthorized_actions_mask,
        });
    }
    Ok(())
}

/// Validates organization binding AND 3-axis scope narrowing (`repositories`, tier-tagged
/// `environments`, and `actions` bitmask) from parent scope to child scope.
#[allow(clippy::too_many_arguments)]
pub fn check_scope_narrowing<O: PartialEq, R: PartialEq, E: PartialEq>(
    child_org: &O,
    parent_org: &O,
    child_repos: &[R],
    parent_repos: &[R],
    child_envs: &[EnvBinding<E>],
    parent_envs: &[EnvBinding<E>],
    child_actions_mask: u16,
    parent_actions_mask: u16,
) -> Result<(), ScopeNarrowingError> {
    if child_org != parent_org {
        return Err(ScopeNarrowingError::OrgMismatch);
    }
    check_policy_scope_narrowing(
        child_repos,
        parent_repos,
        child_envs,
        parent_envs,
        child_actions_mask,
        parent_actions_mask,
    )
}

/// Precondition facts for authorizing a concrete action/repo/environment check against a scope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScopeAuthorizationContext {
    pub action: ActionType,
    pub action_in_scope: bool,
    pub has_repository: bool,
    pub repository_in_scope: bool,
    pub environment_tier: Option<EnvironmentTier>,
    pub environment_in_scope: bool,
}

/// Rejection reasons returned by [`check_scope_authorization`] in exact fail-closed precedence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScopeAuthorizationError {
    ActionNotAllowed,
    MissingRepositoryTarget,
    RepositoryNotAllowed,
    MissingEnvironmentTarget,
    ActionEnvironmentMismatch,
    EnvironmentNotAllowed,
}

/// Enforces concrete action/repository/environment authorization against a policy scope.
pub const fn check_scope_authorization(
    ctx: ScopeAuthorizationContext,
) -> Result<(), ScopeAuthorizationError> {
    if !ctx.action_in_scope {
        return Err(ScopeAuthorizationError::ActionNotAllowed);
    }
    if ctx.action.requires_repository() && !ctx.has_repository {
        return Err(ScopeAuthorizationError::MissingRepositoryTarget);
    }
    if ctx.has_repository && !ctx.repository_in_scope {
        return Err(ScopeAuthorizationError::RepositoryNotAllowed);
    }
    if ctx.action.requires_environment() && ctx.environment_tier.is_none() {
        return Err(ScopeAuthorizationError::MissingEnvironmentTarget);
    }
    if let Some(tier) = ctx.environment_tier {
        if !tier.allows_action(ctx.action) {
            return Err(ScopeAuthorizationError::ActionEnvironmentMismatch);
        }
        if !ctx.environment_in_scope {
            return Err(ScopeAuthorizationError::EnvironmentNotAllowed);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn action_type_all_mask_covers_all_variants() {
        assert_eq!(ActionType::ALL_MASK, (1u16 << ActionType::ALL.len()) - 1);
        for (idx, action) in ActionType::ALL.iter().copied().enumerate() {
            assert_eq!(action.bit(), 1u16 << idx);
            assert_eq!(ActionType::from_lowest_bit(action.bit()), Some(action));
        }
    }

    #[test]
    fn scope_narrowing_rejects_org_mismatch_and_tier_spoofing() {
        let parent_envs = [EnvBinding {
            key: "staging",
            tier: EnvironmentTier::Staging,
        }];
        let spoofed_envs = [EnvBinding {
            key: "staging",
            tier: EnvironmentTier::Production,
        }];
        assert_eq!(
            check_scope_narrowing(
                &1u8,
                &2u8,
                &["acme/core"],
                &["acme/core"],
                &parent_envs,
                &parent_envs,
                ActionType::ReadRepo.bit(),
                ActionType::ReadRepo.bit(),
            ),
            Err(ScopeNarrowingError::OrgMismatch)
        );
        assert_eq!(
            check_scope_narrowing(
                &1u8,
                &1u8,
                &["acme/core"],
                &["acme/core"],
                &spoofed_envs,
                &parent_envs,
                ActionType::ReadRepo.bit(),
                ActionType::ReadRepo.bit(),
            ),
            Err(ScopeNarrowingError::ScopeWidened {
                has_unauthorized_repos: false,
                has_unauthorized_envs: true,
                unauthorized_actions_mask: 0,
            })
        );
    }
}
