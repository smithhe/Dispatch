//! Chat autonomy modes, runtime clamping, and product-policy attenuation.

use std::fmt;

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::domain::ActionType;
use crate::policy::{ProductPolicy, RepoIdentifier};

/// Per-agent hire-time chat autonomy mode with monotonic attenuation semantics:
/// `PlanReadOnly < ApprovalRequired < AutoEdit < AutoApprove < FullAccess`.
///
/// Effective chat session autonomy is strictly capped by `agent.chat_autonomy_mode` AND any
/// attached [`ProductPolicy`]. An individual chat session may optionally step down via
/// `autonomy_override`, but can never escalate above the hired agent's mode or product policy.
/// `AutoApprove` is harness-capability-gated (currently supported on Codex only).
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
pub enum ChatAutonomyMode {
    PlanReadOnly,
    #[default]
    ApprovalRequired,
    AutoEdit,
    AutoApprove,
    FullAccess,
}

impl ChatAutonomyMode {
    pub const ALL: [Self; 5] = [
        Self::PlanReadOnly,
        Self::ApprovalRequired,
        Self::AutoEdit,
        Self::AutoApprove,
        Self::FullAccess,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PlanReadOnly => "plan_read_only",
            Self::ApprovalRequired => "approval_required",
            Self::AutoEdit => "auto_edit",
            Self::AutoApprove => "auto_approve",
            Self::FullAccess => "full_access",
        }
    }

    /// Monotonic privilege rank (`0` = read-only, `1` = approval-required, `2` = auto-edit,
    /// `3` = auto-approve, `4` = full-access).
    pub const fn rank(self) -> u8 {
        match self {
            Self::PlanReadOnly => 0,
            Self::ApprovalRequired => 1,
            Self::AutoEdit => 2,
            Self::AutoApprove => 3,
            Self::FullAccess => 4,
        }
    }

    /// Returns `true` when `override_mode` is equal to or stricter than `self`.
    pub const fn allows_step_down_to(self, override_mode: Self) -> bool {
        override_mode.rank() <= self.rank()
    }

    /// Returns the stricter (lower-privilege) of two autonomy modes.
    pub const fn cap(self, ceiling: Self) -> Self {
        if self.rank() <= ceiling.rank() {
            self
        } else {
            ceiling
        }
    }
}

impl fmt::Display for ChatAutonomyMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Evaluated effective autonomy for a chat session after applying monotonic attenuation across
/// the hired agent mode, optional session `autonomy_override`, and attached [`ProductPolicy`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct EffectiveChatAutonomy {
    pub agent_mode: ChatAutonomyMode,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub session_override: Option<ChatAutonomyMode>,
    pub effective_mode: ChatAutonomyMode,
    pub capped_by_policy: bool,
    pub can_auto_merge: bool,
}

/// Defense-in-depth runtime clamp: monotonically steps down `AutoApprove` to `AutoEdit`
/// when the target [`crate::RuntimeKind`] does not support promptless `AutoApprove`.
pub const fn clamp_autonomy_for_runtime(
    runtime: crate::RuntimeKind,
    mode: ChatAutonomyMode,
) -> ChatAutonomyMode {
    if matches!(mode, ChatAutonomyMode::AutoApprove) && !runtime.supports_auto_approve() {
        ChatAutonomyMode::AutoEdit
    } else {
        mode
    }
}

/// Computes effective chat session autonomy by monotonically capping `agent_mode` with any
/// `session_override` and attached [`ProductPolicy`] (`allowed_repositories`, `allowed_actions`,
/// and `auto_merge_repositories`).
pub fn compute_effective_chat_autonomy(
    agent_mode: ChatAutonomyMode,
    session_override: Option<ChatAutonomyMode>,
    product_policy: Option<&ProductPolicy>,
    auto_merge_repositories: &[String],
    repository: Option<&RepoIdentifier>,
) -> EffectiveChatAutonomy {
    let base_mode = match session_override {
        Some(ov) => agent_mode.cap(ov),
        None => agent_mode,
    };

    let mut effective_mode = base_mode;
    let mut capped_by_policy = false;
    let mut can_auto_merge = false;

    if let Some(policy) = product_policy {
        if let Some(repo) = repository {
            if !policy.scope.repositories().contains(repo) {
                effective_mode = ChatAutonomyMode::PlanReadOnly;
            } else {
                can_auto_merge = policy
                    .scope
                    .actions()
                    .contains(&ActionType::MergePullRequest)
                    && auto_merge_repositories
                        .iter()
                        .any(|r| r.eq_ignore_ascii_case(repo.as_str()));
            }
        }

        let actions = policy.scope.actions();
        // Git-write-only policies (`PushCode` / `CreateBranch`) cap at workspace-scoped
        // `AutoApprove` (never elevating a ProductPolicy ceiling to unrestricted `FullAccess`).
        // Unattached workspace sessions (`product_policy.is_none()`) preserve `FullAccess`.
        let policy_ceiling = if actions.contains(&ActionType::PushCode)
            || actions.contains(&ActionType::CreateBranch)
        {
            ChatAutonomyMode::AutoApprove
        } else if actions.iter().any(|a| a.is_mutating()) {
            ChatAutonomyMode::ApprovalRequired
        } else {
            ChatAutonomyMode::PlanReadOnly
        };

        let next = effective_mode.cap(policy_ceiling);
        if next != base_mode {
            capped_by_policy = true;
        }
        effective_mode = next;
    }

    can_auto_merge = can_auto_merge && effective_mode.rank() >= ChatAutonomyMode::AutoEdit.rank();

    EffectiveChatAutonomy {
        agent_mode,
        session_override,
        effective_mode,
        capped_by_policy,
        can_auto_merge,
    }
}
