use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::chat::ChatAutonomyMode;

/// First-class agent execution runtimes supported by Dispatch.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, ToSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeKind {
    Codex,
    CursorCloud,
    Antigravity,
}

impl RuntimeKind {
    pub const ALL: [Self; 3] = [Self::Codex, Self::CursorCloud, Self::Antigravity];

    const CODEX_AUTONOMY_MODES: [ChatAutonomyMode; 5] = [
        ChatAutonomyMode::PlanReadOnly,
        ChatAutonomyMode::ApprovalRequired,
        ChatAutonomyMode::AutoEdit,
        ChatAutonomyMode::AutoApprove,
        ChatAutonomyMode::FullAccess,
    ];

    const STANDARD_AUTONOMY_MODES: [ChatAutonomyMode; 4] = [
        ChatAutonomyMode::PlanReadOnly,
        ChatAutonomyMode::ApprovalRequired,
        ChatAutonomyMode::AutoEdit,
        ChatAutonomyMode::FullAccess,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Codex => "codex",
            Self::CursorCloud => "cursor_cloud",
            Self::Antigravity => "antigravity",
        }
    }

    /// Returns `true` when the runtime harness natively supports workspace-scoped `AutoApprove`
    /// execution without prompts (currently Codex only).
    pub const fn supports_auto_approve(self) -> bool {
        matches!(self, Self::Codex)
    }

    /// Returns the ordered chat autonomy modes supported by this runtime harness.
    pub const fn supported_chat_autonomy_modes(self) -> &'static [ChatAutonomyMode] {
        match self {
            Self::Codex => &Self::CODEX_AUTONOMY_MODES,
            Self::Antigravity | Self::CursorCloud => &Self::STANDARD_AUTONOMY_MODES,
        }
    }
}

/// Consolidated pull-request review verdicts.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, ToSchema,
)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ReviewVerdict {
    Approve,
    Comment,
    RequestChanges,
}

/// Scope of an operator stop request.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, ToSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum StopScope {
    Project,
    Ticket,
}

/// Canonical action types governed by product policy scopes and agent permissions.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, ToSchema,
)]
#[serde(rename_all = "snake_case")]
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

    /// Returns true when this action mutates infrastructure and requires exact-plan SHA approval.
    pub const fn requires_exact_plan_approval(self) -> bool {
        matches!(self, Self::ModifyInfrastructure)
    }

    /// Returns true when this action targets a repository and therefore requires an explicit
    /// [`crate::RepoIdentifier`] during policy authorization.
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
    /// therefore requires an explicit [`crate::TargetEnvironment`] during policy authorization.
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

/// Confirmed terminal execution outcomes that safely release ownership locks.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, ToSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum TerminalOutcome {
    Completed,
    Failed,
    Cancelled,
}

impl From<TerminalOutcome> for ExecutionOutcome {
    fn from(value: TerminalOutcome) -> Self {
        match value {
            TerminalOutcome::Completed => Self::Completed,
            TerminalOutcome::Failed => Self::Failed,
            TerminalOutcome::Cancelled => Self::Cancelled,
        }
    }
}

/// Honest execution outcome state; `Cancelling` and `UnknownHold` retain ownership locks
/// and never auto-replay until reconciled to a confirmed terminal outcome.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, ToSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionOutcome {
    Running,
    Cancelling,
    Completed,
    Failed,
    Cancelled,
    UnknownHold,
}

impl ExecutionOutcome {
    pub const ALL: [Self; 6] = [
        Self::Running,
        Self::Cancelling,
        Self::Completed,
        Self::Failed,
        Self::Cancelled,
        Self::UnknownHold,
    ];

    /// Returns true when Dispatch may safely release the agent's active execution slot
    /// and ticket ownership lock.
    pub const fn allows_slot_release(self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Cancelled)
    }

    /// Returns true when the execution still holds its agent and ticket ownership locks.
    pub const fn holds_ownership_lock(self) -> bool {
        !self.allows_slot_release()
    }

    /// Returns true when the execution has reached a confirmed terminal state.
    pub const fn is_terminal(self) -> bool {
        self.allows_slot_release()
    }

    /// Returns true when Dispatch may automatically replay this execution.
    ///
    /// Safety invariant: no `ExecutionOutcome` (`Running`, `Cancelling`, `UnknownHold`,
    /// `Completed`, `Failed`, or `Cancelled`) auto-replays. In particular, `Cancelling` and
    /// `UnknownHold` are strictly forbidden from auto-replay to prevent duplicate side effects
    /// while remote state is unconfirmed; retrying after a confirmed `Failed` run requires
    /// scheduling a distinct execution attempt.
    pub const fn allows_auto_replay(self) -> bool {
        false
    }

    /// Returns true when explicit reconciliation is required before releasing locks.
    pub const fn requires_reconciliation(self) -> bool {
        matches!(self, Self::UnknownHold)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_confirmed_terminal_outcomes_release_slot() {
        assert!(!ExecutionOutcome::Running.allows_slot_release());
        assert!(!ExecutionOutcome::Cancelling.allows_slot_release());
        assert!(!ExecutionOutcome::UnknownHold.allows_slot_release());
        assert!(ExecutionOutcome::Running.holds_ownership_lock());
        assert!(ExecutionOutcome::Cancelling.holds_ownership_lock());
        assert!(ExecutionOutcome::UnknownHold.holds_ownership_lock());

        assert!(ExecutionOutcome::Completed.allows_slot_release());
        assert!(ExecutionOutcome::Failed.allows_slot_release());
        assert!(ExecutionOutcome::Cancelled.allows_slot_release());
        assert!(!ExecutionOutcome::Completed.holds_ownership_lock());
        assert!(!ExecutionOutcome::Failed.holds_ownership_lock());
        assert!(!ExecutionOutcome::Cancelled.holds_ownership_lock());
    }

    #[test]
    fn cancelling_and_unknown_hold_never_auto_replay() {
        for outcome in ExecutionOutcome::ALL {
            assert!(!outcome.allows_auto_replay());
        }
        assert!(ExecutionOutcome::UnknownHold.requires_reconciliation());
        assert!(!ExecutionOutcome::Cancelling.requires_reconciliation());
    }

    #[test]
    fn all_three_runtimes_serialize_cleanly() {
        let json = serde_json::to_string(&RuntimeKind::ALL).expect("serialize runtimes");
        assert_eq!(json, r#"["codex","cursor_cloud","antigravity"]"#);
    }

    #[test]
    fn all_six_execution_outcomes_serialize_cleanly() {
        let json = serde_json::to_string(&ExecutionOutcome::ALL).expect("serialize outcomes");
        assert_eq!(
            json,
            r#"["running","cancelling","completed","failed","cancelled","unknown_hold"]"#
        );
    }

    #[test]
    fn action_type_is_privileged_exhaustive() {
        let mut privileged_count = 0usize;
        let mut non_privileged_count = 0usize;

        for action in ActionType::ALL {
            let expected_privileged = match action {
                ActionType::MergePullRequest
                | ActionType::DeployProduction
                | ActionType::ModifyInfrastructure => true,
                ActionType::ReadRepo
                | ActionType::CreateBranch
                | ActionType::PushCode
                | ActionType::OpenPullRequest
                | ActionType::CommentPullRequest
                | ActionType::RunTests
                | ActionType::DeployStaging
                | ActionType::ManageTickets => false,
            };
            assert_eq!(
                action.is_privileged(),
                expected_privileged,
                "unexpected is_privileged() result for {action:?}"
            );
            if expected_privileged {
                assert!(action.is_mutating(), "{action:?} must also be mutating");
                privileged_count += 1;
            } else {
                non_privileged_count += 1;
            }
        }
        assert_eq!(privileged_count, 3);
        assert_eq!(non_privileged_count, ActionType::ALL.len() - 3);
    }
}
