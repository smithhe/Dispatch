use dispatch_kernels::domain::{
    execution_locks as exec_kernels, policy_scope as policy_kernels, review_gate as review_kernels,
};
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

    pub(crate) const fn to_kernel(self) -> exec_kernels::RuntimeKind {
        match self {
            Self::Codex => exec_kernels::RuntimeKind::Codex,
            Self::CursorCloud => exec_kernels::RuntimeKind::CursorCloud,
            Self::Antigravity => exec_kernels::RuntimeKind::Antigravity,
        }
    }

    pub const fn as_str(self) -> &'static str {
        self.to_kernel().as_str()
    }

    /// Returns `true` when the runtime harness natively supports workspace-scoped `AutoApprove`
    /// execution without prompts (currently Codex only).
    pub const fn supports_auto_approve(self) -> bool {
        self.to_kernel().supports_auto_approve()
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

impl ReviewVerdict {
    pub(crate) const fn to_kernel(self) -> review_kernels::ReviewVerdict {
        match self {
            Self::Approve => review_kernels::ReviewVerdict::Approve,
            Self::Comment => review_kernels::ReviewVerdict::Comment,
            Self::RequestChanges => review_kernels::ReviewVerdict::RequestChanges,
        }
    }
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

impl StopScope {
    pub(crate) const fn to_kernel(self) -> exec_kernels::StopScope {
        match self {
            Self::Project => exec_kernels::StopScope::Project,
            Self::Ticket => exec_kernels::StopScope::Ticket,
        }
    }

    pub(crate) const fn from_kernel(value: exec_kernels::StopScope) -> Self {
        match value {
            exec_kernels::StopScope::Project => Self::Project,
            exec_kernels::StopScope::Ticket => Self::Ticket,
        }
    }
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

    pub(crate) const fn to_kernel(self) -> policy_kernels::ActionType {
        match self {
            Self::ReadRepo => policy_kernels::ActionType::ReadRepo,
            Self::CreateBranch => policy_kernels::ActionType::CreateBranch,
            Self::PushCode => policy_kernels::ActionType::PushCode,
            Self::OpenPullRequest => policy_kernels::ActionType::OpenPullRequest,
            Self::CommentPullRequest => policy_kernels::ActionType::CommentPullRequest,
            Self::MergePullRequest => policy_kernels::ActionType::MergePullRequest,
            Self::RunTests => policy_kernels::ActionType::RunTests,
            Self::DeployStaging => policy_kernels::ActionType::DeployStaging,
            Self::DeployProduction => policy_kernels::ActionType::DeployProduction,
            Self::ModifyInfrastructure => policy_kernels::ActionType::ModifyInfrastructure,
            Self::ManageTickets => policy_kernels::ActionType::ManageTickets,
        }
    }

    pub(crate) const fn from_kernel(value: policy_kernels::ActionType) -> Self {
        match value {
            policy_kernels::ActionType::ReadRepo => Self::ReadRepo,
            policy_kernels::ActionType::CreateBranch => Self::CreateBranch,
            policy_kernels::ActionType::PushCode => Self::PushCode,
            policy_kernels::ActionType::OpenPullRequest => Self::OpenPullRequest,
            policy_kernels::ActionType::CommentPullRequest => Self::CommentPullRequest,
            policy_kernels::ActionType::MergePullRequest => Self::MergePullRequest,
            policy_kernels::ActionType::RunTests => Self::RunTests,
            policy_kernels::ActionType::DeployStaging => Self::DeployStaging,
            policy_kernels::ActionType::DeployProduction => Self::DeployProduction,
            policy_kernels::ActionType::ModifyInfrastructure => Self::ModifyInfrastructure,
            policy_kernels::ActionType::ManageTickets => Self::ManageTickets,
        }
    }

    /// Returns true when this action mutates infrastructure and requires exact-plan SHA approval.
    pub const fn requires_exact_plan_approval(self) -> bool {
        self.to_kernel().requires_exact_plan_approval()
    }

    /// Returns true when this action targets a repository and therefore requires an explicit
    /// [`crate::RepoIdentifier`] during policy authorization.
    pub const fn requires_repository(self) -> bool {
        self.to_kernel().requires_repository()
    }

    /// Returns true when this action targets a deployment or infrastructure environment and
    /// therefore requires an explicit [`crate::TargetEnvironment`] during policy authorization.
    pub const fn requires_environment(self) -> bool {
        self.to_kernel().requires_environment()
    }

    /// Returns true when this action mutates code, infrastructure, or deployment state.
    pub const fn is_mutating(self) -> bool {
        self.to_kernel().is_mutating()
    }

    /// Returns true when this action is high-impact (`MergePullRequest`, `DeployProduction`, or
    /// `ModifyInfrastructure`) and therefore cannot be delegated purely via supervisory
    /// [`ActionType::ManageTickets`] permission without the delegator also holding the action.
    pub const fn is_privileged(self) -> bool {
        self.to_kernel().is_privileged()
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

impl TerminalOutcome {
    pub(crate) const fn to_kernel(self) -> exec_kernels::TerminalOutcome {
        match self {
            Self::Completed => exec_kernels::TerminalOutcome::Completed,
            Self::Failed => exec_kernels::TerminalOutcome::Failed,
            Self::Cancelled => exec_kernels::TerminalOutcome::Cancelled,
        }
    }
}

impl From<TerminalOutcome> for ExecutionOutcome {
    fn from(value: TerminalOutcome) -> Self {
        Self::from_kernel(exec_kernels::ExecutionOutcome::from(value.to_kernel()))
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

    pub(crate) const fn to_kernel(self) -> exec_kernels::ExecutionOutcome {
        match self {
            Self::Running => exec_kernels::ExecutionOutcome::Running,
            Self::Cancelling => exec_kernels::ExecutionOutcome::Cancelling,
            Self::Completed => exec_kernels::ExecutionOutcome::Completed,
            Self::Failed => exec_kernels::ExecutionOutcome::Failed,
            Self::Cancelled => exec_kernels::ExecutionOutcome::Cancelled,
            Self::UnknownHold => exec_kernels::ExecutionOutcome::UnknownHold,
        }
    }

    pub(crate) const fn from_kernel(value: exec_kernels::ExecutionOutcome) -> Self {
        match value {
            exec_kernels::ExecutionOutcome::Running => Self::Running,
            exec_kernels::ExecutionOutcome::Cancelling => Self::Cancelling,
            exec_kernels::ExecutionOutcome::Completed => Self::Completed,
            exec_kernels::ExecutionOutcome::Failed => Self::Failed,
            exec_kernels::ExecutionOutcome::Cancelled => Self::Cancelled,
            exec_kernels::ExecutionOutcome::UnknownHold => Self::UnknownHold,
        }
    }

    /// Returns true when Dispatch may safely release the agent's active execution slot
    /// and ticket ownership lock.
    pub const fn allows_slot_release(self) -> bool {
        self.to_kernel().allows_slot_release()
    }

    /// Returns true when the execution still holds its agent and ticket ownership locks.
    pub const fn holds_ownership_lock(self) -> bool {
        self.to_kernel().holds_ownership_lock()
    }

    /// Returns true when the execution has reached a confirmed terminal state.
    pub const fn is_terminal(self) -> bool {
        self.to_kernel().is_terminal()
    }

    /// Returns true when Dispatch may automatically replay this execution.
    ///
    /// Safety invariant: no `ExecutionOutcome` (`Running`, `Cancelling`, `UnknownHold`,
    /// `Completed`, `Failed`, or `Cancelled`) auto-replays. In particular, `Cancelling` and
    /// `UnknownHold` are strictly forbidden from auto-replay to prevent duplicate side effects
    /// while remote state is unconfirmed; retrying after a confirmed `Failed` run requires
    /// scheduling a distinct execution attempt.
    pub const fn allows_auto_replay(self) -> bool {
        self.to_kernel().allows_auto_replay()
    }

    /// Returns true when explicit reconciliation is required before releasing locks.
    pub const fn requires_reconciliation(self) -> bool {
        self.to_kernel().requires_reconciliation()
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
