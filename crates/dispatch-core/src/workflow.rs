use dispatch_kernels::domain::ticket_workflow as kernels;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use utoipa::ToSchema;

use crate::ids::GitCommitSha;
use crate::review::{PullRequestRef, ReviewGate, ReviewGateError, ReviewPolicy};

/// Canonical 6-column workflow stages synchronized with per-team issue tracker states.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum TicketStage {
    Backlog,
    Ready,
    InProgress,
    Blocked,
    InReview,
    Done,
}

impl TicketStage {
    pub const ALL: [Self; 6] = [
        Self::Backlog,
        Self::Ready,
        Self::InProgress,
        Self::Blocked,
        Self::InReview,
        Self::Done,
    ];

    pub(crate) const fn to_kernel(self) -> kernels::TicketStage {
        match self {
            Self::Backlog => kernels::TicketStage::Backlog,
            Self::Ready => kernels::TicketStage::Ready,
            Self::InProgress => kernels::TicketStage::InProgress,
            Self::Blocked => kernels::TicketStage::Blocked,
            Self::InReview => kernels::TicketStage::InReview,
            Self::Done => kernels::TicketStage::Done,
        }
    }

    pub(crate) const fn from_kernel(value: kernels::TicketStage) -> Self {
        match value {
            kernels::TicketStage::Backlog => Self::Backlog,
            kernels::TicketStage::Ready => Self::Ready,
            kernels::TicketStage::InProgress => Self::InProgress,
            kernels::TicketStage::Blocked => Self::Blocked,
            kernels::TicketStage::InReview => Self::InReview,
            kernels::TicketStage::Done => Self::Done,
        }
    }

    pub const fn as_str(self) -> &'static str {
        self.to_kernel().as_str()
    }
}

/// Distinguishes code-delivering tickets (which require merged PR + verification) from
/// non-code tickets (which require verification without requiring a merged PR).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum TicketKind {
    #[default]
    Code,
    NonCode,
}

impl TicketKind {
    pub(crate) const fn to_kernel(self) -> kernels::TicketKind {
        match self {
            Self::Code => kernels::TicketKind::Code,
            Self::NonCode => kernels::TicketKind::NonCode,
        }
    }

    pub(crate) const fn from_kernel(value: kernels::TicketKind) -> Self {
        match value {
            kernels::TicketKind::Code => Self::Code,
            kernels::TicketKind::NonCode => Self::NonCode,
        }
    }
}

/// Blocker metadata retained while a ticket occupies the dedicated `Blocked` column.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct BlockerState {
    pub reason: String,
    pub owner: String,
    pub next_action: String,
    pub prior_stage: TicketStage,
}

impl BlockerState {
    fn has_complete_metadata(&self) -> bool {
        !self.reason.trim().is_empty()
            && !self.owner.trim().is_empty()
            && !self.next_action.trim().is_empty()
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum WorkflowError {
    #[error("cannot block a ticket that is already blocked")]
    AlreadyBlocked,
    #[error("cannot block a completed ticket")]
    CannotBlockDone,
    #[error("blocked tickets must be constructed with blocker metadata")]
    BlockedRequiresMetadata,
    #[error("non-blocked tickets cannot retain blocker metadata")]
    UnexpectedBlockerMetadata,
    #[error("blocker prior_stage cannot be Blocked or Done")]
    InvalidPriorStage,
    #[error("ticket is not currently blocked")]
    NotBlocked,
    #[error("blocker reason, owner, and next action must not be empty")]
    IncompleteBlockerMetadata,
    #[error("ticket completion requirements are unmet")]
    CompletionRequirementsUnmet,
    #[error(
        "cannot complete {kind:?} ticket from stage {stage:?} ({})",
        match kind {
            TicketKind::Code => "expected InReview",
            TicketKind::NonCode => "expected InProgress or InReview",
        }
    )]
    InvalidCompletionStage {
        stage: TicketStage,
        kind: TicketKind,
    },
    #[error("invalid stage transition from {from:?} to {to:?}")]
    InvalidTransition { from: TicketStage, to: TicketStage },
    #[error("blocked ticket must be unblocked via unblock() to restore its prior stage")]
    MustUnblockFirst,
    #[error(
        "tickets must transition to Done via complete_code_with_gate() or complete_non_code() so completion gates are enforced"
    )]
    UseCompleteForDone,
    #[error(
        "code tickets cannot use complete_non_code(); a merged PR and verification are required"
    )]
    CodeTicketRequiresPrMerge,
    #[error("non-code tickets cannot use complete_code_with_gate()")]
    NonCodeTicketCannotUseReviewGate,
    #[error("review gate belongs to PR {actual:?}, expected {expected:?}")]
    PullRequestMismatch {
        expected: PullRequestRef,
        actual: PullRequestRef,
    },
    #[error("review gate rejected code ticket completion: {0}")]
    ReviewGate(#[from] ReviewGateError),
}

#[derive(Deserialize)]
struct RawTicketWorkflow {
    stage: TicketStage,
    #[serde(default)]
    kind: TicketKind,
    blocker: Option<BlockerState>,
}

/// Tracks a ticket's canonical workflow stage, kind, and remembered prior stage when blocked.
///
/// Invariant: `stage == TicketStage::Blocked` if and only if `blocker.is_some()` with valid
/// non-empty metadata and a non-Blocked, non-Done `prior_stage`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(try_from = "RawTicketWorkflow")]
pub struct TicketWorkflow {
    stage: TicketStage,
    kind: TicketKind,
    blocker: Option<BlockerState>,
}

impl TryFrom<RawTicketWorkflow> for TicketWorkflow {
    type Error = WorkflowError;

    fn try_from(raw: RawTicketWorkflow) -> Result<Self, Self::Error> {
        Self::restore(raw.stage, raw.kind, raw.blocker)
    }
}

fn map_workflow_kernel_error(err: kernels::WorkflowKernelError) -> WorkflowError {
    match err {
        kernels::WorkflowKernelError::AlreadyBlocked => WorkflowError::AlreadyBlocked,
        kernels::WorkflowKernelError::CannotBlockDone => WorkflowError::CannotBlockDone,
        kernels::WorkflowKernelError::BlockedRequiresMetadata => {
            WorkflowError::BlockedRequiresMetadata
        }
        kernels::WorkflowKernelError::UnexpectedBlockerMetadata => {
            WorkflowError::UnexpectedBlockerMetadata
        }
        kernels::WorkflowKernelError::InvalidPriorStage => WorkflowError::InvalidPriorStage,
        kernels::WorkflowKernelError::NotBlocked => WorkflowError::NotBlocked,
        kernels::WorkflowKernelError::IncompleteBlockerMetadata => {
            WorkflowError::IncompleteBlockerMetadata
        }
        kernels::WorkflowKernelError::CompletionRequirementsUnmet => {
            WorkflowError::CompletionRequirementsUnmet
        }
        kernels::WorkflowKernelError::InvalidCompletionStage { stage, kind } => {
            WorkflowError::InvalidCompletionStage {
                stage: TicketStage::from_kernel(stage),
                kind: TicketKind::from_kernel(kind),
            }
        }
        kernels::WorkflowKernelError::InvalidTransition { from, to } => {
            WorkflowError::InvalidTransition {
                from: TicketStage::from_kernel(from),
                to: TicketStage::from_kernel(to),
            }
        }
        kernels::WorkflowKernelError::MustUnblockFirst => WorkflowError::MustUnblockFirst,
        kernels::WorkflowKernelError::UseCompleteForDone => WorkflowError::UseCompleteForDone,
        kernels::WorkflowKernelError::CodeTicketRequiresPrMerge => {
            WorkflowError::CodeTicketRequiresPrMerge
        }
        kernels::WorkflowKernelError::NonCodeTicketCannotUseReviewGate => {
            WorkflowError::NonCodeTicketCannotUseReviewGate
        }
        kernels::WorkflowKernelError::PullRequestMismatch
        | kernels::WorkflowKernelError::ReviewGateBlocked => {
            unreachable!("PR and review-gate kernel errors are mapped explicitly by caller")
        }
    }
}

impl TicketWorkflow {
    fn stage_machine(&self) -> kernels::TicketStageMachine {
        let prior = self.blocker.as_ref().map(|b| b.prior_stage.to_kernel());
        let complete = self
            .blocker
            .as_ref()
            .is_some_and(BlockerState::has_complete_metadata);
        kernels::TicketStageMachine::from_persisted(
            self.stage.to_kernel(),
            self.kind.to_kernel(),
            prior,
            complete,
        )
        .expect("TicketWorkflow maintains valid TicketStageMachine invariant")
    }

    /// Creates a new code-ticket workflow in an active non-`Blocked`, non-`Done` stage.
    ///
    /// Use [`Self::new_blocked`] for blocked tickets, [`Self::complete_code_with_gate`] or
    /// [`Self::complete_non_code`] to reach `Done`, or [`Self::restore`] when hydrating a
    /// persisted workflow record.
    pub fn new(stage: TicketStage) -> Result<Self, WorkflowError> {
        Self::new_with_kind(stage, TicketKind::Code)
    }

    /// Creates a new workflow with an explicit [`TicketKind`] in a non-`Blocked`, non-`Done` stage.
    pub fn new_with_kind(stage: TicketStage, kind: TicketKind) -> Result<Self, WorkflowError> {
        let machine = kernels::TicketStageMachine::new(stage.to_kernel(), kind.to_kernel())
            .map_err(map_workflow_kernel_error)?;
        Ok(Self {
            stage: TicketStage::from_kernel(machine.stage()),
            kind: TicketKind::from_kernel(machine.kind()),
            blocker: None,
        })
    }

    /// Restores a persisted workflow record (including `Done` or `Blocked`) while enforcing the
    /// stage/blocker metadata invariant.
    pub fn restore(
        stage: TicketStage,
        kind: TicketKind,
        blocker: Option<BlockerState>,
    ) -> Result<Self, WorkflowError> {
        let prior = blocker.as_ref().map(|b| b.prior_stage.to_kernel());
        let complete = blocker
            .as_ref()
            .is_some_and(BlockerState::has_complete_metadata);
        let machine = kernels::TicketStageMachine::from_persisted(
            stage.to_kernel(),
            kind.to_kernel(),
            prior,
            complete,
        )
        .map_err(map_workflow_kernel_error)?;
        Ok(Self {
            stage: TicketStage::from_kernel(machine.stage()),
            kind: TicketKind::from_kernel(machine.kind()),
            blocker,
        })
    }

    /// Creates a code-ticket workflow already in `Blocked` with validated blocker metadata.
    pub fn new_blocked(blocker: BlockerState) -> Result<Self, WorkflowError> {
        Self::new_blocked_with_kind(blocker, TicketKind::Code)
    }

    /// Creates a workflow with explicit [`TicketKind`] already in `Blocked`.
    pub fn new_blocked_with_kind(
        blocker: BlockerState,
        kind: TicketKind,
    ) -> Result<Self, WorkflowError> {
        Self::restore(TicketStage::Blocked, kind, Some(blocker))
    }

    pub const fn stage(&self) -> TicketStage {
        self.stage
    }

    pub const fn kind(&self) -> TicketKind {
        self.kind
    }

    pub fn blocker(&self) -> Option<&BlockerState> {
        self.blocker.as_ref()
    }

    /// Performs a validated canonical stage transition across active workflow stages:
    /// `Backlog <-> Ready <-> InProgress <-> InReview`.
    ///
    /// Transitions into `Blocked` must use [`Self::block`], leaving `Blocked` must use
    /// [`Self::unblock`], and transitioning to `Done` must use
    /// [`Self::complete_code_with_gate`] or [`Self::complete_non_code`].
    pub fn transition_to(&mut self, target: TicketStage) -> Result<(), WorkflowError> {
        let mut machine = self.stage_machine();
        machine
            .transition_to(target.to_kernel())
            .map_err(map_workflow_kernel_error)?;
        debug_assert!(self.blocker.is_none());
        self.stage = TicketStage::from_kernel(machine.stage());
        Ok(())
    }

    /// Advances a ticket from `Backlog` to `Ready`.
    pub fn mark_ready(&mut self) -> Result<(), WorkflowError> {
        self.transition_from(TicketStage::Backlog, TicketStage::Ready)
    }

    /// Returns a `Ready` ticket back to `Backlog`.
    pub fn return_to_backlog(&mut self) -> Result<(), WorkflowError> {
        self.transition_from(TicketStage::Ready, TicketStage::Backlog)
    }

    /// Starts work on a `Ready` ticket, moving it to `InProgress`.
    pub fn start(&mut self) -> Result<(), WorkflowError> {
        self.transition_from(TicketStage::Ready, TicketStage::InProgress)
    }

    /// Returns an `InProgress` ticket back to `Ready`.
    pub fn return_to_ready(&mut self) -> Result<(), WorkflowError> {
        self.transition_from(TicketStage::InProgress, TicketStage::Ready)
    }

    /// Submits an `InProgress` ticket for review (`InReview`).
    pub fn submit_for_review(&mut self) -> Result<(), WorkflowError> {
        self.transition_from(TicketStage::InProgress, TicketStage::InReview)
    }

    /// Returns an `InReview` ticket back to `InProgress` for rework after review feedback.
    pub fn request_changes(&mut self) -> Result<(), WorkflowError> {
        self.transition_from(TicketStage::InReview, TicketStage::InProgress)
    }

    fn transition_from(
        &mut self,
        expected_from: TicketStage,
        target: TicketStage,
    ) -> Result<(), WorkflowError> {
        let mut machine = self.stage_machine();
        machine
            .transition_from(expected_from.to_kernel(), target.to_kernel())
            .map_err(map_workflow_kernel_error)?;
        self.stage = TicketStage::from_kernel(machine.stage());
        Ok(())
    }

    /// Moves a ticket into `Blocked` while remembering the previous stage for restoration.
    pub fn block(
        &mut self,
        reason: impl Into<String>,
        owner: impl Into<String>,
        next_action: impl Into<String>,
    ) -> Result<(), WorkflowError> {
        let mut machine = self.stage_machine();
        machine.can_block().map_err(map_workflow_kernel_error)?;

        let reason = reason.into();
        let owner = owner.into();
        let next_action = next_action.into();
        let metadata_complete =
            !reason.trim().is_empty() && !owner.trim().is_empty() && !next_action.trim().is_empty();

        let prior = machine
            .block(metadata_complete)
            .map_err(map_workflow_kernel_error)?;

        self.stage = TicketStage::from_kernel(machine.stage());
        self.blocker = Some(BlockerState {
            reason,
            owner,
            next_action,
            prior_stage: TicketStage::from_kernel(prior),
        });
        Ok(())
    }

    /// Restores a blocked ticket to the stage it occupied before blocking.
    pub fn unblock(&mut self) -> Result<TicketStage, WorkflowError> {
        let mut machine = self.stage_machine();
        let restored = machine.unblock().map_err(map_workflow_kernel_error)?;
        self.blocker = None;
        self.stage = TicketStage::from_kernel(restored);
        Ok(self.stage)
    }

    /// Marks a ticket `Done`.
    ///
    /// - `Blocked` tickets must be unblocked first (`WorkflowError::MustUnblockFirst`).
    /// - [`TicketKind::Code`] tickets must be in `InReview` and satisfy `pr_merged && verified`.
    /// - [`TicketKind::NonCode`] tickets may complete from `InProgress` or `InReview` when
    ///   `verified` is true without requiring `pr_merged`.
    #[cfg(test)]
    fn complete(&mut self, pr_merged: bool, verified: bool) -> Result<(), WorkflowError> {
        let mut machine = self.stage_machine();
        let input = match self.kind {
            TicketKind::Code => kernels::CompletionGateInput::CodeWithReviewGate {
                pr_matches: true,
                review_gate_ok: true,
                pr_merged,
                verified,
            },
            TicketKind::NonCode => kernels::CompletionGateInput::NonCode { verified },
        };
        machine
            .complete_with_gates(input)
            .map_err(map_workflow_kernel_error)?;
        debug_assert!(self.blocker.is_none());
        self.stage = TicketStage::from_kernel(machine.stage());
        Ok(())
    }

    /// Marks a [`TicketKind::Code`] ticket `Done` from `InReview` only when `gate` matches
    /// `expected_pr`, satisfies the authoritative `required_policy` on `expected_head_sha`,
    /// and both merge and verification succeeded.
    pub fn complete_code_with_gate(
        &mut self,
        expected_pr: &PullRequestRef,
        expected_head_sha: &GitCommitSha,
        required_policy: ReviewPolicy,
        gate: &ReviewGate,
        pr_merged: bool,
        verified: bool,
    ) -> Result<(), WorkflowError> {
        let pr_matches = gate.pr() == expected_pr;
        let review_gate_result = if pr_matches {
            gate.can_merge_with_policy(expected_head_sha, required_policy)
        } else {
            Ok(())
        };
        let mut machine = self.stage_machine();
        match machine.complete_with_gates(kernels::CompletionGateInput::CodeWithReviewGate {
            pr_matches,
            review_gate_ok: review_gate_result.is_ok(),
            pr_merged,
            verified,
        }) {
            Ok(()) => {
                debug_assert!(self.blocker.is_none());
                self.stage = TicketStage::from_kernel(machine.stage());
                Ok(())
            }
            Err(kernels::WorkflowKernelError::PullRequestMismatch) => {
                Err(WorkflowError::PullRequestMismatch {
                    expected: expected_pr.clone(),
                    actual: gate.pr().clone(),
                })
            }
            Err(kernels::WorkflowKernelError::ReviewGateBlocked) => {
                Err(WorkflowError::ReviewGate(review_gate_result.unwrap_err()))
            }
            Err(err) => Err(map_workflow_kernel_error(err)),
        }
    }

    /// Marks a [`TicketKind::NonCode`] ticket `Done` once verified without requiring a merged PR.
    pub fn complete_non_code(&mut self, verified: bool) -> Result<(), WorkflowError> {
        let mut machine = self.stage_machine();
        machine
            .complete_with_gates(kernels::CompletionGateInput::NonCode { verified })
            .map_err(map_workflow_kernel_error)?;
        debug_assert!(self.blocker.is_none());
        self.stage = TicketStage::from_kernel(machine.stage());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::ReviewVerdict;
    use crate::ids::ReviewId;
    use crate::policy::RepoIdentifier;
    use crate::review::{PullRequestRef, ReviewPolicy, ReviewRecord};

    #[test]
    fn canonical_stage_transitions_and_rework_loop() {
        let mut wf = TicketWorkflow::new(TicketStage::Backlog).expect("backlog");
        wf.mark_ready().expect("backlog -> ready");
        assert_eq!(wf.stage(), TicketStage::Ready);

        wf.return_to_backlog().expect("ready -> backlog");
        assert_eq!(wf.stage(), TicketStage::Backlog);

        wf.mark_ready().expect("backlog -> ready");
        wf.start().expect("ready -> in_progress");
        assert_eq!(wf.stage(), TicketStage::InProgress);

        // `mark_ready()` only advances Backlog -> Ready; demoting InProgress uses `return_to_ready`.
        assert_eq!(
            wf.mark_ready(),
            Err(WorkflowError::InvalidTransition {
                from: TicketStage::InProgress,
                to: TicketStage::Ready,
            })
        );
        wf.return_to_ready().expect("in_progress -> ready");
        wf.start().expect("ready -> in_progress");

        wf.submit_for_review().expect("in_progress -> in_review");
        assert_eq!(wf.stage(), TicketStage::InReview);

        wf.request_changes().expect("in_review -> in_progress");
        assert_eq!(wf.stage(), TicketStage::InProgress);

        wf.submit_for_review().expect("in_progress -> in_review");
        wf.complete(true, true).expect("in_review -> done");
        assert_eq!(wf.stage(), TicketStage::Done);
    }

    #[test]
    fn invalid_stage_jumps_done_construction_and_blocked_helpers_are_consistent() {
        assert_eq!(
            TicketWorkflow::new(TicketStage::Done),
            Err(WorkflowError::UseCompleteForDone)
        );
        let done_err = WorkflowError::UseCompleteForDone.to_string();
        assert!(done_err.contains("complete_code_with_gate()"));
        assert!(done_err.contains("complete_non_code()"));

        let mut backlog = TicketWorkflow::new(TicketStage::Backlog).expect("backlog");
        assert_eq!(
            backlog.transition_to(TicketStage::InProgress),
            Err(WorkflowError::InvalidTransition {
                from: TicketStage::Backlog,
                to: TicketStage::InProgress,
            })
        );
        assert_eq!(
            backlog.transition_to(TicketStage::Blocked),
            Err(WorkflowError::BlockedRequiresMetadata)
        );
        assert_eq!(
            backlog.transition_to(TicketStage::Done),
            Err(WorkflowError::UseCompleteForDone)
        );

        let mut in_review = TicketWorkflow::new(TicketStage::InReview).expect("in_review");
        assert_eq!(
            in_review.transition_to(TicketStage::Done),
            Err(WorkflowError::UseCompleteForDone)
        );
        assert_eq!(
            in_review.transition_to(TicketStage::Ready),
            Err(WorkflowError::InvalidTransition {
                from: TicketStage::InReview,
                to: TicketStage::Ready,
            })
        );

        in_review
            .block("Awaiting CI", "owner", "Retry CI")
            .expect("block");
        // Every stage transition helper reports MustUnblockFirst consistently while Blocked.
        assert_eq!(
            in_review.transition_to(TicketStage::InReview),
            Err(WorkflowError::MustUnblockFirst)
        );
        assert_eq!(in_review.mark_ready(), Err(WorkflowError::MustUnblockFirst));
        assert_eq!(in_review.start(), Err(WorkflowError::MustUnblockFirst));
        assert_eq!(
            in_review.submit_for_review(),
            Err(WorkflowError::MustUnblockFirst)
        );
        assert_eq!(
            in_review.request_changes(),
            Err(WorkflowError::MustUnblockFirst)
        );

        let mut done = TicketWorkflow::restore(TicketStage::Done, TicketKind::Code, None)
            .expect("restore done");
        assert_eq!(
            done.transition_to(TicketStage::InProgress),
            Err(WorkflowError::InvalidTransition {
                from: TicketStage::Done,
                to: TicketStage::InProgress,
            })
        );
    }

    #[test]
    fn block_and_unblock_preserves_prior_stage() {
        let mut wf = TicketWorkflow::new(TicketStage::InProgress).expect("valid stage");
        wf.block(
            "Awaiting scope expansion decision",
            "owner",
            "Review decision card",
        )
        .expect("block ticket");

        assert_eq!(wf.stage(), TicketStage::Blocked);
        let blocker = wf.blocker().expect("blocker metadata");
        assert_eq!(blocker.prior_stage, TicketStage::InProgress);

        let restored = wf.unblock().expect("unblock ticket");
        assert_eq!(restored, TicketStage::InProgress);
        assert_eq!(wf.stage(), TicketStage::InProgress);
        assert!(wf.blocker().is_none());
    }

    #[test]
    fn new_rejects_blocked_without_metadata_and_new_blocked_validates() {
        assert_eq!(
            TicketWorkflow::new(TicketStage::Blocked),
            Err(WorkflowError::BlockedRequiresMetadata)
        );

        let invalid_prior = BlockerState {
            reason: "waiting".into(),
            owner: "owner".into(),
            next_action: "decide".into(),
            prior_stage: TicketStage::Blocked,
        };
        assert_eq!(
            TicketWorkflow::new_blocked(invalid_prior),
            Err(WorkflowError::InvalidPriorStage)
        );

        let valid = BlockerState {
            reason: "waiting".into(),
            owner: "owner".into(),
            next_action: "decide".into(),
            prior_stage: TicketStage::Ready,
        };
        let mut wf = TicketWorkflow::new_blocked(valid).expect("valid blocked workflow");
        assert_eq!(wf.unblock().expect("unblock"), TicketStage::Ready);
    }

    #[test]
    fn deserialize_enforces_stage_and_blocker_invariant_and_defaults_kind() {
        let missing_blocker: Result<TicketWorkflow, _> =
            serde_json::from_str(r#"{"stage":"blocked","blocker":null}"#);
        assert!(missing_blocker.is_err());

        let unexpected_blocker: Result<TicketWorkflow, _> = serde_json::from_str(
            r#"{"stage":"ready","blocker":{"reason":"x","owner":"y","next_action":"z","prior_stage":"ready"}}"#,
        );
        assert!(unexpected_blocker.is_err());

        let valid: TicketWorkflow = serde_json::from_str(
            r#"{"stage":"blocked","blocker":{"reason":"x","owner":"y","next_action":"z","prior_stage":"in_progress"}}"#,
        )
        .expect("valid blocked json");
        assert_eq!(valid.stage(), TicketStage::Blocked);
        assert_eq!(valid.kind(), TicketKind::Code);

        let non_code: TicketWorkflow =
            serde_json::from_str(r#"{"stage":"in_progress","kind":"non_code","blocker":null}"#)
                .expect("valid non_code json");
        assert_eq!(non_code.kind(), TicketKind::NonCode);

        let restored_done: TicketWorkflow =
            serde_json::from_str(r#"{"stage":"done","kind":"code","blocker":null}"#)
                .expect("persisted done restores via serde");
        assert_eq!(restored_done.stage(), TicketStage::Done);
    }

    #[test]
    fn blocking_requires_non_empty_metadata_and_rejects_done() {
        let mut wf = TicketWorkflow::new(TicketStage::Ready).expect("valid stage");
        assert_eq!(
            wf.block("", "owner", "respond"),
            Err(WorkflowError::IncompleteBlockerMetadata)
        );

        let mut done = TicketWorkflow::restore(TicketStage::Done, TicketKind::Code, None)
            .expect("restore done");
        assert_eq!(
            done.block("reason", "owner", "action"),
            Err(WorkflowError::CannotBlockDone)
        );
    }

    #[test]
    fn code_tickets_require_merge_verification_and_support_review_gate_completion() {
        let mut wf = TicketWorkflow::new(TicketStage::InReview).expect("valid stage");
        assert_eq!(
            wf.complete(false, true),
            Err(WorkflowError::CompletionRequirementsUnmet)
        );
        assert_eq!(
            wf.complete(true, false),
            Err(WorkflowError::CompletionRequirementsUnmet)
        );
        assert_eq!(
            wf.complete_non_code(true),
            Err(WorkflowError::CodeTicketRequiresPrMerge)
        );

        let sha = GitCommitSha::parse("a".repeat(40)).unwrap();
        let pr = PullRequestRef::new(RepoIdentifier::parse("acme/dispatch").unwrap(), 7).unwrap();
        let other_pr =
            PullRequestRef::new(RepoIdentifier::parse("acme/dispatch").unwrap(), 99).unwrap();
        let policy_one = ReviewPolicy::default();
        let policy_two = ReviewPolicy::new(2, true).unwrap();
        let mut gate = ReviewGate::new(pr.clone(), "author", sha.clone(), policy_one).unwrap();

        // Locked review gate blocks `complete_code_with_gate`.
        assert!(matches!(
            wf.complete_code_with_gate(&pr, &sha, policy_one, &gate, true, true),
            Err(WorkflowError::ReviewGate(
                ReviewGateError::MergeBlocked { .. }
            ))
        ));

        gate.record_review_for_current_generation(
            ReviewRecord::new(
                ReviewId::new("rev_1").unwrap(),
                pr.clone(),
                "reviewer",
                sha.clone(),
                ReviewVerdict::Approve,
                1,
                "lgtm",
            )
            .unwrap(),
        )
        .unwrap();

        // Stricter authoritative policy (2 approvals) overrides a looser embedded gate policy (1).
        assert!(matches!(
            wf.complete_code_with_gate(&pr, &sha, policy_two, &gate, true, true),
            Err(WorkflowError::ReviewGate(
                ReviewGateError::MergeBlocked { .. }
            ))
        ));

        // Passing gate for a DIFFERENT PR sharing the same SHA is rejected.
        assert_eq!(
            wf.complete_code_with_gate(&other_pr, &sha, policy_one, &gate, true, true),
            Err(WorkflowError::PullRequestMismatch {
                expected: other_pr,
                actual: pr.clone(),
            })
        );

        wf.complete_code_with_gate(&pr, &sha, policy_one, &gate, true, true)
            .expect("complete after review gate unlock, merge, and verification");
        assert_eq!(wf.stage(), TicketStage::Done);

        // Code tickets cannot skip InReview via either complete() or complete_code_with_gate().
        let mut in_progress = TicketWorkflow::new(TicketStage::InProgress).expect("valid stage");
        let err = in_progress.complete(true, true).unwrap_err();
        assert_eq!(
            err,
            WorkflowError::InvalidCompletionStage {
                stage: TicketStage::InProgress,
                kind: TicketKind::Code,
            }
        );
        assert!(err.to_string().contains("expected InReview"));
        assert_eq!(
            in_progress.complete_code_with_gate(&pr, &sha, policy_one, &gate, true, true),
            Err(WorkflowError::InvalidCompletionStage {
                stage: TicketStage::InProgress,
                kind: TicketKind::Code,
            })
        );
    }

    #[test]
    fn non_code_tickets_complete_without_pr_merge_when_verified() {
        let mut wf = TicketWorkflow::new_with_kind(TicketStage::InProgress, TicketKind::NonCode)
            .expect("non-code ticket");
        assert_eq!(
            wf.complete_non_code(false),
            Err(WorkflowError::CompletionRequirementsUnmet)
        );
        wf.complete_non_code(true)
            .expect("non-code completes when verified");
        assert_eq!(wf.stage(), TicketStage::Done);

        let mut in_review =
            TicketWorkflow::new_with_kind(TicketStage::InReview, TicketKind::NonCode)
                .expect("non-code ticket");
        in_review
            .complete(false, true)
            .expect("non-code completes via complete() without pr_merged");
        assert_eq!(in_review.stage(), TicketStage::Done);
    }

    #[test]
    fn complete_rejects_blocked_and_non_active_stages() {
        let mut blocked = TicketWorkflow::new(TicketStage::InProgress).expect("valid stage");
        blocked
            .block("Waiting on approval", "owner", "Approve PR")
            .expect("block ticket");

        assert_eq!(
            blocked.complete(true, true),
            Err(WorkflowError::MustUnblockFirst)
        );
        assert_eq!(blocked.stage(), TicketStage::Blocked);
        assert!(blocked.blocker().is_some());

        for stage in [TicketStage::Backlog, TicketStage::Ready, TicketStage::Done] {
            let mut wf =
                TicketWorkflow::restore(stage, TicketKind::Code, None).expect("restore stage");
            assert_eq!(
                wf.complete(true, true),
                Err(WorkflowError::InvalidCompletionStage {
                    stage,
                    kind: TicketKind::Code,
                })
            );
            assert_eq!(wf.stage(), stage);
        }
    }

    #[test]
    fn block_prechecks_stage_before_evaluating_into_string_conversions() {
        struct PanicIntoString;
        impl From<PanicIntoString> for String {
            fn from(_: PanicIntoString) -> Self {
                panic!("block() must reject Done/Blocked before converting Into<String> arguments");
            }
        }

        let mut done = TicketWorkflow::restore(TicketStage::Done, TicketKind::Code, None)
            .expect("restore done");
        assert_eq!(
            done.block(PanicIntoString, PanicIntoString, PanicIntoString),
            Err(WorkflowError::CannotBlockDone)
        );

        let mut blocked = TicketWorkflow::new(TicketStage::Ready).expect("ready");
        blocked
            .block("waiting", "owner", "unblock")
            .expect("block ready");
        assert_eq!(
            blocked.block(PanicIntoString, PanicIntoString, PanicIntoString),
            Err(WorkflowError::AlreadyBlocked)
        );
    }
}
