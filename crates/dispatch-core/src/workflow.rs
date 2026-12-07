use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Canonical 6-column workflow stages synchronized with per-team issue tracker states.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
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

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Backlog => "backlog",
            Self::Ready => "ready",
            Self::InProgress => "in_progress",
            Self::Blocked => "blocked",
            Self::InReview => "in_review",
            Self::Done => "done",
        }
    }
}

/// Distinguishes code-delivering tickets (which require merged PR + verification) from
/// non-code tickets (which require verification without requiring a merged PR).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TicketKind {
    #[default]
    Code,
    NonCode,
}

/// Blocker metadata retained while a ticket occupies the dedicated `Blocked` column.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockerState {
    pub reason: String,
    pub owner: String,
    pub next_action: String,
    pub prior_stage: TicketStage,
}

impl BlockerState {
    fn validate(&self) -> Result<(), WorkflowError> {
        if self.reason.trim().is_empty()
            || self.owner.trim().is_empty()
            || self.next_action.trim().is_empty()
        {
            return Err(WorkflowError::IncompleteBlockerMetadata);
        }
        if matches!(self.prior_stage, TicketStage::Blocked | TicketStage::Done) {
            return Err(WorkflowError::InvalidPriorStage);
        }
        Ok(())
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
    #[error("cannot complete ticket from stage {0:?}; expected InProgress or InReview")]
    InvalidCompletionStage(TicketStage),
    #[error("invalid stage transition from {from:?} to {to:?}")]
    InvalidTransition { from: TicketStage, to: TicketStage },
    #[error("blocked ticket must be unblocked via unblock() to restore its prior stage")]
    MustUnblockFirst,
    #[error("tickets must transition to Done via complete() so completion gates are enforced")]
    UseCompleteForDone,
    #[error(
        "code tickets cannot use complete_non_code(); a merged PR and verification are required"
    )]
    CodeTicketRequiresPrMerge,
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
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawTicketWorkflow")]
pub struct TicketWorkflow {
    stage: TicketStage,
    kind: TicketKind,
    blocker: Option<BlockerState>,
}

impl TryFrom<RawTicketWorkflow> for TicketWorkflow {
    type Error = WorkflowError;

    fn try_from(raw: RawTicketWorkflow) -> Result<Self, Self::Error> {
        match (raw.stage, raw.blocker) {
            (TicketStage::Blocked, Some(blocker)) => Self::new_blocked_with_kind(blocker, raw.kind),
            (TicketStage::Blocked, None) => Err(WorkflowError::BlockedRequiresMetadata),
            (_, Some(_)) => Err(WorkflowError::UnexpectedBlockerMetadata),
            (stage, None) => Ok(Self {
                stage,
                kind: raw.kind,
                blocker: None,
            }),
        }
    }
}

impl TicketWorkflow {
    /// Creates a code-ticket workflow in any non-`Blocked` stage.
    /// Use [`Self::new_blocked`] for blocked tickets.
    pub fn new(stage: TicketStage) -> Result<Self, WorkflowError> {
        Self::new_with_kind(stage, TicketKind::Code)
    }

    /// Creates a workflow with an explicit [`TicketKind`] in any non-`Blocked` stage.
    pub fn new_with_kind(stage: TicketStage, kind: TicketKind) -> Result<Self, WorkflowError> {
        if stage == TicketStage::Blocked {
            return Err(WorkflowError::BlockedRequiresMetadata);
        }
        Ok(Self {
            stage,
            kind,
            blocker: None,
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
        blocker.validate()?;
        Ok(Self {
            stage: TicketStage::Blocked,
            kind,
            blocker: Some(blocker),
        })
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
    /// [`Self::unblock`], and transitioning to `Done` must use [`Self::complete`] or
    /// [`Self::complete_non_code`].
    pub fn transition_to(&mut self, target: TicketStage) -> Result<(), WorkflowError> {
        if self.stage == TicketStage::Blocked {
            return Err(WorkflowError::MustUnblockFirst);
        }
        if target == TicketStage::Blocked {
            return Err(WorkflowError::BlockedRequiresMetadata);
        }
        if target == TicketStage::Done {
            return Err(WorkflowError::UseCompleteForDone);
        }

        let allowed = matches!(
            (self.stage, target),
            (TicketStage::Backlog, TicketStage::Ready)
                | (TicketStage::Ready, TicketStage::Backlog)
                | (TicketStage::Ready, TicketStage::InProgress)
                | (TicketStage::InProgress, TicketStage::Ready)
                | (TicketStage::InProgress, TicketStage::InReview)
                | (TicketStage::InReview, TicketStage::InProgress)
        );
        if !allowed {
            return Err(WorkflowError::InvalidTransition {
                from: self.stage,
                to: target,
            });
        }

        debug_assert!(self.blocker.is_none());
        self.stage = target;
        Ok(())
    }

    /// Advances a ticket from `Backlog` to `Ready`.
    pub fn mark_ready(&mut self) -> Result<(), WorkflowError> {
        self.transition_to(TicketStage::Ready)
    }

    /// Starts work on a `Ready` ticket, moving it to `InProgress`.
    pub fn start(&mut self) -> Result<(), WorkflowError> {
        if self.stage != TicketStage::Ready {
            return Err(WorkflowError::InvalidTransition {
                from: self.stage,
                to: TicketStage::InProgress,
            });
        }
        self.transition_to(TicketStage::InProgress)
    }

    /// Submits an `InProgress` ticket for review (`InReview`).
    pub fn submit_for_review(&mut self) -> Result<(), WorkflowError> {
        self.transition_to(TicketStage::InReview)
    }

    /// Returns an `InReview` ticket back to `InProgress` for rework after review feedback.
    pub fn request_changes(&mut self) -> Result<(), WorkflowError> {
        if self.stage != TicketStage::InReview {
            return Err(WorkflowError::InvalidTransition {
                from: self.stage,
                to: TicketStage::InProgress,
            });
        }
        self.transition_to(TicketStage::InProgress)
    }

    /// Moves a ticket into `Blocked` while remembering the previous stage for restoration.
    pub fn block(
        &mut self,
        reason: impl Into<String>,
        owner: impl Into<String>,
        next_action: impl Into<String>,
    ) -> Result<(), WorkflowError> {
        match self.stage {
            TicketStage::Blocked => return Err(WorkflowError::AlreadyBlocked),
            TicketStage::Done => return Err(WorkflowError::CannotBlockDone),
            _ => {}
        }

        let blocker = BlockerState {
            reason: reason.into(),
            owner: owner.into(),
            next_action: next_action.into(),
            prior_stage: self.stage,
        };
        blocker.validate()?;

        self.stage = TicketStage::Blocked;
        self.blocker = Some(blocker);
        Ok(())
    }

    /// Restores a blocked ticket to the stage it occupied before blocking.
    pub fn unblock(&mut self) -> Result<TicketStage, WorkflowError> {
        if self.stage != TicketStage::Blocked {
            return Err(WorkflowError::NotBlocked);
        }
        let blocker = self.blocker.take().ok_or(WorkflowError::NotBlocked)?;
        self.stage = blocker.prior_stage;
        Ok(self.stage)
    }

    /// Marks a ticket `Done` from `InProgress` or `InReview`.
    ///
    /// - [`TicketKind::Code`] tickets require `pr_merged && verified`.
    /// - [`TicketKind::NonCode`] tickets require `verified` and do not require `pr_merged`.
    pub fn complete(&mut self, pr_merged: bool, verified: bool) -> Result<(), WorkflowError> {
        if !matches!(self.stage, TicketStage::InProgress | TicketStage::InReview) {
            return Err(WorkflowError::InvalidCompletionStage(self.stage));
        }
        let satisfied = match self.kind {
            TicketKind::Code => pr_merged && verified,
            TicketKind::NonCode => verified,
        };
        if !satisfied {
            return Err(WorkflowError::CompletionRequirementsUnmet);
        }
        debug_assert!(self.blocker.is_none());
        self.stage = TicketStage::Done;
        Ok(())
    }

    /// Marks a [`TicketKind::NonCode`] ticket `Done` once verified without requiring a merged PR.
    pub fn complete_non_code(&mut self, verified: bool) -> Result<(), WorkflowError> {
        if self.kind != TicketKind::NonCode {
            return Err(WorkflowError::CodeTicketRequiresPrMerge);
        }
        self.complete(false, verified)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_stage_transitions_and_rework_loop() {
        let mut wf = TicketWorkflow::new(TicketStage::Backlog).expect("backlog");
        wf.mark_ready().expect("backlog -> ready");
        assert_eq!(wf.stage(), TicketStage::Ready);

        wf.transition_to(TicketStage::Backlog)
            .expect("ready -> backlog");
        assert_eq!(wf.stage(), TicketStage::Backlog);

        wf.mark_ready().expect("backlog -> ready");
        wf.start().expect("ready -> in_progress");
        assert_eq!(wf.stage(), TicketStage::InProgress);

        wf.transition_to(TicketStage::Ready)
            .expect("in_progress -> ready");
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
    fn invalid_stage_jumps_and_gate_bypasses_are_rejected() {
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
        assert_eq!(
            in_review.transition_to(TicketStage::InReview),
            Err(WorkflowError::MustUnblockFirst)
        );

        let mut done = TicketWorkflow::new(TicketStage::Done).expect("done");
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
    }

    #[test]
    fn blocking_requires_non_empty_metadata_and_rejects_done() {
        let mut wf = TicketWorkflow::new(TicketStage::Ready).expect("valid stage");
        assert_eq!(
            wf.block("", "owner", "respond"),
            Err(WorkflowError::IncompleteBlockerMetadata)
        );

        let mut done = TicketWorkflow::new(TicketStage::Done).expect("valid stage");
        assert_eq!(
            done.block("reason", "owner", "action"),
            Err(WorkflowError::CannotBlockDone)
        );
    }

    #[test]
    fn code_tickets_require_merge_and_verification() {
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
        wf.complete(true, true)
            .expect("complete after merge and verification");
        assert_eq!(wf.stage(), TicketStage::Done);

        let mut in_progress = TicketWorkflow::new(TicketStage::InProgress).expect("valid stage");
        in_progress
            .complete(true, true)
            .expect("complete directly from InProgress when verified");
        assert_eq!(in_progress.stage(), TicketStage::Done);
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
            Err(WorkflowError::InvalidCompletionStage(TicketStage::Blocked))
        );
        assert_eq!(blocked.stage(), TicketStage::Blocked);
        assert!(blocked.blocker().is_some());

        for stage in [TicketStage::Backlog, TicketStage::Ready, TicketStage::Done] {
            let mut wf = TicketWorkflow::new(stage).expect("valid stage");
            assert_eq!(
                wf.complete(true, true),
                Err(WorkflowError::InvalidCompletionStage(stage))
            );
            assert_eq!(wf.stage(), stage);
        }
    }
}
