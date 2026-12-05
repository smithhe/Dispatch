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
    #[error("code tickets require merged PR and verification before marking Done")]
    CompletionRequirementsUnmet,
    #[error("cannot complete ticket from stage {0:?}; expected InProgress or InReview")]
    InvalidCompletionStage(TicketStage),
}

#[derive(Deserialize)]
struct RawTicketWorkflow {
    stage: TicketStage,
    blocker: Option<BlockerState>,
}

/// Tracks a ticket's canonical workflow stage and remembers its prior stage when blocked.
///
/// Invariant: `stage == TicketStage::Blocked` if and only if `blocker.is_some()` with valid
/// non-empty metadata and a non-Blocked, non-Done `prior_stage`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawTicketWorkflow")]
pub struct TicketWorkflow {
    stage: TicketStage,
    blocker: Option<BlockerState>,
}

impl TryFrom<RawTicketWorkflow> for TicketWorkflow {
    type Error = WorkflowError;

    fn try_from(raw: RawTicketWorkflow) -> Result<Self, Self::Error> {
        match (raw.stage, raw.blocker) {
            (TicketStage::Blocked, Some(blocker)) => Self::new_blocked(blocker),
            (TicketStage::Blocked, None) => Err(WorkflowError::BlockedRequiresMetadata),
            (_, Some(_)) => Err(WorkflowError::UnexpectedBlockerMetadata),
            (stage, None) => Ok(Self {
                stage,
                blocker: None,
            }),
        }
    }
}

impl TicketWorkflow {
    /// Creates a workflow in any non-`Blocked` stage. Use [`Self::new_blocked`] for blocked tickets.
    pub fn new(stage: TicketStage) -> Result<Self, WorkflowError> {
        if stage == TicketStage::Blocked {
            return Err(WorkflowError::BlockedRequiresMetadata);
        }
        Ok(Self {
            stage,
            blocker: None,
        })
    }

    /// Creates a workflow already in the `Blocked` stage with validated blocker metadata.
    pub fn new_blocked(blocker: BlockerState) -> Result<Self, WorkflowError> {
        blocker.validate()?;
        Ok(Self {
            stage: TicketStage::Blocked,
            blocker: Some(blocker),
        })
    }

    pub const fn stage(&self) -> TicketStage {
        self.stage
    }

    pub fn blocker(&self) -> Option<&BlockerState> {
        self.blocker.as_ref()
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

    /// Marks a ticket `Done` only from `InProgress` or `InReview` when merge and verification
    /// requirements have been satisfied.
    pub fn complete(&mut self, pr_merged: bool, verified: bool) -> Result<(), WorkflowError> {
        if !matches!(self.stage, TicketStage::InProgress | TicketStage::InReview) {
            return Err(WorkflowError::InvalidCompletionStage(self.stage));
        }
        if !pr_merged || !verified {
            return Err(WorkflowError::CompletionRequirementsUnmet);
        }
        debug_assert!(self.blocker.is_none());
        self.stage = TicketStage::Done;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
    fn deserialize_enforces_stage_and_blocker_invariant() {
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
    fn done_requires_merge_and_verification() {
        let mut wf = TicketWorkflow::new(TicketStage::InReview).expect("valid stage");
        assert_eq!(
            wf.complete(false, true),
            Err(WorkflowError::CompletionRequirementsUnmet)
        );
        assert_eq!(
            wf.complete(true, false),
            Err(WorkflowError::CompletionRequirementsUnmet)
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
