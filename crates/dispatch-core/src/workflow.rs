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

#[derive(Debug, Error, PartialEq, Eq)]
pub enum WorkflowError {
    #[error("cannot block a ticket that is already blocked")]
    AlreadyBlocked,
    #[error("cannot block a completed ticket")]
    CannotBlockDone,
    #[error("ticket is not currently blocked")]
    NotBlocked,
    #[error("blocker reason, owner, and next action must not be empty")]
    IncompleteBlockerMetadata,
    #[error("code tickets require merged PR and verification before marking Done")]
    CompletionRequirementsUnmet,
}

/// Tracks a ticket's canonical workflow stage and remembers its prior stage when blocked.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TicketWorkflow {
    stage: TicketStage,
    blocker: Option<BlockerState>,
}

impl TicketWorkflow {
    pub const fn new(stage: TicketStage) -> Self {
        Self {
            stage,
            blocker: None,
        }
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

        let reason = reason.into();
        let owner = owner.into();
        let next_action = next_action.into();
        if reason.trim().is_empty() || owner.trim().is_empty() || next_action.trim().is_empty() {
            return Err(WorkflowError::IncompleteBlockerMetadata);
        }

        let prior_stage = self.stage;
        self.stage = TicketStage::Blocked;
        self.blocker = Some(BlockerState {
            reason,
            owner,
            next_action,
            prior_stage,
        });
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

    /// Marks a ticket `Done` only when merge and verification requirements have been satisfied.
    pub fn complete(&mut self, pr_merged: bool, verified: bool) -> Result<(), WorkflowError> {
        if !pr_merged || !verified {
            return Err(WorkflowError::CompletionRequirementsUnmet);
        }
        self.stage = TicketStage::Done;
        self.blocker = None;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn block_and_unblock_preserves_prior_stage() {
        let mut wf = TicketWorkflow::new(TicketStage::InProgress);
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
    fn blocking_requires_non_empty_metadata_and_rejects_done() {
        let mut wf = TicketWorkflow::new(TicketStage::Ready);
        assert_eq!(
            wf.block("", "owner", "respond"),
            Err(WorkflowError::IncompleteBlockerMetadata)
        );

        let mut done = TicketWorkflow::new(TicketStage::Done);
        assert_eq!(
            done.block("reason", "owner", "action"),
            Err(WorkflowError::CannotBlockDone)
        );
    }

    #[test]
    fn done_requires_merge_and_verification() {
        let mut wf = TicketWorkflow::new(TicketStage::InReview);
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
    }
}
