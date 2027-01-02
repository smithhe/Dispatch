//! Pure `Copy`, allocation-free ticket workflow stage state machine kernel.

/// Canonical 6-column workflow stages synchronized with per-team issue tracker states.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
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

/// Distinguishes code-delivering tickets from non-code tickets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TicketKind {
    Code,
    NonCode,
}

/// Pure `Copy` gate results supplied to [`TicketStageMachine::complete_with_gates`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompletionGateInput {
    /// Code-ticket completion guarded by PR match, head-SHA + review-gate unlock,
    /// merge confirmation, and verification.
    CodeWithReviewGate {
        pr_matches: bool,
        review_gate_ok: bool,
        pr_merged: bool,
        verified: bool,
    },
    /// Non-code ticket completion guarded by verification without requiring a merged PR.
    NonCode { verified: bool },
}

/// Fail-closed rejection reasons returned by [`TicketStageMachine`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkflowKernelError {
    AlreadyBlocked,
    CannotBlockDone,
    BlockedRequiresMetadata,
    UnexpectedBlockerMetadata,
    InvalidPriorStage,
    NotBlocked,
    IncompleteBlockerMetadata,
    CompletionRequirementsUnmet,
    InvalidCompletionStage {
        stage: TicketStage,
        kind: TicketKind,
    },
    InvalidTransition {
        from: TicketStage,
        to: TicketStage,
    },
    MustUnblockFirst,
    UseCompleteForDone,
    CodeTicketRequiresPrMerge,
    NonCodeTicketCannotUseReviewGate,
    PullRequestMismatch,
    ReviewGateBlocked,
}

/// Pure `Copy` ticket workflow stage state machine with zero `String`/`Vec` drop glue.
///
/// Invariant: `self.stage == TicketStage::Blocked` iff `self.prior_stage.is_some()` and
/// `prior_stage` is neither `Blocked` nor `Done`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TicketStageMachine {
    stage: TicketStage,
    kind: TicketKind,
    prior_stage: Option<TicketStage>,
}

impl TicketStageMachine {
    /// Creates a new workflow state machine in an active non-`Blocked`, non-`Done` stage.
    pub const fn new(stage: TicketStage, kind: TicketKind) -> Result<Self, WorkflowKernelError> {
        match stage {
            TicketStage::Blocked => Err(WorkflowKernelError::BlockedRequiresMetadata),
            TicketStage::Done => Err(WorkflowKernelError::UseCompleteForDone),
            _ => Ok(Self {
                stage,
                kind,
                prior_stage: None,
            }),
        }
    }

    /// Restores a persisted workflow state machine (including `Done` or `Blocked`) while
    /// enforcing the exact stage/blocker invariant.
    pub const fn from_persisted(
        stage: TicketStage,
        kind: TicketKind,
        prior_stage: Option<TicketStage>,
        blocker_metadata_complete: bool,
    ) -> Result<Self, WorkflowKernelError> {
        match (stage, prior_stage) {
            (TicketStage::Blocked, Some(prior)) => {
                if !blocker_metadata_complete {
                    return Err(WorkflowKernelError::IncompleteBlockerMetadata);
                }
                if matches!(prior, TicketStage::Blocked | TicketStage::Done) {
                    return Err(WorkflowKernelError::InvalidPriorStage);
                }
                Ok(Self {
                    stage: TicketStage::Blocked,
                    kind,
                    prior_stage: Some(prior),
                })
            }
            (TicketStage::Blocked, None) => Err(WorkflowKernelError::BlockedRequiresMetadata),
            (_, Some(_)) => Err(WorkflowKernelError::UnexpectedBlockerMetadata),
            (stage, None) => Ok(Self {
                stage,
                kind,
                prior_stage: None,
            }),
        }
    }

    pub const fn stage(self) -> TicketStage {
        self.stage
    }

    pub const fn kind(self) -> TicketKind {
        self.kind
    }

    pub const fn prior_stage(self) -> Option<TicketStage> {
        self.prior_stage
    }

    /// Performs a validated canonical stage transition across active stages:
    /// `Backlog <-> Ready <-> InProgress <-> InReview`.
    pub const fn transition_to(&mut self, target: TicketStage) -> Result<(), WorkflowKernelError> {
        if matches!(self.stage, TicketStage::Blocked) {
            return Err(WorkflowKernelError::MustUnblockFirst);
        }
        if matches!(target, TicketStage::Blocked) {
            return Err(WorkflowKernelError::BlockedRequiresMetadata);
        }
        if matches!(target, TicketStage::Done) {
            return Err(WorkflowKernelError::UseCompleteForDone);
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
            return Err(WorkflowKernelError::InvalidTransition {
                from: self.stage,
                to: target,
            });
        }

        self.stage = target;
        Ok(())
    }

    /// Advances from an expected active source stage to `target`.
    pub const fn transition_from(
        &mut self,
        expected_from: TicketStage,
        target: TicketStage,
    ) -> Result<(), WorkflowKernelError> {
        if matches!(self.stage, TicketStage::Blocked) {
            return Err(WorkflowKernelError::MustUnblockFirst);
        }
        if !matches!(
            (self.stage, expected_from),
            (TicketStage::Backlog, TicketStage::Backlog)
                | (TicketStage::Ready, TicketStage::Ready)
                | (TicketStage::InProgress, TicketStage::InProgress)
                | (TicketStage::InReview, TicketStage::InReview)
                | (TicketStage::Done, TicketStage::Done)
        ) {
            return Err(WorkflowKernelError::InvalidTransition {
                from: self.stage,
                to: target,
            });
        }
        self.transition_to(target)
    }

    /// Checks whether the current stage is eligible to enter `Blocked` before evaluating
    /// or allocating blocker metadata.
    pub const fn can_block(self) -> Result<(), WorkflowKernelError> {
        match self.stage {
            TicketStage::Blocked => Err(WorkflowKernelError::AlreadyBlocked),
            TicketStage::Done => Err(WorkflowKernelError::CannotBlockDone),
            _ => Ok(()),
        }
    }

    /// Moves an active ticket into `Blocked`, remembering its prior stage for restoration.
    pub const fn block(
        &mut self,
        blocker_metadata_complete: bool,
    ) -> Result<TicketStage, WorkflowKernelError> {
        if let Err(err) = self.can_block() {
            return Err(err);
        }
        if !blocker_metadata_complete {
            return Err(WorkflowKernelError::IncompleteBlockerMetadata);
        }
        let prior = self.stage;
        self.stage = TicketStage::Blocked;
        self.prior_stage = Some(prior);
        Ok(prior)
    }

    /// Restores a blocked ticket back to the stage it occupied before blocking.
    pub const fn unblock(&mut self) -> Result<TicketStage, WorkflowKernelError> {
        if !matches!(self.stage, TicketStage::Blocked) {
            return Err(WorkflowKernelError::NotBlocked);
        }
        let Some(prior) = self.prior_stage else {
            return Err(WorkflowKernelError::NotBlocked);
        };
        self.stage = prior;
        self.prior_stage = None;
        Ok(prior)
    }

    /// Transitions a ticket to `Done` once all stage, kind, review-gate, merge, and verification
    /// gates are satisfied.
    pub const fn complete_with_gates(
        &mut self,
        gates: CompletionGateInput,
    ) -> Result<(), WorkflowKernelError> {
        match gates {
            CompletionGateInput::NonCode { verified } => {
                if !matches!(self.kind, TicketKind::NonCode) {
                    return Err(WorkflowKernelError::CodeTicketRequiresPrMerge);
                }
                if matches!(self.stage, TicketStage::Blocked) {
                    return Err(WorkflowKernelError::MustUnblockFirst);
                }
                if !matches!(self.stage, TicketStage::InProgress | TicketStage::InReview) {
                    return Err(WorkflowKernelError::InvalidCompletionStage {
                        stage: self.stage,
                        kind: self.kind,
                    });
                }
                if !verified {
                    return Err(WorkflowKernelError::CompletionRequirementsUnmet);
                }
                self.stage = TicketStage::Done;
                Ok(())
            }
            CompletionGateInput::CodeWithReviewGate {
                pr_matches,
                review_gate_ok,
                pr_merged,
                verified,
            } => {
                if matches!(self.stage, TicketStage::Blocked) {
                    return Err(WorkflowKernelError::MustUnblockFirst);
                }
                if !matches!(self.kind, TicketKind::Code) {
                    return Err(WorkflowKernelError::NonCodeTicketCannotUseReviewGate);
                }
                if !matches!(self.stage, TicketStage::InReview) {
                    return Err(WorkflowKernelError::InvalidCompletionStage {
                        stage: self.stage,
                        kind: self.kind,
                    });
                }
                if !pr_matches {
                    return Err(WorkflowKernelError::PullRequestMismatch);
                }
                if !review_gate_ok {
                    return Err(WorkflowKernelError::ReviewGateBlocked);
                }
                if !(pr_merged && verified) {
                    return Err(WorkflowKernelError::CompletionRequirementsUnmet);
                }
                self.stage = TicketStage::Done;
                Ok(())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn block_unblock_and_code_completion_roundtrip() {
        let mut wf = TicketStageMachine::new(TicketStage::InProgress, TicketKind::Code)
            .expect("valid stage");
        assert_eq!(wf.block(true), Ok(TicketStage::InProgress));
        assert_eq!(wf.stage(), TicketStage::Blocked);
        assert_eq!(wf.unblock(), Ok(TicketStage::InProgress));
        wf.transition_to(TicketStage::InReview).expect("to review");
        assert_eq!(
            wf.complete_with_gates(CompletionGateInput::CodeWithReviewGate {
                pr_matches: true,
                review_gate_ok: false,
                pr_merged: true,
                verified: true,
            }),
            Err(WorkflowKernelError::ReviewGateBlocked)
        );
        wf.complete_with_gates(CompletionGateInput::CodeWithReviewGate {
            pr_matches: true,
            review_gate_ok: true,
            pr_merged: true,
            verified: true,
        })
        .expect("complete code");
        assert_eq!(wf.stage(), TicketStage::Done);
    }
}
