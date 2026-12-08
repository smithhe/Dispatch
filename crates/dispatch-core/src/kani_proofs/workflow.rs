use crate::workflow::{TicketKind, TicketStage, TicketWorkflow, WorkflowError};

fn any_stage() -> TicketStage {
    let idx: u8 = kani::any();
    kani::assume((idx as usize) < TicketStage::ALL.len());
    TicketStage::ALL[idx as usize]
}

fn any_kind() -> TicketKind {
    if kani::any::<bool>() {
        TicketKind::Code
    } else {
        TicketKind::NonCode
    }
}

/// Direct production proof over `crates/dispatch-core/src/workflow.rs::TicketWorkflow`:
/// verifies constructor invariants, canonical stage transitions, and Code vs NonCode
/// completion gates across ALL symbolic `(stage, kind, target, pr_merged, verified)` tuples.
#[kani::proof]
#[kani::unwind(4)]
fn verify_ticket_workflow_transitions_and_completion_gates() {
    let initial = any_stage();
    let kind = any_kind();

    match TicketWorkflow::new_with_kind(initial, kind) {
        Err(WorkflowError::BlockedRequiresMetadata) => {
            assert!(initial == TicketStage::Blocked);
        }
        Err(WorkflowError::UseCompleteForDone) => {
            assert!(initial == TicketStage::Done);
        }
        Ok(mut wf) => {
            assert!(initial != TicketStage::Blocked && initial != TicketStage::Done);
            assert!(wf.blocker().is_none());

            // Arbitrary transition_to never enters Blocked or Done directly.
            let target = any_stage();
            let mut wf_move = wf.clone();
            match wf_move.transition_to(target) {
                Ok(()) => {
                    assert!(target != TicketStage::Blocked && target != TicketStage::Done);
                    assert!(wf_move.stage() == target);
                    assert!(wf_move.blocker().is_none());
                }
                Err(WorkflowError::BlockedRequiresMetadata) => {
                    assert!(target == TicketStage::Blocked);
                }
                Err(WorkflowError::UseCompleteForDone) => {
                    assert!(target == TicketStage::Done);
                }
                Err(WorkflowError::InvalidTransition { .. }) => {
                    assert!(wf_move.stage() == initial);
                }
                Err(_) => unreachable!(),
            }

            // Completion gate enforces Code (InReview + pr_merged && verified) vs
            // NonCode ((InProgress | InReview) + verified).
            let pr_merged: bool = kani::any();
            let verified: bool = kani::any();
            match wf.complete(pr_merged, verified) {
                Ok(()) => {
                    assert!(wf.stage() == TicketStage::Done);
                    assert!(verified);
                    if kind == TicketKind::Code {
                        assert!(initial == TicketStage::InReview && pr_merged);
                    } else {
                        assert!(matches!(
                            initial,
                            TicketStage::InProgress | TicketStage::InReview
                        ));
                    }
                }
                Err(WorkflowError::InvalidCompletionStage { .. }) => {
                    if kind == TicketKind::Code {
                        assert!(initial != TicketStage::InReview);
                    } else {
                        assert!(!matches!(
                            initial,
                            TicketStage::InProgress | TicketStage::InReview
                        ));
                    }
                    assert!(wf.stage() == initial);
                }
                Err(WorkflowError::CompletionRequirementsUnmet) => {
                    if kind == TicketKind::Code {
                        assert!(!(pr_merged && verified));
                    } else {
                        assert!(!verified);
                    }
                    assert!(wf.stage() == initial);
                }
                Err(_) => unreachable!(),
            }
        }
        Err(_) => unreachable!(),
    }
}
