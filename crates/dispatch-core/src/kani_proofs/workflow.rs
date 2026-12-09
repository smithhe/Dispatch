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

/// Direct production proof over `TicketWorkflow::restore(..., None)`:
/// rejects `Blocked` without blocker metadata, preserves `(stage, kind)` for all other stages,
/// and verifies restored `Done` workflows reject all `transition_to` and `complete_non_code` calls.
#[kani::proof]
#[kani::unwind(4)]
fn verify_ticket_workflow_restore_without_blocker() {
    let initial = any_stage();
    let kind = any_kind();

    match TicketWorkflow::restore(initial, kind, None) {
        Err(WorkflowError::BlockedRequiresMetadata) => {
            assert!(initial == TicketStage::Blocked);
        }
        Ok(mut wf_restored) => {
            assert!(initial != TicketStage::Blocked);
            assert!(wf_restored.stage() == initial);
            assert!(wf_restored.kind() == kind);
            assert!(wf_restored.blocker().is_none());

            if initial == TicketStage::Done {
                let target = any_stage();
                let mut wf_move = wf_restored.clone();
                match wf_move.transition_to(target) {
                    Err(WorkflowError::BlockedRequiresMetadata) => {
                        assert!(target == TicketStage::Blocked);
                    }
                    Err(WorkflowError::UseCompleteForDone) => {
                        assert!(target == TicketStage::Done);
                    }
                    Err(WorkflowError::InvalidTransition { from, to }) => {
                        assert!(from == TicketStage::Done && to == target);
                    }
                    _ => unreachable!(),
                }
                assert!(wf_move.stage() == TicketStage::Done);

                let verified: bool = kani::any();
                match wf_restored.complete_non_code(verified) {
                    Err(WorkflowError::CodeTicketRequiresPrMerge) => {
                        assert!(kind == TicketKind::Code);
                    }
                    Err(WorkflowError::InvalidCompletionStage {
                        stage,
                        kind: err_kind,
                    }) => {
                        assert!(kind == TicketKind::NonCode);
                        assert!(stage == TicketStage::Done && err_kind == TicketKind::NonCode);
                    }
                    _ => unreachable!(),
                }
                assert!(wf_restored.stage() == TicketStage::Done);
            }
        }
        Err(_) => unreachable!(),
    }
}

/// Direct production proof over `crates/dispatch-core/src/workflow.rs::TicketWorkflow`:
/// verifies constructor invariants, canonical stage transitions, and
/// `complete_non_code` fail-closed guards across ALL symbolic `(stage, kind, target, verified)`.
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

            // Arbitrary transition_to enforces the exact 6-edge canonical transition graph
            // (`Backlog <-> Ready <-> InProgress <-> InReview`) and never enters Blocked or Done.
            let target = any_stage();
            let expected_allowed = matches!(
                (initial, target),
                (TicketStage::Backlog, TicketStage::Ready)
                    | (TicketStage::Ready, TicketStage::Backlog)
                    | (TicketStage::Ready, TicketStage::InProgress)
                    | (TicketStage::InProgress, TicketStage::Ready)
                    | (TicketStage::InProgress, TicketStage::InReview)
                    | (TicketStage::InReview, TicketStage::InProgress)
            );
            let mut wf_move = wf.clone();
            match wf_move.transition_to(target) {
                Ok(()) => {
                    assert!(expected_allowed);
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
                Err(WorkflowError::InvalidTransition { from, to }) => {
                    assert!(!expected_allowed);
                    assert!(from == initial && to == target);
                    assert!(wf_move.stage() == initial);
                }
                Err(_) => unreachable!(),
            }

            // `complete_non_code` always rejects Code tickets and enforces
            // `(InProgress | InReview) && verified` for NonCode tickets.
            let verified: bool = kani::any();
            match wf.complete_non_code(verified) {
                Ok(()) => {
                    assert!(kind == TicketKind::NonCode);
                    assert!(verified);
                    assert!(matches!(
                        initial,
                        TicketStage::InProgress | TicketStage::InReview
                    ));
                    assert!(wf.stage() == TicketStage::Done);
                }
                Err(WorkflowError::CodeTicketRequiresPrMerge) => {
                    assert!(kind == TicketKind::Code);
                    assert!(wf.stage() == initial);
                }
                Err(WorkflowError::InvalidCompletionStage { .. }) => {
                    assert!(kind == TicketKind::NonCode);
                    assert!(!matches!(
                        initial,
                        TicketStage::InProgress | TicketStage::InReview
                    ));
                    assert!(wf.stage() == initial);
                }
                Err(WorkflowError::CompletionRequirementsUnmet) => {
                    assert!(kind == TicketKind::NonCode);
                    assert!(!verified);
                    assert!(wf.stage() == initial);
                }
                Err(_) => unreachable!(),
            }
        }
        Err(_) => unreachable!(),
    }
}
