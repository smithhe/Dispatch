use crate::domain::ticket_workflow::{
    CompletionGateInput, TicketKind, TicketStage, TicketStageMachine, WorkflowKernelError,
};

fn any_stage() -> TicketStage {
    let idx: u8 = kani::any();
    kani::assume((idx as usize) < TicketStage::ALL.len());
    TicketStage::ALL[idx as usize]
}

fn any_opt_stage() -> Option<TicketStage> {
    if kani::any::<bool>() {
        None
    } else {
        Some(any_stage())
    }
}

fn any_kind() -> TicketKind {
    if kani::any::<bool>() {
        TicketKind::Code
    } else {
        TicketKind::NonCode
    }
}

/// Direct production proof over `ticket_workflow::TicketStageMachine::from_persisted`:
/// verifies exact stage/blocker invariants for ALL symbolic `(stage, kind, prior_stage,
/// metadata_complete)` combinations, `block`/`unblock` restoration, and `Done` immutability.
#[kani::proof]
fn verify_ticket_workflow_restore_without_blocker() {
    let initial = any_stage();
    let kind = any_kind();
    let prior = any_opt_stage();
    let metadata_complete: bool = kani::any();

    match TicketStageMachine::from_persisted(initial, kind, prior, metadata_complete) {
        Err(WorkflowKernelError::BlockedRequiresMetadata) => {
            assert!(initial == TicketStage::Blocked && prior.is_none());
        }
        Err(WorkflowKernelError::UnexpectedBlockerMetadata) => {
            assert!(initial != TicketStage::Blocked && prior.is_some());
        }
        Err(WorkflowKernelError::IncompleteBlockerMetadata) => {
            assert!(initial == TicketStage::Blocked && prior.is_some() && !metadata_complete);
        }
        Err(WorkflowKernelError::InvalidPriorStage) => {
            assert!(
                initial == TicketStage::Blocked
                    && metadata_complete
                    && matches!(prior, Some(TicketStage::Blocked | TicketStage::Done))
            );
        }
        Ok(mut wf_restored) => {
            assert!(wf_restored.stage() == initial);
            assert!(wf_restored.kind() == kind);
            assert!(wf_restored.prior_stage() == prior);
            assert!((initial == TicketStage::Blocked) == prior.is_some());

            if initial == TicketStage::Blocked {
                let target = any_stage();
                assert!(matches!(
                    wf_restored.transition_to(target),
                    Err(WorkflowKernelError::MustUnblockFirst)
                ));
                assert!(wf_restored.stage() == TicketStage::Blocked);

                let verified: bool = kani::any();
                match wf_restored.complete_with_gates(CompletionGateInput::NonCode { verified }) {
                    Err(WorkflowKernelError::CodeTicketRequiresPrMerge) => {
                        assert!(kind == TicketKind::Code);
                    }
                    Err(WorkflowKernelError::MustUnblockFirst) => {
                        assert!(kind == TicketKind::NonCode);
                    }
                    _ => unreachable!(),
                }
                assert!(wf_restored.stage() == TicketStage::Blocked);
                assert!(wf_restored.prior_stage() == prior);

                let pr_matches: bool = kani::any();
                let review_gate_ok: bool = kani::any();
                let pr_merged: bool = kani::any();
                assert!(matches!(
                    wf_restored.complete_with_gates(CompletionGateInput::CodeWithReviewGate {
                        pr_matches,
                        review_gate_ok,
                        pr_merged,
                        verified,
                    }),
                    Err(WorkflowKernelError::MustUnblockFirst)
                ));
                assert!(wf_restored.stage() == TicketStage::Blocked);
                assert!(wf_restored.prior_stage() == prior);

                let Ok(restored_prior) = wf_restored.unblock() else {
                    unreachable!()
                };
                assert!(Some(restored_prior) == prior);
                assert!(wf_restored.stage() == restored_prior);
                assert!(wf_restored.prior_stage().is_none());
            } else if initial == TicketStage::Done {
                let target = any_stage();
                let mut wf_move = wf_restored;
                match wf_move.transition_to(target) {
                    Err(WorkflowKernelError::BlockedRequiresMetadata) => {
                        assert!(target == TicketStage::Blocked);
                    }
                    Err(WorkflowKernelError::UseCompleteForDone) => {
                        assert!(target == TicketStage::Done);
                    }
                    Err(WorkflowKernelError::InvalidTransition { from, to }) => {
                        assert!(from == TicketStage::Done && to == target);
                    }
                    _ => unreachable!(),
                }
                assert!(wf_move.stage() == TicketStage::Done);

                assert!(matches!(
                    wf_restored.block(metadata_complete),
                    Err(WorkflowKernelError::CannotBlockDone)
                ));

                let verified: bool = kani::any();
                match wf_restored.complete_with_gates(CompletionGateInput::NonCode { verified }) {
                    Err(WorkflowKernelError::CodeTicketRequiresPrMerge) => {
                        assert!(kind == TicketKind::Code);
                    }
                    Err(WorkflowKernelError::InvalidCompletionStage {
                        stage,
                        kind: err_kind,
                    }) => {
                        assert!(kind == TicketKind::NonCode);
                        assert!(stage == TicketStage::Done && err_kind == TicketKind::NonCode);
                    }
                    _ => unreachable!(),
                }
                assert!(wf_restored.stage() == TicketStage::Done);

                let pr_matches: bool = kani::any();
                let review_gate_ok: bool = kani::any();
                let pr_merged: bool = kani::any();
                match wf_restored.complete_with_gates(CompletionGateInput::CodeWithReviewGate {
                    pr_matches,
                    review_gate_ok,
                    pr_merged,
                    verified,
                }) {
                    Err(WorkflowKernelError::NonCodeTicketCannotUseReviewGate) => {
                        assert!(kind == TicketKind::NonCode);
                    }
                    Err(WorkflowKernelError::InvalidCompletionStage {
                        stage,
                        kind: err_kind,
                    }) => {
                        assert!(kind == TicketKind::Code);
                        assert!(stage == TicketStage::Done && err_kind == TicketKind::Code);
                    }
                    _ => unreachable!(),
                }
                assert!(wf_restored.stage() == TicketStage::Done);
            }
        }
        Err(_) => unreachable!(),
    }
}

/// Direct production proof over `ticket_workflow::TicketStageMachine`:
/// verifies constructor invariants, canonical 6-edge stage transitions, `block`/`unblock`
/// round-trip, and both `NonCode` and `CodeWithReviewGate` completion guards across ALL
/// symbolic inputs with zero drop glue.
#[kani::proof]
fn verify_ticket_workflow_transitions_and_completion_gates() {
    let initial = any_stage();
    let kind = any_kind();

    match TicketStageMachine::new(initial, kind) {
        Err(WorkflowKernelError::BlockedRequiresMetadata) => {
            assert!(initial == TicketStage::Blocked);
        }
        Err(WorkflowKernelError::UseCompleteForDone) => {
            assert!(initial == TicketStage::Done);
        }
        Ok(wf) => {
            assert!(initial != TicketStage::Blocked && initial != TicketStage::Done);
            assert!(wf.prior_stage().is_none());

            // 1. Canonical 6-edge transition graph (`Backlog <-> Ready <-> InProgress <-> InReview`).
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
            let mut wf_move = wf;
            match wf_move.transition_to(target) {
                Ok(()) => {
                    assert!(expected_allowed);
                    assert!(target != TicketStage::Blocked && target != TicketStage::Done);
                    assert!(wf_move.stage() == target);
                    assert!(wf_move.prior_stage().is_none());
                }
                Err(WorkflowKernelError::BlockedRequiresMetadata) => {
                    assert!(target == TicketStage::Blocked);
                }
                Err(WorkflowKernelError::UseCompleteForDone) => {
                    assert!(target == TicketStage::Done);
                }
                Err(WorkflowKernelError::InvalidTransition { from, to }) => {
                    assert!(!expected_allowed);
                    assert!(from == initial && to == target);
                    assert!(wf_move.stage() == initial);
                }
                Err(_) => unreachable!(),
            }

            // 2. Block / unblock round-trip preserves exact prior stage.
            let mut wf_block = wf;
            let meta_ok: bool = kani::any();
            match wf_block.block(meta_ok) {
                Ok(prior) => {
                    assert!(meta_ok);
                    assert!(prior == initial);
                    assert!(wf_block.stage() == TicketStage::Blocked);
                    assert!(wf_block.prior_stage() == Some(initial));
                    assert!(matches!(
                        wf_block.block(true),
                        Err(WorkflowKernelError::AlreadyBlocked)
                    ));
                    let Ok(unblocked_stage) = wf_block.unblock() else {
                        unreachable!()
                    };
                    assert!(unblocked_stage == initial);
                    assert!(wf_block.stage() == initial);
                    assert!(wf_block.prior_stage().is_none());
                }
                Err(WorkflowKernelError::IncompleteBlockerMetadata) => {
                    assert!(!meta_ok);
                    assert!(wf_block.stage() == initial);
                }
                Err(_) => unreachable!(),
            }

            // 3. NonCode completion gates.
            let verified: bool = kani::any();
            let mut wf_non_code = wf;
            match wf_non_code.complete_with_gates(CompletionGateInput::NonCode { verified }) {
                Ok(()) => {
                    assert!(kind == TicketKind::NonCode);
                    assert!(verified);
                    assert!(matches!(
                        initial,
                        TicketStage::InProgress | TicketStage::InReview
                    ));
                    assert!(wf_non_code.stage() == TicketStage::Done);
                }
                Err(WorkflowKernelError::CodeTicketRequiresPrMerge) => {
                    assert!(kind == TicketKind::Code);
                    assert!(wf_non_code.stage() == initial);
                }
                Err(WorkflowKernelError::InvalidCompletionStage { .. }) => {
                    assert!(kind == TicketKind::NonCode);
                    assert!(!matches!(
                        initial,
                        TicketStage::InProgress | TicketStage::InReview
                    ));
                    assert!(wf_non_code.stage() == initial);
                }
                Err(WorkflowKernelError::CompletionRequirementsUnmet) => {
                    assert!(kind == TicketKind::NonCode);
                    assert!(!verified);
                    assert!(wf_non_code.stage() == initial);
                }
                Err(_) => unreachable!(),
            }

            // 4. CodeWithReviewGate completion gates.
            let pr_matches: bool = kani::any();
            let review_gate_ok: bool = kani::any();
            let pr_merged: bool = kani::any();
            let mut wf_code = wf;
            match wf_code.complete_with_gates(CompletionGateInput::CodeWithReviewGate {
                pr_matches,
                review_gate_ok,
                pr_merged,
                verified,
            }) {
                Ok(()) => {
                    assert!(kind == TicketKind::Code);
                    assert!(initial == TicketStage::InReview);
                    assert!(pr_matches && review_gate_ok && pr_merged && verified);
                    assert!(wf_code.stage() == TicketStage::Done);
                }
                Err(WorkflowKernelError::NonCodeTicketCannotUseReviewGate) => {
                    assert!(kind == TicketKind::NonCode);
                    assert!(wf_code.stage() == initial);
                }
                Err(WorkflowKernelError::InvalidCompletionStage { .. }) => {
                    assert!(kind == TicketKind::Code && initial != TicketStage::InReview);
                    assert!(wf_code.stage() == initial);
                }
                Err(WorkflowKernelError::PullRequestMismatch) => {
                    assert!(kind == TicketKind::Code && initial == TicketStage::InReview);
                    assert!(!pr_matches);
                    assert!(wf_code.stage() == initial);
                }
                Err(WorkflowKernelError::ReviewGateBlocked) => {
                    assert!(
                        kind == TicketKind::Code && initial == TicketStage::InReview && pr_matches
                    );
                    assert!(!review_gate_ok);
                    assert!(wf_code.stage() == initial);
                }
                Err(WorkflowKernelError::CompletionRequirementsUnmet) => {
                    assert!(
                        kind == TicketKind::Code
                            && initial == TicketStage::InReview
                            && pr_matches
                            && review_gate_ok
                    );
                    assert!(!(pr_merged && verified));
                    assert!(wf_code.stage() == initial);
                }
                Err(_) => unreachable!(),
            }
        }
        Err(_) => unreachable!(),
    }
}

/// Direct production proof over `ticket_workflow::TicketStageMachine::{transition_from, can_block}`
/// across ALL valid persisted states (including `Blocked` and `Done`) and ALL symbolic
/// `(expected_from, target, blocker_metadata_complete)` inputs.
#[kani::proof]
fn verify_ticket_workflow_transition_from_and_can_block() {
    let initial = any_stage();
    let kind = any_kind();
    let prior = any_opt_stage();
    let metadata_complete: bool = kani::any();

    let Ok(wf) = TicketStageMachine::from_persisted(initial, kind, prior, metadata_complete) else {
        return;
    };

    // 1. `can_block()` exact stage precondition matches `block()` error precedence.
    let expected_can_block = match initial {
        TicketStage::Blocked => Err(WorkflowKernelError::AlreadyBlocked),
        TicketStage::Done => Err(WorkflowKernelError::CannotBlockDone),
        _ => Ok(()),
    };
    let can_block_res = wf.can_block();
    assert!(can_block_res == expected_can_block);

    let block_meta_ok: bool = kani::any();
    let mut wf_block = wf;
    if let Err(expected_err) = expected_can_block {
        assert!(wf_block.block(block_meta_ok) == Err(expected_err));
        assert!(wf_block == wf);
    }

    // 2. `transition_from(expected_from, target)` exact precedence across all 6 stages.
    let expected_from = any_stage();
    let target = any_stage();
    let canonical_edge = matches!(
        (initial, target),
        (TicketStage::Backlog, TicketStage::Ready)
            | (TicketStage::Ready, TicketStage::Backlog)
            | (TicketStage::Ready, TicketStage::InProgress)
            | (TicketStage::InProgress, TicketStage::Ready)
            | (TicketStage::InProgress, TicketStage::InReview)
            | (TicketStage::InReview, TicketStage::InProgress)
    );

    let mut wf_move = wf;
    let res = wf_move.transition_from(expected_from, target);
    let expected = if initial == TicketStage::Blocked {
        Err(WorkflowKernelError::MustUnblockFirst)
    } else if initial != expected_from {
        Err(WorkflowKernelError::InvalidTransition {
            from: initial,
            to: target,
        })
    } else if target == TicketStage::Blocked {
        Err(WorkflowKernelError::BlockedRequiresMetadata)
    } else if target == TicketStage::Done {
        Err(WorkflowKernelError::UseCompleteForDone)
    } else if canonical_edge {
        Ok(())
    } else {
        Err(WorkflowKernelError::InvalidTransition {
            from: initial,
            to: target,
        })
    };

    assert!(res == expected);
    if res.is_ok() {
        assert!(wf_move.stage() == target);
        assert!(wf_move.prior_stage().is_none());
    } else {
        assert!(wf_move == wf);
    }
}
