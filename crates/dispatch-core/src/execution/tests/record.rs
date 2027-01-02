use crate::domain::{ExecutionOutcome, StopScope};
use crate::ids::{AgentId, ExecutionId, OrgId, ProjectId, TicketId};

use super::super::error::ExecutionError;
use super::super::record::ExecutionRecord;

#[test]
fn execution_record_deserialize_enforces_hold_and_reconciliation_invariants() {
    let missing_org = r#"{
            "execution_id": "run_1",
            "project_id": "proj_1",
            "ticket_id": "t1",
            "agent_id": "a1",
            "outcome": "running"
        }"#;
    assert!(serde_json::from_str::<ExecutionRecord>(missing_org).is_err());

    let missing_reason = r#"{
            "execution_id": "run_1",
            "org_id": "org_1",
            "project_id": "proj_1",
            "ticket_id": "t1",
            "agent_id": "a1",
            "outcome": "unknown_hold"
        }"#;
    assert!(serde_json::from_str::<ExecutionRecord>(missing_reason).is_err());

    let running_with_hold = r#"{
            "execution_id": "run_1",
            "org_id": "org_1",
            "project_id": "proj_1",
            "ticket_id": "t1",
            "agent_id": "a1",
            "outcome": "running",
            "hold_reason": "stale reason"
        }"#;
    assert!(serde_json::from_str::<ExecutionRecord>(running_with_hold).is_err());

    let cancelling_with_reconciliation = r#"{
            "execution_id": "run_1",
            "org_id": "org_1",
            "project_id": "proj_1",
            "ticket_id": "t1",
            "agent_id": "a1",
            "outcome": "cancelling",
            "reconciliation_note": "premature note"
        }"#;
    assert!(serde_json::from_str::<ExecutionRecord>(cancelling_with_reconciliation).is_err());

    let running_with_stop = r#"{
            "execution_id": "run_1",
            "org_id": "org_1",
            "project_id": "proj_1",
            "ticket_id": "t1",
            "agent_id": "a1",
            "outcome": "running",
            "stop_requested": "ticket"
        }"#;
    assert!(serde_json::from_str::<ExecutionRecord>(running_with_stop).is_err());

    let terminal_hold_without_note = r#"{
            "execution_id": "run_1",
            "org_id": "org_1",
            "project_id": "proj_1",
            "ticket_id": "t1",
            "agent_id": "a1",
            "outcome": "cancelled",
            "hold_reason": "lost worker"
        }"#;
    assert!(serde_json::from_str::<ExecutionRecord>(terminal_hold_without_note).is_err());

    let terminal_note_without_hold = r#"{
            "execution_id": "run_1",
            "org_id": "org_1",
            "project_id": "proj_1",
            "ticket_id": "t1",
            "agent_id": "a1",
            "outcome": "completed",
            "reconciliation_note": "verified"
        }"#;
    assert!(serde_json::from_str::<ExecutionRecord>(terminal_note_without_hold).is_err());

    let duplicate_ancestors = r#"{
            "execution_id": "run_1",
            "org_id": "org_1",
            "project_id": "proj_1",
            "ticket_id": "t1",
            "ancestor_ticket_ids": ["t0", "t0"],
            "agent_id": "a1",
            "outcome": "running"
        }"#;
    assert!(serde_json::from_str::<ExecutionRecord>(duplicate_ancestors).is_err());

    // Cancelling without stop_requested and unknown fields must be rejected.
    let cancelling_without_stop = r#"{
            "execution_id": "run_1",
            "org_id": "org_1",
            "project_id": "proj_1",
            "ticket_id": "t1",
            "agent_id": "a1",
            "outcome": "cancelling"
        }"#;
    assert!(serde_json::from_str::<ExecutionRecord>(cancelling_without_stop).is_err());

    let unknown_field = r#"{
            "execution_id": "run_1",
            "org_id": "org_1",
            "project_id": "proj_1",
            "ticket_id": "t1",
            "agent_id": "a1",
            "outcome": "running",
            "extra": true
        }"#;
    assert!(serde_json::from_str::<ExecutionRecord>(unknown_field).is_err());
}

#[test]
fn from_persisted_error_precedence_matches_exhaustive_162_combinations() {
    let stop_choices = [None, Some(StopScope::Ticket), Some(StopScope::Project)];
    let hold_choices: [Option<&str>; 3] = [None, Some("   "), Some("transport lost")];
    let note_choices: [Option<&str>; 3] = [None, Some("\t "), Some("verified complete")];

    let mut cases = 0usize;
    for outcome in ExecutionOutcome::ALL {
        for stop_requested in stop_choices {
            for hold_reason in hold_choices {
                for reconciliation_note in note_choices {
                    cases += 1;
                    let actual = ExecutionRecord::from_persisted(
                        ExecutionId::new("exec_prec").unwrap(),
                        OrgId::new("org_1").unwrap(),
                        ProjectId::new("proj_1").unwrap(),
                        TicketId::new("ticket_1").unwrap(),
                        Vec::new(),
                        AgentId::new("agent_1").unwrap(),
                        None,
                        outcome,
                        stop_requested,
                        hold_reason.map(str::to_string),
                        reconciliation_note.map(str::to_string),
                    )
                    .map(|_| ());

                    let expected = if outcome == ExecutionOutcome::Running
                        && stop_requested.is_some()
                    {
                        Err(ExecutionError::UnexpectedStopRequested)
                    } else if outcome == ExecutionOutcome::Cancelling && stop_requested.is_none() {
                        Err(ExecutionError::MissingStopRequested)
                    } else if hold_reason.is_some_and(|s| s.trim().is_empty()) {
                        Err(ExecutionError::EmptyReason {
                            field: "hold reason",
                        })
                    } else if outcome == ExecutionOutcome::UnknownHold && hold_reason.is_none() {
                        Err(ExecutionError::MissingHoldReason)
                    } else if matches!(
                        outcome,
                        ExecutionOutcome::Running | ExecutionOutcome::Cancelling
                    ) && hold_reason.is_some()
                    {
                        Err(ExecutionError::UnexpectedHoldReason)
                    } else if reconciliation_note.is_some_and(|s| s.trim().is_empty()) {
                        Err(ExecutionError::EmptyReason {
                            field: "reconciliation note",
                        })
                    } else if !outcome.is_terminal() && reconciliation_note.is_some() {
                        Err(ExecutionError::UnexpectedReconciliationNote)
                    } else if outcome.is_terminal()
                        && hold_reason.is_some() != reconciliation_note.is_some()
                    {
                        Err(ExecutionError::InconsistentHoldReconciliation)
                    } else {
                        Ok(())
                    };

                    assert_eq!(
                        actual, expected,
                        "mismatch for outcome={outcome:?} stop={stop_requested:?} hold={hold_reason:?} note={reconciliation_note:?}"
                    );
                }
            }
        }
    }
    assert_eq!(cases, 162);
}
