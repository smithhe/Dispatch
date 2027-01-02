use crate::domain::{ExecutionOutcome, RuntimeKind, StopScope};
use crate::ids::{AgentId, ExecutionId, HostId, OrgId, ProjectId, TicketId};

use super::super::control::StopControl;
use super::super::error::ExecutionError;
use super::super::locks::ExecutionLocks;
use super::super::persistence::{
    PersistedAgentBinding, PersistedExecutionState, PersistedTicketBinding,
};
use super::super::record::ExecutionRecord;

#[test]
fn from_persisted_rejects_duplicate_ids_slot_conflicts_org_host_and_running_under_stop() {
    let org_a = OrgId::new("org_fp_a").unwrap();
    let org_b = OrgId::new("org_fp_b").unwrap();
    let proj_a = ProjectId::new("proj_fp_a").unwrap();
    let proj_b = ProjectId::new("proj_fp_b").unwrap();
    let t1 = TicketId::new("t_fp_1").unwrap();
    let t2 = TicketId::new("t_fp_2").unwrap();
    let t_parent = TicketId::new("t_fp_parent").unwrap();
    let t_child = TicketId::new("t_fp_child").unwrap();
    let agent_a = AgentId::new("agent_fp_a").unwrap();
    let agent_b = AgentId::new("agent_fp_b").unwrap();
    let hosted_agent = AgentId::new("antigravity_fp_a").unwrap();
    let host_1 = HostId::new("host_fp_1").unwrap();
    let host_2 = HostId::new("host_fp_2").unwrap();

    let mk_exec = |id: &str,
                   org: &OrgId,
                   project: &ProjectId,
                   ticket: &TicketId,
                   ancestors: Vec<TicketId>,
                   agent: &AgentId,
                   host: Option<HostId>,
                   outcome: ExecutionOutcome| {
        let stop_requested =
            matches!(outcome, ExecutionOutcome::Cancelling).then_some(StopScope::Ticket);
        ExecutionRecord::from_persisted(
            ExecutionId::new(id).unwrap(),
            org.clone(),
            project.clone(),
            ticket.clone(),
            ancestors,
            agent.clone(),
            host,
            outcome,
            stop_requested,
            None,
            None,
        )
        .unwrap()
    };

    // 1. DuplicateExecutionId
    let dup_err = ExecutionLocks::from_persisted(PersistedExecutionState {
        executions: vec![
            mk_exec(
                "run_dup",
                &org_a,
                &proj_a,
                &t1,
                vec![],
                &agent_a,
                None,
                ExecutionOutcome::Completed,
            ),
            mk_exec(
                "run_dup",
                &org_a,
                &proj_a,
                &t2,
                vec![],
                &agent_b,
                None,
                ExecutionOutcome::Completed,
            ),
        ],
        ..Default::default()
    })
    .expect_err("duplicate execution id must fail");
    assert_eq!(
        dup_err,
        ExecutionError::DuplicateExecutionId(ExecutionId::new("run_dup").unwrap())
    );

    // 2. AgentSlotOccupied
    let agent_slot_err = ExecutionLocks::from_persisted(PersistedExecutionState {
        executions: vec![
            mk_exec(
                "run_as_1",
                &org_a,
                &proj_a,
                &t1,
                vec![],
                &agent_a,
                None,
                ExecutionOutcome::Running,
            ),
            mk_exec(
                "run_as_2",
                &org_a,
                &proj_a,
                &t2,
                vec![],
                &agent_a,
                None,
                ExecutionOutcome::Running,
            ),
        ],
        ..Default::default()
    })
    .expect_err("duplicate active agent slot must fail");
    assert_eq!(
        agent_slot_err,
        ExecutionError::AgentSlotOccupied {
            agent_id: agent_a.clone(),
            held_by: ExecutionId::new("run_as_1").unwrap(),
        }
    );

    // 3. TicketSlotOccupied
    let ticket_slot_err = ExecutionLocks::from_persisted(PersistedExecutionState {
        executions: vec![
            mk_exec(
                "run_ts_1",
                &org_a,
                &proj_a,
                &t1,
                vec![],
                &agent_a,
                None,
                ExecutionOutcome::Running,
            ),
            mk_exec(
                "run_ts_2",
                &org_a,
                &proj_a,
                &t1,
                vec![],
                &agent_b,
                None,
                ExecutionOutcome::Running,
            ),
        ],
        ..Default::default()
    })
    .expect_err("duplicate active ticket slot must fail");
    assert_eq!(
        ticket_slot_err,
        ExecutionError::TicketSlotOccupied {
            ticket_id: t1.clone(),
            held_by: ExecutionId::new("run_ts_1").unwrap(),
        }
    );

    // 4. Cross-org agent mismatch (via persisted agent binding & across records)
    let agent_org_err = ExecutionLocks::from_persisted(PersistedExecutionState {
        agents: vec![PersistedAgentBinding {
            agent_id: agent_a.clone(),
            org_id: org_b.clone(),
            runtime: RuntimeKind::Codex,
            host_id: None,
        }],
        executions: vec![mk_exec(
            "run_aorg",
            &org_a,
            &proj_a,
            &t1,
            vec![],
            &agent_a,
            None,
            ExecutionOutcome::Running,
        )],
        ..Default::default()
    })
    .expect_err("cross-org agent binding must fail");
    assert_eq!(
        agent_org_err,
        ExecutionError::AgentOrgMismatch {
            agent_id: agent_a.clone(),
            expected_org_id: org_b.clone(),
            actual_org_id: org_a.clone(),
        }
    );

    // 5. Cross-org project mismatch
    let project_org_err = ExecutionLocks::from_persisted(PersistedExecutionState {
        tickets: vec![PersistedTicketBinding {
            ticket_id: t1.clone(),
            org_id: org_a.clone(),
            project_id: proj_a.clone(),
            parent_ticket_id: None,
        }],
        executions: vec![mk_exec(
            "run_gorg",
            &org_b,
            &proj_a,
            &t2,
            vec![],
            &agent_b,
            None,
            ExecutionOutcome::Completed,
        )],
        ..Default::default()
    })
    .expect_err("cross-org project binding must fail");
    assert_eq!(
        project_org_err,
        ExecutionError::ProjectOrgMismatch {
            project_id: proj_a.clone(),
            expected_org_id: org_a.clone(),
            actual_org_id: org_b.clone(),
        }
    );

    // 6. Cross-org ticket mismatch
    let ticket_org_err = ExecutionLocks::from_persisted(PersistedExecutionState {
        tickets: vec![PersistedTicketBinding {
            ticket_id: t1.clone(),
            org_id: org_a.clone(),
            project_id: proj_a.clone(),
            parent_ticket_id: None,
        }],
        executions: vec![mk_exec(
            "run_torg",
            &org_b,
            &proj_b,
            &t1,
            vec![],
            &agent_b,
            None,
            ExecutionOutcome::Completed,
        )],
        ..Default::default()
    })
    .expect_err("cross-org ticket binding must fail");
    assert_eq!(
        ticket_org_err,
        ExecutionError::TicketOrgMismatch {
            ticket_id: t1.clone(),
            expected_org_id: org_a.clone(),
            actual_org_id: org_b.clone(),
        }
    );

    // 7. Active execution host_id mismatch against persisted agent host_id
    let host_mismatch_err = ExecutionLocks::from_persisted(PersistedExecutionState {
        agents: vec![PersistedAgentBinding {
            agent_id: hosted_agent.clone(),
            org_id: org_a.clone(),
            runtime: RuntimeKind::Antigravity,
            host_id: Some(host_1.clone()),
        }],
        executions: vec![mk_exec(
            "run_agent_wrong_host",
            &org_a,
            &proj_a,
            &t1,
            vec![],
            &hosted_agent,
            Some(host_2.clone()),
            ExecutionOutcome::Running,
        )],
        ..Default::default()
    })
    .expect_err("active execution with mismatched host_id must fail");
    assert_eq!(
        host_mismatch_err,
        ExecutionError::AgentHostMismatch {
            agent_id: hosted_agent,
            expected_host_id: Some(host_1),
            actual_host_id: Some(host_2),
        }
    );

    // 8b. Duplicate PersistedAgentBinding disagreeing on runtime returns AgentRuntimeMismatch.
    let runtime_mismatch_err = ExecutionLocks::from_persisted(PersistedExecutionState {
        agents: vec![
            PersistedAgentBinding {
                agent_id: agent_a.clone(),
                org_id: org_a.clone(),
                runtime: RuntimeKind::Codex,
                host_id: None,
            },
            PersistedAgentBinding {
                agent_id: agent_a.clone(),
                org_id: org_a.clone(),
                runtime: RuntimeKind::CursorCloud,
                host_id: None,
            },
        ],
        ..Default::default()
    })
    .expect_err("duplicate agent bindings disagreeing on runtime must fail");
    assert_eq!(
        runtime_mismatch_err,
        ExecutionError::AgentRuntimeMismatch {
            agent_id: agent_a.clone(),
            expected_runtime: RuntimeKind::Codex,
            actual_runtime: RuntimeKind::CursorCloud,
        }
    );

    // 9. Conflicting duplicate stop controls
    let dup_stop_err = ExecutionLocks::from_persisted(PersistedExecutionState {
        stopped_projects: vec![
            (
                proj_a.clone(),
                StopControl::new(StopScope::Project, "stop 1").unwrap(),
            ),
            (
                proj_a.clone(),
                StopControl::new(StopScope::Project, "stop 2").unwrap(),
            ),
        ],
        ..Default::default()
    })
    .expect_err("conflicting duplicate project stop controls must fail");
    assert_eq!(
        dup_stop_err,
        ExecutionError::ConflictingStopControl {
            scope: StopScope::Project,
            target_id: proj_a.to_string(),
        }
    );

    // 10. Running execution under stopped project
    let running_under_project_stop = ExecutionLocks::from_persisted(PersistedExecutionState {
        executions: vec![mk_exec(
            "run_under_gstop",
            &org_a,
            &proj_a,
            &t1,
            vec![],
            &agent_a,
            None,
            ExecutionOutcome::Running,
        )],
        stopped_projects: vec![(
            proj_a.clone(),
            StopControl::new(StopScope::Project, "halt project").unwrap(),
        )],
        ..Default::default()
    })
    .expect_err("running execution under stopped project must fail");
    assert_eq!(
        running_under_project_stop,
        ExecutionError::RunningExecutionUnderStop {
            execution_id: ExecutionId::new("run_under_gstop").unwrap(),
            scope: StopScope::Project,
        }
    );

    // 11. Running execution under stopped parent ticket (while Cancelling is permitted)
    let running_under_parent_stop = ExecutionLocks::from_persisted(PersistedExecutionState {
        tickets: vec![
            PersistedTicketBinding {
                ticket_id: t_parent.clone(),
                org_id: org_a.clone(),
                project_id: proj_a.clone(),
                parent_ticket_id: None,
            },
            PersistedTicketBinding {
                ticket_id: t_child.clone(),
                org_id: org_a.clone(),
                project_id: proj_a.clone(),
                parent_ticket_id: Some(t_parent.clone()),
            },
        ],
        executions: vec![mk_exec(
            "run_under_tstop",
            &org_a,
            &proj_a,
            &t_child,
            vec![t_parent.clone()],
            &agent_a,
            None,
            ExecutionOutcome::Running,
        )],
        stopped_tickets: vec![(
            t_parent.clone(),
            StopControl::new(StopScope::Ticket, "halt parent").unwrap(),
        )],
        ..Default::default()
    })
    .expect_err("running execution under stopped parent ticket must fail");
    assert_eq!(
        running_under_parent_stop,
        ExecutionError::RunningExecutionUnderStop {
            execution_id: ExecutionId::new("run_under_tstop").unwrap(),
            scope: StopScope::Ticket,
        }
    );

    // Cancelling execution under stopped parent ticket restores cleanly.
    let restored_cancelling = ExecutionLocks::from_persisted(PersistedExecutionState {
        tickets: vec![
            PersistedTicketBinding {
                ticket_id: t_parent.clone(),
                org_id: org_a.clone(),
                project_id: proj_a.clone(),
                parent_ticket_id: None,
            },
            PersistedTicketBinding {
                ticket_id: t_child.clone(),
                org_id: org_a.clone(),
                project_id: proj_a.clone(),
                parent_ticket_id: Some(t_parent.clone()),
            },
        ],
        executions: vec![mk_exec(
            "run_cancelling_ok",
            &org_a,
            &proj_a,
            &t_child,
            vec![t_parent.clone()],
            &agent_a,
            None,
            ExecutionOutcome::Cancelling,
        )],
        stopped_tickets: vec![(
            t_parent,
            StopControl::new(StopScope::Ticket, "halt parent").unwrap(),
        )],
        ..Default::default()
    })
    .expect("cancelling execution under stopped parent must restore cleanly");
    assert!(restored_cancelling.is_ticket_stopped(&t_child));
    assert!(restored_cancelling.is_agent_locked(&agent_a));
}
