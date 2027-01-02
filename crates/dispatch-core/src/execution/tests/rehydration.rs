use crate::domain::{ExecutionOutcome, StopScope};
use crate::ids::{AgentId, ExecutionId, HostId, OrgId, ProjectId, TicketId};

use super::super::control::StopControl;
use super::super::error::ExecutionError;
use super::super::locks::ExecutionLocks;
use super::super::persistence::{PersistedExecutionState, PersistedTicketBinding};
use super::super::record::ExecutionRecord;

#[test]
fn from_persisted_rehydrates_active_locks_separately_from_terminal_history() {
    let org = OrgId::new("org_1").unwrap();
    let project = ProjectId::new("proj_rehydrate").unwrap();
    let root_ticket = TicketId::new("t_root").unwrap();
    let child_ticket = TicketId::new("t_child").unwrap();
    let stopped_ticket = TicketId::new("t_stopped").unwrap();
    let agent_a = AgentId::new("antigravity_a").unwrap();
    let codex_1 = AgentId::new("codex_1").unwrap();
    let host = HostId::new("host_worker_1").unwrap();

    let completed_run = ExecutionRecord::from_persisted(
        ExecutionId::new("run_archived").unwrap(),
        org.clone(),
        project.clone(),
        root_ticket.clone(),
        vec![],
        agent_a.clone(),
        Some(host.clone()),
        ExecutionOutcome::Completed,
        None,
        None,
        None,
    )
    .unwrap();

    let active_run = ExecutionRecord::from_persisted(
        ExecutionId::new("run_active").unwrap(),
        org.clone(),
        project.clone(),
        child_ticket.clone(),
        vec![root_ticket.clone()],
        agent_a.clone(),
        Some(host),
        ExecutionOutcome::UnknownHold,
        Some(StopScope::Ticket),
        Some("network timeout during worker poll".into()),
        None,
    )
    .unwrap();

    let locks = ExecutionLocks::from_persisted(PersistedExecutionState {
        agents: vec![],
        project_orgs: vec![(project.clone(), org.clone())],
        tickets: vec![
            PersistedTicketBinding {
                ticket_id: root_ticket.clone(),
                org_id: org.clone(),
                project_id: project.clone(),
                parent_ticket_id: None,
            },
            PersistedTicketBinding {
                ticket_id: child_ticket.clone(),
                org_id: org.clone(),
                project_id: project.clone(),
                parent_ticket_id: Some(root_ticket.clone()),
            },
            PersistedTicketBinding {
                ticket_id: stopped_ticket.clone(),
                org_id: org.clone(),
                project_id: project.clone(),
                parent_ticket_id: None,
            },
        ],
        executions: vec![completed_run.clone(), active_run.clone()],
        stopped_projects: vec![],
        stopped_tickets: vec![(
            stopped_ticket.clone(),
            StopControl::new(StopScope::Ticket, "operator pause").unwrap(),
        )],
    })
    .expect("rehydration should succeed");

    assert_eq!(locks.executions().count(), 2);
    assert_eq!(locks.active_executions(), vec![&active_run]);
    assert_eq!(
        locks.execution(completed_run.execution_id()),
        Some(&completed_run)
    );
    // Active run occupies agent and child ticket; archived completed run does NOT lock root_ticket.
    assert_eq!(
        locks.active_execution_for_agent(&agent_a),
        Some(active_run.execution_id())
    );
    assert_eq!(
        locks.active_execution_for_ticket(&child_ticket),
        Some(active_run.execution_id())
    );
    assert!(!locks.is_ticket_locked(&root_ticket));
    assert!(!locks.is_agent_locked(&codex_1));
    assert!(locks.is_ticket_stopped(&stopped_ticket));
    assert_eq!(
        locks.ticket_parents().get(&child_ticket),
        Some(&root_ticket)
    );
    assert_eq!(locks.project_orgs().get(&project), Some(&org));
    assert_eq!(locks.ticket_orgs().get(&child_ticket), Some(&org));
    assert_eq!(locks.ticket_projects().get(&child_ticket), Some(&project));
    assert_eq!(locks.stopped_tickets().len(), 1);
}

#[test]
fn from_persisted_rejects_duplicate_active_locks_cycles_and_bad_scopes() {
    let org = OrgId::new("org_1").unwrap();
    let project = ProjectId::new("proj_bad").unwrap();
    let t1 = TicketId::new("t1").unwrap();
    let t2 = TicketId::new("t2").unwrap();
    let agent_a = AgentId::new("agent_a").unwrap();
    let agent_b = AgentId::new("agent_b").unwrap();
    let host = HostId::new("host_worker_1").unwrap();

    // Cycle in persisted ticket_parents
    let cycle_err = ExecutionLocks::from_persisted(PersistedExecutionState {
        project_orgs: vec![(project.clone(), org.clone())],
        tickets: vec![
            PersistedTicketBinding {
                ticket_id: t1.clone(),
                org_id: org.clone(),
                project_id: project.clone(),
                parent_ticket_id: Some(t2.clone()),
            },
            PersistedTicketBinding {
                ticket_id: t2.clone(),
                org_id: org.clone(),
                project_id: project.clone(),
                parent_ticket_id: Some(t1.clone()),
            },
        ],
        ..Default::default()
    })
    .expect_err("persisted parent cycle must fail closed");
    assert!(matches!(
        cycle_err,
        ExecutionError::TicketParentCycle { .. }
    ));

    // Concurrent active runs on the same optional host across two distinct agents/tickets succeed
    let run1 = ExecutionRecord::from_persisted(
        ExecutionId::new("run_1").unwrap(),
        org.clone(),
        project.clone(),
        t1.clone(),
        vec![],
        agent_a.clone(),
        Some(host.clone()),
        ExecutionOutcome::Running,
        None,
        None,
        None,
    )
    .unwrap();
    let run2 = ExecutionRecord::from_persisted(
        ExecutionId::new("run_2").unwrap(),
        org.clone(),
        project.clone(),
        t2.clone(),
        vec![],
        agent_b.clone(),
        Some(host),
        ExecutionOutcome::Cancelling,
        Some(StopScope::Ticket),
        None,
        None,
    )
    .unwrap();
    let concurrent_host_locks = ExecutionLocks::from_persisted(PersistedExecutionState {
        executions: vec![run1, run2],
        ..Default::default()
    })
    .expect("distinct agents on same host may run concurrently");
    assert_eq!(concurrent_host_locks.active_executions().len(), 2);

    // Mismatched stop scope
    let scope_err = ExecutionLocks::from_persisted(PersistedExecutionState {
        stopped_projects: vec![(
            project.clone(),
            StopControl::new(StopScope::Ticket, "wrong scope").unwrap(),
        )],
        ..Default::default()
    })
    .expect_err("mismatched stop scope must fail closed");
    assert_eq!(
        scope_err,
        ExecutionError::InvalidStopScope {
            expected: StopScope::Project,
            actual: StopScope::Ticket,
        }
    );

    // Multi-hop parent cycle: persisted ticket C -> A combined with execution chain A -> B -> C.
    let t_a = TicketId::new("t_cyc_a").unwrap();
    let t_b = TicketId::new("t_cyc_b").unwrap();
    let t_c = TicketId::new("t_cyc_c").unwrap();
    let exec_cycle = ExecutionRecord::from_persisted(
        ExecutionId::new("run_cyc").unwrap(),
        org.clone(),
        project.clone(),
        t_a.clone(),
        vec![t_b, t_c.clone()],
        agent_a.clone(),
        None,
        ExecutionOutcome::Running,
        None,
        None,
        None,
    )
    .unwrap();
    let multi_hop_err = ExecutionLocks::from_persisted(PersistedExecutionState {
        tickets: vec![PersistedTicketBinding {
            ticket_id: t_c.clone(),
            org_id: org.clone(),
            project_id: project.clone(),
            parent_ticket_id: Some(t_a.clone()),
        }],
        executions: vec![exec_cycle],
        ..Default::default()
    })
    .expect_err("multi-hop cycle across tickets and execution ancestors must fail closed");
    assert_eq!(
        multi_hop_err,
        ExecutionError::TicketParentCycle {
            ticket_id: t_c,
            ancestor_ticket_id: t_a,
        }
    );

    // Truncated ancestor chain: persisted ticket child -> parent combined with execution child with [].
    let t_parent = TicketId::new("t_trunc_parent").unwrap();
    let t_child = TicketId::new("t_trunc_child").unwrap();
    let exec_trunc = ExecutionRecord::from_persisted(
        ExecutionId::new("run_trunc").unwrap(),
        org.clone(),
        project.clone(),
        t_child.clone(),
        vec![],
        agent_a,
        None,
        ExecutionOutcome::Running,
        None,
        None,
        None,
    )
    .unwrap();
    let trunc_err = ExecutionLocks::from_persisted(PersistedExecutionState {
        tickets: vec![PersistedTicketBinding {
            ticket_id: t_child.clone(),
            org_id: org.clone(),
            project_id: project.clone(),
            parent_ticket_id: Some(t_parent.clone()),
        }],
        executions: vec![exec_trunc],
        ..Default::default()
    })
    .expect_err("truncated execution ancestor chain must fail closed");
    assert_eq!(
        trunc_err,
        ExecutionError::TicketParentMismatch {
            ticket_id: t_child,
            expected_parent_id: t_parent,
            actual_parent_id: None,
        }
    );

    // Persisted root ticket (`parent_ticket_id: None`) cannot be assigned a parent by an execution.
    let t_root_only = TicketId::new("t_root_only").unwrap();
    let t_fake_parent = TicketId::new("t_fake_parent").unwrap();
    let exec_fake_parent = ExecutionRecord::from_persisted(
        ExecutionId::new("run_fake_parent").unwrap(),
        org.clone(),
        project.clone(),
        t_root_only.clone(),
        vec![t_fake_parent.clone()],
        agent_b.clone(),
        None,
        ExecutionOutcome::Completed,
        None,
        None,
        None,
    )
    .unwrap();
    let root_err = ExecutionLocks::from_persisted(PersistedExecutionState {
        tickets: vec![PersistedTicketBinding {
            ticket_id: t_root_only.clone(),
            org_id: org.clone(),
            project_id: project.clone(),
            parent_ticket_id: None,
        }],
        executions: vec![exec_fake_parent],
        ..Default::default()
    })
    .expect_err("persisted root ticket must reject execution assigning a parent");
    assert_eq!(
        root_err,
        ExecutionError::UnexpectedTicketParent {
            ticket_id: t_root_only,
            actual_parent_id: t_fake_parent,
        }
    );

    // Order-independent truncated chain detection across executions without ticket rows.
    let t_ord_child = TicketId::new("t_ord_child").unwrap();
    let t_ord_parent = TicketId::new("t_ord_parent").unwrap();
    let exec_no_anc = ExecutionRecord::from_persisted(
        ExecutionId::new("run_ord_1").unwrap(),
        org.clone(),
        project.clone(),
        t_ord_child.clone(),
        vec![],
        agent_b.clone(),
        None,
        ExecutionOutcome::Completed,
        None,
        None,
        None,
    )
    .unwrap();
    let exec_with_anc = ExecutionRecord::from_persisted(
        ExecutionId::new("run_ord_2").unwrap(),
        org,
        project,
        t_ord_child.clone(),
        vec![t_ord_parent.clone()],
        agent_b,
        None,
        ExecutionOutcome::Completed,
        None,
        None,
        None,
    )
    .unwrap();
    let order_err = ExecutionLocks::from_persisted(PersistedExecutionState {
        executions: vec![exec_no_anc, exec_with_anc],
        ..Default::default()
    })
    .expect_err("order-independent execution chain contradiction must fail closed");
    assert_eq!(
        order_err,
        ExecutionError::UnexpectedTicketParent {
            ticket_id: t_ord_child,
            actual_parent_id: t_ord_parent,
        }
    );
}
