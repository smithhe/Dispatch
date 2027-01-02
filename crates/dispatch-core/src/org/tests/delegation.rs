use std::collections::BTreeSet;

use crate::domain::{ActionType, RuntimeKind};
use crate::ids::{AgentId, OrgId, TeamId};

use super::super::{Agent, AgentStatus, RosterError, Team};
use super::helpers::sample_roster;

#[test]
fn reporting_hierarchy_never_transfers_credentials_or_permissions() {
    let (roster, lead_id, worker_id, lead_cred, worker_cred) = sample_roster();

    assert!(roster.is_manager_of(&lead_id, &worker_id).unwrap());
    assert!(!roster.is_manager_of(&worker_id, &lead_id).unwrap());

    // Subordinate cannot inherit manager's credential or execution permission.
    assert_eq!(
        roster.authorize_credential_use(&worker_id, &lead_cred),
        Err(RosterError::CredentialNotGranted {
            agent_id: worker_id.clone(),
            credential_id: lead_cred.clone(),
        })
    );
    assert_eq!(
        roster.authorize_action(&worker_id, ActionType::DeployProduction),
        Err(RosterError::PermissionNotGranted {
            agent_id: worker_id.clone(),
            action: ActionType::DeployProduction,
        })
    );

    // Manager cannot inherit subordinate's credential or execution permission either.
    assert_eq!(
        roster.authorize_credential_use(&lead_id, &worker_cred),
        Err(RosterError::CredentialNotGranted {
            agent_id: lead_id.clone(),
            credential_id: worker_cred.clone(),
        })
    );
    assert_eq!(
        roster.authorize_action(&lead_id, ActionType::ReadRepo),
        Err(RosterError::PermissionNotGranted {
            agent_id: lead_id.clone(),
            action: ActionType::ReadRepo,
        })
    );

    // Manager delegating a task to subordinate does NOT pass manager's credentials/permissions.
    let mut req_creds = BTreeSet::new();
    req_creds.insert(lead_cred.clone());
    let mut req_actions = BTreeSet::new();
    req_actions.insert(ActionType::ReadRepo);
    assert_eq!(
        roster.authorize_delegated_dispatch(&lead_id, &worker_id, &req_creds, &req_actions),
        Err(RosterError::CredentialNotGranted {
            agent_id: worker_id.clone(),
            credential_id: lead_cred,
        })
    );

    // Delegation succeeds only when assignee directly holds all required grants.
    let mut worker_creds = BTreeSet::new();
    worker_creds.insert(worker_cred);
    roster
        .authorize_delegated_dispatch(&lead_id, &worker_id, &worker_creds, &req_actions)
        .expect("assignee holds its own grants");
}

#[test]
fn delegation_guard_blocks_self_upward_cross_subtree_and_privilege_escalation() {
    let (mut roster, lead_id, worker_id, _, worker_cred) = sample_roster();
    let org_id = OrgId::new("org_acme").unwrap();
    let team_core = TeamId::new("team_core").unwrap();
    let team_infra = TeamId::new("team_infra").unwrap();
    roster
        .register_team(Team::new(team_infra.clone(), org_id.clone(), "Infra", "INFRA").unwrap())
        .unwrap();

    let peer_priv_id = AgentId::new("agent_peer_priv").unwrap();
    let peer_priv = Agent::new(
        peer_priv_id.clone(),
        org_id.clone(),
        team_core.clone(),
        "Privileged Peer",
        "engineer",
        RuntimeKind::Codex,
    )
    .unwrap()
    .with_manager(lead_id.clone())
    .unwrap()
    .with_credentials([worker_cred.clone()])
    .with_permissions([
        ActionType::ReadRepo,
        ActionType::RunTests,
        ActionType::PushCode,
        ActionType::DeployProduction,
        ActionType::ModifyInfrastructure,
        ActionType::MergePullRequest,
    ]);
    roster.register_agent(peer_priv).unwrap();

    let peer_with_manage_id = AgentId::new("agent_peer_manage").unwrap();
    let peer_with_manage = Agent::new(
        peer_with_manage_id.clone(),
        org_id.clone(),
        team_core.clone(),
        "Peer With ManageTickets",
        "engineer",
        RuntimeKind::Codex,
    )
    .unwrap()
    .with_manager(lead_id.clone())
    .unwrap()
    .with_permissions([ActionType::ReadRepo, ActionType::ManageTickets]);
    roster.register_agent(peer_with_manage).unwrap();

    let infra_lead_id = AgentId::new("agent_infra_lead").unwrap();
    let infra_lead = Agent::new(
        infra_lead_id.clone(),
        org_id.clone(),
        team_infra.clone(),
        "Infra Lead",
        "coordinator",
        RuntimeKind::Codex,
    )
    .unwrap()
    .with_permissions([ActionType::ReadRepo]);
    roster.register_agent(infra_lead).unwrap();

    let infra_worker_id = AgentId::new("agent_infra_worker").unwrap();
    let infra_worker = Agent::new(
        infra_worker_id.clone(),
        org_id,
        team_infra,
        "Infra Worker",
        "engineer",
        RuntimeKind::Codex,
    )
    .unwrap()
    .with_manager(infra_lead_id.clone())
    .unwrap()
    .with_permissions([ActionType::ReadRepo, ActionType::PushCode]);
    roster.register_agent(infra_worker).unwrap();

    let no_creds = BTreeSet::new();
    let read_only = BTreeSet::from([ActionType::ReadRepo]);

    // 1. Self-delegation is rejected.
    assert_eq!(
        roster.authorize_delegated_dispatch(&worker_id, &worker_id, &no_creds, &read_only),
        Err(RosterError::SelfDelegation(worker_id.clone()))
    );

    // 2. Empty required_actions fails closed.
    assert_eq!(
        roster.authorize_delegated_dispatch(&lead_id, &worker_id, &no_creds, &BTreeSet::new()),
        Err(RosterError::EmptyDelegationActions)
    );

    // 3. Upward delegation (subordinate -> manager) is rejected even when both hold the action.
    assert_eq!(
        roster.authorize_delegated_dispatch(
            &infra_worker_id,
            &infra_lead_id,
            &no_creds,
            &read_only,
        ),
        Err(RosterError::UpwardDelegation {
            requester: infra_worker_id.clone(),
            assignee: infra_lead_id.clone(),
        })
    );

    // 4. Cross-team / unrelated-subtree lateral delegation and unmanaged root-to-root
    //    delegation (`reports_to: None == None`) on the same team are rejected.
    assert_eq!(
        roster.authorize_delegated_dispatch(&worker_id, &infra_worker_id, &no_creds, &read_only),
        Err(RosterError::UnauthorizedDelegation {
            requester: worker_id.clone(),
            assignee: infra_worker_id.clone(),
        })
    );
    let detached_peer_id = AgentId::new("agent_detached_core").unwrap();
    let detached_peer = Agent::new(
        detached_peer_id.clone(),
        OrgId::new("org_acme").unwrap(),
        team_core,
        "Detached Core Agent",
        "engineer",
        RuntimeKind::Codex,
    )
    .unwrap()
    .with_permissions([ActionType::DeployProduction, ActionType::ManageTickets]);
    roster.register_agent(detached_peer).unwrap();
    assert_eq!(
        roster.authorize_delegated_dispatch(
            &detached_peer_id,
            &lead_id,
            &no_creds,
            &BTreeSet::from([ActionType::ManageTickets]),
        ),
        Err(RosterError::UnauthorizedDelegation {
            requester: detached_peer_id,
            assignee: lead_id.clone(),
        })
    );

    // 5. Same-team peer delegation succeeds for shared actions, rejects privilege escalation.
    let worker_creds = BTreeSet::from([worker_cred]);
    roster
        .authorize_delegated_dispatch(&worker_id, &peer_priv_id, &worker_creds, &read_only)
        .expect("same-team peer may delegate action it also holds");
    assert_eq!(
        roster.authorize_delegated_dispatch(
            &worker_id,
            &peer_priv_id,
            &worker_creds,
            &BTreeSet::from([ActionType::PushCode]),
        ),
        Err(RosterError::DelegationPrivilegeEscalation {
            requester: worker_id.clone(),
            assignee: peer_priv_id.clone(),
            action: ActionType::PushCode,
        })
    );

    // 6. A peer holding ManageTickets is NOT a manager and still cannot escalate to PushCode.
    assert_eq!(
        roster.authorize_delegated_dispatch(
            &peer_with_manage_id,
            &peer_priv_id,
            &worker_creds,
            &BTreeSet::from([ActionType::PushCode]),
        ),
        Err(RosterError::DelegationPrivilegeEscalation {
            requester: peer_with_manage_id,
            assignee: peer_priv_id.clone(),
            action: ActionType::PushCode,
        })
    );

    // 7. A manager WITHOUT ManageTickets may delegate actions it holds, not unheld actions.
    roster
        .authorize_delegated_dispatch(&infra_lead_id, &infra_worker_id, &no_creds, &read_only)
        .expect("manager holding ReadRepo may delegate ReadRepo");
    assert_eq!(
        roster.authorize_delegated_dispatch(
            &infra_lead_id,
            &infra_worker_id,
            &no_creds,
            &BTreeSet::from([ActionType::PushCode]),
        ),
        Err(RosterError::DelegationPrivilegeEscalation {
            requester: infra_lead_id,
            assignee: infra_worker_id,
            action: ActionType::PushCode,
        })
    );

    // 8. A manager WITH ManageTickets (`lead`) may supervise non-privileged actions
    //    (e.g. PushCode) and privileged actions it directly holds (DeployProduction),
    //    but CANNOT escalate to unheld privileged actions (ModifyInfrastructure, MergePullRequest).
    roster
        .authorize_delegated_dispatch(
            &lead_id,
            &peer_priv_id,
            &worker_creds,
            &BTreeSet::from([ActionType::PushCode, ActionType::DeployProduction]),
        )
        .expect("coordinator may supervise PushCode and directly held DeployProduction");
    for priv_action in [
        ActionType::ModifyInfrastructure,
        ActionType::MergePullRequest,
    ] {
        assert_eq!(
            roster.authorize_delegated_dispatch(
                &lead_id,
                &peer_priv_id,
                &worker_creds,
                &BTreeSet::from([priv_action]),
            ),
            Err(RosterError::DelegationPrivilegeEscalation {
                requester: lead_id.clone(),
                assignee: peer_priv_id.clone(),
                action: priv_action,
            })
        );
    }
}

#[test]
fn delegation_edge_cases_cover_inactive_assignee_multi_hop_and_peer_boundaries() {
    let (mut roster, lead_id, worker_id, _, worker_cred) = sample_roster();
    let org_id = OrgId::new("org_acme").unwrap();
    let team_core = TeamId::new("team_core").unwrap();
    let team_infra = TeamId::new("team_infra").unwrap();
    roster
        .register_team(Team::new(team_infra.clone(), org_id.clone(), "Infra", "INFRA").unwrap())
        .unwrap();

    // Add a 2-level manager above `lead_id` (`director -> lead -> worker`).
    let director_id = AgentId::new("agent_director").unwrap();
    let director = Agent::new(
        director_id.clone(),
        org_id.clone(),
        team_core.clone(),
        "Engineering Director",
        "director",
        RuntimeKind::Codex,
    )
    .unwrap()
    .with_permissions([ActionType::ReadRepo, ActionType::ManageTickets]);
    roster.register_agent(director).unwrap();
    roster
        .set_manager(&lead_id, Some(director_id.clone()))
        .unwrap();

    // Add a second manager in `team_core` and a report under them (same-team peer under a
    // different manager than `worker_id`).
    let other_lead_id = AgentId::new("agent_other_lead").unwrap();
    let other_lead = Agent::new(
        other_lead_id.clone(),
        org_id.clone(),
        team_core.clone(),
        "Other Core Lead",
        "coordinator",
        RuntimeKind::Codex,
    )
    .unwrap()
    .with_manager(director_id.clone())
    .unwrap()
    .with_permissions([ActionType::ReadRepo]);
    roster.register_agent(other_lead).unwrap();

    let diff_mgr_peer_id = AgentId::new("agent_core_other_mgr").unwrap();
    let diff_mgr_peer = Agent::new(
        diff_mgr_peer_id.clone(),
        org_id.clone(),
        team_core,
        "Other Subtree Core Worker",
        "engineer",
        RuntimeKind::Codex,
    )
    .unwrap()
    .with_manager(other_lead_id)
    .unwrap()
    .with_permissions([ActionType::ReadRepo]);
    roster.register_agent(diff_mgr_peer).unwrap();

    // Add an agent in a DIFFERENT team (`team_infra`) sharing the SAME manager (`lead_id`)
    // as `worker_id`.
    let diff_team_same_mgr_id = AgentId::new("agent_infra_same_mgr").unwrap();
    let diff_team_same_mgr = Agent::new(
        diff_team_same_mgr_id.clone(),
        org_id,
        team_infra,
        "Infra Worker Under Core Lead",
        "engineer",
        RuntimeKind::Codex,
    )
    .unwrap()
    .with_manager(lead_id.clone())
    .unwrap()
    .with_permissions([ActionType::ReadRepo]);
    roster.register_agent(diff_team_same_mgr).unwrap();

    let no_creds = BTreeSet::new();
    let worker_creds = BTreeSet::from([worker_cred]);
    let read_only = BTreeSet::from([ActionType::ReadRepo]);

    // 1. Multi-hop (2-level) downward delegation succeeds (`director -> worker`).
    roster
        .authorize_delegated_dispatch(&director_id, &worker_id, &worker_creds, &read_only)
        .expect("transitive manager may delegate two hops downward");

    // 2. Multi-hop (2-level) upward delegation is rejected (`worker -> director`).
    assert_eq!(
        roster.authorize_delegated_dispatch(&worker_id, &director_id, &no_creds, &read_only),
        Err(RosterError::UpwardDelegation {
            requester: worker_id.clone(),
            assignee: director_id.clone(),
        })
    );

    // 3. Same-team peers under DIFFERENT managers cannot delegate laterally.
    assert_eq!(
        roster.authorize_delegated_dispatch(&worker_id, &diff_mgr_peer_id, &no_creds, &read_only),
        Err(RosterError::UnauthorizedDelegation {
            requester: worker_id.clone(),
            assignee: diff_mgr_peer_id,
        })
    );

    // 4. Different-team peers sharing the SAME manager cannot delegate laterally.
    assert_eq!(
        roster.authorize_delegated_dispatch(
            &worker_id,
            &diff_team_same_mgr_id,
            &no_creds,
            &read_only,
        ),
        Err(RosterError::UnauthorizedDelegation {
            requester: worker_id.clone(),
            assignee: diff_team_same_mgr_id,
        })
    );

    // 5. Inactive (`Paused` and `Disabled`) assignee is rejected even when requester is manager.
    for inactive_status in [AgentStatus::Paused, AgentStatus::Disabled] {
        roster
            .set_agent_status(&worker_id, inactive_status)
            .unwrap();
        assert_eq!(
            roster.authorize_delegated_dispatch(&lead_id, &worker_id, &worker_creds, &read_only),
            Err(RosterError::AgentNotActive {
                agent_id: worker_id.clone(),
                status: inactive_status,
            })
        );
    }
}
