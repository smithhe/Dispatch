use std::collections::BTreeSet;

use crate::domain::{ActionType, RuntimeKind};
use crate::ids::{AgentId, HostId, OrgId, TeamId};

use super::super::{Agent, AgentStatus, OrgRoster, Organization, RosterError, Team};
use super::helpers::sample_roster;

#[test]
fn rejects_reporting_cycles_self_reporting_and_cross_org_links() {
    let (mut roster, lead_id, worker_id, _, _) = sample_roster();

    // Direct cycle: lead -> worker when worker -> lead.
    assert_eq!(
        roster.set_manager(&lead_id, Some(worker_id.clone())),
        Err(RosterError::ReportingCycle {
            agent_id: lead_id.clone(),
            manager_id: worker_id.clone(),
        })
    );

    // Self-reporting rejected.
    assert_eq!(
        roster.set_manager(&lead_id, Some(lead_id.clone())),
        Err(RosterError::SelfReporting(lead_id.clone()))
    );

    // Cross-org reporting rejected.
    let org2 = OrgId::new("org_beta").unwrap();
    let team2 = TeamId::new("team_beta").unwrap();
    roster
        .register_organization(Organization::new(org2.clone(), "Beta", "beta").unwrap())
        .unwrap();
    roster
        .register_team(Team::new(team2.clone(), org2.clone(), "Beta Eng", "BETA").unwrap())
        .unwrap();
    let foreign = Agent::new(
        AgentId::new("agent_foreign").unwrap(),
        org2,
        team2,
        "Foreign",
        "engineer",
        RuntimeKind::CursorCloud,
    )
    .unwrap()
    .with_manager(lead_id.clone())
    .unwrap();
    assert_eq!(
        roster.register_agent(foreign),
        Err(RosterError::CrossOrgReporting {
            agent_id: AgentId::new("agent_foreign").unwrap(),
            manager_id: lead_id,
        })
    );
}

#[test]
fn paused_or_disabled_agents_cannot_authorize_actions_or_delegate() {
    let (mut roster, _, worker_id, _, worker_cred) = sample_roster();
    let paused_id = AgentId::new("agent_paused").unwrap();
    let paused = Agent::new(
        paused_id.clone(),
        OrgId::new("org_acme").unwrap(),
        TeamId::new("team_core").unwrap(),
        "Paused Worker",
        "engineer",
        RuntimeKind::Antigravity,
    )
    .unwrap()
    .with_permissions([ActionType::ReadRepo])
    .with_status(AgentStatus::Paused);
    roster.register_agent(paused).unwrap();

    assert_eq!(
        roster.authorize_action(&paused_id, ActionType::ReadRepo),
        Err(RosterError::AgentNotActive {
            agent_id: paused_id.clone(),
            status: AgentStatus::Paused,
        })
    );

    let creds = BTreeSet::from([worker_cred]);
    let actions = BTreeSet::from([ActionType::ReadRepo]);
    assert_eq!(
        roster.authorize_delegated_dispatch(&paused_id, &worker_id, &creds, &actions),
        Err(RosterError::AgentNotActive {
            agent_id: paused_id,
            status: AgentStatus::Paused,
        })
    );

    // Duplicate org slug and team key within the same org are rejected.
    assert_eq!(
        roster.register_organization(
            Organization::new(OrgId::new("org_dup").unwrap(), "Acme 2", "acme").unwrap()
        ),
        Err(RosterError::DuplicateOrganizationSlug("acme".to_string()))
    );
    assert_eq!(
        roster.register_team(
            Team::new(
                TeamId::new("team_dup").unwrap(),
                OrgId::new("org_acme").unwrap(),
                "Core 2",
                " core ",
            )
            .unwrap()
        ),
        Err(RosterError::DuplicateTeamKey {
            org_id: OrgId::new("org_acme").unwrap(),
            key: "core".to_string(),
        })
    );
}

#[test]
fn roster_deserialization_rejects_cycles_and_preserves_order_independence() {
    let cyclic_json = r#"{
            "organizations": [{"id": "org_1", "name": "Org", "slug": "org"}],
            "teams": [{"id": "team_1", "org_id": "org_1", "name": "Team", "key": "T"}],
            "agents": [
                {"id": "a1", "org_id": "org_1", "team_id": "team_1", "name": "A1", "role": "eng", "runtime": "codex", "reports_to": "a2"},
                {"id": "a2", "org_id": "org_1", "team_id": "team_1", "name": "A2", "role": "eng", "runtime": "codex", "reports_to": "a1"}
            ]
        }"#;
    assert!(serde_json::from_str::<OrgRoster>(cyclic_json).is_err());

    // Subordinate listed before manager in JSON still deserializes cleanly.
    let valid_json = r#"{
            "organizations": [{"id": "org_1", "name": "Org", "slug": "org"}],
            "teams": [{"id": "team_1", "org_id": "org_1", "name": "Team", "key": "T"}],
            "agents": [
                {"id": "sub", "org_id": "org_1", "team_id": "team_1", "name": "Sub", "role": "eng", "runtime": "antigravity", "host_id": "host_1", "reports_to": "mgr"},
                {"id": "mgr", "org_id": "org_1", "team_id": "team_1", "name": "Mgr", "role": "lead", "runtime": "codex"}
            ]
        }"#;
    let roster: OrgRoster = serde_json::from_str(valid_json).expect("valid roster");
    assert!(
        roster
            .is_manager_of(&AgentId::new("mgr").unwrap(), &AgentId::new("sub").unwrap())
            .unwrap()
    );

    let serialized = serde_json::to_string(&roster).expect("serialize roster");
    let roundtripped: OrgRoster = serde_json::from_str(&serialized).expect("roundtrip roster");
    assert_eq!(roundtripped, roster);

    // Unknown fields on Organization, Team, Agent, and OrgRoster are rejected.
    let unknown_agent_field = r#"{
            "id": "a_extra",
            "org_id": "org_1",
            "team_id": "team_1",
            "name": "Extra",
            "role": "eng",
            "runtime": "codex",
            "unknown_flag": true
        }"#;
    assert!(serde_json::from_str::<Agent>(unknown_agent_field).is_err());
    let unknown_roster_field = r#"{"organizations": [], "teams": [], "agents": [], "extra": 1}"#;
    assert!(serde_json::from_str::<OrgRoster>(unknown_roster_field).is_err());
}

#[test]
fn lifecycle_mutators_and_agents_iterator_enforce_invariants() {
    let (mut roster, lead_id, worker_id, _, _) = sample_roster();

    // `agents()` iterates deterministically ordered by AgentId.
    let ids: Vec<&AgentId> = roster.agents().map(Agent::id).collect();
    assert_eq!(ids, vec![&lead_id, &worker_id]);

    // `set_agent_status` updates status and rejects unknown agents.
    roster
        .set_agent_status(&worker_id, AgentStatus::Paused)
        .expect("pause worker");
    assert_eq!(
        roster.agent(&worker_id).unwrap().status(),
        AgentStatus::Paused
    );
    roster
        .set_agent_status(&worker_id, AgentStatus::Disabled)
        .expect("disable worker");
    assert_eq!(
        roster.agent(&worker_id).unwrap().status(),
        AgentStatus::Disabled
    );
    roster
        .set_agent_status(&worker_id, AgentStatus::Active)
        .expect("reactivate worker");
    assert_eq!(
        roster.agent(&worker_id).unwrap().status(),
        AgentStatus::Active
    );
    let unknown = AgentId::new("agent_missing").unwrap();
    assert_eq!(
        roster.set_agent_status(&unknown, AgentStatus::Paused),
        Err(RosterError::AgentNotFound(unknown.clone()))
    );

    // `set_agent_host` permits assigning, reassigning, and clearing optional HostId on any runtime.
    assert_eq!(
        roster.agent(&worker_id).unwrap().host_id(),
        Some(&HostId::new("host_alpha").unwrap())
    );

    let host_beta = HostId::new("host_beta").unwrap();
    roster
        .set_agent_host(&worker_id, Some(host_beta.clone()))
        .expect("reassign agent host");
    assert_eq!(
        roster.agent(&worker_id).unwrap().host_id(),
        Some(&host_beta)
    );
    roster
        .set_agent_host(&worker_id, None)
        .expect("clear optional host on Antigravity agent");
    assert_eq!(roster.agent(&worker_id).unwrap().host_id(), None);

    roster
        .set_agent_host(&lead_id, Some(host_beta.clone()))
        .expect("assign optional host to Codex agent");
    assert_eq!(roster.agent(&lead_id).unwrap().host_id(), Some(&host_beta));
    roster
        .set_agent_host(&lead_id, None)
        .expect("clear optional host on Codex agent");
    assert_eq!(roster.agent(&lead_id).unwrap().host_id(), None);
    assert_eq!(
        roster.set_agent_host(&unknown, None),
        Err(RosterError::AgentNotFound(unknown))
    );
}
