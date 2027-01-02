use crate::domain::{ActionType, RuntimeKind};
use crate::ids::{AgentId, CredentialId, HostId, OrgId, TeamId};

use super::super::{Agent, OrgRoster, Organization, Team};

pub(super) fn sample_roster() -> (OrgRoster, AgentId, AgentId, CredentialId, CredentialId) {
    let mut roster = OrgRoster::new();
    let org_id = OrgId::new("org_acme").unwrap();
    let team_id = TeamId::new("team_core").unwrap();
    roster
        .register_organization(Organization::new(org_id.clone(), "Acme", "acme").unwrap())
        .unwrap();
    roster
        .register_team(Team::new(team_id.clone(), org_id.clone(), "Core", "CORE").unwrap())
        .unwrap();

    let lead_cred = CredentialId::new("cred_prod_deploy").unwrap();
    let worker_cred = CredentialId::new("cred_repo_read").unwrap();

    let lead_id = AgentId::new("agent_lead").unwrap();
    let worker_id = AgentId::new("agent_worker").unwrap();

    let lead = Agent::new(
        lead_id.clone(),
        org_id.clone(),
        team_id.clone(),
        "Lead Coordinator",
        "coordinator",
        RuntimeKind::Codex,
    )
    .unwrap()
    .with_credentials([lead_cred.clone()])
    .with_permissions([ActionType::DeployProduction, ActionType::ManageTickets]);

    let worker = Agent::new_with_host(
        worker_id.clone(),
        org_id,
        team_id,
        "Build Worker",
        "engineer",
        RuntimeKind::Antigravity,
        HostId::new("host_alpha").unwrap(),
    )
    .unwrap()
    .with_manager(lead_id.clone())
    .unwrap()
    .with_credentials([worker_cred.clone()])
    .with_permissions([ActionType::ReadRepo, ActionType::RunTests]);

    roster.register_agent(lead).unwrap();
    roster.register_agent(worker).unwrap();
    (roster, lead_id, worker_id, lead_cred, worker_cred)
}
