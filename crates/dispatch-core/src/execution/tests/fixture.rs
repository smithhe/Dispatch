use crate::domain::{ActionType, RuntimeKind};
use crate::ids::{AgentId, HostId, OrgId, ProductId, ProjectId, TeamId, TicketId};
use crate::org::{Agent, OrgRoster, Organization, Team};
use crate::policy::{PolicyScope, ProductPolicy, ProjectScope, RepoIdentifier, SubtaskScope};

pub(super) struct TestFixture {
    pub(super) roster: OrgRoster,
    pub(super) product: ProductPolicy,
}

impl TestFixture {
    pub(super) fn new() -> Self {
        let mut roster = OrgRoster::new();
        let org = OrgId::new("org_1").unwrap();
        let team = TeamId::new("team_1").unwrap();
        roster
            .register_organization(Organization::new(org.clone(), "Acme", "acme").unwrap())
            .unwrap();
        roster
            .register_team(Team::new(team.clone(), org.clone(), "Core", "CORE").unwrap())
            .unwrap();

        let shared_host = HostId::new("host_worker_1").unwrap();
        for (id, runtime, host) in [
            (
                "antigravity_a",
                RuntimeKind::Antigravity,
                Some(shared_host.clone()),
            ),
            ("antigravity_b", RuntimeKind::Antigravity, Some(shared_host)),
            ("codex_1", RuntimeKind::Codex, None),
            ("codex_free", RuntimeKind::Codex, None),
            ("agent_1", RuntimeKind::Codex, None),
            ("agent_2", RuntimeKind::Codex, None),
            ("agent_3", RuntimeKind::Codex, None),
            ("agent_4", RuntimeKind::Codex, None),
        ] {
            let agent = match host {
                Some(h) => Agent::new_with_host(
                    AgentId::new(id).unwrap(),
                    org.clone(),
                    team.clone(),
                    id,
                    "eng",
                    runtime,
                    h,
                )
                .unwrap(),
                None => Agent::new(
                    AgentId::new(id).unwrap(),
                    org.clone(),
                    team.clone(),
                    id,
                    "eng",
                    runtime,
                )
                .unwrap(),
            };
            roster.register_agent(agent).unwrap();
        }

        let product = ProductPolicy::new(
            org,
            ProductId::new("prod_1").unwrap(),
            PolicyScope::new(
                [RepoIdentifier::parse("acme/dispatch").unwrap()],
                [],
                [ActionType::ReadRepo],
            )
            .unwrap(),
        );
        Self { roster, product }
    }

    pub(super) fn project(&self, id: &str) -> ProjectScope {
        ProjectScope::derive(
            ProjectId::new(id).unwrap(),
            &self.product,
            self.product.scope.clone(),
        )
        .unwrap()
    }

    pub(super) fn subtask(&self, project: &ProjectScope, ticket: &str) -> SubtaskScope {
        SubtaskScope::derive(
            TicketId::new(ticket).unwrap(),
            project,
            self.product.scope.clone(),
        )
        .unwrap()
    }
}
