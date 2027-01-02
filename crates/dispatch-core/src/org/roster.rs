//! Validated organization roster registry, mutators, lookups, and reporting hierarchy.

use std::collections::{BTreeMap, BTreeSet};

use dispatch_kernels::domain::org_delegation as kernels;
use serde::{Deserialize, Serialize, Serializer, ser::SerializeStruct};

use crate::ids::{AgentId, HostId, OrgId, TeamId};

use super::error::RosterError;
use super::models::{Agent, Organization, Team};
use super::status::AgentStatus;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawOrgRoster {
    #[serde(default)]
    organizations: Vec<Organization>,
    #[serde(default)]
    teams: Vec<Team>,
    #[serde(default)]
    agents: Vec<Agent>,
}

/// Validated roster of organizations, teams, and persistent agents with an acyclic reporting
/// hierarchy and strict credential/permission isolation.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(try_from = "RawOrgRoster")]
pub struct OrgRoster {
    organizations: BTreeMap<OrgId, Organization>,
    pub(super) teams: BTreeMap<TeamId, Team>,
    pub(super) agents: BTreeMap<AgentId, Agent>,
}

impl Serialize for OrgRoster {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut state = serializer.serialize_struct("OrgRoster", 3)?;
        let orgs: Vec<&Organization> = self.organizations.values().collect();
        let teams: Vec<&Team> = self.teams.values().collect();
        let agents: Vec<&Agent> = self.agents.values().collect();
        state.serialize_field("organizations", &orgs)?;
        state.serialize_field("teams", &teams)?;
        state.serialize_field("agents", &agents)?;
        state.end()
    }
}

impl TryFrom<RawOrgRoster> for OrgRoster {
    type Error = RosterError;

    fn try_from(raw: RawOrgRoster) -> Result<Self, Self::Error> {
        let mut roster = Self::new();
        for org in raw.organizations {
            roster.register_organization(org)?;
        }
        let mut pending_team_leads = Vec::new();
        for mut team in raw.teams {
            let lead = team.lead_agent_id.take();
            let team_id = team.id.clone();
            roster.register_team(team)?;
            if let Some(lead_id) = lead {
                pending_team_leads.push((team_id, lead_id));
            }
        }

        // Insert agents first (stripping managers temporarily) so managers can appear in any
        // order in serialized JSON, then attach and validate every reporting link for org
        // membership and acyclicity.
        let mut pending_managers = Vec::new();
        for mut agent in raw.agents {
            let manager = agent.reports_to.take();
            let agent_id = agent.id.clone();
            roster.register_agent(agent)?;
            if let Some(manager_id) = manager {
                pending_managers.push((agent_id, manager_id));
            }
        }
        for (agent_id, manager_id) in pending_managers {
            roster.set_manager(&agent_id, Some(manager_id))?;
        }
        for (team_id, lead_id) in pending_team_leads {
            roster.set_team_lead_hydrated(&team_id, Some(lead_id))?;
        }
        Ok(roster)
    }
}

impl OrgRoster {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register_organization(&mut self, org: Organization) -> Result<(), RosterError> {
        if self.organizations.contains_key(&org.id) {
            return Err(RosterError::DuplicateOrganization(org.id));
        }
        if self
            .organizations
            .values()
            .any(|existing| existing.slug == org.slug)
        {
            return Err(RosterError::DuplicateOrganizationSlug(org.slug));
        }
        self.organizations.insert(org.id.clone(), org);
        Ok(())
    }

    pub fn register_team(&mut self, team: Team) -> Result<(), RosterError> {
        if self.teams.contains_key(&team.id) {
            return Err(RosterError::DuplicateTeam(team.id));
        }
        if !self.organizations.contains_key(&team.org_id) {
            return Err(RosterError::OrganizationNotFound(team.org_id));
        }
        if self.teams.values().any(|existing| {
            existing.org_id == team.org_id && existing.key.eq_ignore_ascii_case(&team.key)
        }) {
            return Err(RosterError::DuplicateTeamKey {
                org_id: team.org_id,
                key: team.key,
            });
        }
        self.teams.insert(team.id.clone(), team);
        Ok(())
    }

    /// Assigns or clears a team's lead agent, validating that the lead exists, belongs to the
    /// same organization and team, and is [`AgentStatus::Active`].
    pub fn set_team_lead(
        &mut self,
        team_id: &TeamId,
        lead_agent_id: Option<AgentId>,
    ) -> Result<(), RosterError> {
        let team_org_id = self
            .teams
            .get(team_id)
            .ok_or_else(|| RosterError::TeamNotFound(team_id.clone()))?
            .org_id
            .clone();

        if let Some(ref agent_id) = lead_agent_id {
            let agent = self
                .agents
                .get(agent_id)
                .ok_or_else(|| RosterError::AgentNotFound(agent_id.clone()))?;
            if agent.org_id != team_org_id || &agent.team_id != team_id {
                return Err(RosterError::InvalidTeamLead {
                    team_id: team_id.clone(),
                    agent_id: agent_id.clone(),
                });
            }
            if agent.status != AgentStatus::Active {
                return Err(RosterError::AgentNotActive {
                    agent_id: agent_id.clone(),
                    status: agent.status,
                });
            }
        }

        if let Some(team) = self.teams.get_mut(team_id) {
            team.lead_agent_id = lead_agent_id;
        }
        Ok(())
    }

    /// Hydrates a persisted team lead link while still enforcing same-org and same-team
    /// membership (allows previously assigned leads that were later paused/disabled to load).
    pub fn set_team_lead_hydrated(
        &mut self,
        team_id: &TeamId,
        lead_agent_id: Option<AgentId>,
    ) -> Result<(), RosterError> {
        let team_org_id = self
            .teams
            .get(team_id)
            .ok_or_else(|| RosterError::TeamNotFound(team_id.clone()))?
            .org_id
            .clone();

        if let Some(ref agent_id) = lead_agent_id {
            let agent = self
                .agents
                .get(agent_id)
                .ok_or_else(|| RosterError::AgentNotFound(agent_id.clone()))?;
            if agent.org_id != team_org_id || &agent.team_id != team_id {
                return Err(RosterError::InvalidTeamLead {
                    team_id: team_id.clone(),
                    agent_id: agent_id.clone(),
                });
            }
        }

        if let Some(team) = self.teams.get_mut(team_id) {
            team.lead_agent_id = lead_agent_id;
        }
        Ok(())
    }

    pub fn register_agent(&mut self, agent: Agent) -> Result<(), RosterError> {
        if self.agents.contains_key(&agent.id) {
            return Err(RosterError::DuplicateAgent(agent.id));
        }
        if !self.organizations.contains_key(&agent.org_id) {
            return Err(RosterError::OrganizationNotFound(agent.org_id));
        }
        let team = self
            .teams
            .get(&agent.team_id)
            .ok_or_else(|| RosterError::TeamNotFound(agent.team_id.clone()))?;
        if team.org_id != agent.org_id {
            return Err(RosterError::TeamOrgMismatch {
                team_id: team.id.clone(),
                team_org_id: team.org_id.clone(),
                expected_org_id: agent.org_id,
            });
        }
        if let Some(manager_id) = &agent.reports_to {
            self.validate_manager_link(&agent.id, &agent.org_id, manager_id)?;
        }
        self.agents.insert(agent.id.clone(), agent);
        Ok(())
    }

    /// Updates an agent's reporting manager, validating same-organization membership and acyclicity.
    pub fn set_manager(
        &mut self,
        agent_id: &AgentId,
        manager_id: Option<AgentId>,
    ) -> Result<(), RosterError> {
        let org_id = self
            .agents
            .get(agent_id)
            .ok_or_else(|| RosterError::AgentNotFound(agent_id.clone()))?
            .org_id
            .clone();

        if let Some(ref mgr_id) = manager_id {
            self.validate_manager_link(agent_id, &org_id, mgr_id)?;
        }

        if let Some(agent) = self.agents.get_mut(agent_id) {
            agent.reports_to = manager_id;
        }
        Ok(())
    }

    fn validate_manager_link(
        &self,
        agent_id: &AgentId,
        agent_org_id: &OrgId,
        manager_id: &AgentId,
    ) -> Result<(), RosterError> {
        if agent_id == manager_id {
            return Err(RosterError::SelfReporting(agent_id.clone()));
        }
        let manager = self
            .agents
            .get(manager_id)
            .ok_or_else(|| RosterError::AgentNotFound(manager_id.clone()))?;
        if &manager.org_id != agent_org_id {
            return Err(RosterError::CrossOrgReporting {
                agent_id: agent_id.clone(),
                manager_id: manager_id.clone(),
            });
        }

        // Walk upward from `manager_id` to verify `agent_id` is not already an ancestor.
        let mut cursor = Some(manager_id);
        let mut visited = BTreeSet::new();
        while let Some(current_id) = cursor {
            if current_id == agent_id || !visited.insert(current_id) {
                return Err(RosterError::ReportingCycle {
                    agent_id: agent_id.clone(),
                    manager_id: manager_id.clone(),
                });
            }
            cursor = self
                .agents
                .get(current_id)
                .and_then(|a| a.reports_to.as_ref());
        }
        Ok(())
    }

    /// Updates an agent's lifecycle status (`Active`, `Paused`, or `Disabled`).
    pub fn set_agent_status(
        &mut self,
        agent_id: &AgentId,
        status: AgentStatus,
    ) -> Result<(), RosterError> {
        let agent = self
            .agents
            .get_mut(agent_id)
            .ok_or_else(|| RosterError::AgentNotFound(agent_id.clone()))?;
        agent.status = status;
        Ok(())
    }

    /// Updates an agent's optional execution host binding.
    pub fn set_agent_host(
        &mut self,
        agent_id: &AgentId,
        host_id: Option<HostId>,
    ) -> Result<(), RosterError> {
        let agent = self
            .agents
            .get_mut(agent_id)
            .ok_or_else(|| RosterError::AgentNotFound(agent_id.clone()))?;
        agent.host_id = host_id;
        Ok(())
    }

    pub fn organization(&self, id: &OrgId) -> Option<&Organization> {
        self.organizations.get(id)
    }

    pub fn team(&self, id: &TeamId) -> Option<&Team> {
        self.teams.get(id)
    }

    pub fn agent(&self, id: &AgentId) -> Option<&Agent> {
        self.agents.get(id)
    }

    /// Iterates over all registered agents ordered deterministically by [`AgentId`].
    pub fn agents(&self) -> impl Iterator<Item = &Agent> {
        self.agents.values()
    }

    /// Returns the upward reporting chain starting from the agent's direct manager.
    pub fn reporting_chain(&self, agent_id: &AgentId) -> Result<Vec<&Agent>, RosterError> {
        let agent = self
            .agents
            .get(agent_id)
            .ok_or_else(|| RosterError::AgentNotFound(agent_id.clone()))?;

        let mut chain = Vec::new();
        let mut cursor = agent.reports_to.as_ref();
        while let Some(manager_id) = cursor {
            let manager = self
                .agents
                .get(manager_id)
                .ok_or_else(|| RosterError::AgentNotFound(manager_id.clone()))?;
            chain.push(manager);
            cursor = manager.reports_to.as_ref();
        }
        Ok(chain)
    }

    /// Returns direct reports of `manager_id` ordered by agent ID.
    pub fn direct_reports(&self, manager_id: &AgentId) -> Result<Vec<&Agent>, RosterError> {
        if !self.agents.contains_key(manager_id) {
            return Err(RosterError::AgentNotFound(manager_id.clone()));
        }
        Ok(self
            .agents
            .values()
            .filter(|a| a.reports_to.as_ref() == Some(manager_id))
            .collect())
    }

    /// Returns true if `manager_id` is a direct or transitive manager of `subordinate_id`.
    pub fn is_manager_of(
        &self,
        manager_id: &AgentId,
        subordinate_id: &AgentId,
    ) -> Result<bool, RosterError> {
        if !self.agents.contains_key(manager_id) {
            return Err(RosterError::AgentNotFound(manager_id.clone()));
        }
        let Some(subordinate) = self.agents.get(subordinate_id) else {
            return Err(RosterError::AgentNotFound(subordinate_id.clone()));
        };

        // Project only the traversed `reports_to` chain starting from `subordinate`
        // (at most chain depth + 1 nodes; zero unused permission masks or unrelated agents).
        let mut chain = Vec::new();
        let mut visited: BTreeMap<&AgentId, usize> = BTreeMap::new();
        chain.push(kernels::DelegationAgent {
            org_id: (),
            team_id: (),
            reports_to: None,
            status: kernels::AgentStatus::Active,
            perms_mask: 0,
        });
        visited.insert(&subordinate.id, 0);

        let mut cur_idx = 0usize;
        let mut cursor = subordinate.reports_to.as_ref();
        while let Some(next_id) = cursor {
            if let Some(&existing_idx) = visited.get(next_id) {
                chain[cur_idx].reports_to = Some(existing_idx);
                break;
            }
            let Some(next_agent) = self.agents.get(next_id) else {
                break;
            };
            let next_idx = chain.len();
            chain[cur_idx].reports_to = Some(next_idx);
            chain.push(kernels::DelegationAgent {
                org_id: (),
                team_id: (),
                reports_to: None,
                status: kernels::AgentStatus::Active,
                perms_mask: 0,
            });
            visited.insert(&next_agent.id, next_idx);
            if next_id == manager_id {
                break;
            }
            cur_idx = next_idx;
            cursor = next_agent.reports_to.as_ref();
        }

        let mgr_idx = visited.get(manager_id).copied().unwrap_or(chain.len());
        Ok(kernels::is_manager_of_kernel(&chain, mgr_idx, 0))
    }
}
