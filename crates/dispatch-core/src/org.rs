use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize, Serializer, ser::SerializeStruct};
use thiserror::Error;

use crate::domain::{ActionType, RuntimeKind};
use crate::ids::{AgentId, CredentialId, HostId, OrgId, TeamId};

/// Errors returned when validating or querying organization, team, and agent rosters.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum RosterError {
    #[error("{field} must not be empty")]
    EmptyField { field: &'static str },
    #[error("organization slug must be lowercase ASCII alphanumeric with optional single hyphens")]
    InvalidSlug,
    #[error("duplicate organization ID: {0}")]
    DuplicateOrganization(OrgId),
    #[error("duplicate organization slug: {0}")]
    DuplicateOrganizationSlug(String),
    #[error("duplicate team ID: {0}")]
    DuplicateTeam(TeamId),
    #[error("duplicate team key {key} in organization {org_id}")]
    DuplicateTeamKey { org_id: OrgId, key: String },
    #[error("duplicate agent ID: {0}")]
    DuplicateAgent(AgentId),
    #[error("organization not found: {0}")]
    OrganizationNotFound(OrgId),
    #[error("team not found: {0}")]
    TeamNotFound(TeamId),
    #[error("agent not found: {0}")]
    AgentNotFound(AgentId),
    #[error("team {team_id} belongs to organization {team_org_id}, not {expected_org_id}")]
    TeamOrgMismatch {
        team_id: TeamId,
        team_org_id: OrgId,
        expected_org_id: OrgId,
    },
    #[error("agent {0} cannot report to itself")]
    SelfReporting(AgentId),
    #[error("agent {agent_id} cannot report to {manager_id} across organizations")]
    CrossOrgReporting {
        agent_id: AgentId,
        manager_id: AgentId,
    },
    #[error("assigning {manager_id} as manager of {agent_id} would create a reporting cycle")]
    ReportingCycle {
        agent_id: AgentId,
        manager_id: AgentId,
    },
    #[error("cross-organization delegation between {requester} and {assignee} is forbidden")]
    CrossOrgDelegation {
        requester: AgentId,
        assignee: AgentId,
    },
    #[error("agent {agent_id} is not active (status: {status:?})")]
    AgentNotActive {
        agent_id: AgentId,
        status: AgentStatus,
    },
    #[error(
        "agent {agent_id} does not hold credential {credential_id} (reporting hierarchy never transfers credentials)"
    )]
    CredentialNotGranted {
        agent_id: AgentId,
        credential_id: CredentialId,
    },
    #[error(
        "agent {agent_id} does not hold execution permission {action:?} (reporting hierarchy never transfers permissions)"
    )]
    PermissionNotGranted {
        agent_id: AgentId,
        action: ActionType,
    },
    #[error(
        "agent {agent_id} with runtime {runtime:?} requires a host_id for shared-host serialization"
    )]
    MissingRequiredHost {
        agent_id: AgentId,
        runtime: RuntimeKind,
    },
}

fn validate_non_empty(field: &'static str, value: &str) -> Result<(), RosterError> {
    if value.trim().is_empty() {
        return Err(RosterError::EmptyField { field });
    }
    Ok(())
}

fn validate_slug(slug: &str) -> Result<(), RosterError> {
    if slug.is_empty()
        || slug.starts_with('-')
        || slug.ends_with('-')
        || slug.contains("--")
        || !slug
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    {
        return Err(RosterError::InvalidSlug);
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawOrganization {
    id: OrgId,
    name: String,
    slug: String,
}

/// Top-level organization owning teams, projects, and persistent agents.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawOrganization")]
pub struct Organization {
    id: OrgId,
    name: String,
    slug: String,
}

impl TryFrom<RawOrganization> for Organization {
    type Error = RosterError;

    fn try_from(raw: RawOrganization) -> Result<Self, Self::Error> {
        Self::new(raw.id, raw.name, raw.slug)
    }
}

impl Organization {
    pub fn new(
        id: OrgId,
        name: impl Into<String>,
        slug: impl Into<String>,
    ) -> Result<Self, RosterError> {
        let name = name.into();
        let slug = slug.into();
        validate_non_empty("organization name", &name)?;
        validate_slug(&slug)?;
        Ok(Self { id, name, slug })
    }

    pub fn id(&self) -> &OrgId {
        &self.id
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn slug(&self) -> &str {
        &self.slug
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawTeam {
    id: TeamId,
    org_id: OrgId,
    name: String,
    key: String,
}

/// Team within an organization, synchronized with a project tracker team key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawTeam")]
pub struct Team {
    id: TeamId,
    org_id: OrgId,
    name: String,
    key: String,
}

impl TryFrom<RawTeam> for Team {
    type Error = RosterError;

    fn try_from(raw: RawTeam) -> Result<Self, Self::Error> {
        Self::new(raw.id, raw.org_id, raw.name, raw.key)
    }
}

impl Team {
    pub fn new(
        id: TeamId,
        org_id: OrgId,
        name: impl Into<String>,
        key: impl Into<String>,
    ) -> Result<Self, RosterError> {
        let name = name.into();
        let key = key.into().trim().to_string();
        validate_non_empty("team name", &name)?;
        validate_non_empty("team key", &key)?;
        Ok(Self {
            id,
            org_id,
            name,
            key,
        })
    }

    pub fn id(&self) -> &TeamId {
        &self.id
    }

    pub fn org_id(&self) -> &OrgId {
        &self.org_id
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn key(&self) -> &str {
        &self.key
    }
}

/// Lifecycle status of a persistent agent in the roster.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentStatus {
    #[default]
    Active,
    Paused,
    Disabled,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawAgent {
    id: AgentId,
    org_id: OrgId,
    team_id: TeamId,
    name: String,
    role: String,
    runtime: RuntimeKind,
    #[serde(default)]
    host_id: Option<HostId>,
    #[serde(default)]
    reports_to: Option<AgentId>,
    #[serde(default)]
    credential_grants: BTreeSet<CredentialId>,
    #[serde(default)]
    execution_permissions: BTreeSet<ActionType>,
    #[serde(default)]
    status: AgentStatus,
}

/// Persistent agent identity with explicit, non-inheritable credential grants and permissions.
///
/// Security invariant: `reports_to` models organizational oversight and escalation only.
/// Credentials, tokens, and execution permissions are strictly bound to each agent's own
/// `credential_grants` and `execution_permissions` and never transfer across reporting lines.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawAgent")]
pub struct Agent {
    id: AgentId,
    org_id: OrgId,
    team_id: TeamId,
    name: String,
    role: String,
    runtime: RuntimeKind,
    host_id: Option<HostId>,
    reports_to: Option<AgentId>,
    credential_grants: BTreeSet<CredentialId>,
    execution_permissions: BTreeSet<ActionType>,
    status: AgentStatus,
}

impl TryFrom<RawAgent> for Agent {
    type Error = RosterError;

    fn try_from(raw: RawAgent) -> Result<Self, Self::Error> {
        let mut agent = match raw.host_id {
            Some(host_id) => Self::new_with_host(
                raw.id,
                raw.org_id,
                raw.team_id,
                raw.name,
                raw.role,
                raw.runtime,
                host_id,
            )?,
            None => Self::new(
                raw.id,
                raw.org_id,
                raw.team_id,
                raw.name,
                raw.role,
                raw.runtime,
            )?,
        };
        if let Some(manager) = raw.reports_to {
            if manager == agent.id {
                return Err(RosterError::SelfReporting(agent.id));
            }
            agent.reports_to = Some(manager);
        }
        agent.credential_grants = raw.credential_grants;
        agent.execution_permissions = raw.execution_permissions;
        agent.status = raw.status;
        Ok(agent)
    }
}

impl Agent {
    /// Constructs an agent for runtimes that do not require a shared-host binding.
    ///
    /// Returns [`RosterError::MissingRequiredHost`] if `runtime.requires_host()` is true
    /// (use [`Self::new_with_host`] instead), guaranteeing every constructed `Agent` satisfies
    /// serialization round-trip invariants.
    pub fn new(
        id: AgentId,
        org_id: OrgId,
        team_id: TeamId,
        name: impl Into<String>,
        role: impl Into<String>,
        runtime: RuntimeKind,
    ) -> Result<Self, RosterError> {
        if runtime.requires_host() {
            return Err(RosterError::MissingRequiredHost {
                agent_id: id,
                runtime,
            });
        }
        Self::build(id, org_id, team_id, name, role, runtime, None)
    }

    /// Constructs an agent explicitly bound to `host_id` (required for [`RuntimeKind::Hermes`]).
    pub fn new_with_host(
        id: AgentId,
        org_id: OrgId,
        team_id: TeamId,
        name: impl Into<String>,
        role: impl Into<String>,
        runtime: RuntimeKind,
        host_id: HostId,
    ) -> Result<Self, RosterError> {
        Self::build(id, org_id, team_id, name, role, runtime, Some(host_id))
    }

    fn build(
        id: AgentId,
        org_id: OrgId,
        team_id: TeamId,
        name: impl Into<String>,
        role: impl Into<String>,
        runtime: RuntimeKind,
        host_id: Option<HostId>,
    ) -> Result<Self, RosterError> {
        let name = name.into();
        let role = role.into();
        validate_non_empty("agent name", &name)?;
        validate_non_empty("agent role", &role)?;
        Ok(Self {
            id,
            org_id,
            team_id,
            name,
            role,
            runtime,
            host_id,
            reports_to: None,
            credential_grants: BTreeSet::new(),
            execution_permissions: BTreeSet::new(),
            status: AgentStatus::Active,
        })
    }

    pub fn with_host(mut self, host_id: HostId) -> Self {
        self.host_id = Some(host_id);
        self
    }

    pub fn with_manager(mut self, manager_id: AgentId) -> Result<Self, RosterError> {
        if manager_id == self.id {
            return Err(RosterError::SelfReporting(self.id));
        }
        self.reports_to = Some(manager_id);
        Ok(self)
    }

    pub fn with_credentials(mut self, credentials: impl IntoIterator<Item = CredentialId>) -> Self {
        self.credential_grants.extend(credentials);
        self
    }

    pub fn with_permissions(mut self, permissions: impl IntoIterator<Item = ActionType>) -> Self {
        self.execution_permissions.extend(permissions);
        self
    }

    pub fn with_status(mut self, status: AgentStatus) -> Self {
        self.status = status;
        self
    }

    pub fn id(&self) -> &AgentId {
        &self.id
    }

    pub fn org_id(&self) -> &OrgId {
        &self.org_id
    }

    pub fn team_id(&self) -> &TeamId {
        &self.team_id
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn role(&self) -> &str {
        &self.role
    }

    pub const fn runtime(&self) -> RuntimeKind {
        self.runtime
    }

    pub fn host_id(&self) -> Option<&HostId> {
        self.host_id.as_ref()
    }

    pub fn reports_to(&self) -> Option<&AgentId> {
        self.reports_to.as_ref()
    }

    pub fn credential_grants(&self) -> &BTreeSet<CredentialId> {
        &self.credential_grants
    }

    pub fn execution_permissions(&self) -> &BTreeSet<ActionType> {
        &self.execution_permissions
    }

    pub const fn status(&self) -> AgentStatus {
        self.status
    }
}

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
    teams: BTreeMap<TeamId, Team>,
    agents: BTreeMap<AgentId, Agent>,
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
        for team in raw.teams {
            roster.register_team(team)?;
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

    pub fn register_agent(&mut self, agent: Agent) -> Result<(), RosterError> {
        if agent.runtime.requires_host() && agent.host_id.is_none() {
            return Err(RosterError::MissingRequiredHost {
                agent_id: agent.id,
                runtime: agent.runtime,
            });
        }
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

    pub fn organization(&self, id: &OrgId) -> Option<&Organization> {
        self.organizations.get(id)
    }

    pub fn team(&self, id: &TeamId) -> Option<&Team> {
        self.teams.get(id)
    }

    pub fn agent(&self, id: &AgentId) -> Option<&Agent> {
        self.agents.get(id)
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
        let chain = self.reporting_chain(subordinate_id)?;
        Ok(chain.iter().any(|ancestor| &ancestor.id == manager_id))
    }

    /// Returns the **only** credentials usable by `agent_id`.
    ///
    /// Reporting hierarchy never transfers credentials from managers or subordinates.
    pub fn effective_credentials(
        &self,
        agent_id: &AgentId,
    ) -> Result<&BTreeSet<CredentialId>, RosterError> {
        let agent = self
            .agents
            .get(agent_id)
            .ok_or_else(|| RosterError::AgentNotFound(agent_id.clone()))?;
        Ok(&agent.credential_grants)
    }

    /// Returns the **only** execution permissions usable by `agent_id`.
    ///
    /// Reporting hierarchy never transfers execution permissions from managers or subordinates.
    pub fn effective_permissions(
        &self,
        agent_id: &AgentId,
    ) -> Result<&BTreeSet<ActionType>, RosterError> {
        let agent = self
            .agents
            .get(agent_id)
            .ok_or_else(|| RosterError::AgentNotFound(agent_id.clone()))?;
        Ok(&agent.execution_permissions)
    }

    /// Verifies that `actor` is active and directly owns `credential_id`.
    pub fn authorize_credential_use(
        &self,
        actor: &AgentId,
        credential_id: &CredentialId,
    ) -> Result<(), RosterError> {
        let agent = self
            .agents
            .get(actor)
            .ok_or_else(|| RosterError::AgentNotFound(actor.clone()))?;
        if agent.status != AgentStatus::Active {
            return Err(RosterError::AgentNotActive {
                agent_id: agent.id.clone(),
                status: agent.status,
            });
        }
        if !agent.credential_grants.contains(credential_id) {
            return Err(RosterError::CredentialNotGranted {
                agent_id: agent.id.clone(),
                credential_id: credential_id.clone(),
            });
        }
        Ok(())
    }

    /// Verifies that `actor` is active and directly holds `action`.
    pub fn authorize_action(&self, actor: &AgentId, action: ActionType) -> Result<(), RosterError> {
        let agent = self
            .agents
            .get(actor)
            .ok_or_else(|| RosterError::AgentNotFound(actor.clone()))?;
        if agent.status != AgentStatus::Active {
            return Err(RosterError::AgentNotActive {
                agent_id: agent.id.clone(),
                status: agent.status,
            });
        }
        if !agent.execution_permissions.contains(&action) {
            return Err(RosterError::PermissionNotGranted {
                agent_id: agent.id.clone(),
                action,
            });
        }
        Ok(())
    }

    /// Authorizes `requester` delegating work requiring `required_credentials` and
    /// `required_actions` to `assignee`.
    ///
    /// Security invariants:
    /// - Both `requester` and `assignee` must belong to the same organization and be `Active`.
    /// - Any active agent in the organization may delegate a request to an active peer or
    ///   subordinate, but `requester`'s credentials and permissions NEVER transfer to
    ///   `assignee` — `assignee` must directly hold every required credential and action itself.
    pub fn authorize_delegated_dispatch(
        &self,
        requester: &AgentId,
        assignee: &AgentId,
        required_credentials: &BTreeSet<CredentialId>,
        required_actions: &BTreeSet<ActionType>,
    ) -> Result<(), RosterError> {
        let req_agent = self
            .agents
            .get(requester)
            .ok_or_else(|| RosterError::AgentNotFound(requester.clone()))?;
        let target_agent = self
            .agents
            .get(assignee)
            .ok_or_else(|| RosterError::AgentNotFound(assignee.clone()))?;

        if req_agent.org_id != target_agent.org_id {
            return Err(RosterError::CrossOrgDelegation {
                requester: requester.clone(),
                assignee: assignee.clone(),
            });
        }
        if req_agent.status != AgentStatus::Active {
            return Err(RosterError::AgentNotActive {
                agent_id: req_agent.id.clone(),
                status: req_agent.status,
            });
        }
        if target_agent.status != AgentStatus::Active {
            return Err(RosterError::AgentNotActive {
                agent_id: target_agent.id.clone(),
                status: target_agent.status,
            });
        }
        for credential in required_credentials {
            if !target_agent.credential_grants.contains(credential) {
                return Err(RosterError::CredentialNotGranted {
                    agent_id: target_agent.id.clone(),
                    credential_id: credential.clone(),
                });
            }
        }
        for &action in required_actions {
            if !target_agent.execution_permissions.contains(&action) {
                return Err(RosterError::PermissionNotGranted {
                    agent_id: target_agent.id.clone(),
                    action,
                });
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_roster() -> (OrgRoster, AgentId, AgentId, CredentialId, CredentialId) {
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
            RuntimeKind::Hermes,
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
                {"id": "sub", "org_id": "org_1", "team_id": "team_1", "name": "Sub", "role": "eng", "runtime": "hermes", "host_id": "host_1", "reports_to": "mgr"},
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

        // Hermes agents without a host_id are rejected at construction AND deserialization.
        let hostless_hermes = r#"{
            "id": "sub_no_host",
            "org_id": "org_1",
            "team_id": "team_1",
            "name": "Sub",
            "role": "eng",
            "runtime": "hermes"
        }"#;
        assert!(serde_json::from_str::<Agent>(hostless_hermes).is_err());

        assert_eq!(
            Agent::new(
                AgentId::new("hermes_no_host").unwrap(),
                OrgId::new("org_1").unwrap(),
                TeamId::new("team_1").unwrap(),
                "Hermes No Host",
                "engineer",
                RuntimeKind::Hermes,
            ),
            Err(RosterError::MissingRequiredHost {
                agent_id: AgentId::new("hermes_no_host").unwrap(),
                runtime: RuntimeKind::Hermes,
            })
        );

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
        let unknown_roster_field =
            r#"{"organizations": [], "teams": [], "agents": [], "extra": 1}"#;
        assert!(serde_json::from_str::<OrgRoster>(unknown_roster_field).is_err());
    }
}
