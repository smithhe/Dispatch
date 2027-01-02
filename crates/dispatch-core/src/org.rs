use std::collections::{BTreeMap, BTreeSet};

use dispatch_kernels::domain::org_delegation as kernels;
use serde::{Deserialize, Serialize, Serializer, ser::SerializeStruct};
use thiserror::Error;

use crate::chat::ChatAutonomyMode;
use crate::comms::CommsRoomKind;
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
    #[error("agent {0} cannot delegate work to itself")]
    SelfDelegation(AgentId),
    #[error("upward delegation from subordinate {requester} to manager {assignee} is forbidden")]
    UpwardDelegation {
        requester: AgentId,
        assignee: AgentId,
    },
    #[error(
        "agent {requester} is not authorized to delegate to {assignee} (must be a reporting manager or same-team peer sharing a reporting manager)"
    )]
    UnauthorizedDelegation {
        requester: AgentId,
        assignee: AgentId,
    },
    #[error("delegated dispatch must specify at least one required action")]
    EmptyDelegationActions,
    #[error(
        "agent {requester} cannot delegate action {action:?} to {assignee} without holding or supervising that capability"
    )]
    DelegationPrivilegeEscalation {
        requester: AgentId,
        assignee: AgentId,
        action: ActionType,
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
        "agent {agent_id} cannot lead team {team_id} (must belong to the same organization and team)"
    )]
    InvalidTeamLead { team_id: TeamId, agent_id: AgentId },
    #[error("communication room requires at least one other active participant")]
    EmptyRoomParticipants,
    #[error("cross-organization communication between {requester} and {target} is forbidden")]
    CrossOrgCommunication { requester: AgentId, target: AgentId },
    #[error(
        "agent {requester} is not authorized to reach {target} under the communication topology"
    )]
    UnauthorizedRoomParticipant { requester: AgentId, target: AgentId },
    #[error("agent {requester} must be a team lead or executive to open a cross-team room")]
    CrossTeamRoomUnauthorized { requester: AgentId },
    #[error("agent {agent_id} is not an active participant in this room")]
    NotRoomParticipant { agent_id: AgentId },
    #[error("agent {inviter} must be a team lead or executive to invite participants to a room")]
    InviteUnauthorized { inviter: AgentId },
    #[error("agent {agent_id} is already a participant in this room")]
    AlreadyRoomParticipant { agent_id: AgentId },
    #[error(
        "agent {inviter} can only invite active agents from their own team or reporting subtree (rejected {invitee})"
    )]
    InviteeOutOfSubtree { inviter: AgentId, invitee: AgentId },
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

/// Top-level organization owning teams, products, and persistent agents.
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
    #[serde(default)]
    lead_agent_id: Option<AgentId>,
}

/// Team within an organization, synchronized with a project tracker team key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawTeam")]
pub struct Team {
    id: TeamId,
    org_id: OrgId,
    name: String,
    key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    lead_agent_id: Option<AgentId>,
}

impl TryFrom<RawTeam> for Team {
    type Error = RosterError;

    fn try_from(raw: RawTeam) -> Result<Self, Self::Error> {
        let mut team = Self::new(raw.id, raw.org_id, raw.name, raw.key)?;
        team.lead_agent_id = raw.lead_agent_id;
        Ok(team)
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
            lead_agent_id: None,
        })
    }

    pub fn with_lead(mut self, lead_agent_id: AgentId) -> Self {
        self.lead_agent_id = Some(lead_agent_id);
        self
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

    pub fn lead_agent_id(&self) -> Option<&AgentId> {
        self.lead_agent_id.as_ref()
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

impl AgentStatus {
    pub(crate) const fn to_kernel(self) -> kernels::AgentStatus {
        match self {
            Self::Active => kernels::AgentStatus::Active,
            Self::Paused => kernels::AgentStatus::Paused,
            Self::Disabled => kernels::AgentStatus::Disabled,
        }
    }

    pub(crate) const fn from_kernel(value: kernels::AgentStatus) -> Self {
        match value {
            kernels::AgentStatus::Active => Self::Active,
            kernels::AgentStatus::Paused => Self::Paused,
            kernels::AgentStatus::Disabled => Self::Disabled,
        }
    }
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
    #[serde(default)]
    chat_autonomy_mode: ChatAutonomyMode,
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
    chat_autonomy_mode: ChatAutonomyMode,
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
        agent.chat_autonomy_mode = raw.chat_autonomy_mode;
        Ok(agent)
    }
}

impl Agent {
    /// Constructs an agent without an explicit execution host binding.
    pub fn new(
        id: AgentId,
        org_id: OrgId,
        team_id: TeamId,
        name: impl Into<String>,
        role: impl Into<String>,
        runtime: RuntimeKind,
    ) -> Result<Self, RosterError> {
        Self::build(id, org_id, team_id, name, role, runtime, None)
    }

    /// Constructs an agent explicitly bound to `host_id`.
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
            chat_autonomy_mode: ChatAutonomyMode::default(),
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

    pub fn with_chat_autonomy_mode(mut self, mode: ChatAutonomyMode) -> Self {
        self.chat_autonomy_mode = mode;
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

    pub const fn chat_autonomy_mode(&self) -> ChatAutonomyMode {
        self.chat_autonomy_mode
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

    fn delegation_kernel_projection(
        &self,
    ) -> (
        Vec<&AgentId>,
        Vec<kernels::DelegationAgent<&OrgId, &TeamId>>,
    ) {
        let agent_ids: Vec<&AgentId> = self.agents.keys().collect();
        let kernel_agents = self
            .agents
            .values()
            .map(|agent| {
                let mut perms_mask = 0u16;
                for &action in &agent.execution_permissions {
                    perms_mask |= action.to_kernel().bit();
                }
                let reports_to = agent
                    .reports_to
                    .as_ref()
                    .and_then(|mgr_id| agent_ids.binary_search(&mgr_id).ok());
                kernels::DelegationAgent {
                    org_id: &agent.org_id,
                    team_id: &agent.team_id,
                    reports_to,
                    status: agent.status.to_kernel(),
                    perms_mask,
                }
            })
            .collect();
        (agent_ids, kernel_agents)
    }

    fn manager_graph_projection(&self) -> (Vec<&AgentId>, Vec<kernels::DelegationAgent<(), ()>>) {
        let agent_ids: Vec<&AgentId> = self.agents.keys().collect();
        let kernel_agents = self
            .agents
            .values()
            .map(|agent| {
                let reports_to = agent
                    .reports_to
                    .as_ref()
                    .and_then(|mgr_id| agent_ids.binary_search(&mgr_id).ok());
                kernels::DelegationAgent {
                    org_id: (),
                    team_id: (),
                    reports_to,
                    status: kernels::AgentStatus::Active,
                    perms_mask: 0,
                }
            })
            .collect();
        (agent_ids, kernel_agents)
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
    /// Security invariants (fail-closed):
    /// - Both `requester` and `assignee` must exist, be distinct (no self-delegation), belong to
    ///   the same organization, and be [`AgentStatus::Active`].
    /// - `required_actions` must be non-empty so capability checks cannot be bypassed.
    /// - `requester` must be either a direct/transitive reporting manager of `assignee` or a
    ///   same-team peer sharing a concrete reporting manager (`team_id` equal and
    ///   `reports_to.is_some()` with equal `reports_to`). Upward delegation to a direct or
    ///   transitive manager, cross-team / cross-subtree lateral delegation, and peer delegation
    ///   between unmanaged root agents (`reports_to: None`) are rejected.
    /// - Confused-deputy / privilege-escalation guard: for every action in `required_actions`,
    ///   `requester` must either directly hold that action OR be a reporting manager of `assignee`
    ///   holding [`ActionType::ManageTickets`] supervising a non-privileged action (see
    ///   [`ActionType::is_privileged`]). High-impact privileged actions always require `requester`
    ///   itself to hold the action directly.
    /// - `requester`'s credentials and permissions NEVER transfer to `assignee` — `assignee` must
    ///   directly hold every required credential and action itself.
    pub fn authorize_delegated_dispatch(
        &self,
        requester: &AgentId,
        assignee: &AgentId,
        required_credentials: &BTreeSet<CredentialId>,
        required_actions: &BTreeSet<ActionType>,
    ) -> Result<(), RosterError> {
        let _ = self
            .agents
            .get(requester)
            .ok_or_else(|| RosterError::AgentNotFound(requester.clone()))?;
        let target_agent = self
            .agents
            .get(assignee)
            .ok_or_else(|| RosterError::AgentNotFound(assignee.clone()))?;

        let (agent_ids, kernel_agents) = self.delegation_kernel_projection();
        let req_idx = agent_ids
            .binary_search(&requester)
            .map_err(|_| RosterError::AgentNotFound(requester.clone()))?;
        let asg_idx = agent_ids
            .binary_search(&assignee)
            .map_err(|_| RosterError::AgentNotFound(assignee.clone()))?;

        let req_creds: Vec<&CredentialId> = required_credentials.iter().collect();
        let asg_creds: Vec<&CredentialId> = target_agent.credential_grants.iter().collect();
        let mut req_actions_mask = 0u16;
        for &action in required_actions {
            req_actions_mask |= action.to_kernel().bit();
        }

        kernels::authorize_delegation_kernel(
            &kernel_agents,
            req_idx,
            asg_idx,
            &req_creds,
            &asg_creds,
            req_actions_mask,
        )
        .map_err(|err| match err {
            kernels::DelegationError::AgentNotFound => {
                RosterError::AgentNotFound(requester.clone())
            }
            kernels::DelegationError::SelfDelegation => {
                RosterError::SelfDelegation(requester.clone())
            }
            kernels::DelegationError::CrossOrgDelegation => RosterError::CrossOrgDelegation {
                requester: requester.clone(),
                assignee: assignee.clone(),
            },
            kernels::DelegationError::RequesterNotActive(status) => RosterError::AgentNotActive {
                agent_id: requester.clone(),
                status: AgentStatus::from_kernel(status),
            },
            kernels::DelegationError::AssigneeNotActive(status) => RosterError::AgentNotActive {
                agent_id: assignee.clone(),
                status: AgentStatus::from_kernel(status),
            },
            kernels::DelegationError::EmptyDelegationActions => RosterError::EmptyDelegationActions,
            kernels::DelegationError::UpwardDelegation => RosterError::UpwardDelegation {
                requester: requester.clone(),
                assignee: assignee.clone(),
            },
            kernels::DelegationError::UnauthorizedDelegation => {
                RosterError::UnauthorizedDelegation {
                    requester: requester.clone(),
                    assignee: assignee.clone(),
                }
            }
            kernels::DelegationError::DelegationPrivilegeEscalation(action) => {
                RosterError::DelegationPrivilegeEscalation {
                    requester: requester.clone(),
                    assignee: assignee.clone(),
                    action: ActionType::from_kernel(action),
                }
            }
            kernels::DelegationError::CredentialNotGranted { missing_index } => {
                RosterError::CredentialNotGranted {
                    agent_id: assignee.clone(),
                    credential_id: req_creds[missing_index].clone(),
                }
            }
            kernels::DelegationError::PermissionNotGranted(action) => {
                RosterError::PermissionNotGranted {
                    agent_id: assignee.clone(),
                    action: ActionType::from_kernel(action),
                }
            }
        })
    }

    // -----------------------------------------------------------------------
    // Structured Agent-to-Agent Communication Topology (fail-closed)
    // -----------------------------------------------------------------------

    /// Returns `true` if `agent_id` is an active agent currently assigned as `lead_agent_id`
    /// of its own team.
    pub fn is_team_lead(&self, agent_id: &AgentId) -> bool {
        let Some(agent) = self.agents.get(agent_id) else {
            return false;
        };
        if agent.status != AgentStatus::Active {
            return false;
        }
        self.teams.get(&agent.team_id).is_some_and(|team| {
            team.org_id == agent.org_id && team.lead_agent_id.as_ref() == Some(agent_id)
        })
    }

    /// Returns `true` if `agent_id` is an active executive/manager above `team_id` within the
    /// same organization:
    /// - When `team_id` has an assigned `lead_agent_id`: `agent_id` is a transitive manager
    ///   (`is_manager_of`) of `team.lead_agent_id`.
    /// - When `team_id` has no `lead_agent_id`: `agent_id` is a transitive manager of at least
    ///   one member of `team_id`.
    pub fn is_executive_above(&self, agent_id: &AgentId, team_id: &TeamId) -> bool {
        let Some(agent) = self.agents.get(agent_id) else {
            return false;
        };
        if agent.status != AgentStatus::Active {
            return false;
        }
        let Some(team) = self.teams.get(team_id) else {
            return false;
        };
        if team.org_id != agent.org_id {
            return false;
        }
        if let Some(ref lead_id) = team.lead_agent_id {
            self.is_manager_of(agent_id, lead_id).unwrap_or(false)
        } else {
            let (agent_ids, kernel_agents) = self.manager_graph_projection();
            let Ok(agent_idx) = agent_ids.binary_search(&agent_id) else {
                return false;
            };
            self.agents
                .values()
                .enumerate()
                .any(|(member_idx, member)| {
                    member.org_id == agent.org_id
                        && member.team_id == *team_id
                        && kernels::is_manager_of_kernel(&kernel_agents, agent_idx, member_idx)
                })
        }
    }

    fn is_executive_in_graph(
        &self,
        agent: &Agent,
        agent_ids: &[&AgentId],
        kernel_agents: &[kernels::DelegationAgent<(), ()>],
        agent_idx: usize,
    ) -> bool {
        let manages_any_team_lead = self.teams.values().any(|team| {
            team.org_id == agent.org_id
                && team.lead_agent_id.as_ref().is_some_and(|lead_id| {
                    agent_ids.binary_search(&lead_id).is_ok_and(|lead_idx| {
                        kernels::is_manager_of_kernel(kernel_agents, agent_idx, lead_idx)
                    })
                })
        });
        if manages_any_team_lead {
            return true;
        }
        agent.reports_to.is_none()
            && self
                .agents
                .values()
                .enumerate()
                .any(|(member_idx, member)| {
                    member.org_id == agent.org_id
                        && member.team_id != agent.team_id
                        && self.teams.get(&member.team_id).is_some_and(|team| {
                            team.org_id == agent.org_id && team.lead_agent_id.is_none()
                        })
                        && kernels::is_manager_of_kernel(kernel_agents, agent_idx, member_idx)
                })
    }

    /// Returns `true` if `agent_id` is an active executive supervising at least one team lead
    /// (or a root executive with `reports_to == None` supervising another team).
    pub fn is_executive(&self, agent_id: &AgentId) -> bool {
        let Some(agent) = self.agents.get(agent_id) else {
            return false;
        };
        if agent.status != AgentStatus::Active {
            return false;
        }
        let (agent_ids, kernel_agents) = self.manager_graph_projection();
        let Ok(agent_idx) = agent_ids.binary_search(&agent_id) else {
            return false;
        };
        self.is_executive_in_graph(agent, &agent_ids, &kernel_agents, agent_idx)
    }

    /// Returns `true` if `agent_id` may bridge cross-team rooms (either a Team Lead or Executive).
    pub fn can_bridge_cross_team(&self, agent_id: &AgentId) -> bool {
        self.is_team_lead(agent_id) || self.is_executive(agent_id)
    }

    /// Returns all active, same-organization agents that `requester_id` is authorized to contact
    /// under the fail-closed communication topology, deterministically ordered by [`AgentId`].
    ///
    /// Rules:
    /// - Only [`AgentStatus::Active`] agents in the same `org_id` (never self, never paused/disabled).
    /// - Intra-team: all active teammates (`target.team_id == requester.team_id`), plus
    ///   `requester`'s direct manager (`requester.reports_to`) and direct reports.
    /// - Cross-team (ONLY if `requester` is a Team Lead or Executive): other teams' active Team
    ///   Leads (`other_team.lead_agent_id`), plus agents in `requester`'s reporting subtree.
    /// - Non-lead ICs never see or initiate rooms with agents on other teams (unless direct
    ///   manager/direct report).
    pub fn reachable_agents_for(&self, requester_id: &AgentId) -> Result<Vec<&Agent>, RosterError> {
        let requester = self
            .agents
            .get(requester_id)
            .ok_or_else(|| RosterError::AgentNotFound(requester_id.clone()))?;
        if requester.status != AgentStatus::Active {
            return Err(RosterError::AgentNotActive {
                agent_id: requester.id.clone(),
                status: requester.status,
            });
        }

        let (agent_ids, kernel_agents) = self.manager_graph_projection();
        let requester_idx = agent_ids
            .binary_search(&requester_id)
            .map_err(|_| RosterError::AgentNotFound(requester_id.clone()))?;
        let cross_team_privileged = self.is_team_lead(requester_id)
            || self.is_executive_in_graph(requester, &agent_ids, &kernel_agents, requester_idx);
        let mut reachable = Vec::new();
        for (target_idx, target) in self.agents.values().enumerate() {
            if target.org_id != requester.org_id
                || target.id == requester.id
                || target.status != AgentStatus::Active
            {
                continue;
            }
            let same_team = target.team_id == requester.team_id;
            let is_direct_manager = requester.reports_to.as_ref() == Some(&target.id);
            let is_direct_report = target.reports_to.as_ref() == Some(&requester.id);

            let allowed = if same_team || is_direct_manager || is_direct_report {
                true
            } else if cross_team_privileged {
                self.is_team_lead(&target.id)
                    || kernels::is_manager_of_kernel(&kernel_agents, requester_idx, target_idx)
            } else {
                false
            };

            if allowed {
                reachable.push(target);
            }
        }
        Ok(reachable)
    }

    /// Authorizes `creator_id` opening a multi-agent room with initial `participants`
    /// (excluding `creator_id` if redundantly supplied) and returns the resulting
    /// [`CommsRoomKind`] (`IntraTeam` or `CrossTeam`).
    pub fn authorize_open_room(
        &self,
        creator_id: &AgentId,
        participants: &[AgentId],
    ) -> Result<CommsRoomKind, RosterError> {
        let creator = self
            .agents
            .get(creator_id)
            .ok_or_else(|| RosterError::AgentNotFound(creator_id.clone()))?;
        if creator.status != AgentStatus::Active {
            return Err(RosterError::AgentNotActive {
                agent_id: creator.id.clone(),
                status: creator.status,
            });
        }

        let mut other_ids = BTreeSet::new();
        for pid in participants {
            if pid != creator_id {
                other_ids.insert(pid.clone());
            }
        }
        if other_ids.is_empty() {
            return Err(RosterError::EmptyRoomParticipants);
        }

        let reachable_set: BTreeSet<&AgentId> = self
            .reachable_agents_for(creator_id)?
            .into_iter()
            .map(Agent::id)
            .collect();

        let mut all_same_team = true;
        let mut all_intra_or_direct_line = true;

        for target_id in &other_ids {
            let target = self
                .agents
                .get(target_id)
                .ok_or_else(|| RosterError::AgentNotFound(target_id.clone()))?;
            if target.org_id != creator.org_id {
                return Err(RosterError::CrossOrgCommunication {
                    requester: creator_id.clone(),
                    target: target_id.clone(),
                });
            }
            if target.status != AgentStatus::Active {
                return Err(RosterError::AgentNotActive {
                    agent_id: target.id.clone(),
                    status: target.status,
                });
            }
            if !reachable_set.contains(target_id) {
                return Err(RosterError::UnauthorizedRoomParticipant {
                    requester: creator_id.clone(),
                    target: target_id.clone(),
                });
            }
            if target.team_id != creator.team_id {
                all_same_team = false;
                let direct_line = creator.reports_to.as_ref() == Some(target_id)
                    || target.reports_to.as_ref() == Some(creator_id);
                if !direct_line {
                    all_intra_or_direct_line = false;
                }
            }
        }

        if !all_intra_or_direct_line && !self.can_bridge_cross_team(creator_id) {
            return Err(RosterError::CrossTeamRoomUnauthorized {
                requester: creator_id.clone(),
            });
        }

        Ok(if all_same_team {
            CommsRoomKind::IntraTeam
        } else {
            CommsRoomKind::CrossTeam
        })
    }

    /// Authorizes `inviter_id` inviting `invitee_id` into an existing room whose current
    /// participants are `room_participants`.
    ///
    /// Rules (Lead-brokered anti-telephone collaboration, fail-closed):
    /// - `inviter_id` must be an active participant in `room_participants` AND must be a Team
    ///   Lead or Executive (`can_bridge_cross_team`).
    /// - `invitee_id` must be an active same-org agent not already in the room.
    /// - `invitee_id` must belong to `inviter_id`'s own team OR `inviter_id`'s reporting subtree
    ///   (`is_manager_of(inviter_id, invitee_id)`), preventing cross-team IC poaching.
    pub fn authorize_invite_to_room(
        &self,
        inviter_id: &AgentId,
        room_participants: &BTreeSet<AgentId>,
        invitee_id: &AgentId,
    ) -> Result<(), RosterError> {
        let inviter = self
            .agents
            .get(inviter_id)
            .ok_or_else(|| RosterError::AgentNotFound(inviter_id.clone()))?;
        if inviter.status != AgentStatus::Active {
            return Err(RosterError::AgentNotActive {
                agent_id: inviter.id.clone(),
                status: inviter.status,
            });
        }
        if !room_participants.contains(inviter_id) {
            return Err(RosterError::NotRoomParticipant {
                agent_id: inviter_id.clone(),
            });
        }
        if !self.can_bridge_cross_team(inviter_id) {
            return Err(RosterError::InviteUnauthorized {
                inviter: inviter_id.clone(),
            });
        }

        let invitee = self
            .agents
            .get(invitee_id)
            .ok_or_else(|| RosterError::AgentNotFound(invitee_id.clone()))?;
        if invitee.org_id != inviter.org_id {
            return Err(RosterError::CrossOrgCommunication {
                requester: inviter_id.clone(),
                target: invitee_id.clone(),
            });
        }
        if invitee.status != AgentStatus::Active {
            return Err(RosterError::AgentNotActive {
                agent_id: invitee.id.clone(),
                status: invitee.status,
            });
        }
        if room_participants.contains(invitee_id) || invitee_id == inviter_id {
            return Err(RosterError::AlreadyRoomParticipant {
                agent_id: invitee_id.clone(),
            });
        }

        let in_own_team = invitee.team_id == inviter.team_id;
        let in_subtree = self.is_manager_of(inviter_id, invitee_id)?;
        if !in_own_team && !in_subtree {
            return Err(RosterError::InviteeOutOfSubtree {
                inviter: inviter_id.clone(),
                invitee: invitee_id.clone(),
            });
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
        let unknown_roster_field =
            r#"{"organizations": [], "teams": [], "agents": [], "extra": 1}"#;
        assert!(serde_json::from_str::<OrgRoster>(unknown_roster_field).is_err());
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
            roster.authorize_delegated_dispatch(
                &worker_id,
                &infra_worker_id,
                &no_creds,
                &read_only,
            ),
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
            roster.authorize_delegated_dispatch(
                &worker_id,
                &diff_mgr_peer_id,
                &no_creds,
                &read_only,
            ),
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
                roster.authorize_delegated_dispatch(
                    &lead_id,
                    &worker_id,
                    &worker_creds,
                    &read_only
                ),
                Err(RosterError::AgentNotActive {
                    agent_id: worker_id.clone(),
                    status: inactive_status,
                })
            );
        }
    }

    #[test]
    fn communication_topology_enforces_team_lead_executive_and_subtree_boundaries() {
        let mut roster = OrgRoster::new();
        let org_id = OrgId::new("org_acme").unwrap();
        let team_exec = TeamId::new("team_exec").unwrap();
        let team_a = TeamId::new("team_alpha").unwrap();
        let team_b = TeamId::new("team_beta").unwrap();

        roster
            .register_organization(Organization::new(org_id.clone(), "Acme", "acme").unwrap())
            .unwrap();
        roster
            .register_team(Team::new(team_exec.clone(), org_id.clone(), "Exec", "EXEC").unwrap())
            .unwrap();
        roster
            .register_team(Team::new(team_a.clone(), org_id.clone(), "Alpha", "ALP").unwrap())
            .unwrap();
        roster
            .register_team(Team::new(team_b.clone(), org_id.clone(), "Beta", "BET").unwrap())
            .unwrap();

        let vp = AgentId::new("agent_vp").unwrap();
        let lead_a = AgentId::new("agent_lead_a").unwrap();
        let ic_a1 = AgentId::new("agent_ic_a1").unwrap();
        let ic_a2 = AgentId::new("agent_ic_a2").unwrap();
        let lead_b = AgentId::new("agent_lead_b").unwrap();
        let ic_b1 = AgentId::new("agent_ic_b1").unwrap();
        let paused_b = AgentId::new("agent_paused_b").unwrap();

        roster
            .register_agent(
                Agent::new(
                    vp.clone(),
                    org_id.clone(),
                    team_exec.clone(),
                    "VP Eng",
                    "vp",
                    RuntimeKind::Codex,
                )
                .unwrap(),
            )
            .unwrap();
        roster
            .register_agent(
                Agent::new(
                    lead_a.clone(),
                    org_id.clone(),
                    team_a.clone(),
                    "Lead Alpha",
                    "lead",
                    RuntimeKind::Codex,
                )
                .unwrap()
                .with_manager(vp.clone())
                .unwrap(),
            )
            .unwrap();
        roster
            .register_agent(
                Agent::new(
                    ic_a1.clone(),
                    org_id.clone(),
                    team_a.clone(),
                    "IC Alpha 1",
                    "engineer",
                    RuntimeKind::Codex,
                )
                .unwrap()
                .with_manager(lead_a.clone())
                .unwrap(),
            )
            .unwrap();
        roster
            .register_agent(
                Agent::new(
                    ic_a2.clone(),
                    org_id.clone(),
                    team_a.clone(),
                    "IC Alpha 2",
                    "engineer",
                    RuntimeKind::Codex,
                )
                .unwrap()
                .with_manager(lead_a.clone())
                .unwrap(),
            )
            .unwrap();
        roster
            .register_agent(
                Agent::new(
                    lead_b.clone(),
                    org_id.clone(),
                    team_b.clone(),
                    "Lead Beta",
                    "lead",
                    RuntimeKind::Codex,
                )
                .unwrap()
                .with_manager(vp.clone())
                .unwrap(),
            )
            .unwrap();
        roster
            .register_agent(
                Agent::new(
                    ic_b1.clone(),
                    org_id.clone(),
                    team_b.clone(),
                    "IC Beta 1",
                    "engineer",
                    RuntimeKind::Codex,
                )
                .unwrap()
                .with_manager(lead_b.clone())
                .unwrap(),
            )
            .unwrap();
        roster
            .register_agent(
                Agent::new(
                    paused_b.clone(),
                    org_id.clone(),
                    team_b.clone(),
                    "Paused Beta",
                    "engineer",
                    RuntimeKind::Codex,
                )
                .unwrap()
                .with_manager(lead_b.clone())
                .unwrap()
                .with_status(AgentStatus::Paused),
            )
            .unwrap();

        // Cross-team lead assignment rejected; paused lead assignment rejected.
        assert_eq!(
            roster.set_team_lead(&team_a, Some(lead_b.clone())),
            Err(RosterError::InvalidTeamLead {
                team_id: team_a.clone(),
                agent_id: lead_b.clone(),
            })
        );
        assert_eq!(
            roster.set_team_lead(&team_b, Some(paused_b.clone())),
            Err(RosterError::AgentNotActive {
                agent_id: paused_b.clone(),
                status: AgentStatus::Paused,
            })
        );

        roster.set_team_lead(&team_a, Some(lead_a.clone())).unwrap();
        roster.set_team_lead(&team_b, Some(lead_b.clone())).unwrap();

        assert!(roster.is_team_lead(&lead_a));
        assert!(roster.is_team_lead(&lead_b));
        assert!(!roster.is_team_lead(&ic_a1));
        assert!(!roster.is_team_lead(&vp));
        assert!(roster.is_executive_above(&vp, &team_a));
        assert!(roster.is_executive_above(&vp, &team_b));
        assert!(!roster.is_executive_above(&lead_a, &team_b));
        assert!(roster.is_executive(&vp));
        assert!(!roster.is_executive(&ic_a1));

        // 1. Non-lead IC sees ONLY teammates (never other team's lead or ICs, never paused).
        let ic_a1_contacts: BTreeSet<&AgentId> = roster
            .reachable_agents_for(&ic_a1)
            .unwrap()
            .into_iter()
            .map(Agent::id)
            .collect();
        assert_eq!(ic_a1_contacts, BTreeSet::from([&lead_a, &ic_a2]));

        // 2. Lead A sees own teammates + direct manager VP + Lead B (NEVER IC B1 or paused B).
        let lead_a_contacts: BTreeSet<&AgentId> = roster
            .reachable_agents_for(&lead_a)
            .unwrap()
            .into_iter()
            .map(Agent::id)
            .collect();
        assert_eq!(
            lead_a_contacts,
            BTreeSet::from([&vp, &ic_a1, &ic_a2, &lead_b])
        );

        // 3. Executive VP sees all leads and active subtree members (never paused).
        let vp_contacts: BTreeSet<&AgentId> = roster
            .reachable_agents_for(&vp)
            .unwrap()
            .into_iter()
            .map(Agent::id)
            .collect();
        assert_eq!(
            vp_contacts,
            BTreeSet::from([&lead_a, &ic_a1, &ic_a2, &lead_b, &ic_b1])
        );

        // 4. IC can open intra-team room, CANNOT open cross-team room.
        assert_eq!(
            roster.authorize_open_room(&ic_a1, std::slice::from_ref(&ic_a2)),
            Ok(CommsRoomKind::IntraTeam)
        );
        assert_eq!(
            roster.authorize_open_room(&ic_a1, std::slice::from_ref(&lead_b)),
            Err(RosterError::UnauthorizedRoomParticipant {
                requester: ic_a1.clone(),
                target: lead_b.clone(),
            })
        );
        assert_eq!(
            roster.authorize_open_room(&ic_a1, std::slice::from_ref(&ic_b1)),
            Err(RosterError::UnauthorizedRoomParticipant {
                requester: ic_a1.clone(),
                target: ic_b1.clone(),
            })
        );

        // 5. Lead A can open cross-team room with Lead B (+ own IC A1), CANNOT directly include IC B1.
        assert_eq!(
            roster.authorize_open_room(&lead_a, &[lead_b.clone(), ic_a1.clone()]),
            Ok(CommsRoomKind::CrossTeam)
        );
        assert_eq!(
            roster.authorize_open_room(&lead_a, std::slice::from_ref(&ic_b1)),
            Err(RosterError::UnauthorizedRoomParticipant {
                requester: lead_a.clone(),
                target: ic_b1.clone(),
            })
        );

        // 6. Lead-brokered invite rules:
        //    In a room with [lead_a, lead_b, ic_a1]:
        let room_members = BTreeSet::from([lead_a.clone(), lead_b.clone(), ic_a1.clone()]);
        //    - Lead B can invite IC B1 (own team).
        roster
            .authorize_invite_to_room(&lead_b, &room_members, &ic_b1)
            .expect("lead B may invite own teammate");
        //    - Lead A CANNOT invite IC B1 (out of team / subtree).
        assert_eq!(
            roster.authorize_invite_to_room(&lead_a, &room_members, &ic_b1),
            Err(RosterError::InviteeOutOfSubtree {
                inviter: lead_a.clone(),
                invitee: ic_b1.clone(),
            })
        );
        //    - IC A1 CANNOT invite IC A2 (not a team lead or executive).
        assert_eq!(
            roster.authorize_invite_to_room(&ic_a1, &room_members, &ic_a2),
            Err(RosterError::InviteUnauthorized {
                inviter: ic_a1.clone(),
            })
        );
        //    - VP (if in room) CAN invite IC B1 (in VP's reporting subtree).
        let vp_room = BTreeSet::from([vp.clone(), lead_a.clone()]);
        roster
            .authorize_invite_to_room(&vp, &vp_room, &ic_b1)
            .expect("executive may invite agent in reporting subtree");
        //    - Non-participant cannot invite.
        assert_eq!(
            roster.authorize_invite_to_room(&vp, &room_members, &ic_b1),
            Err(RosterError::NotRoomParticipant {
                agent_id: vp.clone(),
            })
        );
        //    - Paused agent cannot be invited.
        assert_eq!(
            roster.authorize_invite_to_room(&lead_b, &room_members, &paused_b),
            Err(RosterError::AgentNotActive {
                agent_id: paused_b,
                status: AgentStatus::Paused,
            })
        );
    }

    #[test]
    fn manager_chain_projection_and_leadless_executive_topology_are_exact() {
        let mut roster = OrgRoster::new();
        let org_id = OrgId::new("org_acme").unwrap();
        let team_exec = TeamId::new("team_exec").unwrap();
        let team_leadless = TeamId::new("team_leadless").unwrap();
        let team_other = TeamId::new("team_other").unwrap();

        roster
            .register_organization(Organization::new(org_id.clone(), "Acme", "acme").unwrap())
            .unwrap();
        roster
            .register_team(Team::new(team_exec.clone(), org_id.clone(), "Exec", "EXEC").unwrap())
            .unwrap();
        roster
            .register_team(
                Team::new(team_leadless.clone(), org_id.clone(), "Leadless", "LL").unwrap(),
            )
            .unwrap();
        roster
            .register_team(Team::new(team_other.clone(), org_id.clone(), "Other", "OTH").unwrap())
            .unwrap();

        let ceo = AgentId::new("agent_ceo").unwrap();
        let dir = AgentId::new("agent_dir").unwrap();
        let ic = AgentId::new("agent_ic").unwrap();
        let peer_other = AgentId::new("agent_other").unwrap();

        roster
            .register_agent(
                Agent::new(
                    ceo.clone(),
                    org_id.clone(),
                    team_exec.clone(),
                    "CEO",
                    "ceo",
                    RuntimeKind::Codex,
                )
                .unwrap(),
            )
            .unwrap();
        roster
            .register_agent(
                Agent::new(
                    dir.clone(),
                    org_id.clone(),
                    team_leadless.clone(),
                    "Director",
                    "director",
                    RuntimeKind::Codex,
                )
                .unwrap()
                .with_manager(ceo.clone())
                .unwrap(),
            )
            .unwrap();
        roster
            .register_agent(
                Agent::new(
                    ic.clone(),
                    org_id.clone(),
                    team_leadless.clone(),
                    "IC",
                    "engineer",
                    RuntimeKind::Codex,
                )
                .unwrap()
                .with_manager(dir.clone())
                .unwrap(),
            )
            .unwrap();
        roster
            .register_agent(
                Agent::new(
                    peer_other.clone(),
                    org_id,
                    team_other.clone(),
                    "Other IC",
                    "engineer",
                    RuntimeKind::Codex,
                )
                .unwrap(),
            )
            .unwrap();

        // Direct, transitive, self, reverse, and unrelated chain checks.
        assert!(roster.is_manager_of(&ceo, &dir).unwrap());
        assert!(roster.is_manager_of(&ceo, &ic).unwrap());
        assert!(roster.is_manager_of(&dir, &ic).unwrap());
        assert!(!roster.is_manager_of(&ceo, &ceo).unwrap());
        assert!(!roster.is_manager_of(&ic, &ceo).unwrap());
        assert!(!roster.is_manager_of(&ceo, &peer_other).unwrap());
        assert!(!roster.is_manager_of(&peer_other, &ic).unwrap());

        // Missing agent precedence: manager checked before subordinate.
        let missing_mgr = AgentId::new("agent_missing_mgr").unwrap();
        let missing_sub = AgentId::new("agent_missing_sub").unwrap();
        assert_eq!(
            roster.is_manager_of(&missing_mgr, &missing_sub),
            Err(RosterError::AgentNotFound(missing_mgr))
        );
        assert_eq!(
            roster.is_manager_of(&ceo, &missing_sub),
            Err(RosterError::AgentNotFound(missing_sub))
        );

        // Root executive above a leadless team is recognized as executive without team leads.
        assert!(roster.is_executive_above(&ceo, &team_leadless));
        assert!(!roster.is_executive_above(&ceo, &team_other));
        assert!(roster.is_executive(&ceo));
        assert!(!roster.is_executive(&dir));
        assert!(!roster.is_executive(&peer_other));

        let ceo_reachable: BTreeSet<&AgentId> = roster
            .reachable_agents_for(&ceo)
            .unwrap()
            .into_iter()
            .map(Agent::id)
            .collect();
        assert_eq!(ceo_reachable, BTreeSet::from([&dir, &ic]));
    }
}
