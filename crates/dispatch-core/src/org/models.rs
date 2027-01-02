//! Validated organization, team, and persistent agent entity models.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::chat::ChatAutonomyMode;
use crate::domain::{ActionType, RuntimeKind};
use crate::ids::{AgentId, CredentialId, HostId, OrgId, TeamId};

use super::error::RosterError;
use super::status::AgentStatus;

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
    pub(super) id: OrgId,
    name: String,
    pub(super) slug: String,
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
    pub(super) id: TeamId,
    pub(super) org_id: OrgId,
    name: String,
    pub(super) key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) lead_agent_id: Option<AgentId>,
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
    pub(super) id: AgentId,
    pub(super) org_id: OrgId,
    pub(super) team_id: TeamId,
    name: String,
    role: String,
    runtime: RuntimeKind,
    pub(super) host_id: Option<HostId>,
    pub(super) reports_to: Option<AgentId>,
    pub(super) credential_grants: BTreeSet<CredentialId>,
    pub(super) execution_permissions: BTreeSet<ActionType>,
    pub(super) status: AgentStatus,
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
