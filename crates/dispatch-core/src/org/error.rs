//! Error types for organization, team, agent roster, delegation, and room validation.

use thiserror::Error;

use crate::domain::ActionType;
use crate::ids::{AgentId, CredentialId, OrgId, TeamId};

use super::status::AgentStatus;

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
