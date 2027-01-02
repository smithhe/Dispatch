//! Credential, execution-permission, and delegated dispatch authorization for organization rosters.

use std::collections::BTreeSet;

use dispatch_kernels::domain::org_delegation as kernels;

use crate::domain::ActionType;
use crate::ids::{AgentId, CredentialId, OrgId, TeamId};

use super::error::RosterError;
use super::roster::OrgRoster;
use super::status::AgentStatus;

impl OrgRoster {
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
}
