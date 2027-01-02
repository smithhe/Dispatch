//! Pure, allocation-free organizational delegation eligibility, bounded parent-chain
//! hierarchy walk, direct credential/permission non-transferability, and confused-deputy
//! privilege-escalation decision kernels.

use crate::domain::policy_scope::{ActionType, slice_contains};

/// Lifecycle status of a persistent agent in the roster.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AgentStatus {
    Active,
    Paused,
    Disabled,
}

/// Pure `Copy` projection of an agent used by [`authorize_delegation_kernel`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DelegationAgent<O, T> {
    pub org_id: O,
    pub team_id: T,
    /// Index of this agent's direct reporting manager inside the roster slice, if any.
    pub reports_to: Option<usize>,
    pub status: AgentStatus,
    /// Bitmask of canonical [`ActionType`] execution permissions directly held by this agent.
    pub perms_mask: u16,
}

/// Fail-closed rejection reasons returned by [`authorize_delegation_kernel`] in exact
/// security-precedence order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DelegationError {
    AgentNotFound,
    SelfDelegation,
    CrossOrgDelegation,
    RequesterNotActive(AgentStatus),
    AssigneeNotActive(AgentStatus),
    EmptyDelegationActions,
    UpwardDelegation,
    UnauthorizedDelegation,
    DelegationPrivilegeEscalation(ActionType),
    CredentialNotGranted { missing_index: usize },
    PermissionNotGranted(ActionType),
}

/// Bounded upward walk along `reports_to` links returning `true` iff `manager_idx` is a
/// direct or transitive reporting manager of `subordinate_idx`.
///
/// Terminates in at most `agents.len()` steps even if caller input contained a cycle.
pub fn is_manager_of_kernel<O, T>(
    agents: &[DelegationAgent<O, T>],
    manager_idx: usize,
    subordinate_idx: usize,
) -> bool {
    if manager_idx >= agents.len() || subordinate_idx >= agents.len() {
        return false;
    }
    let mut cursor = agents[subordinate_idx].reports_to;
    let mut steps = 0usize;
    while steps < agents.len() {
        match cursor {
            Some(mgr) if mgr < agents.len() => {
                if mgr == manager_idx {
                    return true;
                }
                cursor = agents[mgr].reports_to;
            }
            _ => return false,
        }
        steps += 1;
    }
    false
}

/// Pure, allocation-free authorization kernel for delegated work dispatch.
///
/// Enforces fail-closed invariants in exact precedence order:
/// 1. Valid requester and assignee indices (`AgentNotFound`).
/// 2. No self-delegation (`SelfDelegation`).
/// 3. Same organization (`CrossOrgDelegation`).
/// 4. Both requester and assignee are [`AgentStatus::Active`].
/// 5. Non-empty required action set (`EmptyDelegationActions`).
/// 6. No upward delegation to a direct or transitive manager (`UpwardDelegation`).
/// 7. Requester is a direct/transitive reporting manager of assignee OR a same-team peer
///    sharing a concrete reporting manager (`reports_to.is_some()` and equal).
/// 8. Confused-deputy & privileged action guard: every required action must be directly held
///    by requester OR supervised by a reporting manager holding `ActionType::ManageTickets`
///    for a non-privileged action (`!action.is_privileged()`).
/// 9. Direct non-transferability: assignee directly holds every required credential and every
///    required action permission itself.
pub fn authorize_delegation_kernel<O: PartialEq, T: PartialEq, C: PartialEq>(
    agents: &[DelegationAgent<O, T>],
    requester_idx: usize,
    assignee_idx: usize,
    required_creds: &[C],
    assignee_creds: &[C],
    required_actions_mask: u16,
) -> Result<(), DelegationError> {
    if requester_idx >= agents.len() || assignee_idx >= agents.len() {
        return Err(DelegationError::AgentNotFound);
    }
    if requester_idx == assignee_idx {
        return Err(DelegationError::SelfDelegation);
    }

    let req = &agents[requester_idx];
    let target = &agents[assignee_idx];

    if req.org_id != target.org_id {
        return Err(DelegationError::CrossOrgDelegation);
    }
    if req.status != AgentStatus::Active {
        return Err(DelegationError::RequesterNotActive(req.status));
    }
    if target.status != AgentStatus::Active {
        return Err(DelegationError::AssigneeNotActive(target.status));
    }

    let req_actions = required_actions_mask & ActionType::ALL_MASK;
    if req_actions == 0 {
        return Err(DelegationError::EmptyDelegationActions);
    }

    if is_manager_of_kernel(agents, assignee_idx, requester_idx) {
        return Err(DelegationError::UpwardDelegation);
    }

    let is_manager = is_manager_of_kernel(agents, requester_idx, assignee_idx);
    let is_same_team_peer = req.team_id == target.team_id
        && req.reports_to.is_some()
        && req.reports_to == target.reports_to;
    if !is_manager && !is_same_team_peer {
        return Err(DelegationError::UnauthorizedDelegation);
    }

    let can_supervise = is_manager && (req.perms_mask & ActionType::ManageTickets.bit()) != 0;
    let requester_delegable_mask = if can_supervise {
        req.perms_mask | (ActionType::ALL_MASK & !ActionType::PRIVILEGED_MASK)
    } else {
        req.perms_mask
    };
    let escalated_mask = req_actions & !requester_delegable_mask;
    if let Some(action) = ActionType::from_lowest_bit(escalated_mask) {
        return Err(DelegationError::DelegationPrivilegeEscalation(action));
    }

    let mut c = 0;
    while c < required_creds.len() {
        if !slice_contains(assignee_creds, &required_creds[c]) {
            return Err(DelegationError::CredentialNotGranted { missing_index: c });
        }
        c += 1;
    }

    let missing_perms_mask = req_actions & !target.perms_mask;
    if let Some(action) = ActionType::from_lowest_bit(missing_perms_mask) {
        return Err(DelegationError::PermissionNotGranted(action));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manager_can_supervise_non_privileged_but_not_privileged_action() {
        let agents = [
            DelegationAgent {
                org_id: 0u8,
                team_id: 0u8,
                reports_to: None,
                status: AgentStatus::Active,
                perms_mask: ActionType::ManageTickets.bit(),
            },
            DelegationAgent {
                org_id: 0u8,
                team_id: 0u8,
                reports_to: Some(0),
                status: AgentStatus::Active,
                perms_mask: ActionType::PushCode.bit() | ActionType::ModifyInfrastructure.bit(),
            },
        ];
        assert_eq!(
            authorize_delegation_kernel(&agents, 0, 1, &[1u8], &[1u8], ActionType::PushCode.bit()),
            Ok(())
        );
        assert_eq!(
            authorize_delegation_kernel(
                &agents,
                0,
                1,
                &[1u8],
                &[1u8],
                ActionType::ModifyInfrastructure.bit()
            ),
            Err(DelegationError::DelegationPrivilegeEscalation(
                ActionType::ModifyInfrastructure
            ))
        );
    }
}
