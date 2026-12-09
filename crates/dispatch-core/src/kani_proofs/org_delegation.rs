use crate::domain::ActionType;
use crate::org::AgentStatus;

const NUM_AGENTS: usize = 4;

const fn action_bit(action: ActionType) -> u16 {
    match action {
        ActionType::ReadRepo => 1 << 0,
        ActionType::CreateBranch => 1 << 1,
        ActionType::PushCode => 1 << 2,
        ActionType::OpenPullRequest => 1 << 3,
        ActionType::CommentPullRequest => 1 << 4,
        ActionType::MergePullRequest => 1 << 5,
        ActionType::RunTests => 1 << 6,
        ActionType::DeployStaging => 1 << 7,
        ActionType::DeployProduction => 1 << 8,
        ActionType::ModifyInfrastructure => 1 << 9,
        ActionType::ManageTickets => 1 << 10,
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct BoundedAgent {
    org_id: u8,
    team_id: u8,
    reports_to: Option<usize>,
    status: AgentStatus,
    creds_mask: u8,
    perms_mask: u16,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DelegationError {
    SelfDelegation,
    CrossOrgDelegation,
    AgentNotActive,
    EmptyDelegationActions,
    UpwardDelegation,
    UnauthorizedDelegation,
    DelegationPrivilegeEscalation(ActionType),
    CredentialNotGranted,
    PermissionNotGranted,
}

#[derive(Clone, Copy)]
struct BoundedRoster {
    agents: [BoundedAgent; NUM_AGENTS],
}

impl BoundedRoster {
    /// Returns true iff `manager_idx` is a direct or transitive manager of `subordinate_idx`.
    fn is_manager_of(&self, manager_idx: usize, subordinate_idx: usize) -> bool {
        let mut cursor = self.agents[subordinate_idx].reports_to;
        let mut steps = 0usize;
        while steps < NUM_AGENTS {
            match cursor {
                Some(mgr) => {
                    if mgr == manager_idx {
                        return true;
                    }
                    cursor = self.agents[mgr].reports_to;
                }
                None => return false,
            }
            steps += 1;
        }
        false
    }

    /// Mirrors `OrgRoster::authorize_delegated_dispatch` fail-closed security checks.
    fn authorize_delegated_dispatch(
        &self,
        requester: usize,
        assignee: usize,
        req_creds: u8,
        req_actions: u16,
    ) -> Result<(), DelegationError> {
        let req_agent = self.agents[requester];
        let target_agent = self.agents[assignee];

        if requester == assignee {
            return Err(DelegationError::SelfDelegation);
        }
        if req_agent.org_id != target_agent.org_id {
            return Err(DelegationError::CrossOrgDelegation);
        }
        if req_agent.status != AgentStatus::Active || target_agent.status != AgentStatus::Active {
            return Err(DelegationError::AgentNotActive);
        }
        if req_actions == 0 {
            return Err(DelegationError::EmptyDelegationActions);
        }
        if self.is_manager_of(assignee, requester) {
            return Err(DelegationError::UpwardDelegation);
        }

        let is_manager = self.is_manager_of(requester, assignee);
        let is_same_team_peer = req_agent.team_id == target_agent.team_id
            && req_agent.reports_to.is_some()
            && req_agent.reports_to == target_agent.reports_to;
        if !is_manager && !is_same_team_peer {
            return Err(DelegationError::UnauthorizedDelegation);
        }

        let can_supervise =
            is_manager && (req_agent.perms_mask & action_bit(ActionType::ManageTickets)) != 0;
        let mut i = 0usize;
        while i < ActionType::ALL.len() {
            let action = ActionType::ALL[i];
            let bit = action_bit(action);
            if (req_actions & bit) != 0 {
                let requester_allowed =
                    (req_agent.perms_mask & bit) != 0 || (can_supervise && !action.is_privileged());
                if !requester_allowed {
                    return Err(DelegationError::DelegationPrivilegeEscalation(action));
                }
            }
            i += 1;
        }

        if (req_creds & !target_agent.creds_mask) != 0 {
            return Err(DelegationError::CredentialNotGranted);
        }
        if (req_actions & !target_agent.perms_mask) != 0 {
            return Err(DelegationError::PermissionNotGranted);
        }
        Ok(())
    }
}

fn any_status() -> AgentStatus {
    match kani::any::<u8>() % 3 {
        0 => AgentStatus::Active,
        1 => AgentStatus::Paused,
        _ => AgentStatus::Disabled,
    }
}

/// Generates an arbitrary acyclic, same-org-reporting 4-agent roster (enforcing `reports_to < idx`
/// so all reporting hierarchies are strictly acyclic without loss of generality up to relabeling).
fn any_acyclic_roster() -> BoundedRoster {
    let mut agents = [BoundedAgent {
        org_id: 0,
        team_id: 0,
        reports_to: None,
        status: AgentStatus::Active,
        creds_mask: 0,
        perms_mask: 0,
    }; NUM_AGENTS];

    let mut i = 0usize;
    while i < NUM_AGENTS {
        let org_id = kani::any::<u8>() & 0b1;
        let team_id = kani::any::<u8>() & 0b1;
        let reports_to = if i == 0 {
            None
        } else {
            let raw: u8 = kani::any();
            let candidate = (raw as usize) % (i + 1);
            if candidate == i {
                None
            } else {
                // Production roster enforces same-org reporting links.
                kani::assume(agents[candidate].org_id == org_id);
                Some(candidate)
            }
        };
        agents[i] = BoundedAgent {
            org_id,
            team_id,
            reports_to,
            status: any_status(),
            creds_mask: kani::any::<u8>() & 0b1111,
            perms_mask: kani::any::<u16>() & 0x07FF,
        };
        i += 1;
    }

    BoundedRoster { agents }
}

/// Proves that EVERY authorized delegation satisfies identity, org, lifecycle, hierarchy/peer
/// eligibility, and strict non-transfer of credentials and permissions.
#[kani::proof]
#[kani::unwind(13)]
fn verify_delegation_eligibility_and_non_transfer() {
    let roster = any_acyclic_roster();
    let requester: usize = kani::any();
    let assignee: usize = kani::any();
    kani::assume(requester < NUM_AGENTS && assignee < NUM_AGENTS);

    let req_creds: u8 = kani::any::<u8>() & 0b1111;
    let req_actions: u16 = kani::any::<u16>() & 0x07FF;

    if roster
        .authorize_delegated_dispatch(requester, assignee, req_creds, req_actions)
        .is_ok()
    {
        let req_agent = roster.agents[requester];
        let target_agent = roster.agents[assignee];

        // 1. No self-delegation, no cross-org delegation, both Active, non-empty actions.
        assert!(requester != assignee);
        assert!(req_agent.org_id == target_agent.org_id);
        assert!(req_agent.status == AgentStatus::Active);
        assert!(target_agent.status == AgentStatus::Active);
        assert!(req_actions != 0);

        // 2. Never upward; must be either a reporting manager or a same-team peer sharing a
        //    concrete reporting manager (unmanaged root peers `reports_to == None` are excluded).
        assert!(!roster.is_manager_of(assignee, requester));
        let is_manager = roster.is_manager_of(requester, assignee);
        let is_same_team_peer = req_agent.team_id == target_agent.team_id
            && req_agent.reports_to.is_some()
            && req_agent.reports_to == target_agent.reports_to;
        assert!(is_manager || is_same_team_peer);

        // 3. Zero credential or permission transfer: assignee holds every required grant directly.
        assert!((req_creds & !target_agent.creds_mask) == 0);
        assert!((req_actions & !target_agent.perms_mask) == 0);
    }
}

/// Proves the confused-deputy / privilege-escalation guard over all 11 `ActionType` variants:
/// - Privileged actions (`ActionType::is_privileged()`) ALWAYS require direct possession by
///   `requester`, even for managers holding `ActionType::ManageTickets`.
/// - Peers (even with `ManageTickets`) and managers without `ManageTickets` ALWAYS require direct
///   possession of every delegated action.
#[kani::proof]
#[kani::unwind(13)]
fn verify_delegation_confused_deputy_and_privileged_guard() {
    let roster = any_acyclic_roster();
    let requester: usize = kani::any();
    let assignee: usize = kani::any();
    kani::assume(requester < NUM_AGENTS && assignee < NUM_AGENTS);

    let req_creds: u8 = kani::any::<u8>() & 0b1111;
    let req_actions: u16 = kani::any::<u16>() & 0x07FF;

    if roster
        .authorize_delegated_dispatch(requester, assignee, req_creds, req_actions)
        .is_ok()
    {
        let req_agent = roster.agents[requester];
        let is_manager = roster.is_manager_of(requester, assignee);
        let has_manage = (req_agent.perms_mask & action_bit(ActionType::ManageTickets)) != 0;

        let probe_idx: u8 = kani::any();
        kani::assume((probe_idx as usize) < ActionType::ALL.len());
        let action = ActionType::ALL[probe_idx as usize];
        let bit = action_bit(action);

        if (req_actions & bit) != 0 {
            let req_holds_action = (req_agent.perms_mask & bit) != 0;
            if action.is_privileged() || !is_manager || !has_manage {
                assert!(req_holds_action);
            }
        }
    }

    // Non-vacuity witness: a manager holding ManageTickets can supervise PushCode (non-privileged)
    // without holding PushCode, but CANNOT escalate to ModifyInfrastructure (privileged).
    let witness = BoundedRoster {
        agents: [
            BoundedAgent {
                org_id: 0,
                team_id: 0,
                reports_to: None,
                status: AgentStatus::Active,
                creds_mask: 0,
                perms_mask: action_bit(ActionType::ManageTickets),
            },
            BoundedAgent {
                org_id: 0,
                team_id: 0,
                reports_to: Some(0),
                status: AgentStatus::Active,
                creds_mask: 0b0001,
                perms_mask: action_bit(ActionType::ReadRepo)
                    | action_bit(ActionType::PushCode)
                    | action_bit(ActionType::ModifyInfrastructure),
            },
            BoundedAgent {
                org_id: 0,
                team_id: 0,
                reports_to: Some(0),
                status: AgentStatus::Active,
                creds_mask: 0,
                perms_mask: action_bit(ActionType::ReadRepo)
                    | action_bit(ActionType::ManageTickets),
            },
            BoundedAgent {
                org_id: 1,
                team_id: 0,
                reports_to: None,
                status: AgentStatus::Active,
                creds_mask: 0,
                perms_mask: action_bit(ActionType::PushCode),
            },
        ],
    };
    assert!(
        witness
            .authorize_delegated_dispatch(0, 1, 0b0001, action_bit(ActionType::PushCode))
            .is_ok()
    );
    assert!(
        witness.authorize_delegated_dispatch(
            0,
            1,
            0b0001,
            action_bit(ActionType::ModifyInfrastructure),
        ) == Err(DelegationError::DelegationPrivilegeEscalation(
            ActionType::ModifyInfrastructure
        ))
    );
    // Eligible same-team peer sharing manager 0 (agent 2 -> agent 1) CAN delegate a directly held
    // action (`ReadRepo`), even though holding `ManageTickets` does NOT let it supervise `PushCode`.
    assert!(
        witness
            .authorize_delegated_dispatch(2, 1, 0b0001, action_bit(ActionType::ReadRepo))
            .is_ok()
    );
    assert!(
        witness.authorize_delegated_dispatch(2, 1, 0b0001, action_bit(ActionType::PushCode))
            == Err(DelegationError::DelegationPrivilegeEscalation(
                ActionType::PushCode
            ))
    );
}
