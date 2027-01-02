use crate::domain::org_delegation::{
    AgentStatus, DelegationAgent, DelegationError, authorize_delegation_kernel,
    is_manager_of_kernel,
};
use crate::domain::policy_scope::ActionType;

const NUM_AGENTS: usize = 4;

fn any_status() -> AgentStatus {
    match kani::any::<u8>() % 3 {
        0 => AgentStatus::Active,
        1 => AgentStatus::Paused,
        _ => AgentStatus::Disabled,
    }
}

/// Generates an arbitrary acyclic, same-org-reporting 4-agent roster (`reports_to < idx`
/// guarantees acyclicity without loss of generality up to relabeling).
fn any_acyclic_roster() -> [DelegationAgent<u8, u8>; NUM_AGENTS] {
    let mut agents = [DelegationAgent {
        org_id: 0,
        team_id: 0,
        reports_to: None,
        status: AgentStatus::Active,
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
        agents[i] = DelegationAgent {
            org_id,
            team_id,
            reports_to,
            status: any_status(),
            perms_mask: kani::any::<u16>() & ActionType::ALL_MASK,
        };
        i += 1;
    }

    agents
}

fn any_creds() -> [u8; 2] {
    [kani::any::<u8>() & 0b11, kani::any::<u8>() & 0b11]
}

/// Independent unrolled 3-hop `reports_to` reachability oracle for `NUM_AGENTS = 4`.
fn spec_is_manager_of(
    agents: &[DelegationAgent<u8, u8>; NUM_AGENTS],
    manager: usize,
    subordinate: usize,
) -> bool {
    let hop1 = agents[subordinate].reports_to;
    let hop2 = match hop1 {
        Some(p1) => agents[p1].reports_to,
        None => None,
    };
    let hop3 = match hop2 {
        Some(p2) => agents[p2].reports_to,
        None => None,
    };
    hop1 == Some(manager) || hop2 == Some(manager) || hop3 == Some(manager)
}

/// Independent 2-element credential membership oracle.
fn spec_has_cred(asg_creds: &[u8; 2], c: u8) -> bool {
    asg_creds[0] == c || asg_creds[1] == c
}

/// Direct production proof over `org_delegation::authorize_delegation_kernel`:
/// EVERY authorized delegation satisfies identity, org, lifecycle, hierarchy/peer eligibility,
/// and strict non-transfer of credentials and permissions.
#[kani::proof]
#[kani::unwind(5)]
fn verify_delegation_eligibility_and_non_transfer() {
    let agents = any_acyclic_roster();
    let requester: usize = kani::any();
    let assignee: usize = kani::any();
    kani::assume(requester < NUM_AGENTS && assignee < NUM_AGENTS);

    // Universal equivalence between production `is_manager_of_kernel` and independent oracle.
    assert!(
        is_manager_of_kernel(&agents, requester, assignee)
            == spec_is_manager_of(&agents, requester, assignee)
    );
    assert!(
        is_manager_of_kernel(&agents, assignee, requester)
            == spec_is_manager_of(&agents, assignee, requester)
    );

    let req_creds = any_creds();
    let asg_creds = any_creds();
    let req_actions: u16 = kani::any::<u16>() & ActionType::ALL_MASK;

    if authorize_delegation_kernel(
        &agents,
        requester,
        assignee,
        &req_creds,
        &asg_creds,
        req_actions,
    )
    .is_ok()
    {
        let req_agent = agents[requester];
        let target_agent = agents[assignee];

        // 1. No self-delegation, no cross-org delegation, both Active, non-empty actions.
        assert!(requester != assignee);
        assert!(req_agent.org_id == target_agent.org_id);
        assert!(req_agent.status == AgentStatus::Active);
        assert!(target_agent.status == AgentStatus::Active);
        assert!(req_actions != 0);

        // 2. Never upward; must be either a reporting manager or a same-team peer sharing a
        //    concrete reporting manager (unmanaged root peers `reports_to == None` are excluded).
        assert!(!spec_is_manager_of(&agents, assignee, requester));
        let is_manager = spec_is_manager_of(&agents, requester, assignee);
        let is_same_team_peer = req_agent.team_id == target_agent.team_id
            && req_agent.reports_to.is_some()
            && req_agent.reports_to == target_agent.reports_to;
        assert!(is_manager || is_same_team_peer);

        // 3. Zero credential or permission transfer: assignee directly holds every required grant.
        assert!(spec_has_cred(&asg_creds, req_creds[0]));
        assert!(spec_has_cred(&asg_creds, req_creds[1]));
        assert!((req_actions & !target_agent.perms_mask) == 0);
    }
}

/// Direct production proof over `org_delegation::authorize_delegation_kernel` for the
/// confused-deputy / privilege-escalation guard across all 11 canonical `ActionType` variants.
#[kani::proof]
#[kani::unwind(5)]
fn verify_delegation_confused_deputy_and_privileged_guard() {
    let agents = any_acyclic_roster();
    let requester: usize = kani::any();
    let assignee: usize = kani::any();
    kani::assume(requester < NUM_AGENTS && assignee < NUM_AGENTS);

    // Universal equivalence between production `is_manager_of_kernel` and independent oracle.
    assert!(
        is_manager_of_kernel(&agents, requester, assignee)
            == spec_is_manager_of(&agents, requester, assignee)
    );

    let req_creds = any_creds();
    let asg_creds = any_creds();
    let req_actions: u16 = kani::any::<u16>() & ActionType::ALL_MASK;

    if authorize_delegation_kernel(
        &agents,
        requester,
        assignee,
        &req_creds,
        &asg_creds,
        req_actions,
    )
    .is_ok()
    {
        let req_agent = agents[requester];
        let is_manager = spec_is_manager_of(&agents, requester, assignee);
        let has_manage = (req_agent.perms_mask & ActionType::ManageTickets.bit()) != 0;

        assert!(spec_has_cred(&asg_creds, req_creds[0]));
        assert!(spec_has_cred(&asg_creds, req_creds[1]));

        let probe_idx: u8 = kani::any();
        kani::assume((probe_idx as usize) < ActionType::ALL.len());
        let action = ActionType::ALL[probe_idx as usize];
        let bit = action.bit();

        if (req_actions & bit) != 0 {
            let req_holds_action = (req_agent.perms_mask & bit) != 0;
            if action.is_privileged() || !is_manager || !has_manage {
                assert!(req_holds_action);
            }
        }
    }

    // Non-vacuity witness directly exercising production `authorize_delegation_kernel`:
    // manager with ManageTickets can supervise PushCode, CANNOT escalate to ModifyInfrastructure;
    // same-team peer can delegate directly held ReadRepo, CANNOT supervise PushCode.
    let witness = [
        DelegationAgent {
            org_id: 0,
            team_id: 0,
            reports_to: None,
            status: AgentStatus::Active,
            perms_mask: ActionType::ManageTickets.bit(),
        },
        DelegationAgent {
            org_id: 0,
            team_id: 0,
            reports_to: Some(0),
            status: AgentStatus::Active,
            perms_mask: ActionType::ReadRepo.bit()
                | ActionType::PushCode.bit()
                | ActionType::ModifyInfrastructure.bit(),
        },
        DelegationAgent {
            org_id: 0,
            team_id: 0,
            reports_to: Some(0),
            status: AgentStatus::Active,
            perms_mask: ActionType::ReadRepo.bit() | ActionType::ManageTickets.bit(),
        },
        DelegationAgent {
            org_id: 1,
            team_id: 0,
            reports_to: None,
            status: AgentStatus::Active,
            perms_mask: ActionType::PushCode.bit(),
        },
    ];
    let cred = [1u8];
    assert!(
        authorize_delegation_kernel(&witness, 0, 1, &cred, &cred, ActionType::PushCode.bit())
            .is_ok()
    );
    assert!(
        authorize_delegation_kernel(
            &witness,
            0,
            1,
            &cred,
            &cred,
            ActionType::ModifyInfrastructure.bit(),
        ) == Err(DelegationError::DelegationPrivilegeEscalation(
            ActionType::ModifyInfrastructure
        ))
    );
    assert!(
        authorize_delegation_kernel(&witness, 2, 1, &cred, &cred, ActionType::ReadRepo.bit())
            .is_ok()
    );
    assert!(
        authorize_delegation_kernel(&witness, 2, 1, &cred, &cred, ActionType::PushCode.bit())
            == Err(DelegationError::DelegationPrivilegeEscalation(
                ActionType::PushCode
            ))
    );
}
