use std::collections::BTreeSet;

use crate::comms::CommsRoomKind;
use crate::domain::RuntimeKind;
use crate::ids::{AgentId, OrgId, TeamId};

use super::super::{Agent, AgentStatus, OrgRoster, Organization, RosterError, Team};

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
        .register_team(Team::new(team_leadless.clone(), org_id.clone(), "Leadless", "LL").unwrap())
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
