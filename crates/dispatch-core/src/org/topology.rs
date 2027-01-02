//! Fail-closed agent-to-agent communication topology and room authorization.

use std::collections::BTreeSet;

use dispatch_kernels::domain::org_delegation as kernels;

use crate::comms::CommsRoomKind;
use crate::ids::{AgentId, TeamId};

use super::error::RosterError;
use super::models::Agent;
use super::roster::OrgRoster;
use super::status::AgentStatus;

impl OrgRoster {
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
