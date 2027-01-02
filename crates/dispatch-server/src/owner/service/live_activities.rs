//! Unified live agent activity aggregation across ticket executions, chat turns, and comms rooms.

use std::collections::HashMap;

use dispatch_core::{
    Agent, AgentId, ChatTurnStatus, CommsTurnStatus, ExecutionOutcome, OrgId, RuntimeKind, TicketId,
};

use crate::db::{ExecutionRunRecord, TicketRecord};
use crate::owner::OwnerError;
use crate::owner::types::{LiveActivityKind, LiveActivitySummary};

use super::core::OwnerService;

pub(in crate::owner) struct CollectedLiveActivities {
    pub(in crate::owner) active_activities: Vec<LiveActivitySummary>,
    pub(in crate::owner) primary_by_agent: HashMap<AgentId, LiveActivitySummary>,
}

impl OwnerService {
    /// Assembles unified live agent activities across active ticket executions,
    /// active/queued `/chat` turns, and active/queued `/comms` room turns for `org_id`.
    pub(in crate::owner) async fn collect_live_activities(
        &self,
        org_id: &OrgId,
        agents: &[Agent],
        executions: &[ExecutionRunRecord],
        tickets: &[TicketRecord],
    ) -> Result<CollectedLiveActivities, OwnerError> {
        let agent_by_id: HashMap<&AgentId, &Agent> = agents.iter().map(|a| (a.id(), a)).collect();
        let ticket_by_id: HashMap<&TicketId, &TicketRecord> =
            tickets.iter().map(|t| (&t.id, t)).collect();

        let mut active_activities = Vec::new();

        // 1. Active ticket executions holding ownership locks.
        for run in executions {
            let outcome = run.record.outcome();
            if !outcome.holds_ownership_lock() {
                continue;
            }
            let agent = agent_by_id.get(run.record.agent_id()).copied();
            let ticket = ticket_by_id.get(run.record.ticket_id()).copied();
            let status =
                if outcome == ExecutionOutcome::UnknownHold || run.record.hold_reason().is_some() {
                    "held"
                } else if outcome == ExecutionOutcome::Cancelling
                    || run.record.stop_requested().is_some()
                {
                    "stopping"
                } else {
                    "running"
                };
            active_activities.push(LiveActivitySummary {
                id: run.record.execution_id().as_str().to_string(),
                kind: LiveActivityKind::Ticket,
                title: ticket
                    .map(|t| t.title.clone())
                    .unwrap_or_else(|| run.record.ticket_id().as_str().to_string()),
                agent_id: run.record.agent_id().clone(),
                agent_name: agent
                    .map(|a| a.name().to_string())
                    .unwrap_or_else(|| run.record.agent_id().as_str().to_string()),
                runtime: agent.map(|a| a.runtime()).unwrap_or(RuntimeKind::Codex),
                status: status.to_string(),
                started_at: run.started_at,
                ticket_id: Some(run.record.ticket_id().clone()),
                project_id: Some(run.record.project_id().clone()),
                chat_session_id: None,
                comms_room_id: None,
                hold_reason: run.record.hold_reason().map(str::to_string),
            });
        }

        // 2. Active or queued `/chat` turns strictly scoped to `org_id`.
        let active_chat_turns = self
            .backend
            .list_active_chat_turns_with_context_for_org(org_id)
            .await?;
        for ctx in active_chat_turns {
            let turn = ctx.turn;
            if &turn.org_id != org_id || !turn.status.is_active() {
                continue;
            }
            let status = match turn.status {
                ChatTurnStatus::Running => "running",
                ChatTurnStatus::Queued => "queued",
                _ => continue,
            };
            let Some(agent) = agent_by_id.get(&ctx.agent_id).copied() else {
                continue;
            };
            let title = {
                let trimmed = ctx.session_title.trim();
                if trimmed.is_empty() {
                    "Agent Chat".to_string()
                } else {
                    trimmed.to_string()
                }
            };
            active_activities.push(LiveActivitySummary {
                id: turn.id.as_str().to_string(),
                kind: LiveActivityKind::Chat,
                title,
                agent_id: agent.id().clone(),
                agent_name: agent.name().to_string(),
                runtime: agent.runtime(),
                status: status.to_string(),
                started_at: turn.started_at.unwrap_or(turn.created_at),
                ticket_id: ctx.ticket_id,
                project_id: ctx.project_id,
                chat_session_id: Some(turn.session_id),
                comms_room_id: None,
                hold_reason: None,
            });
        }

        // 3. Active or queued `/comms` room turns strictly scoped to `org_id`.
        let active_comms_turns = self
            .backend
            .list_active_comms_turns_with_context_for_org(org_id)
            .await?;
        for ctx in active_comms_turns {
            let turn = ctx.turn;
            if &turn.org_id != org_id || !turn.status.is_active() {
                continue;
            }
            let status = match turn.status {
                CommsTurnStatus::Running => "running",
                CommsTurnStatus::Queued => "queued",
                _ => continue,
            };
            let Some(agent) = agent_by_id.get(&turn.target_agent_id).copied() else {
                continue;
            };
            let title = {
                let trimmed = ctx.room_title.trim();
                if trimmed.is_empty() {
                    "Agent Room".to_string()
                } else {
                    trimmed.to_string()
                }
            };
            active_activities.push(LiveActivitySummary {
                id: turn.id.as_str().to_string(),
                kind: LiveActivityKind::Comms,
                title,
                agent_id: agent.id().clone(),
                agent_name: agent.name().to_string(),
                runtime: agent.runtime(),
                status: status.to_string(),
                started_at: turn.started_at.unwrap_or(turn.created_at),
                ticket_id: ctx.ticket_id,
                project_id: ctx.project_id,
                chat_session_id: None,
                comms_room_id: Some(turn.room_id),
                hold_reason: None,
            });
        }

        active_activities.sort_by(|a, b| {
            activity_sort_rank(a)
                .cmp(&activity_sort_rank(b))
                .then_with(|| b.started_at.cmp(&a.started_at))
                .then_with(|| a.id.cmp(&b.id))
        });

        let mut primary_by_agent: HashMap<AgentId, LiveActivitySummary> = HashMap::new();
        for activity in &active_activities {
            match primary_by_agent.get(&activity.agent_id) {
                Some(existing) if !activity_outranks_for_agent(activity, existing) => {}
                _ => {
                    primary_by_agent.insert(activity.agent_id.clone(), activity.clone());
                }
            }
        }

        Ok(CollectedLiveActivities {
            active_activities,
            primary_by_agent,
        })
    }
}

fn activity_sort_rank(activity: &LiveActivitySummary) -> u8 {
    match activity.status.as_str() {
        "held" => 0,
        "stopping" => 1,
        "running" => 2,
        "queued" => 3,
        _ => 4,
    }
}

fn agent_primary_activity_rank(activity: &LiveActivitySummary) -> (u8, u8) {
    match (activity.kind, activity.status.as_str()) {
        (LiveActivityKind::Ticket, "held") => (0, 0),
        (LiveActivityKind::Ticket, "stopping") => (0, 1),
        (LiveActivityKind::Ticket, _) => (0, 2),
        (LiveActivityKind::Chat | LiveActivityKind::Comms, "running") => (1, 0),
        (LiveActivityKind::Chat | LiveActivityKind::Comms, "queued") => (2, 0),
        _ => (3, 0),
    }
}

fn activity_outranks_for_agent(
    candidate: &LiveActivitySummary,
    existing: &LiveActivitySummary,
) -> bool {
    agent_primary_activity_rank(candidate)
        .cmp(&agent_primary_activity_rank(existing))
        .then_with(|| existing.started_at.cmp(&candidate.started_at))
        .then_with(|| candidate.id.cmp(&existing.id))
        .is_lt()
}
