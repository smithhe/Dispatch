import type {
  ActiveExecutionSummary,
  AgentPulseSummary,
  LiveActivityKind,
  LiveActivitySummary,
  OwnerAgentDetail,
} from "../types";

export const LIVE_ACTIVITY_KIND_LABELS: Record<LiveActivityKind, string> = {
  ticket: "Ticket",
  chat: "Chat",
  comms: "Comms",
};

export type LiveActivityTone = "running" | "queued" | "warning" | "danger";

export function describeLiveActivityStatus(status: string): {
  label: string;
  tone: LiveActivityTone;
} {
  switch (status) {
    case "held":
      return { label: "Held", tone: "danger" };
    case "stopping":
      return { label: "Stopping", tone: "warning" };
    case "queued":
      return { label: "Queued", tone: "queued" };
    default:
      return { label: "Running", tone: "running" };
  }
}

function activityFromExecution(
  exec: ActiveExecutionSummary,
): LiveActivitySummary {
  const status =
    exec.outcome === "unknown_hold" || exec.hold_reason
      ? "held"
      : exec.outcome === "cancelling" || exec.stop_requested
        ? "stopping"
        : "running";
  return {
    id: exec.execution_id,
    kind: "ticket",
    title: exec.ticket_title,
    agent_id: exec.agent_id,
    agent_name: exec.agent_name,
    runtime: exec.runtime,
    status,
    started_at: exec.started_at,
    ticket_id: exec.ticket_id,
    project_id: exec.project_id,
    hold_reason: exec.hold_reason,
  };
}

/** Everything agents are doing, from ticket executions alone when that is all there is. */
export function pulseActivities(
  pulse: AgentPulseSummary,
): LiveActivitySummary[] {
  return (
    pulse.active_activities ??
    pulse.active_executions.map(activityFromExecution)
  );
}

/** What one agent is doing, from its ticket execution when that is all there is. */
export function agentActivity(
  agent: OwnerAgentDetail,
): LiveActivitySummary | undefined {
  return (
    agent.active_activity ??
    (agent.active_execution && activityFromExecution(agent.active_execution))
  );
}

/** Where an activity opens, as `navigate` options. */
export function liveActivityTarget(activity: LiveActivitySummary) {
  switch (activity.kind) {
    case "ticket":
      return activity.ticket_id
        ? ({ to: "/board", search: { ticket: activity.ticket_id } } as const)
        : null;
    case "chat":
      return activity.chat_session_id
        ? ({
            to: "/chat",
            search: { session: activity.chat_session_id },
          } as const)
        : null;
    case "comms":
      return activity.comms_room_id
        ? ({ to: "/comms", search: { room: activity.comms_room_id } } as const)
        : null;
  }
}
