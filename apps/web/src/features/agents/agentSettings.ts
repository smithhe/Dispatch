import type {
  ChatAutonomyMode,
  OwnerAgentDetail,
  OwnerAgentStatus,
  RuntimeKind,
} from "../../types";

/** The fields of the Agent Settings dialog, as they are edited, apart from the autonomy mode. */
export interface AgentSettingsValues {
  name: string;
  role: string;
  teamId: string;
  runtime: RuntimeKind;
  hostId: string;
  availability: OwnerAgentStatus;
  model: string;
  reportsTo: string;
}

export function savedAutonomyMode(agent: OwnerAgentDetail): ChatAutonomyMode {
  return agent.chat_autonomy_mode ?? "approval_required";
}

export function resolveInitialRole(
  rawRole: string,
  agentRoles: readonly string[],
): string {
  const trimmed = rawRole.trim();
  if (trimmed) {
    return trimmed;
  }
  return agentRoles[0] ?? "Engineer";
}

export function collectExcludedManagerIds(
  agentId: string,
  agents: readonly OwnerAgentDetail[],
): Set<string> {
  const excluded = new Set<string>([agentId]);
  const childrenByManager = new Map<string, string[]>();
  for (const agent of agents) {
    if (agent.reports_to) {
      const list = childrenByManager.get(agent.reports_to) ?? [];
      list.push(agent.id);
      childrenByManager.set(agent.reports_to, list);
    }
    if (agent.direct_report_ids.length > 0) {
      const list = childrenByManager.get(agent.id) ?? [];
      for (const reportId of agent.direct_report_ids) {
        if (!list.includes(reportId)) {
          list.push(reportId);
        }
      }
      childrenByManager.set(agent.id, list);
    }
  }
  const queue = [agentId];
  while (queue.length > 0) {
    const current = queue.shift()!;
    const children = childrenByManager.get(current) ?? [];
    for (const childId of children) {
      if (!excluded.has(childId)) {
        excluded.add(childId);
        queue.push(childId);
      }
    }
  }
  return excluded;
}
