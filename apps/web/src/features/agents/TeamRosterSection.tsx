import type { useNavigate } from "@tanstack/react-router";
import type { OwnerAgentDetail, OwnerTeamItem } from "../../types";
import { AgentRosterCard } from "./AgentRosterCard";
import type { useTeamLeadUpdate } from "./useTeamLeadUpdate";

export function TeamRosterSection({
  team,
  agents,
  agentsById,
  updateTeamLeadMutation,
  onConfigure,
  onChat,
  navigate,
}: {
  team: OwnerTeamItem;
  agents: readonly OwnerAgentDetail[];
  agentsById: ReadonlyMap<string, OwnerAgentDetail>;
  updateTeamLeadMutation: ReturnType<
    typeof useTeamLeadUpdate
  >["updateTeamLeadMutation"];
  onConfigure: (agent: OwnerAgentDetail) => void;
  onChat: (agentId: string) => void;
  navigate: ReturnType<typeof useNavigate>;
}) {
  const teamAgents = agents.filter((a) => a.team_id === team.id);
  const teamBusy = teamAgents.filter(
    (a) => a.presence === "busy",
  ).length;
  const teamIdle = teamAgents.filter(
    (a) => a.presence === "idle",
  ).length;
  const teamLead = team.lead_agent_id
    ? agentsById.get(team.lead_agent_id)
    : undefined;
  const eligibleTeamLeads = teamAgents.filter(
    (a) => a.status === "active" || a.id === team.lead_agent_id,
  );
  return (
    <section
      className="agents-team-section"
      aria-label={`Team ${team.name}`}
    >
      <div className="agents-team-head">
        <div className="agents-team-title-group">
          <h2 className="agents-team-title">{team.name}</h2>
          <span className="agents-team-key">{team.key}</span>
          <span
            className={`agents-team-lead-badge${teamLead ? "" : " is-unset"}`}
          >
            {teamLead
              ? `Team Lead: ${teamLead.name}`
              : "No Team Lead"}
          </span>
        </div>
        <div className="agents-team-stats">
          <label className="agents-team-lead-control">
            <span className="sr-only">
              Team Lead for {team.name}
            </span>
            <select
              className="field-select agents-team-lead-select"
              aria-label={`Team Lead for ${team.name}`}
              value={team.lead_agent_id ?? ""}
              disabled={updateTeamLeadMutation.isPending}
              onChange={(e) => {
                const nextLead = e.target.value || null;
                updateTeamLeadMutation.mutate({
                  teamId: team.id,
                  leadAgentId: nextLead,
                });
              }}
            >
              <option value="">(No lead)</option>
              {eligibleTeamLeads.map((candidate) => (
                <option key={candidate.id} value={candidate.id}>
                  Lead: {candidate.name}
                </option>
              ))}
            </select>
          </label>
          {teamBusy > 0 ? (
            <span className="agents-team-stat is-busy">
              {teamBusy} busy
            </span>
          ) : null}
          {teamIdle > 0 ? (
            <span className="agents-team-stat is-idle">
              {teamIdle} idle
            </span>
          ) : null}
          <span className="agents-team-total">
            {teamAgents.length}{" "}
            {teamAgents.length === 1 ? "agent" : "agents"}
          </span>
        </div>
      </div>

      {teamAgents.length === 0 ? (
        <div className="kanban-empty">
          No agents assigned to this team yet.
        </div>
      ) : (
        <div className="roster-grid">
          {teamAgents.map((agent) => (
            <AgentRosterCard
              key={agent.id}
              agent={agent}
              agentsById={agentsById}
              onConfigure={onConfigure}
              onChat={onChat}
              navigate={navigate}
            />
          ))}
        </div>
      )}
    </section>
  );
}
