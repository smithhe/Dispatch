import type { useNavigate } from "@tanstack/react-router";
import type { AgentPulseSummary } from "../../types";
import type { NeedsYouTone } from "./dashboardSummary";

export function OverviewStrip({
  attentionCount,
  attentionBreakdown,
  needsYouTone,
  inFlightCount,
  inProgressCount,
  inReviewCount,
  agentPulse,
  navigate,
}: {
  attentionCount: number;
  attentionBreakdown: string[];
  needsYouTone: NeedsYouTone;
  inFlightCount: number;
  inProgressCount: number;
  inReviewCount: number;
  agentPulse: AgentPulseSummary;
  navigate: ReturnType<typeof useNavigate>;
}) {
  return (
    <section className="dash-overview-strip" aria-label="Workspace overview">
      <button
        type="button"
        className={`dash-stat-tile tone-${needsYouTone}`}
        onClick={() => void navigate({ to: "/inbox" })}
      >
        <div className="dash-stat-top">
          <span className="dash-stat-label">Needs Attention</span>
          <span className={`dash-stat-dot tone-${needsYouTone}`} aria-hidden="true" />
        </div>
        <div className="dash-stat-value">{attentionCount}</div>
        <div className="dash-stat-sub">
          {attentionBreakdown.length > 0
            ? attentionBreakdown.join(" · ")
            : "Nothing waiting on you"}
        </div>
      </button>

      <button
        type="button"
        className="dash-stat-tile"
        onClick={() =>
          void navigate({ to: "/board", search: { stage: "in_progress" } })
        }
      >
        <div className="dash-stat-top">
          <span className="dash-stat-label">In Flight</span>
          <span className="dash-stat-dot tone-info" aria-hidden="true" />
        </div>
        <div className="dash-stat-value">{inFlightCount}</div>
        <div className="dash-stat-sub">
          {inProgressCount} in progress · {inReviewCount} in review
        </div>
      </button>

      <button
        type="button"
        className="dash-stat-tile"
        onClick={() => void navigate({ to: "/agents" })}
      >
        <div className="dash-stat-top">
          <span className="dash-stat-label">Active Agents</span>
          <span
            className={`dash-stat-dot ${agentPulse.busy > 0 ? "tone-info" : "tone-clear"}`}
            aria-hidden="true"
          />
        </div>
        <div className="dash-stat-value">{agentPulse.busy}</div>
        <div className="dash-stat-sub">
          {agentPulse.online} of {agentPulse.total_agents} online
          {agentPulse.idle > 0 ? ` · ${agentPulse.idle} idle` : ""}
        </div>
      </button>
    </section>
  );
}
