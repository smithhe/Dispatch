import type { useNavigate } from "@tanstack/react-router";
import { pulseActivities } from "../../lib/liveActivity";
import type { AgentPulseSummary } from "../../types";
import { summarizeLiveRuns } from "./dashboardSummary";
import { FleetCapacity } from "./FleetCapacity";
import { LiveRunCard } from "./LiveRunCard";

export function RunningNowSection({
  agentPulse,
  navigate,
}: {
  agentPulse: AgentPulseSummary;
  navigate: ReturnType<typeof useNavigate>;
}) {
  const activities = pulseActivities(agentPulse);
  const { holdRunCount, activeRunCount, runningSummaryText } =
    summarizeLiveRuns(activities);

  return (
    <section
      className="dash-surface dash-running-surface"
      aria-label="Agent Pulse"
    >
      <div className="dash-surface-head">
        <div className="dash-surface-title-group">
          <h2 className="dash-surface-title">Running Now</h2>
          <span
            className={`dash-live-pill${
              holdRunCount > 0
                ? " tone-danger"
                : activeRunCount > 0
                  ? " tone-running"
                  : ""
            }`}
          >
            {activeRunCount > 0 ? (
              <span className="dash-live-pill-dot" aria-hidden="true" />
            ) : null}
            {runningSummaryText}
          </span>
        </div>
        <button
          type="button"
          className="dash-text-link"
          onClick={() => void navigate({ to: "/agents" })}
        >
          Agents &amp; Teams →
        </button>
      </div>

      <div className="dash-run-body">
        {activities.length === 0 ? (
          <div className="dash-run-empty">
            <span className="dash-run-empty-icon" aria-hidden="true">
              <svg
                width="16"
                height="16"
                viewBox="0 0 16 16"
                fill="none"
              >
                <circle
                  cx="8"
                  cy="8"
                  r="5.5"
                  stroke="currentColor"
                  strokeWidth="1.4"
                />
                <path
                  d="M5.75 8.25 7.25 9.75 10.5 6.5"
                  stroke="currentColor"
                  strokeWidth="1.4"
                  strokeLinecap="round"
                  strokeLinejoin="round"
                />
              </svg>
            </span>
            <div>
              <div className="dash-run-empty-title">
                All agents are idle
              </div>
              <div className="dash-run-empty-sub">
                {agentPulse.online} of{" "}
                {agentPulse.total_agents} online and ready to pick
                up queued work.
              </div>
            </div>
          </div>
        ) : (
          <div className="dash-run-list" role="list">
            {activities.map((item) => (
              <LiveRunCard
                key={`${item.kind}:${item.id}`}
                item={item}
                navigate={navigate}
              />
            ))}
          </div>
        )}
      </div>

      <FleetCapacity agentPulse={agentPulse} />
    </section>
  );
}
