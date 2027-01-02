import { formatRuntimeLabel } from "../../lib/format";
import type { AgentPulseSummary } from "../../types";

export function FleetCapacity({
  agentPulse,
}: {
  agentPulse: AgentPulseSummary;
}) {
  const configuredRuntimes = agentPulse.by_runtime.filter(
    (rt) => rt.total > 0,
  );
  const visibleRuntimes =
    configuredRuntimes.length > 0
      ? configuredRuntimes
      : agentPulse.by_runtime;

  return (
    <div className="dash-fleet-section">
      <div className="dash-fleet-head">
        <span className="dash-fleet-label">Fleet Capacity</span>
        <span className="dash-fleet-summary">
          {agentPulse.online}/{agentPulse.total_agents}{" "}
          online
          {agentPulse.idle > 0
            ? ` · ${agentPulse.idle} idle`
            : ""}
          {agentPulse.offline > 0
            ? ` · ${agentPulse.offline} offline`
            : ""}
        </span>
      </div>
      <div className="dash-runtime-grid">
        {visibleRuntimes.map((rt) => {
          const busyPct =
            rt.total > 0 ? Math.round((rt.busy / rt.total) * 100) : 0;
          const onlinePct =
            rt.total > 0 ? Math.round((rt.online / rt.total) * 100) : 0;
          const stateNote =
            rt.total === 0
              ? "No agents"
              : rt.busy > 0
                ? `${rt.busy} busy${rt.idle > 0 ? ` · ${rt.idle} idle` : ""}`
                : rt.online > 0
                  ? `${rt.online} idle`
                  : "Offline";
          return (
            <div key={rt.runtime} className="dash-runtime-card">
              <div className="dash-runtime-card-top">
                <span className="dash-runtime-card-name">
                  <span
                    className={`dash-runtime-dot${
                      rt.busy > 0
                        ? " busy"
                        : rt.online > 0
                          ? " online"
                          : ""
                    }`}
                    aria-hidden="true"
                  />
                  <span>{formatRuntimeLabel(rt.runtime)}</span>
                </span>
                <span className="dash-runtime-ratio">
                  {rt.online}/{rt.total}
                </span>
              </div>
              <div
                className="dash-runtime-bar"
                role="presentation"
                aria-hidden="true"
              >
                {onlinePct > 0 ? (
                  <span
                    className="dash-runtime-bar-online"
                    style={{ width: `${onlinePct}%` }}
                  />
                ) : null}
                {busyPct > 0 ? (
                  <span
                    className="dash-runtime-bar-busy"
                    style={{ width: `${busyPct}%` }}
                  />
                ) : null}
              </div>
              <div className="dash-runtime-sub">{stateNote}</div>
            </div>
          );
        })}
      </div>
    </div>
  );
}
