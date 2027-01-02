import {
  formatAgentInitials,
  formatOutcomeLabel,
  formatRelativeTime,
  formatRuntimeLabel,
  outcomePillClass,
} from "../../lib/format";
import type { OwnerTicketDetailResponse } from "../../types";

export function TicketRunsSection({
  detail,
}: {
  detail: OwnerTicketDetailResponse;
}) {
  return (
    <section className="detail-sub-group">
      <h3 className="detail-section-title">
        Execution Runs ({detail.executions.length})
      </h3>
      {detail.executions.length === 0 ? (
        <div className="detail-empty-hint">
          No execution runs recorded for this ticket.
        </div>
      ) : (
        <div className="detail-card-list">
          {detail.executions.map((run) => (
            <div
              key={run.execution_id}
              className="detail-item-card"
            >
              <div className="detail-item-top">
                <span className="ticket-assignee">
                  <span
                    className="ticket-agent-monogram"
                    aria-hidden="true"
                  >
                    {formatAgentInitials(run.agent_name)}
                  </span>
                  <strong className="detail-item-title">
                    {run.agent_name}
                  </strong>
                  <span className="dash-run-runtime-badge">
                    {formatRuntimeLabel(run.runtime)}
                  </span>
                </span>
                <span className={outcomePillClass(run.outcome)}>
                  {formatOutcomeLabel(run.outcome)}
                </span>
              </div>
              <div className="detail-item-meta">
                Started {formatRelativeTime(run.started_at)}
              </div>
              {run.hold_reason ? (
                <div className="detail-hold-note">
                  {run.hold_reason}
                </div>
              ) : null}
            </div>
          ))}
        </div>
      )}
    </section>
  );
}
