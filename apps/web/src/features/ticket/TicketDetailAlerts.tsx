import { formatStageLabel } from "../../lib/format";
import type {
  OwnerTicketDetailResponse,
  OwnerTicketSummary,
  TicketStage,
} from "../../types";

export function TicketDetailAlerts({
  ticket,
  detail,
  isRefreshError,
  stageError,
  saveError,
  onRetry,
  onRequestStageChange,
}: {
  ticket: OwnerTicketSummary;
  detail: OwnerTicketDetailResponse;
  isRefreshError: boolean;
  stageError?: string | null;
  saveError: string | null;
  onRetry: () => void;
  onRequestStageChange: (
    ticket: OwnerTicketSummary,
    targetStage: TicketStage,
  ) => void;
}) {
  return (
    <>
      {isRefreshError ? (
        <div className="offline-banner" role="status">
          <span>
            Background refresh failed — showing last loaded ticket
            details.
          </span>
          <button
            type="button"
            className="btn btn-sm"
            onClick={onRetry}
          >
            Retry
          </button>
        </div>
      ) : null}

      {stageError ? (
        <div className="form-error" role="alert">
          {stageError}
        </div>
      ) : null}

      {saveError ? (
        <div className="form-error" role="alert">
          {saveError}
        </div>
      ) : null}

      {/* Active Stop Controls */}
      {detail.stop_controls.length > 0 ? (
        <section className="detail-alert-card tone-danger">
          <div className="detail-alert-head">
            <span className="pill pill-stopped">
              Active Stop Control
              {detail.stop_controls.length > 1 ? "s" : ""}
            </span>
          </div>
          {detail.stop_controls.map((stop, idx) => (
            <div
              key={`${stop.scope}-${stop.target_id}-${idx}`}
              className="detail-stop-row"
            >
              <strong>
                {stop.scope === "project" ? "Project Stop" : "Ticket Stop"}:
              </strong>{" "}
              <span>{stop.reason}</span>
            </div>
          ))}
        </section>
      ) : null}

      {/* Highlighted Blocker Callout */}
      {ticket.blocker ? (
        <section className="blocker-box detail-blocker-banner" aria-label="Blocker details">
          <div className="toolbar-row">
            <span className="blocker-key">Blocked</span>
            <button
              type="button"
              className="btn btn-sm btn-warning"
              onClick={() =>
                onRequestStageChange(
                  ticket,
                  ticket.blocker!.prior_stage,
                )
              }
            >
              Restore {formatStageLabel(ticket.blocker.prior_stage)}
            </button>
          </div>
          <div className="blocker-row">
            <span className="blocker-key">Reason</span>
            <span className="blocker-val">{ticket.blocker.reason}</span>
          </div>
          <div className="blocker-row">
            <span className="blocker-key">Owner</span>
            <span className="blocker-val">{ticket.blocker.owner}</span>
          </div>
          <div className="blocker-row">
            <span className="blocker-key">Next</span>
            <span className="blocker-val">
              {ticket.blocker.next_action}
            </span>
          </div>
        </section>
      ) : null}
    </>
  );
}
