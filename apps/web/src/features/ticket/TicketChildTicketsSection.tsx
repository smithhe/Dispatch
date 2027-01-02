import { formatStageLabel, stagePillClass } from "../../lib/format";
import type { OwnerTicketDetailResponse } from "../../types";

export function TicketChildTicketsSection({
  detail,
  requestLeave,
  onSelectTicket,
}: {
  detail: OwnerTicketDetailResponse;
  requestLeave: (leave: () => void) => void;
  onSelectTicket: (ticketId: string) => void;
}) {
  return (
    <section className="detail-sub-group">
      <h3 className="detail-section-title">
        Sub-tickets ({detail.child_tickets.length})
      </h3>
      {detail.child_tickets.length === 0 ? (
        <div className="detail-empty-hint">
          No sub-tickets spawned.
        </div>
      ) : (
        <div className="detail-card-list">
          {detail.child_tickets.map((child) => (
            <button
              key={child.id}
              type="button"
              className="detail-child-row"
              onClick={() =>
                requestLeave(() => onSelectTicket(child.id))
              }
            >
              <div className="detail-child-copy">
                <span className="ticket-key">
                  {child.linear_issue_id ?? child.id}
                </span>
                <span className="detail-child-title">
                  {child.title}
                </span>
              </div>
              <div className="detail-child-right">
                <span className={stagePillClass(child.stage)}>
                  {formatStageLabel(child.stage)}
                </span>
                <span
                  className="dash-chevron"
                  aria-hidden="true"
                >
                  ›
                </span>
              </div>
            </button>
          ))}
        </div>
      )}
    </section>
  );
}
