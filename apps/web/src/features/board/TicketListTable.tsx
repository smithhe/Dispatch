import {
  formatAgentInitials,
  formatOutcomeLabel,
  formatStageLabel,
  outcomePillClass,
  resolveProductName,
  stagePillClass,
} from "../../lib/format";
import {
  BOARD_COLUMNS,
  type OwnerTicketSummary,
  type TicketStage,
} from "../../types";

export function TicketListTable({
  tickets,
  onOpenTicket,
  onRequestStageChange,
  onRequestStop,
}: {
  tickets: OwnerTicketSummary[];
  onOpenTicket: (ticketId: string) => void;
  onRequestStageChange: (
    ticket: OwnerTicketSummary,
    targetStage: TicketStage,
  ) => void;
  onRequestStop: (ticket: OwnerTicketSummary) => void;
}) {
  return (
    <table className="list-table">
      <thead>
        <tr>
          <th>Ticket</th>
          <th>Stage</th>
          <th>Product / Project</th>
          <th>Assignee</th>
          <th>Status</th>
          <th>Actions</th>
        </tr>
      </thead>
      <tbody>
        {tickets.length === 0 ? (
          <tr>
            <td colSpan={6} className="search-empty">
              No tickets match the current filters.
            </td>
          </tr>
        ) : (
          tickets.map((ticket) => (
            <tr
              key={ticket.id}
              className="list-row-clickable"
              onClick={(e) => {
                const target = e.target as HTMLElement;
                if (
                  target.closest(
                    "button, select, input, a, textarea, option",
                  )
                ) {
                  return;
                }
                onOpenTicket(ticket.id);
              }}
            >
              <td>
                <div className="list-ticket-title-row">
                  <span className="ticket-key">
                    {ticket.linear_issue_id ?? ticket.id}
                  </span>
                  <button
                    type="button"
                    className="ticket-title-btn"
                    onClick={() => onOpenTicket(ticket.id)}
                  >
                    {ticket.title}
                  </button>
                </div>
                {ticket.blocker ? (
                  <div className="list-blocker-note">
                    Blocked: {ticket.blocker.reason} · Owner:{" "}
                    {ticket.blocker.owner} · Next:{" "}
                    {ticket.blocker.next_action}
                  </div>
                ) : null}
              </td>
              <td>
                <span className={stagePillClass(ticket.stage)}>
                  {formatStageLabel(ticket.stage)}
                </span>
              </td>
              <td>
                <div className="list-project-name">
                  {resolveProductName(
                    ticket.product_id,
                    ticket.product_name,
                  )}
                </div>
                <div className="list-goal-sub">
                  {ticket.project_title ?? ticket.project_id}
                </div>
              </td>
              <td>
                {ticket.assigned_agent_name ? (
                  <span className="ticket-assignee">
                    <span
                      className="ticket-agent-monogram"
                      aria-hidden="true"
                    >
                      {formatAgentInitials(ticket.assigned_agent_name)}
                    </span>
                    <span className="ticket-agent-name">
                      {ticket.assigned_agent_name}
                    </span>
                  </span>
                ) : (
                  <span className="ticket-unassigned">Unassigned</span>
                )}
              </td>
              <td>
                <div className="pill-group">
                  {ticket.stopped ? (
                    <span className="pill pill-stopped">Stopped</span>
                  ) : null}
                  {ticket.active_execution_outcome ? (
                    <span
                      className={outcomePillClass(
                        ticket.active_execution_outcome,
                      )}
                    >
                      {formatOutcomeLabel(ticket.active_execution_outcome)}
                    </span>
                  ) : null}
                </div>
              </td>
              <td>
                <div className="topbar-actions">
                  <select
                    aria-label={`Move stage for ${ticket.title}`}
                    className="field-select stage-select-compact"
                    value={ticket.stage}
                    disabled={ticket.stage === "done"}
                    onChange={(e) =>
                      onRequestStageChange(
                        ticket,
                        e.target.value as TicketStage,
                      )
                    }
                  >
                    {BOARD_COLUMNS.map((opt) => (
                      <option key={opt.id} value={opt.id}>
                        {opt.label}
                      </option>
                    ))}
                  </select>
                  <button
                    type="button"
                    className="btn btn-sm"
                    onClick={() => onOpenTicket(ticket.id)}
                  >
                    Inspect
                  </button>
                  {!ticket.stopped ? (
                    <button
                      type="button"
                      className="btn btn-sm btn-danger"
                      onClick={() => onRequestStop(ticket)}
                    >
                      Halt
                    </button>
                  ) : null}
                </div>
              </td>
            </tr>
          ))
        )}
      </tbody>
    </table>
  );
}
