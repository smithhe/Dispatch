import type { DragEvent } from "react";
import {
  formatAgentInitials,
  formatOutcomeLabel,
  formatRuntimeLabel,
  formatStageLabel,
  outcomePillClass,
  resolveProductName,
} from "../../lib/format";
import {
  BOARD_COLUMNS,
  type OwnerTicketSummary,
  type TicketStage,
} from "../../types";

export function KanbanTicketCard({
  ticket,
  isSelected,
  isDragging,
  onDragStart,
  onDragEnd,
  onOpenTicket,
  onRequestStageChange,
  onUnblock,
}: {
  ticket: OwnerTicketSummary;
  isSelected: boolean;
  isDragging: boolean;
  onDragStart: (event: DragEvent<HTMLElement>) => void;
  onDragEnd: () => void;
  onOpenTicket: (ticketId: string) => void;
  onRequestStageChange: (
    ticket: OwnerTicketSummary,
    targetStage: TicketStage,
  ) => void;
  onUnblock: (ticketId: string, priorStage: TicketStage) => void;
}) {
  const displayKey = ticket.linear_issue_id ?? ticket.id;

  return (
    <article
      aria-label={`Ticket ${ticket.title}`}
      draggable={ticket.stage !== "done"}
      onDragStart={onDragStart}
      onDragEnd={onDragEnd}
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
      className={`ticket-card${ticket.stage === "blocked" ? " blocked-card" : ""}${isSelected ? " selected" : ""}${isDragging ? " is-dragging" : ""}`}
    >
      <div className="ticket-card-top">
        <div className="ticket-key-group">
          <span className="ticket-key">{displayKey}</span>
          {ticket.kind === "non_code" ? (
            <span className="ticket-kind-tag">
              Non-Code
            </span>
          ) : null}
        </div>
        <div className="pill-group">
          {ticket.stopped ? (
            <span className="pill pill-stopped">
              Stopped
            </span>
          ) : null}
          {ticket.active_execution_outcome ? (
            <span
              className={outcomePillClass(
                ticket.active_execution_outcome,
              )}
            >
              {formatOutcomeLabel(
                ticket.active_execution_outcome,
              )}
            </span>
          ) : null}
        </div>
      </div>

      <button
        type="button"
        className="ticket-title-btn"
        onClick={() => onOpenTicket(ticket.id)}
      >
        {ticket.title}
      </button>

      {ticket.product_id ||
      ticket.project_title ||
      ticket.pending_question_count > 0 ||
      ticket.child_ticket_count > 0 ? (
        <div className="ticket-meta-line">
          <span
            className="ticket-goal-label"
            title={
              ticket.project_title
                ? `${resolveProductName(ticket.product_id, ticket.product_name)} · ${ticket.project_title}`
                : resolveProductName(
                    ticket.product_id,
                    ticket.product_name,
                  )
            }
          >
            {ticket.project_title
              ? `${resolveProductName(ticket.product_id, ticket.product_name)} · ${ticket.project_title}`
              : resolveProductName(
                  ticket.product_id,
                  ticket.product_name,
                )}
          </span>
          {ticket.pending_question_count > 0 ? (
            <span className="ticket-signal-chip tone-info">
              {ticket.pending_question_count}Q
            </span>
          ) : null}
          {ticket.child_ticket_count > 0 ? (
            <span className="ticket-signal-chip">
              {ticket.child_ticket_count} sub
            </span>
          ) : null}
        </div>
      ) : null}

      {/* Prominent Blocker Metadata on Blocked Cards */}
      {ticket.blocker ? (
        <div className="blocker-box">
          <div className="blocker-row">
            <span className="blocker-key">Reason</span>
            <span className="blocker-val">
              {ticket.blocker.reason}
            </span>
          </div>
          <div className="blocker-row">
            <span className="blocker-key">Owner</span>
            <span className="blocker-val">
              {ticket.blocker.owner}
            </span>
          </div>
          <div className="blocker-row">
            <span className="blocker-key">Next</span>
            <span className="blocker-val">
              {ticket.blocker.next_action}
            </span>
          </div>
          <div className="blocker-foot">
            <span className="blocker-prior">
              Prior:{" "}
              {formatStageLabel(ticket.blocker.prior_stage)}
            </span>
            <button
              type="button"
              className="btn btn-sm btn-warning"
              onClick={() =>
                onUnblock(ticket.id, ticket.blocker!.prior_stage)
              }
            >
              Unblock
            </button>
          </div>
        </div>
      ) : null}

      <div className="ticket-card-footer">
        <span
          className="ticket-assignee"
          title={
            ticket.assigned_agent_name
              ? `${ticket.assigned_agent_name}${ticket.assigned_agent_runtime ? ` · ${formatRuntimeLabel(ticket.assigned_agent_runtime)}` : ""}`
              : "Unassigned"
          }
        >
          {ticket.assigned_agent_name ? (
            <>
              <span
                className="ticket-agent-monogram"
                aria-hidden="true"
              >
                {formatAgentInitials(
                  ticket.assigned_agent_name,
                )}
              </span>
              <span className="ticket-agent-name">
                {ticket.assigned_agent_name}
              </span>
            </>
          ) : (
            <span className="ticket-unassigned">
              Unassigned
            </span>
          )}
        </span>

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
      </div>
    </article>
  );
}
