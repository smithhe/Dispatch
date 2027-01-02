import {
  formatAgentInitials,
  formatRelativeTime,
  formatRuntimeLabel,
  resolveProductName,
} from "../../lib/format";
import {
  BOARD_COLUMNS,
  type OwnerAgentSummary,
  type OwnerTicketSummary,
  type TicketStage,
} from "../../types";
import type { TicketDraftState } from "./useTicketDraft";

export function TicketPropertiesSidebar({
  ticket,
  agents,
  displayKey,
  trackerIssueUrl,
  draft: { agentDraft, editDraft },
  onRequestStageChange,
}: {
  ticket: OwnerTicketSummary;
  agents: OwnerAgentSummary[];
  displayKey: string;
  trackerIssueUrl: string | null;
  draft: TicketDraftState;
  onRequestStageChange: (
    ticket: OwnerTicketSummary,
    targetStage: TicketStage,
  ) => void;
}) {
  const selectedAgentObj = agents.find((a) => a.id === agentDraft);

  return (
    <aside className="detail-props" aria-label="Ticket properties">
      <div className="detail-prop-group">
        <label
          htmlFor="detail-stage-select"
          className="detail-prop-label"
        >
          Stage
        </label>
        <div className="detail-stage-control">
          <span
            className={`kanban-stage-dot stage-dot-${ticket.stage}`}
            aria-hidden="true"
          />
          <select
            id="detail-stage-select"
            className="field-select detail-prop-select"
            value={ticket.stage}
            disabled={ticket.stage === "done"}
            onChange={(e) =>
              onRequestStageChange(
                ticket,
                e.target.value as TicketStage,
              )
            }
          >
            {BOARD_COLUMNS.map((col) => (
              <option key={col.id} value={col.id}>
                {col.label}
              </option>
            ))}
          </select>
        </div>
      </div>

      <div className="detail-prop-group">
        <label htmlFor="detail-assignee" className="detail-prop-label">
          Assigned Agent
        </label>
        <div className="detail-stage-control">
          {selectedAgentObj ? (
            <span
              className="ticket-agent-monogram"
              aria-hidden="true"
            >
              {formatAgentInitials(selectedAgentObj.name)}
            </span>
          ) : null}
          <select
            id="detail-assignee"
            className="field-select detail-prop-select"
            value={agentDraft}
            onChange={(e) =>
              editDraft({ assignedAgentId: e.target.value })
            }
          >
            <option value="">Unassigned</option>
            {agents.map((a) => (
              <option key={a.id} value={a.id}>
                {a.name} ({formatRuntimeLabel(a.runtime)})
              </option>
            ))}
          </select>
        </div>
      </div>

      <div className="detail-prop-divider" />

      <div className="detail-prop-row">
        <span className="detail-prop-label">Product</span>
        <span className="detail-prop-value">
          {resolveProductName(ticket.product_id, ticket.product_name)}
        </span>
      </div>

      <div className="detail-prop-row">
        <span className="detail-prop-label">Project</span>
        <span className="detail-prop-value">
          {ticket.project_title ?? ticket.project_id}
        </span>
      </div>

      {ticket.kind === "non_code" ? (
        <div className="detail-prop-row">
          <span className="detail-prop-label">Completion</span>
          <span className="detail-prop-value">Verification only</span>
        </div>
      ) : null}

      <div className="detail-prop-row">
        <span className="detail-prop-label">Reference</span>
        {trackerIssueUrl ? (
          <a
            href={trackerIssueUrl}
            target="_blank"
            rel="noopener noreferrer"
            className="detail-prop-value mono-ref detail-ref-link"
            title={`Open ${displayKey} in Linear (${ticket.id})`}
          >
            <span>{displayKey}</span>
            <svg
              width="11"
              height="11"
              viewBox="0 0 16 16"
              fill="none"
              aria-hidden="true"
            >
              <path
                d="M6.25 3.5H3.5a1 1 0 0 0-1 1v8a1 1 0 0 0 1 1h8a1 1 0 0 0 1-1V9.75M9.25 2.5h4.25v4.25M13.5 2.5 7.5 8.5"
                stroke="currentColor"
                strokeWidth="1.45"
                strokeLinecap="round"
                strokeLinejoin="round"
              />
            </svg>
          </a>
        ) : (
          <span
            className="detail-prop-value mono-ref"
            title={ticket.id}
          >
            {displayKey}
          </span>
        )}
      </div>

      <div className="detail-prop-divider" />

      <div className="detail-prop-row">
        <span className="detail-prop-label">Created</span>
        <span className="detail-prop-value muted">
          {formatRelativeTime(ticket.created_at)}
        </span>
      </div>

      <div className="detail-prop-row">
        <span className="detail-prop-label">Updated</span>
        <span className="detail-prop-value muted">
          {formatRelativeTime(ticket.updated_at)}
        </span>
      </div>
    </aside>
  );
}
