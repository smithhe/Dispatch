import { formatRelativeTime } from "../../lib/format";
import type { OwnerTicketSummary } from "../../types";
import type { TicketDraftState } from "./useTicketDraft";

export function TicketSaveBar({
  ticket,
  draft: { isDirty, saveMessage },
  isSavingActiveTicket,
}: {
  ticket: OwnerTicketSummary;
  draft: TicketDraftState;
  isSavingActiveTicket: boolean;
}) {
  return (
    <div className={`detail-footer${isDirty ? " is-dirty" : ""}`}>
      <div className="detail-footer-status">
        {saveMessage ? (
          <span className="pill pill-done">{saveMessage}</span>
        ) : isDirty ? (
          <span className="detail-dirty-indicator">
            <span className="detail-dirty-dot" aria-hidden="true" />
            Unsaved changes
          </span>
        ) : (
          <span className="dash-muted">
            Updated {formatRelativeTime(ticket.updated_at)}
          </span>
        )}
      </div>
      <div className="detail-footer-actions">
        <button
          type="submit"
          className={`btn detail-save-btn${isDirty ? " is-dirty" : ""}`}
          disabled={isSavingActiveTicket}
        >
          <svg
            width="13"
            height="13"
            viewBox="0 0 16 16"
            fill="none"
            aria-hidden="true"
          >
            <path
              d="M3.25 8.5 6.5 11.75 12.75 4.75"
              stroke="currentColor"
              strokeWidth="1.65"
              strokeLinecap="round"
              strokeLinejoin="round"
            />
          </svg>
          <span>
            {isSavingActiveTicket ? "Saving..." : "Save Changes"}
          </span>
        </button>
      </div>
    </div>
  );
}
