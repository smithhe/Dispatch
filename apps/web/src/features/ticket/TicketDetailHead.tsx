import {
  formatStageLabel,
  resolveProductName,
  stagePillClass,
} from "../../lib/format";
import type { OwnerTicketDetailResponse, OwnerTicketSummary } from "../../types";
import { TicketHaltControl } from "./TicketHaltControl";

export function TicketDetailHead({
  ticket,
  detail,
  displayKey,
  trackerIssueUrl,
  focusMode,
  resumePending,
  onRequestStop,
  onResumeTicket,
  onToggleFocusMode,
  onRequestClose,
}: {
  ticket: OwnerTicketSummary | undefined;
  detail: OwnerTicketDetailResponse | undefined;
  displayKey: string;
  trackerIssueUrl: string | null;
  focusMode: boolean;
  resumePending: boolean;
  onRequestStop: (ticket: OwnerTicketSummary) => void;
  onResumeTicket?: (ticket: OwnerTicketSummary) => void;
  onToggleFocusMode: () => void;
  onRequestClose: () => void;
}) {
  return (
    <div className="detail-head">
      <div className="detail-breadcrumb">
        {ticket ? (
          <>
            <span className="detail-project-crumb">
              {resolveProductName(ticket.product_id, ticket.product_name)}
            </span>
            <span className="detail-crumb-sep" aria-hidden="true">
              /
            </span>
          </>
        ) : null}
        {trackerIssueUrl ? (
          <a
            href={trackerIssueUrl}
            target="_blank"
            rel="noopener noreferrer"
            className="detail-key-crumb detail-ref-link"
            title={`Open ${displayKey} in Linear`}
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
          <span className="detail-key-crumb">{displayKey}</span>
        )}
        {ticket ? (
          <span className={stagePillClass(ticket.stage)}>
            {formatStageLabel(ticket.stage)}
          </span>
        ) : null}
        {ticket?.stopped ? (
          <span className="pill pill-stopped">Stopped</span>
        ) : null}
      </div>

      <div className="detail-head-actions">
        {ticket ? (
          <TicketHaltControl
            ticket={ticket}
            detail={detail}
            resumePending={resumePending}
            onRequestStop={onRequestStop}
            onResumeTicket={onResumeTicket}
          />
        ) : null}
        <button
          type="button"
          className="btn btn-sm btn-ghost detail-icon-btn"
          title={focusMode ? "Compact view" : "Expand view"}
          aria-label={focusMode ? "Compact view" : "Expand view"}
          onClick={onToggleFocusMode}
        >
          {focusMode ? (
            <svg width="14" height="14" viewBox="0 0 16 16" fill="none" aria-hidden="true">
              <path
                d="M6.25 2.75v3.5h-3.5M9.75 13.25v-3.5h3.5M9.75 2.75v3.5h3.5M6.25 13.25v-3.5h-3.5"
                stroke="currentColor"
                strokeWidth="1.4"
                strokeLinecap="round"
                strokeLinejoin="round"
              />
            </svg>
          ) : (
            <svg width="14" height="14" viewBox="0 0 16 16" fill="none" aria-hidden="true">
              <path
                d="M10 2.75h3.25V6M6 13.25H2.75V10M13.25 10v3.25H10M2.75 6V2.75H6"
                stroke="currentColor"
                strokeWidth="1.4"
                strokeLinecap="round"
                strokeLinejoin="round"
              />
            </svg>
          )}
        </button>
        <button
          type="button"
          className="btn btn-sm btn-ghost detail-icon-btn"
          aria-label="Close"
          title="Close (Esc)"
          onClick={onRequestClose}
        >
          <svg width="14" height="14" viewBox="0 0 16 16" fill="none" aria-hidden="true">
            <path
              d="M4 4l8 8M12 4l-8 8"
              stroke="currentColor"
              strokeWidth="1.5"
              strokeLinecap="round"
            />
          </svg>
        </button>
      </div>
    </div>
  );
}
