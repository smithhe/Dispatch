import { useState } from "react";
import { Link } from "@tanstack/react-router";
import { ErrorBanner } from "../../components/ErrorBanner";
import { formatActionName, formatAgentInitials } from "../../lib/format";
import {
  APPROVAL_STATUS_LABELS,
  APPROVAL_STATUS_PILL_CLASSES,
  approvalElementId,
  type CommsApprovalCardState,
  type CommsApprovalError,
} from "./roomApprovals";

/** Shares its look and controls with the approval card in personal /chat. */
export function CommsApprovalCard({
  card,
  roomId,
  agentName,
  speakerClassName,
  resolving,
  error,
  onApprove,
  onReject,
  onRefresh,
  onDismissError,
}: {
  card: CommsApprovalCardState;
  roomId: string;
  agentName: string;
  speakerClassName: string;
  resolving: boolean;
  error?: CommsApprovalError;
  onApprove: (cardId: string) => void;
  onReject: (cardId: string, note: string) => void;
  onRefresh: (cardId: string) => void;
  onDismissError: (cardId: string) => void;
}) {
  const [rejectNote, setRejectNote] = useState("");
  const { decisionCardId } = card;
  const isPending = card.status === "pending";
  const isConflict = error?.isConflict ?? false;
  const isLocked = resolving || isConflict;
  const actionLabel = card.action ? formatActionName(card.action) : "action";

  return (
    <div
      id={approvalElementId(card)}
      className={`chat-approval-card comms-approval-card is-${card.status}${speakerClassName}`}
      role="region"
      aria-label={
        card.status === "blocked" && !decisionCardId
          ? `Blocked action for ${agentName}`
          : `Approval request from ${agentName}: ${actionLabel}`
      }
    >
      <div className="chat-approval-head">
        <span className="comms-msg-avatar" aria-hidden="true">
          {formatAgentInitials(agentName)}
        </span>
        <strong className="comms-msg-name">{agentName}</strong>
        {card.action ? (
          <span className="comms-role-badge chat-approval-action">
            {actionLabel}
          </span>
        ) : null}
        <span className={APPROVAL_STATUS_PILL_CLASSES[card.status]}>
          {APPROVAL_STATUS_LABELS[card.status]}
        </span>
        {card.repository ? (
          <code className="mono-ref">{card.repository}</code>
        ) : null}
      </div>

      <p className="chat-approval-summary">{card.summary}</p>

      {!isPending &&
      card.reason &&
      card.reason.trim() !== card.summary.trim() ? (
        <p className="chat-approval-reason">Reason: {card.reason}</p>
      ) : null}

      {isPending && error ? (
        <ErrorBanner
          details={{
            title: `Resolving approval for ${actionLabel} failed`,
            message: error.message,
            agentName,
            roomId,
            turnId: card.turnId,
            timestamp: error.at,
          }}
          // Dismissing a conflict would unlock buttons the server no longer accepts.
          onDismiss={isConflict ? undefined : () => onDismissError(card.key)}
        />
      ) : null}

      {isPending && decisionCardId ? (
        <div className="chat-approval-controls">
          <input
            type="text"
            className="field-input inbox-field-control chat-approval-note"
            aria-label={`Approval note for ${actionLabel}`}
            placeholder="Optional note (used if rejecting)"
            value={rejectNote}
            disabled={isLocked}
            onChange={(e) => setRejectNote(e.target.value)}
          />
          <div className="chat-approval-buttons">
            <button
              type="button"
              className="inbox-btn inbox-btn-primary roster-btn-sm"
              disabled={isLocked}
              onClick={() => onApprove(decisionCardId)}
            >
              {resolving && !isConflict ? "Resolving..." : "Approve"}
            </button>
            <button
              type="button"
              className="inbox-btn inbox-btn-warning roster-btn-sm"
              disabled={isLocked}
              onClick={() => onReject(decisionCardId, rejectNote.trim())}
            >
              Reject
            </button>
            {isConflict ? (
              <button
                type="button"
                className="inbox-btn roster-btn-sm"
                disabled={resolving}
                onClick={() => onRefresh(decisionCardId)}
              >
                {resolving ? "Refreshing..." : "Refresh"}
              </button>
            ) : null}
            {card.backedByInbox ? (
              <Link
                className="roster-inline-link"
                to="/inbox"
                search={{ card: decisionCardId }}
              >
                View in Inbox
              </Link>
            ) : null}
          </div>
        </div>
      ) : null}
    </div>
  );
}
