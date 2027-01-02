import { useState } from "react";
import { ActionIcon } from "../../../components/ActionIcon";
import { CopyErrorButton } from "../../../components/CopyErrorButton";
import { ErrorBanner } from "../../../components/ErrorBanner";
import { SafeMarkdown } from "../../../components/SafeMarkdown";
import type {
  ChatApprovalCardState,
  ChatToolCallCardState,
  CommsRoomClosedCardState,
} from "../../../lib/chatRuntime";
import type { ReportedError } from "../../../lib/errorFormatting";
import { formatActionName, formatRelativeTime } from "../../../lib/format";
import {
  failedToolDetails,
  formatTurnStatusLabel,
  turnStatusPillClass,
  type TerminalBubble,
} from "./chatPanelModel";

export function InlineApprovalCard({
  card,
  resolving,
  error,
  sessionId,
  onApprove,
  onReject,
  onDismissError,
}: {
  card: ChatApprovalCardState;
  resolving: boolean;
  error?: ReportedError;
  sessionId?: string;
  onApprove: (cardId: string) => void;
  onReject: (cardId: string, note: string) => void;
  onDismissError: (cardId: string) => void;
}) {
  const [rejectNote, setRejectNote] = useState("");
  const canAct = card.status === "pending" && Boolean(card.decisionCardId);

  return (
    <div
      className={`chat-approval-card is-${card.status}`}
      role="region"
      aria-label={`Approval request: ${formatActionName(card.action)}`}
    >
      <div className="chat-approval-head">
        <span
          className={`pill ${
            card.status === "pending"
              ? "pill-blocked"
              : card.status === "approved"
                ? "pill-done"
                : "pill-stopped"
          }`}
        >
          {card.status === "pending"
            ? "Approval Required"
            : card.status === "approved"
              ? "Approved"
              : "Rejected"}
        </span>
        <strong className="chat-approval-action">
          {formatActionName(card.action)}
        </strong>
        {card.repository ? (
          <code className="mono-ref">{card.repository}</code>
        ) : null}
      </div>

      <p className="chat-approval-summary">{card.summary}</p>

      {card.status !== "pending" &&
      card.reason &&
      card.reason.trim() !== card.summary.trim() ? (
        <p className="chat-approval-reason">Reason: {card.reason}</p>
      ) : null}

      {error ? (
        <ErrorBanner
          details={{
            title: `Resolving approval for ${formatActionName(card.action)} failed`,
            message: error.message,
            sessionId,
            turnId: card.turnId,
            timestamp: error.at,
          }}
          onDismiss={() => onDismissError(card.key)}
        />
      ) : null}

      {canAct ? (
        <div className="chat-approval-controls">
          <input
            type="text"
            className="field-input inbox-field-control chat-approval-note"
            aria-label={`Approval note for ${formatActionName(card.action)}`}
            placeholder="Optional note (used if rejecting)"
            value={rejectNote}
            disabled={resolving}
            onChange={(e) => setRejectNote(e.target.value)}
          />
          <div className="chat-approval-buttons">
            <button
              type="button"
              className="inbox-btn inbox-btn-primary roster-btn-sm"
              disabled={resolving}
              onClick={() => onApprove(card.decisionCardId!)}
            >
              {resolving ? "Resolving..." : "Approve"}
            </button>
            <button
              type="button"
              className="inbox-btn inbox-btn-warning roster-btn-sm"
              disabled={resolving}
              onClick={() =>
                onReject(
                  card.decisionCardId!,
                  rejectNote.trim() || "Rejected from chat",
                )
              }
            >
              Reject
            </button>
          </div>
        </div>
      ) : null}
    </div>
  );
}

/** How a room this thread opened turned out. */
export function RoomOutcomeCard({
  room,
  onOpenCommsRoom,
}: {
  room: CommsRoomClosedCardState;
  onOpenCommsRoom?: (roomId: string) => void;
}) {
  return (
    <section
      className="room-outcome-card"
      aria-label={`Room closed: ${room.title}`}
    >
      <div className="room-outcome-head">
        <ActionIcon name="room" />
        <strong className="room-outcome-title">{room.title}</strong>
        <span className="room-outcome-meta">
          {room.closedByAgentName
            ? `closed by ${room.closedByAgentName}`
            : "closed"}{" "}
          {formatRelativeTime(room.createdAt)}
        </span>
        {onOpenCommsRoom ? (
          <button
            type="button"
            className="room-outcome-jump"
            onClick={() => onOpenCommsRoom(room.roomId)}
          >
            View room
          </button>
        ) : (
          <a
            className="room-outcome-jump"
            href={`/comms?room=${encodeURIComponent(room.roomId)}`}
          >
            View room
          </a>
        )}
      </div>
      {room.summary ? (
        <SafeMarkdown className="room-outcome-summary" content={room.summary} />
      ) : null}
    </section>
  );
}

export function ChatCheckpointBar({
  turnId,
  seqLabel,
  checkpointRef,
  isDiffOpen,
  rollbackDisabled,
  onToggleDiff,
  onRequestRollback,
}: {
  turnId: string;
  seqLabel: number | string;
  checkpointRef: string;
  isDiffOpen: boolean;
  rollbackDisabled: boolean;
  onToggleDiff: (turnId: string) => void;
  onRequestRollback: (turnId: string) => void;
}) {
  return (
    <div
      className="chat-checkpoint-bar"
      aria-label={`Checkpoint for turn ${seqLabel}`}
    >
      <div className="chat-checkpoint-meta">
        <span className="pill pill-done">Checkpoint · Turn #{seqLabel}</span>
        <code className="mono-ref">{checkpointRef}</code>
      </div>
      <div className="chat-checkpoint-actions">
        <button
          type="button"
          className="btn btn-sm btn-ghost"
          onClick={() => onToggleDiff(turnId)}
        >
          {isDiffOpen ? "Hide Diff" : "View Diff"}
        </button>
        <button
          type="button"
          className="btn btn-sm btn-ghost"
          disabled={rollbackDisabled}
          onClick={() => onRequestRollback(turnId)}
        >
          Rollback
        </button>
      </div>
    </div>
  );
}

export function ChatTerminalBubble({
  item,
  agentName,
  sessionId,
  turnTools,
}: {
  item: TerminalBubble;
  agentName?: string;
  sessionId?: string;
  turnTools?: readonly ChatToolCallCardState[];
}) {
  const isInterrupted = item.status === "interrupted";
  const statusLabel = formatTurnStatusLabel(item.status);

  return (
    <article
      aria-label={`${agentName ?? "Agent"} message`}
      className={`agent-chat-bubble is-agent${
        item.status === "failed"
          ? " is-error"
          : item.status === "completed"
            ? ""
            : ` is-${item.status}`
      }`}
    >
      <div className="agent-chat-bubble-head">
        <strong>{agentName}</strong>
        {item.status !== "completed" ? (
          <>
            <span className={turnStatusPillClass(item.status)}>
              {statusLabel}
            </span>
            <CopyErrorButton
              details={{
                title: `Turn ${statusLabel}`,
                message: item.error,
                failedTools: failedToolDetails(turnTools),
                agentName,
                sessionId,
                turnId: item.turnId,
                timestamp: item.endedAt,
              }}
            />
          </>
        ) : null}
        {item.endedAt ? (
          <span className="agent-chat-bubble-time">
            {formatRelativeTime(item.endedAt)}
          </span>
        ) : null}
      </div>
      {item.text ? (
        <div className="agent-chat-bubble-body">
          <SafeMarkdown content={item.text} />
        </div>
      ) : null}
      {item.error && !isInterrupted ? (
        <div className="form-error" role="alert">
          {item.error}
        </div>
      ) : item.error || !item.text ? (
        <p className="chat-turn-ended-note">
          {item.error ??
            (isInterrupted
              ? "The turn was interrupted before a reply was written."
              : "The turn ended without a reply.")}
        </p>
      ) : null}
    </article>
  );
}
