import { roomNeedsAttention } from "../../lib/commsRooms";
import type { CommsRoomSummary, CommsStreamEvent } from "../../types";
import { formatRoomKindLabel, isRoomTurnLimitHit } from "./roomPresentation";
import { TURN_END_EVENTS } from "./turnStatus";

function renderHighlightedText(text: string, query: string) {
  const trimmed = query.trim();
  if (!trimmed) return text;
  const escaped = trimmed.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  const regex = new RegExp(`(${escaped})`, "ig");
  const parts = text.split(regex);
  if (parts.length <= 1) return text;
  const lower = trimmed.toLowerCase();
  return parts.map((part, idx) =>
    part.toLowerCase() === lower ? (
      <mark key={idx} className="chat-hub-search-mark">
        {part}
      </mark>
    ) : (
      part
    ),
  );
}

export function CommsRoomRow({
  room,
  effectiveRoomId,
  endedTurnIds,
  terminalTurnIdsByRoom,
  liveTurnEventsByRoom,
  hasActiveSearch,
  searchQuery,
  onSelectRoom,
}: {
  room: CommsRoomSummary;
  effectiveRoomId: string | null;
  /** The ended turns of the open room. */
  endedTurnIds: ReadonlySet<string>;
  terminalTurnIdsByRoom: Record<string, string[]>;
  liveTurnEventsByRoom: Record<string, Record<string, CommsStreamEvent[]>>;
  hasActiveSearch: boolean;
  searchQuery: string;
  onSelectRoom: (roomId: string) => void;
}) {
  const isSelected = effectiveRoomId === room.id;
  const isNeedsAttention = roomNeedsAttention(room);
  const hasPendingQuestion =
    room.status !== "closed" && (room.pending_question_count ?? 0) > 0;
  const hasPendingApproval =
    room.status !== "closed" && (room.pending_approval_count ?? 0) > 0;
  const isClosed = room.status === "closed";
  // A turn that has ended can still have text trickle in, with no end among those events.
  const endedIds = isSelected
    ? endedTurnIds
    : new Set(terminalTurnIdsByRoom[room.id]);
  const hasLiveTurn =
    room.active_turn_count > 0 ||
    Object.entries(liveTurnEventsByRoom[room.id] ?? {}).some(
      ([turnId, events]) =>
        !endedIds.has(turnId) &&
        !events.some((e) => e.event_type in TURN_END_EVENTS),
    );
  const participantLabel =
    room.participants.length > 0
      ? room.participants.map((p) => p.agent_name).join(", ")
      : "No participants";

  return (
    <div
      className={`chat-hub-row${isSelected ? " is-active" : ""}${
        isNeedsAttention ? " is-attention" : ""
      }${isClosed ? " is-archived" : ""}${
        hasActiveSearch ? " is-search-match" : ""
      }`}
    >
      <div className="chat-hub-row-main">
        <button
          type="button"
          className="chat-hub-row-select"
          aria-current={isSelected ? "true" : undefined}
          onClick={() => onSelectRoom(room.id)}
        >
          <div className="chat-hub-row-line1">
            {hasLiveTurn && !isClosed ? (
              <span
                className="chat-hub-row-spinner"
                aria-label="Agent turn running"
                title="Agent turn running"
              >
                <svg
                  width="13"
                  height="13"
                  viewBox="0 0 16 16"
                  fill="none"
                  aria-hidden="true"
                >
                  <circle
                    cx="8"
                    cy="8"
                    r="5.5"
                    stroke="currentColor"
                    strokeOpacity="0.25"
                    strokeWidth="2"
                  />
                  <path
                    d="M13.5 8a5.5 5.5 0 0 0-5.5-5.5"
                    stroke="currentColor"
                    strokeWidth="2"
                    strokeLinecap="round"
                  />
                </svg>
              </span>
            ) : null}
            <span className="chat-hub-row-title">
              {renderHighlightedText(room.title, searchQuery)}
            </span>
            <span className="chat-hub-row-time">
              {room.turn_count} / {room.turn_limit}
            </span>
          </div>
          <div className="chat-hub-row-line2">
            <span className="chat-hub-row-agent">
              {renderHighlightedText(participantLabel, searchQuery)}
            </span>
            {/* One pill at most: an approval holds up a running turn, so it comes first. */}
            {hasPendingApproval ? (
              <span
                className="chat-hub-row-status is-attention"
                title={
                  hasPendingQuestion
                    ? "An approval and a question are waiting for you"
                    : undefined
                }
              >
                <span
                  className="chat-hub-row-status-dot"
                  aria-hidden="true"
                />
                Needs approval
              </span>
            ) : room.status === "needs_owner_input" || hasPendingQuestion ? (
              <span className="chat-hub-row-status is-attention">
                <span
                  className="chat-hub-row-status-dot"
                  aria-hidden="true"
                />
                Needs input
              </span>
            ) : isRoomTurnLimitHit(room) ? (
              <span className="chat-hub-row-status is-limit-hit">
                <span
                  className="chat-hub-row-status-dot"
                  aria-hidden="true"
                />
                Limit Hit
              </span>
            ) : room.status === "paused" ? (
              <span className="chat-hub-row-status is-attention">
                <span
                  className="chat-hub-row-status-dot"
                  aria-hidden="true"
                />
                Paused
              </span>
            ) : room.status === "closed" ? (
              <span className="chat-hub-row-status is-muted">Closed</span>
            ) : (
              <span className="chat-hub-row-status is-muted">
                {formatRoomKindLabel(room.kind)}
              </span>
            )}
          </div>
        </button>
      </div>
    </div>
  );
}
