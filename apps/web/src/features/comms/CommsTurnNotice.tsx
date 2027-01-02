import { CopyErrorButton } from "../../components/CopyErrorButton";
import { formatAgentInitials, formatRelativeTime } from "../../lib/format";
import { formatAgentRoleLabel } from "../../lib/formatRole";
import type { CommsParticipantItem, CommsTurnItem } from "../../types";
import { parseTimestamp } from "./commsPayload";
import { FailedToolList } from "./FailedToolList";
import { toFailedToolDetails, type FailedToolCall } from "./toolFailures";
import { TURN_NOTICES, type NoticeTurnStatus } from "./turnStatus";
import type { SpeakerClass } from "./useSpeakerClass";

/** Persisted failed / interrupted / cancelled turn */
export function CommsTurnNotice({
  turn,
  participantsById,
  failedToolsByTurnId,
  speakerClass,
}: {
  turn: CommsTurnItem;
  participantsById: ReadonlyMap<string, CommsParticipantItem>;
  failedToolsByTurnId: ReadonlyMap<string, FailedToolCall[]>;
  speakerClass: SpeakerClass;
}) {
  const participant = participantsById.get(
    turn.target_agent_id,
  );
  const displayName =
    participant?.agent_name ?? turn.target_agent_name;
  const status = turn.status as NoticeTurnStatus;
  const notice = TURN_NOTICES[status];
  const failedTools =
    failedToolsByTurnId.get(turn.id) ?? [];
  const endedAt =
    turn.completed_at &&
    parseTimestamp(turn.completed_at) !== null
      ? turn.completed_at
      : turn.created_at;
  return (
    <article
      id={`turn-${turn.id}`}
      className={`comms-msg-card is-turn-notice is-turn-${status}${speakerClass(turn.target_agent_id)}`}
      aria-label={`${notice.label} turn for ${displayName}`}
    >
      <div className="comms-msg-head">
        <div className="comms-msg-sender">
          <span
            className="comms-msg-avatar"
            aria-hidden="true"
          >
            {formatAgentInitials(displayName)}
          </span>
          <strong className="comms-msg-name">
            {displayName}
          </strong>
          {participant ? (
            <>
              <span className="comms-role-badge">
                {formatAgentRoleLabel(participant.agent_role)}
              </span>
              <span className="comms-team-badge">
                {participant.team_name}
              </span>
            </>
          ) : null}
          <span className={notice.pillClass}>
            Turn {notice.label}
          </span>
        </div>
        <span className="comms-msg-time">
          {formatRelativeTime(endedAt)}
        </span>
      </div>
      <p className="comms-turn-error-text">
        {turn.error_message || notice.fallbackText}
      </p>
      {failedTools.length > 0 ? (
        <FailedToolList tools={failedTools} />
      ) : null}
      {status !== "cancelled" || failedTools.length > 0 ? (
        <CopyErrorButton
          details={{
            title: `Turn ${notice.label}`,
            message:
              turn.error_message || notice.fallbackText,
            failedTools: toFailedToolDetails(failedTools),
            agentName: displayName,
            roomId: turn.room_id,
            turnId: turn.id,
            timestamp: endedAt,
          }}
        />
      ) : null}
    </article>
  );
}
