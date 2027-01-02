import type { ReactNode } from "react";
import { SafeMarkdown } from "../../components/SafeMarkdown";
import { formatAgentRoleLabel } from "../../lib/formatRole";
import type { CommsParticipantItem } from "../../types";
import { ToolName } from "./FailedToolList";
import type { LiveCommsTurnOverlay } from "./liveTurnOverlay";
import type { CommsApprovalCardState } from "./roomApprovals";
import { TURN_NOTICES } from "./turnStatus";
import type { SpeakerClass } from "./useSpeakerClass";

export function CommsLiveTurnCard({
  turn,
  participantsById,
  approvalCards,
  speakerClass,
  renderApprovalCard,
}: {
  turn: LiveCommsTurnOverlay;
  participantsById: ReadonlyMap<string, CommsParticipantItem>;
  approvalCards: CommsApprovalCardState[];
  speakerClass: SpeakerClass;
  renderApprovalCard: (card: CommsApprovalCardState) => ReactNode;
}) {
  const participant = participantsById.get(turn.targetAgentId);
  const displayName =
    participant?.agent_name ?? turn.targetAgentName;
  const { endedAs } = turn;
  const turnApprovals = endedAs
    ? []
    : approvalCards.filter(
        (card) => card.turnId === turn.turnId,
      );
  const toolCalls = endedAs
    ? turn.toolCalls.filter((t) => t.status !== "running")
    : turn.toolCalls;
  const isAwaitingApproval = turnApprovals.some(
    (card) => card.status === "pending",
  );
  return (
    <article
      className={`comms-msg-card is-agent${endedAs ? "" : " is-streaming"}${speakerClass(turn.targetAgentId)}`}
      aria-label={`${endedAs ? "Ended" : "Live"} response from ${displayName}`}
    >
      <div className="comms-msg-head">
        <div className="comms-msg-sender">
          {isAwaitingApproval || endedAs ? null : (
            <span
              className="chat-hub-row-spinner"
              aria-hidden="true"
            >
              <svg
                width="13"
                height="13"
                viewBox="0 0 16 16"
                fill="none"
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
          )}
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
          {endedAs ? (
            <span
              className={
                endedAs === "completed"
                  ? "pill"
                  : TURN_NOTICES[endedAs].pillClass
              }
            >
              {endedAs === "completed"
                ? "Completed"
                : TURN_NOTICES[endedAs].label}
            </span>
          ) : isAwaitingApproval ? (
            <span className="pill pill-blocked">
              Awaiting Approval
            </span>
          ) : (
            <span className="pill pill-running">
              Responding…
            </span>
          )}
        </div>
      </div>

      {toolCalls.length > 0 ? (
        <div
          className="comms-tool-cards"
          aria-label="Live tool activity"
        >
          {toolCalls.map((tool) => (
            <div
              key={tool.callId}
              className={`comms-tool-card is-${tool.status}`}
            >
              <ToolName toolName={tool.toolName} />
              <span className="comms-tool-state">
                {tool.status === "running"
                  ? "Running"
                  : tool.status === "succeeded"
                    ? "Done"
                    : "Failed"}
              </span>
              {tool.summary ? (
                <span className="comms-tool-summary">
                  {tool.summary}
                </span>
              ) : null}
            </div>
          ))}
        </div>
      ) : null}

      <div className="comms-msg-body">
        {turn.streamingText ? (
          <SafeMarkdown
            content={turn.streamingText}
            isStreaming={!endedAs}
          />
        ) : (
          <p className="comms-streaming-placeholder">
            {isAwaitingApproval
              ? "Paused until you decide."
              : "Thinking…"}
          </p>
        )}
      </div>

      {turnApprovals.map(renderApprovalCard)}
    </article>
  );
}
