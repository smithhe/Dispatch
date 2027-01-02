import { CopyErrorButton } from "../../components/CopyErrorButton";
import { SafeMarkdown } from "../../components/SafeMarkdown";
import { formatAgentInitials, formatRelativeTime } from "../../lib/format";
import { formatAgentRoleLabel } from "../../lib/formatRole";
import { formatModelDisplayLabel } from "../../lib/modelOptions";
import type {
  CommsMessageItem,
  CommsParticipantItem,
  OwnerAgentDetail,
} from "../../types";
import { ToolName } from "./FailedToolList";
import { parsePersistedTools, toFailedToolDetails } from "./toolFailures";
import type { SpeakerClass } from "./useSpeakerClass";

export function CommsMessageCard({
  msg,
  participantsById,
  agentsById,
  turnIdByMessageId,
  speakerClass,
}: {
  msg: CommsMessageItem;
  participantsById: ReadonlyMap<string, CommsParticipantItem>;
  agentsById: ReadonlyMap<string, OwnerAgentDetail>;
  turnIdByMessageId: ReadonlyMap<string, string>;
  speakerClass: SpeakerClass;
}) {
  const isOwner = msg.sender_kind === "owner";
  const isSystem = msg.sender_kind === "system";
  const senderParticipant = msg.sender_agent_id
    ? participantsById.get(msg.sender_agent_id)
    : undefined;
  const senderName = isOwner
    ? "You"
    : isSystem
      ? "System"
      : (msg.sender_name ??
        senderParticipant?.agent_name ??
        "Agent");
  const mentionedIds = msg.mentioned_agent_ids ?? [];
  const persistedTools = parsePersistedTools(
    msg.tool_summary_json,
  );

  return (
    <article
      className={`comms-msg-card ${
        isOwner
          ? "is-owner"
          : isSystem
            ? "is-system"
            : `is-agent${speakerClass(msg.sender_agent_id)}`
      }`}
      aria-label={`${senderName} message`}
    >
      <div className="comms-msg-head">
        <div className="comms-msg-sender">
          {!isSystem ? (
            <span
              className={`comms-msg-avatar${
                isOwner ? " is-owner" : ""
              }`}
              aria-hidden="true"
            >
              {isOwner
                ? "YOU"
                : formatAgentInitials(senderName)}
            </span>
          ) : null}
          <strong className="comms-msg-name">
            {senderName}
          </strong>
          {isOwner ? (
            <span className="comms-owner-pill">Owner</span>
          ) : null}
          {senderParticipant ? (
            <>
              <span className="comms-role-badge">
                {formatAgentRoleLabel(
                  senderParticipant.agent_role,
                )}
              </span>
              <span className="comms-team-badge">
                {senderParticipant.team_name}
              </span>
            </>
          ) : null}
          {msg.model ? (
            <span className="ticket-id comms-model-badge">
              {formatModelDisplayLabel(msg.model)}
            </span>
          ) : null}
        </div>
        <span className="comms-msg-time">
          {formatRelativeTime(msg.created_at)}
        </span>
      </div>

      {mentionedIds.length > 0 ? (
        <div
          className="comms-mention-row"
          aria-label="Mentioned agents"
        >
          {mentionedIds.map((agentId) => {
            const target =
              participantsById.get(agentId) ??
              agentsById.get(agentId);
            const label = target
              ? "agent_name" in target
                ? target.agent_name
                : target.name
              : agentId;
            return (
              <span
                key={agentId}
                className="comms-mention-pill"
              >
                @{label}
              </span>
            );
          })}
        </div>
      ) : null}

      {persistedTools.length > 0 ? (
        <div
          className="comms-tool-cards"
          aria-label="Message tool activity"
        >
          {persistedTools.map((tool, idx) => (
            <div
              key={`${tool.toolName}-${idx}`}
              className={`comms-tool-card ${
                tool.succeeded ? "is-succeeded" : "is-failed"
              }`}
            >
              <ToolName toolName={tool.toolName} />
              {tool.succeeded ? null : (
                <span className="comms-tool-state">Failed</span>
              )}
              {tool.summary ? (
                <span className="comms-tool-summary">
                  {tool.summary}
                </span>
              ) : null}
            </div>
          ))}
          {persistedTools.some((t) => !t.succeeded) ? (
            <CopyErrorButton
              details={{
                title: "Tool call failed",
                failedTools: toFailedToolDetails(
                  persistedTools.filter((t) => !t.succeeded),
                ),
                agentName: senderName,
                roomId: msg.room_id,
                turnId: turnIdByMessageId.get(msg.id),
                timestamp: msg.created_at,
              }}
            />
          ) : null}
        </div>
      ) : null}

      <div className="comms-msg-body">
        <SafeMarkdown content={msg.content} />
      </div>
    </article>
  );
}
