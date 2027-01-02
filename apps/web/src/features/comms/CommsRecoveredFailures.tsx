import { CopyErrorButton } from "../../components/CopyErrorButton";
import type { CommsParticipantItem } from "../../types";
import { FailedToolList, ToolName } from "./FailedToolList";
import { toFailedToolDetails, type RecoveredToolFailures } from "./toolFailures";
import type { SpeakerClass } from "./useSpeakerClass";

/** The tool calls that failed in a turn which went on to complete. */
export function CommsRecoveredFailures({
  failures: { turn, tools, failedAt },
  participantsById,
  speakerClass,
}: {
  failures: RecoveredToolFailures;
  participantsById: ReadonlyMap<string, CommsParticipantItem>;
  speakerClass: SpeakerClass;
}) {
  const agentName =
    participantsById.get(turn.target_agent_id)?.agent_name ??
    turn.target_agent_name;
  const title = `${tools.length} tool ${tools.length === 1 ? "call" : "calls"} failed before ${agentName} finished`;
  return (
    <div
      className={`comms-recovered-failures${speakerClass(turn.target_agent_id)}`}
      role="group"
      aria-label={title}
    >
      <details>
        <summary>
          <span>{title}</span>
          {tools.map((tool) => (
            <ToolName key={tool.callId} toolName={tool.toolName} />
          ))}
        </summary>
        <FailedToolList tools={tools} />
      </details>
      <CopyErrorButton
        details={{
          title: "Tool call failed",
          message: "The turn went on to complete.",
          failedTools: toFailedToolDetails(tools),
          agentName,
          roomId: turn.room_id,
          turnId: turn.id,
          timestamp: failedAt,
        }}
      />
    </div>
  );
}
