import { formatAgentInitials } from "../../lib/format";
import { formatAgentRoleLabel } from "../../lib/formatRole";
import type { CommsParticipantItem } from "../../types";
import { formatInviteProvenance } from "./roomPresentation";
import type { SpeakerClass } from "./useSpeakerClass";

export function CommsParticipantStrip({
  participants,
  speakerClass,
}: {
  participants: CommsParticipantItem[];
  speakerClass: SpeakerClass;
}) {
  return (
    <div
      className="comms-participant-strip"
      role="region"
      aria-label="Room participants"
      tabIndex={0}
    >
      {participants.map((p) => {
        const provenance = formatInviteProvenance(p);
        return (
          <div
            key={p.agent_id}
            className={`comms-participant-chip${speakerClass(p.agent_id)}`}
            title={`${p.agent_name} (${formatAgentRoleLabel(p.agent_role)}, ${p.team_name}) · ${provenance}`}
          >
            <span
              className="comms-participant-avatar"
              aria-hidden="true"
            >
              {formatAgentInitials(p.agent_name)}
            </span>
            <div className="comms-participant-meta">
              <div className="comms-participant-line1">
                <span className="comms-participant-name">
                  {p.agent_name}
                </span>
                <span className="comms-role-badge">
                  {formatAgentRoleLabel(p.agent_role)}
                </span>
              </div>
              <div className="comms-participant-line2">
                <span>
                  {p.team_name}
                  {p.is_team_lead ? " lead" : ""}
                </span>
                <span>
                  {provenance}
                </span>
              </div>
            </div>
          </div>
        );
      })}
    </div>
  );
}
