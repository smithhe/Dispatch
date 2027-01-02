import { useMemo } from "react";
import type { MentionParticipant } from "../../lib/mentions";
import type { CommsRoomDetailResponse, OwnerAgentDetail } from "../../types";

/** Who is in the open room, who can be mentioned there, and who can still be invited. */
export function useRoomParticipants({
  detail,
  activeOrgAgents,
  knownMentionAgents,
}: {
  detail: CommsRoomDetailResponse | null;
  activeOrgAgents: OwnerAgentDetail[];
  knownMentionAgents: MentionParticipant[];
}) {
  const participants = detail?.participants ?? [];
  const participantsById = useMemo(
    () => new Map(participants.map((p) => [p.agent_id, p])),
    [participants],
  );

  const activeParticipants = useMemo(
    () => (detail?.participants ?? []).filter((p) => p.status === "active"),
    [detail],
  );
  const knownRoomMentionAgents = useMemo<MentionParticipant[]>(
    () => [...(detail?.participants ?? []), ...knownMentionAgents],
    [detail, knownMentionAgents],
  );

  const invitableAgents = useMemo(() => {
    const existingIds = new Set(participants.map((p) => p.agent_id));
    return activeOrgAgents.filter((a) => !existingIds.has(a.id));
  }, [activeOrgAgents, participants]);

  return {
    participants,
    participantsById,
    activeParticipants,
    knownRoomMentionAgents,
    invitableAgents,
  };
}
