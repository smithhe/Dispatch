import { useMemo } from "react";
import { assignSpeakerSlots } from "../../lib/commsSpeakers";
import type { CommsRoomDetailResponse } from "../../types";
import type { LiveCommsTurnOverlay } from "./liveTurnOverlay";

export type SpeakerClass = (agentId: string | null | undefined) => string;

/** Gives every speaker in the open room a color class of their own. */
export function useSpeakerClass(
  detail: CommsRoomDetailResponse | null,
  activeLiveTurns: LiveCommsTurnOverlay[],
): SpeakerClass {
  // Roster first, then anyone who spoke but is no longer (or not yet) in it.
  const speakerSlots = useMemo(
    () =>
      assignSpeakerSlots([
        ...(detail?.participants ?? []).map((p) => p.agent_id),
        ...(detail?.messages ?? []).map((m) => m.sender_agent_id),
        ...(detail?.turns ?? []).map((t) => t.target_agent_id),
        ...activeLiveTurns.map((t) => t.targetAgentId),
      ]),
    [detail, activeLiveTurns],
  );
  function speakerClass(agentId: string | null | undefined): string {
    const slot = agentId ? speakerSlots.get(agentId) : undefined;
    return slot ? ` comms-speaker-${slot}` : "";
  }

  return speakerClass;
}
