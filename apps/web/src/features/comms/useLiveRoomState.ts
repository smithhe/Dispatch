import { useCallback, useRef, useState } from "react";
import type { CommsRoomSummary, CommsStreamEvent } from "../../types";

/** What the event stream reported that the loaded rooms may not show yet. */
export function useLiveRoomState() {
  // Live SSE overlays (room snapshots & per-turn streaming event logs)
  const [liveRoomSnapshots, setLiveRoomSnapshots] = useState<
    Record<string, CommsRoomSummary>
  >({});
  const [liveTurnEventsByRoom, setLiveTurnEventsByRoom] = useState<
    Record<string, Record<string, CommsStreamEvent[]>>
  >({});

  // Kept apart from turn events, which are dropped once their turn has ended.
  const [liveApprovalEventsByRoom, setLiveApprovalEventsByRoom] = useState<
    Record<string, CommsStreamEvent[]>
  >({});
  // Turns the stream or the persisted room reported as ended. Kept apart from that room, which
  // leaves the cache a while after it was open: text can still trickle in after that.
  const [terminalTurnIdsByRoom, setTerminalTurnIdsByRoom] = useState<
    Record<string, string[]>
  >({});
  // The same, for stream events that arrive before the state is rendered.
  const terminalTurnIdsByRoomRef = useRef(terminalTurnIdsByRoom);
  const updateTerminalTurnIds = useCallback(
    (
      update: (prev: Record<string, string[]>) => Record<string, string[]>,
    ) => {
      const next = update(terminalTurnIdsByRoomRef.current);
      terminalTurnIdsByRoomRef.current = next;
      setTerminalTurnIdsByRoom(next);
    },
    [],
  );

  return {
    liveRoomSnapshots,
    setLiveRoomSnapshots,
    liveTurnEventsByRoom,
    setLiveTurnEventsByRoom,
    liveApprovalEventsByRoom,
    setLiveApprovalEventsByRoom,
    terminalTurnIdsByRoom,
    terminalTurnIdsByRoomRef,
    updateTerminalTurnIds,
  };
}

export type LiveRoomState = ReturnType<typeof useLiveRoomState>;
