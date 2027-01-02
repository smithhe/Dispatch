import { useMemo } from "react";
import type {
  CommsEventItem,
  CommsRoomDetailResponse,
  CommsStreamEvent,
} from "../../types";
import { resolveEventTurnId } from "./commsPayload";
import { foldTurnOverlay, type LiveCommsTurnOverlay } from "./liveTurnOverlay";
import { isTerminalTurnStatus } from "./turnStatus";

/** The open room's turns that are still running, or that it does not show as ended yet. */
export function useActiveLiveTurns({
  detail,
  effectiveRoomId,
  terminalTurnIdsByRoom,
  liveTurnEventsByRoom,
}: {
  detail: CommsRoomDetailResponse | null;
  effectiveRoomId: string | null;
  terminalTurnIdsByRoom: Record<string, string[]>;
  liveTurnEventsByRoom: Record<string, Record<string, CommsStreamEvent[]>>;
}) {
  const endedTurnIds = useMemo(() => {
    const ids = new Set(
      effectiveRoomId ? terminalTurnIdsByRoom[effectiveRoomId] : [],
    );
    if (detail?.room.id === effectiveRoomId) {
      for (const turn of detail?.turns ?? []) {
        if (isTerminalTurnStatus(turn.status)) ids.add(turn.id);
      }
    }
    return ids;
  }, [detail, effectiveRoomId, terminalTurnIdsByRoom]);

  const activeLiveTurns = useMemo(() => {
    if (!effectiveRoomId) return [];
    const detailTurns =
      detail?.room.id === effectiveRoomId ? (detail.turns ?? []) : [];
    const detailEvents =
      detail?.room.id === effectiveRoomId ? (detail.events ?? []) : [];
    const turnsById = new Map(detailTurns.map((t) => [t.id, t]));
    const liveMap = liveTurnEventsByRoom[effectiveRoomId] ?? {};

    const turnIds = new Set<string>();
    for (const turn of detailTurns) {
      if (turn.status === "running" && !endedTurnIds.has(turn.id)) {
        turnIds.add(turn.id);
      }
    }
    for (const turnId of Object.keys(liveMap)) {
      const status = turnsById.get(turnId)?.status;
      if (!status || !isTerminalTurnStatus(status)) turnIds.add(turnId);
    }

    const eventsByTurnId = new Map<string, CommsEventItem[]>();
    for (const ev of detailEvents) {
      const tId = resolveEventTurnId(ev);
      if (!tId || !turnIds.has(tId)) continue;
      const list = eventsByTurnId.get(tId) ?? [];
      list.push(ev);
      eventsByTurnId.set(tId, list);
    }

    const overlays: LiveCommsTurnOverlay[] = [];
    for (const turnId of turnIds) {
      const overlay = foldTurnOverlay(
        effectiveRoomId,
        turnId,
        turnsById.get(turnId),
        eventsByTurnId.get(turnId) ?? [],
        liveMap[turnId] ?? [],
      );
      // All that is worth keeping of a turn that is over is what it said, and not even that
      // once its reply is posted, should anything still trickle in.
      const isKept = overlay.endedAs
        ? overlay.streamingText !== ""
        : !endedTurnIds.has(turnId);
      if (isKept) overlays.push(overlay);
    }
    return overlays;
  }, [detail, effectiveRoomId, endedTurnIds, liveTurnEventsByRoom]);

  return { endedTurnIds, activeLiveTurns };
}
