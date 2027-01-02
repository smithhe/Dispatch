import { useEffect } from "react";
import { useQuery } from "@tanstack/react-query";
import { useWorkspaceApi } from "../../api/workspace";
import type { CommsStreamEvent } from "../../types";
import { asRecord, asString, resolveEventTurnId } from "./commsPayload";
import {
  persistedResolvedCardIds,
  unpersistedApprovalEvents,
} from "./roomApprovals";
import {
  boundInactiveRoomBuffers,
  MAX_INACTIVE_ROOM_APPROVAL_EVENTS,
  MAX_TERMINAL_TURNS_PER_ROOM,
  omitKeys,
  withRoomBuffer,
} from "./roomBuffers";
import { isTerminalTurnStatus } from "./turnStatus";
import type { CloseConfirmState } from "./useCloseConfirm";
import type { InviteAgentState } from "./useInviteAgent";
import type { LiveRoomState } from "./useLiveRoomState";
import type { RoomApprovals } from "./useRoomApprovals";
import type { RoomComposerState } from "./useRoomComposerState";
import type { TranscriptScrollRefs } from "./useTranscriptScroll";

/** Loads the open room, and drops the live and room-scoped state that it makes obsolete. */
export function useRoomDetail({
  effectiveRoomId,
  orgId,
  live,
  approvals,
  composer,
  closeConfirm,
  inviteState,
  scrollRefs,
}: {
  effectiveRoomId: string | null;
  orgId: string | undefined;
  live: LiveRoomState;
  approvals: RoomApprovals;
  composer: RoomComposerState;
  closeConfirm: CloseConfirmState;
  inviteState: InviteAgentState;
  scrollRefs: TranscriptScrollRefs;
}) {
  const api = useWorkspaceApi();
  const {
    setLiveTurnEventsByRoom,
    setLiveApprovalEventsByRoom,
    updateTerminalTurnIds,
  } = live;
  const { setLocalApprovalOutcomes, setApprovalErrors } = approvals;
  const {
    setSlashPaletteManualOpen,
    setSlashDismissedDraft,
    setSlashActiveIndex,
    setComposerCaret,
    setMentionDismissal,
    composerRef,
    pendingFocusRoomRef,
  } = composer;
  const { setCloseConfirmRoomId } = closeConfirm;
  const { setInviteOpen, setInviteError } = inviteState;
  const { lastJumpedNoticeRef } = scrollRefs;

  const detailQuery = useQuery({
    queryKey: ["comms-room-detail", effectiveRoomId],
    queryFn: ({ signal }) =>
      api.getCommsRoomDetail(effectiveRoomId!, orgId, signal),
    enabled: Boolean(effectiveRoomId),
    staleTime: 5_000,
    retry: false,
  });

  // Reset room-scoped modal & composer palette state when switching rooms (draftsByRoom stays isolated per room)
  useEffect(() => {
    setInviteOpen(false);
    setInviteError(null);
    setCloseConfirmRoomId(null);
    setSlashPaletteManualOpen(false);
    setSlashDismissedDraft(null);
    setSlashActiveIndex(0);
    setComposerCaret(null);
    setMentionDismissal(null);
    lastJumpedNoticeRef.current = {};
  }, [effectiveRoomId]);

  // Prune any buffered SSE live turn events once detail confirms those turns reached a terminal
  // status, and remember that they did, as the stream may have missed their end. `dataUpdatedAt`
  // covers refetches that only repeat what was already known.
  useEffect(() => {
    const loaded = detailQuery.data;
    if (!loaded) return;
    const roomId = loaded.room.id;
    const terminalTurnIds = new Set(
      loaded.turns.filter((t) => isTerminalTurnStatus(t.status)).map((t) => t.id),
    );
    if (terminalTurnIds.size === 0) return;
    updateTerminalTurnIds((prev) => {
      const existing = prev[roomId] ?? [];
      // Oldest first, as the room lists them. What only the stream reported so far is newer.
      const merged = [...new Set([...terminalTurnIds, ...existing])];
      const kept = merged.slice(-MAX_TERMINAL_TURNS_PER_ROOM);
      if (
        kept.length === existing.length &&
        kept.every((id, index) => id === existing[index])
      ) {
        return prev;
      }
      return boundInactiveRoomBuffers(
        withRoomBuffer(prev, roomId, kept),
        roomId,
        MAX_TERMINAL_TURNS_PER_ROOM,
      );
    });
    setLiveTurnEventsByRoom((prev) => {
      const roomTurns = prev[roomId];
      if (!roomTurns) return prev;
      let changed = false;
      const nextRoomTurns: Record<string, CommsStreamEvent[]> = {};
      for (const [turnId, events] of Object.entries(roomTurns)) {
        if (terminalTurnIds.has(turnId)) {
          changed = true;
          continue;
        }
        nextRoomTurns[turnId] = events;
      }
      if (!changed) return prev;
      return { ...prev, [roomId]: nextRoomTurns };
    });
  }, [detailQuery.data, detailQuery.dataUpdatedAt, updateTerminalTurnIds]);

  // Drop approval state the persisted room now reflects. `dataUpdatedAt` covers refetches
  // that return unchanged data after a live event was buffered.
  useEffect(() => {
    const loaded = detailQuery.data;
    if (!loaded) return;
    const roomId = loaded.room.id;
    setLiveApprovalEventsByRoom((prev) => {
      const buffered = prev[roomId];
      if (!buffered) return prev;
      const remaining = unpersistedApprovalEvents(buffered, loaded.events);
      if (remaining.length === buffered.length) return prev;
      return withRoomBuffer(prev, roomId, remaining);
    });

    const resolvedCardIds = persistedResolvedCardIds(loaded.events);
    setLocalApprovalOutcomes((prev) => omitKeys(prev, resolvedCardIds));

    const endedTurnIds = new Set(
      loaded.turns.filter((t) => isTerminalTurnStatus(t.status)).map((t) => t.id),
    );
    const settledCardIds = new Set(resolvedCardIds);
    for (const event of loaded.events) {
      const turnId = resolveEventTurnId(event);
      const cardId = asString(asRecord(event.payload_json).decision_card_id);
      if (cardId && turnId && endedTurnIds.has(turnId)) {
        settledCardIds.add(cardId);
      }
    }
    setApprovalErrors((prev) => omitKeys(prev, settledCardIds));
  }, [detailQuery.data, detailQuery.dataUpdatedAt]);

  // The room just left loses the open room's exemption from the buffer limits.
  useEffect(() => {
    setLiveApprovalEventsByRoom((prev) =>
      boundInactiveRoomBuffers(
        prev,
        effectiveRoomId,
        MAX_INACTIVE_ROOM_APPROVAL_EVENTS,
      ),
    );
  }, [effectiveRoomId]);

  useEffect(() => {
    if (
      pendingFocusRoomRef.current &&
      pendingFocusRoomRef.current === effectiveRoomId &&
      detailQuery.data?.room.id === effectiveRoomId &&
      detailQuery.data.room.status !== "closed"
    ) {
      pendingFocusRoomRef.current = null;
      composerRef.current?.focus();
    }
  }, [detailQuery.data, effectiveRoomId]);

  return detailQuery;
}
