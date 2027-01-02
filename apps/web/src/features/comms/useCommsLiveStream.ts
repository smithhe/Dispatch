import { useEffect, type RefObject } from "react";
import { useQueryClient } from "@tanstack/react-query";
import { useWorkspaceApi } from "../../api/workspace";
import {
  isAgentQuestionItem,
  upsertAgentQuestion,
} from "../../lib/agentQuestions";
import {
  approvalAffectsInbox,
  approvalHasDecisionCard,
  createCommsStreamHub,
  snapshotRoom,
  useGlobalCommsStream,
  type CommsStreamListener,
  type ScheduleRoomsRefresh,
} from "../../lib/globalCommsStream";
import { patchQueriesData, wasRefused } from "../../lib/queryRefresher";
import type { CommsRoomDetailResponse, CommsStreamEvent } from "../../types";
import {
  asRecord,
  asString,
  isCommsMessageObject,
  resolveEventTurnId,
} from "./commsPayload";
import { isApprovalCardEvent } from "./roomApprovals";
import {
  boundInactiveRoomBuffers,
  MAX_INACTIVE_ROOM_APPROVAL_EVENTS,
  MAX_TERMINAL_TURNS_PER_ROOM,
  withRoomBuffer,
} from "./roomBuffers";
import { isTerminalTurnStatus } from "./turnStatus";
import type { CloseConfirmState } from "./useCloseConfirm";
import type { LiveRoomState } from "./useLiveRoomState";

/** Applies what the event stream reports to the live state and the loaded rooms. */
export function useCommsLiveStream({
  orgId,
  live,
  closeConfirm,
  selectedRoomIdRef,
}: {
  orgId: string | undefined;
  live: LiveRoomState;
  closeConfirm: CloseConfirmState;
  selectedRoomIdRef: RefObject<string | null>;
}) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();
  const {
    setLiveRoomSnapshots,
    setLiveTurnEventsByRoom,
    setLiveApprovalEventsByRoom,
    terminalTurnIdsByRoomRef,
    updateTerminalTurnIds,
  } = live;
  const { setCloseConfirmRoomId } = closeConfirm;

  const sharedStream = useGlobalCommsStream();
  const subscribeShared = sharedStream?.subscribe;
  const scheduleSharedRoomsRefresh = sharedStream?.scheduleRoomsRefresh;
  // The shell picks the org of the shared stream.
  const ownStreamOrgId = sharedStream ? undefined : orgId;

  // Live `/api/v1/comms/events/stream` updates, over the shell's connection when there is one
  useEffect(() => {
    let sawDisconnect = false;
    let invalidateRoomsTimer: number | null = null;
    let isRefusedRoomsRefreshDue = false;
    const scheduleRoomsRefresh: ScheduleRoomsRefresh = (options) => {
      if (scheduleSharedRoomsRefresh) {
        scheduleSharedRoomsRefresh(options);
        return;
      }
      if (!options?.skipRefused) isRefusedRoomsRefreshDue = true;
      if (invalidateRoomsTimer !== null) return;
      invalidateRoomsTimer = window.setTimeout(() => {
        invalidateRoomsTimer = null;
        const includesRefused = isRefusedRoomsRefreshDue;
        isRefusedRoomsRefreshDue = false;
        void queryClient.invalidateQueries({
          queryKey: ["comms-rooms"],
          predicate: (query) => includesRefused || !wasRefused(query),
        });
      }, 250);
    };

    /** A closed room leaves nothing to confirm, whether or not it can be loaded again. */
    const endCloseConfirm = (roomId: string) =>
      setCloseConfirmRoomId((open) => (open === roomId ? null : open));

    /**
     * Whether the room, as it was last loaded, shows the turn as ended. Nothing would prune
     * what is buffered for such a turn until the room is loaded again.
     */
    const isPersistedAsEnded = (roomId: string, turnId: string): boolean =>
      queryClient
        .getQueryData<CommsRoomDetailResponse>(["comms-room-detail", roomId])
        ?.turns.some(
          (turn) => turn.id === turnId && isTerminalTurnStatus(turn.status),
        ) ?? false;

    const appendLiveTurnEvent = (
      roomId: string,
      turnId: string,
      event: CommsStreamEvent,
    ) => {
      // Most rooms are not loaded, or no longer are. What trails in after a turn of theirs has
      // ended would show it as running again once the room is evicted from the ended turns.
      if (
        isPersistedAsEnded(roomId, turnId) ||
        terminalTurnIdsByRoomRef.current[roomId]?.includes(turnId)
      ) {
        return;
      }
      setLiveTurnEventsByRoom((prev) => {
        const roomTurns = prev[roomId] ?? {};
        const existingEvents = roomTurns[turnId] ?? [];
        if (typeof event.seq === "number") {
          let maxSeq = 0;
          for (const e of existingEvents) {
            if (typeof e.seq === "number") {
              if (e.seq === event.seq) {
                return prev;
              }
              if (e.seq > maxSeq) {
                maxSeq = e.seq;
              }
            }
          }
          if (event.seq <= maxSeq) {
            return prev;
          }
        }
        return {
          ...prev,
          [roomId]: {
            ...roomTurns,
            [turnId]: [...existingEvents, event],
          },
        };
      });
    };

    const appendLiveApprovalEvent = (
      roomId: string,
      event: CommsStreamEvent,
    ) => {
      const activeRoomId = selectedRoomIdRef.current;
      setLiveApprovalEventsByRoom((prev) => {
        const existing = prev[roomId] ?? [];
        if (
          typeof event.seq === "number" &&
          existing.some((e) => e.seq === event.seq)
        ) {
          return prev;
        }
        return boundInactiveRoomBuffers(
          withRoomBuffer(prev, roomId, [...existing, event]),
          activeRoomId,
          MAX_INACTIVE_ROOM_APPROVAL_EVENTS,
        );
      });
    };

    const markTurnTerminal = (roomId: string, turnId: string) => {
      const activeRoomId = selectedRoomIdRef.current;
      updateTerminalTurnIds((prev) => {
        const existing = prev[roomId] ?? [];
        if (existing.includes(turnId)) return prev;
        return boundInactiveRoomBuffers(
          withRoomBuffer(
            prev,
            roomId,
            [...existing, turnId].slice(-MAX_TERMINAL_TURNS_PER_ROOM),
          ),
          activeRoomId,
          MAX_TERMINAL_TURNS_PER_ROOM,
        );
      });
    };

    // The shell already refreshes these for the events on its stream.
    const refreshOwnerQueues = () => {
      if (subscribeShared) return;
      void queryClient.invalidateQueries({ queryKey: ["inbox"] });
      void queryClient.invalidateQueries({ queryKey: ["decision-cards"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
    };

    const clearLiveTurn = (roomId: string, turnId: string) => {
      setLiveTurnEventsByRoom((prev) => {
        const roomTurns = prev[roomId];
        if (!roomTurns || !(turnId in roomTurns)) return prev;
        const nextRoomTurns = { ...roomTurns };
        delete nextRoomTurns[turnId];
        return { ...prev, [roomId]: nextRoomTurns };
      });
    };

    /**
     * What a turn streamed is all there is of it until the room is refetched, which may keep
     * failing. So it stays on screen, marked as ended, until the room shows how the turn ended.
     */
    const endLiveTurn = (
      roomId: string,
      turnId: string,
      event: CommsStreamEvent,
    ) => {
      markTurnTerminal(roomId, turnId);
      if (roomId !== selectedRoomIdRef.current) {
        // Refetched when it is opened, so nothing would prune its turns until then.
        clearLiveTurn(roomId, turnId);
        return;
      }
      setLiveTurnEventsByRoom((prev) => {
        const roomTurns = prev[roomId] ?? {};
        const events = roomTurns[turnId];
        // The reply of a completed turn has already taken the place of what it streamed.
        if (!events && event.event_type === "turn_completed") return prev;
        return {
          ...prev,
          [roomId]: { ...roomTurns, [turnId]: [...(events ?? []), event] },
        };
      });
    };

    const listener: Required<CommsStreamListener> = {
      onStateChange: (state) => {
        if (state === "reconnecting" || state === "error") {
          sawDisconnect = true;
        } else if (state === "open" && sawDisconnect) {
          sawDisconnect = false;
          // Preserve accumulated live overlays while refetching authoritative room detail & events
          scheduleRoomsRefresh({ skipRefused: true });
          void queryClient.invalidateQueries({
            queryKey: ["comms-room-detail"],
          });
        } else if (state === "open") {
          // The server is there, so a list that failed to load need not wait for an event. One
          // that was refused would only be refused again.
          const failedLists = queryClient.getQueryCache().findAll({
            queryKey: ["comms-rooms", "all-buckets"],
            predicate: (query) =>
              query.state.status === "error" && !wasRefused(query),
          });
          if (failedLists.length > 0) {
            scheduleRoomsRefresh({ skipRefused: true });
          }
        }
      },
      onEvent: (event: CommsStreamEvent, isLagRecovery = false) => {
        const payload = asRecord(event.payload_json);
        const roomId = event.room_id;
        const turnId = resolveEventTurnId(event);

        switch (event.event_type) {
          case "room_snapshot": {
            const roomSnap = snapshotRoom(event);
            if (roomSnap) {
              if (roomSnap.status === "closed") endCloseConfirm(roomSnap.id);
              setLiveRoomSnapshots((prev) => ({
                ...prev,
                [roomSnap.id]: roomSnap,
              }));
              const cachedRoom =
                queryClient.getQueryData<CommsRoomDetailResponse>([
                  "comms-room-detail",
                  roomSnap.id,
                ])?.room;
              const snapshotDiffersFromDetail =
                cachedRoom !== undefined &&
                (cachedRoom.updated_at !== roomSnap.updated_at ||
                  cachedRoom.status !== roomSnap.status ||
                  cachedRoom.turn_count !== roomSnap.turn_count ||
                  cachedRoom.active_turn_count !== roomSnap.active_turn_count ||
                  cachedRoom.message_count !== roomSnap.message_count ||
                  (cachedRoom.pending_question_count ?? 0) !==
                    (roomSnap.pending_question_count ?? 0) ||
                  (cachedRoom.pending_approval_count ?? 0) !==
                    (roomSnap.pending_approval_count ?? 0));
              if (isLagRecovery || snapshotDiffersFromDetail) {
                // Rooms that are not open are only marked stale, and refetch when opened.
                void queryClient.invalidateQueries({
                  queryKey: ["comms-room-detail", roomSnap.id],
                  refetchType: "active",
                });
              }
            }
            break;
          }
          case "turn_started": {
            if (!turnId) break;
            appendLiveTurnEvent(roomId, turnId, event);
            scheduleRoomsRefresh();
            void queryClient.invalidateQueries({
              queryKey: ["comms-room-detail", roomId],
            });
            break;
          }
          case "delta_text": {
            if (!turnId) break;
            if (!asString(payload.delta)) break;
            appendLiveTurnEvent(roomId, turnId, event);
            break;
          }
          case "tool_call_started":
          case "tool_call_completed": {
            if (!turnId) break;
            appendLiveTurnEvent(roomId, turnId, event);
            break;
          }
          case "approval_requested":
          case "approval_resolved": {
            if (!isApprovalCardEvent(event)) break;
            appendLiveApprovalEvent(roomId, event);
            void queryClient.invalidateQueries({
              queryKey: ["comms-room-detail", roomId],
            });
            if (approvalHasDecisionCard(event)) scheduleRoomsRefresh();
            if (approvalAffectsInbox(event)) refreshOwnerQueues();
            break;
          }
          case "message_posted": {
            const msg = payload.message;
            if (isCommsMessageObject(msg)) {
              patchQueriesData<CommsRoomDetailResponse>(
                queryClient,
                { queryKey: ["comms-room-detail", roomId] },
                (prev) => {
                  if (!prev) return prev;
                  if (prev.messages.some((m) => m.id === msg.id)) return prev;
                  return {
                    ...prev,
                    messages: [...prev.messages, msg].sort(
                      (a, b) => a.seq - b.seq,
                    ),
                  };
                },
              );
            }
            if (turnId) {
              clearLiveTurn(roomId, turnId);
            }
            scheduleRoomsRefresh();
            void queryClient.invalidateQueries({
              queryKey: ["comms-room-detail", roomId],
            });
            break;
          }
          case "turn_completed":
          case "turn_failed":
          case "turn_interrupted":
          case "turn_cancelled": {
            if (turnId) {
              endLiveTurn(roomId, turnId, event);
            }
            scheduleRoomsRefresh();
            void queryClient.invalidateQueries({
              queryKey: ["comms-room-detail", roomId],
            });
            break;
          }
          case "room_escalated": {
            scheduleRoomsRefresh();
            void queryClient.invalidateQueries({
              queryKey: ["comms-room-detail", roomId],
            });
            refreshOwnerQueues();
            break;
          }
          case "question_requested":
          case "question_answered": {
            const { question } = payload;
            if (isAgentQuestionItem(question)) {
              patchQueriesData<CommsRoomDetailResponse>(
                queryClient,
                { queryKey: ["comms-room-detail", roomId] },
                (prev) =>
                  prev && {
                    ...prev,
                    questions: upsertAgentQuestion(prev.questions, question),
                  },
              );
            }
            scheduleRoomsRefresh();
            void queryClient.invalidateQueries({
              queryKey: ["comms-room-detail", roomId],
            });
            refreshOwnerQueues();
            break;
          }
          case "room_closed": {
            endCloseConfirm(roomId);
            scheduleRoomsRefresh();
            void queryClient.invalidateQueries({
              queryKey: ["comms-room-detail", roomId],
            });
            break;
          }
          case "room_created":
          case "room_paused":
          case "room_continued":
          case "room_resumed":
          case "participant_invited":
          case "turn_queued": {
            scheduleRoomsRefresh();
            void queryClient.invalidateQueries({
              queryKey: ["comms-room-detail", roomId],
            });
            break;
          }
          default:
            break;
        }
      },
    };

    const ownHub = subscribeShared ? null : createCommsStreamHub();
    const unsubscribe = (subscribeShared ?? ownHub!.subscribe)(listener);
    const ownSubscription =
      ownHub &&
      api.openCommsEventsStream({
        orgId: ownStreamOrgId,
        onStateChange: ownHub.publishState,
        onEvent: ownHub.publishEvent,
      });

    return () => {
      if (invalidateRoomsTimer !== null) {
        window.clearTimeout(invalidateRoomsTimer);
        invalidateRoomsTimer = null;
      }
      unsubscribe();
      ownSubscription?.close();
    };
  }, [
    api,
    ownStreamOrgId,
    queryClient,
    scheduleSharedRoomsRefresh,
    subscribeShared,
    updateTerminalTurnIds,
  ]);
}
