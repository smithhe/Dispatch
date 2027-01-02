import { useCallback, useEffect, useMemo, useState } from "react";
import { useQueryClient } from "@tanstack/react-query";
import { useWorkspaceApi } from "../../api/workspace";
import { roomNeedsAttention } from "../../lib/commsRooms";
import {
  approvalAffectsInbox,
  approvalHasDecisionCard,
  createCommsStreamHub,
  messageQueuesTurns,
  snapshotRoom,
  type CommsStreamListener,
} from "../../lib/globalCommsStream";
import type { ShellQueries } from "./useShellQueries";
import type { ShellRefreshes } from "./useShellRefreshes";

/** Opens the comms stream and shares it, along with its state, with the views that listen. */
export function useGlobalCommsConnection({
  queries: {
    dashboardQuery,
    chatSessionsBadgeQuery,
    commsRoomsBadgeQuery,
    resolvedOrgId,
  },
  refreshes: {
    schedulePresenceRefresh,
    refreshInboxCounts,
    scheduleInboxRefresh,
    scheduleCommsRoomsRefresh,
  },
}: {
  queries: ShellQueries;
  refreshes: ShellRefreshes;
}) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();

  const [commsHub] = useState(createCommsStreamHub);
  const [commsStreamState, setCommsStreamState] = useState(commsHub.getState);
  // Bumped to reopen a stream that gave up retrying.
  const [commsStreamAttempt, setCommsStreamAttempt] = useState(0);
  // Waits for the org so the stream is not opened twice at boot, unless no query can tell.
  const isCommsStreamReady =
    resolvedOrgId !== undefined ||
    (dashboardQuery.isFetched &&
      chatSessionsBadgeQuery.isFetched &&
      commsRoomsBadgeQuery.isFetched);

  // Single org-wide `/api/v1/comms/events/stream` connection shared by the shell badges
  // and AgentCommsView.
  useEffect(() => {
    if (
      !isCommsStreamReady ||
      typeof api.openCommsEventsStream !== "function"
    ) {
      return;
    }
    let disposed = false;
    let sawDisconnect = commsHub.getState() === "error";
    commsHub.reset();
    setCommsStreamState("connecting");

    // With no view applying live events, cached rooms must refetch when next opened.
    const markCachedRoomsStale = (roomId?: string) => {
      if (commsHub.hasListeners()) return;
      void queryClient.invalidateQueries({
        queryKey: ["comms-rooms", "all-buckets"],
        refetchType: "none",
      });
      void queryClient.invalidateQueries({
        queryKey: roomId ? ["comms-room-detail", roomId] : ["comms-room-detail"],
        refetchType: "none",
      });
    };

    const subscription = api.openCommsEventsStream({
      orgId: resolvedOrgId,
      onStateChange: (state) => {
        if (disposed) return;
        setCommsStreamState(state);
        commsHub.publishState(state);
        if (state === "reconnecting" || state === "error") {
          sawDisconnect = true;
        } else if (state === "open" && sawDisconnect) {
          sawDisconnect = false;
          markCachedRoomsStale();
          scheduleCommsRoomsRefresh({ skipRefused: true });
          refreshInboxCounts();
          schedulePresenceRefresh();
        }
      },
      onEvent: (event) => {
        if (disposed) return;
        const isLagRecovery = commsHub.publishEvent(event);
        markCachedRoomsStale(event.room_id);

        switch (event.event_type) {
          case "question_requested":
          case "question_answered":
          case "room_escalated":
          case "room_closed":
            scheduleCommsRoomsRefresh();
            refreshInboxCounts();
            void queryClient.invalidateQueries({
              queryKey: ["decision-cards"],
            });
            // Asking a question, escalating, or closing a room pauses or cancels queued turns
            // without per-turn events, changing who is busy.
            if (event.event_type !== "question_answered") {
              schedulePresenceRefresh();
            }
            break;
          case "message_posted":
            if (messageQueuesTurns(event)) schedulePresenceRefresh();
            break;
          case "approval_requested":
          case "approval_resolved":
            if (approvalHasDecisionCard(event)) scheduleCommsRoomsRefresh();
            if (approvalAffectsInbox(event)) {
              refreshInboxCounts();
              void queryClient.invalidateQueries({
                queryKey: ["decision-cards"],
              });
            }
            break;
          case "turn_queued":
          case "turn_started":
          case "turn_completed":
            schedulePresenceRefresh();
            break;
          case "turn_failed":
          case "turn_interrupted":
          case "turn_cancelled":
            scheduleCommsRoomsRefresh();
            schedulePresenceRefresh();
            break;
          case "room_created":
            scheduleCommsRoomsRefresh();
            break;
          case "room_paused":
          case "room_resumed":
          case "room_continued":
            scheduleCommsRoomsRefresh();
            schedulePresenceRefresh();
            break;
          case "room_snapshot": {
            const room = snapshotRoom(event);
            if (!room) break;
            // Attention and turns may have changed unseen. These come in bursts, one per room.
            if (isLagRecovery) {
              scheduleInboxRefresh();
              schedulePresenceRefresh();
            }
            // Every connection starts with these too, so they do not show that a list which
            // was refused would be granted now.
            if (isLagRecovery || roomNeedsAttention(room)) {
              scheduleCommsRoomsRefresh({ skipRefused: true });
            }
            break;
          }
          default:
            break;
        }
      },
    });

    return () => {
      disposed = true;
      subscription.close();
    };
  }, [
    api,
    commsHub,
    commsStreamAttempt,
    isCommsStreamReady,
    queryClient,
    refreshInboxCounts,
    resolvedOrgId,
    scheduleCommsRoomsRefresh,
    scheduleInboxRefresh,
    schedulePresenceRefresh,
  ]);

  const subscribeToComms = useCallback(
    (listener: CommsStreamListener) => {
      const unsubscribe = commsHub.subscribe(listener);
      if (commsHub.getState() === "error") {
        setCommsStreamAttempt((attempt) => attempt + 1);
      }
      return unsubscribe;
    },
    [commsHub],
  );

  const globalCommsStreamValue = useMemo(
    () => ({
      streamState: commsStreamState,
      subscribe: subscribeToComms,
      scheduleRoomsRefresh: scheduleCommsRoomsRefresh,
    }),
    [commsStreamState, scheduleCommsRoomsRefresh, subscribeToComms],
  );

  return { commsStreamState, globalCommsStreamValue };
}
