import { useEffect, useState } from "react";
import { useQueryClient } from "@tanstack/react-query";
import type { ChatStreamState } from "../../api/client";
import { useWorkspaceApi } from "../../api/workspace";
import { mergeOrgStreamEvent } from "../../lib/chatRuntime";
import { createStreamGreeting } from "../../lib/streamGreeting";
import { deriveRunningStateFromOrgEvent } from "./runningSessions";
import type { LiveChatSessions } from "./useLiveChatSessions";
import type { ShellQueries } from "./useShellQueries";
import type { ShellRefreshes } from "./useShellRefreshes";

/** Opens the chat stream, applies its events, and returns the state of the connection. */
export function useGlobalChatConnection({
  queries: { dashboardQuery, chatSessionsBadgeQuery, resolvedOrgId },
  liveChatSessions: {
    setLiveChatBadgeEvents,
    setRunningSessionIds,
    knownSessionIdsRef,
    latestRunningSeqRef,
    activeTurnIdsBySessionRef,
  },
  refreshes: {
    queryRefresher,
    schedulePresenceRefresh,
    refreshInboxCounts,
    scheduleInboxRefresh,
    scheduleCommsRoomsRefresh,
  },
}: {
  queries: ShellQueries;
  liveChatSessions: LiveChatSessions;
  refreshes: ShellRefreshes;
}): ChatStreamState {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();

  const [chatStreamState, setChatStreamState] =
    useState<ChatStreamState>("connecting");
  // Waits for the org so the stream is not opened twice at boot, unless neither the dashboard
  // nor the chats can tell. The rooms may, but are not waited for, since they may hang.
  // `isFetched` stays true once a query settled, so a failed one, at boot or later, neither
  // prevents live updates nor ends them.
  const isGlobalStreamReady =
    resolvedOrgId !== undefined ||
    (dashboardQuery.isFetched && chatSessionsBadgeQuery.isFetched);

  // Single org-wide `/api/v1/chat/stream` connection shared by ShellLayout and ChatHubView.
  useEffect(() => {
    if (!isGlobalStreamReady) {
      return;
    }
    let invalidateTimer: number | null = null;
    let sawDisconnect = false;
    const greeting = createStreamGreeting();
    let isSessionsRefreshDue = false;
    const unknownSessionIds = new Set<string>();
    const startSessionsRefreshTimer = () => {
      if (invalidateTimer !== null) return;
      invalidateTimer = window.setTimeout(() => {
        invalidateTimer = null;
        // The stream may open before the chats are loaded. By now they may be known.
        const isDue =
          isSessionsRefreshDue ||
          [...unknownSessionIds].some(
            (id) => !knownSessionIdsRef.current.has(id),
          );
        isSessionsRefreshDue = false;
        unknownSessionIds.clear();
        if (isDue) queryRefresher.refresh(["chat-sessions"]);
      }, 400);
    };
    const scheduleSessionsRefresh = () => {
      isSessionsRefreshDue = true;
      startSessionsRefreshTimer();
    };

    setChatStreamState("connecting");
    const subscription = api.openGlobalChatStream({
      orgId: resolvedOrgId,
      onStateChange: (state) => {
        setChatStreamState(state);
        if (state === "reconnecting" || state === "error") {
          sawDisconnect = true;
          greeting.reset();
        } else if (state === "open" && sawDisconnect) {
          sawDisconnect = false;
          // Let authoritative `session_snapshot` events immediately hydrate running state
          // on reconnect without prematurely flickering spinners, while refreshing cached queries.
          latestRunningSeqRef.current = {};
          scheduleSessionsRefresh();
          void queryClient.invalidateQueries({ queryKey: ["chat-turns"] });
          schedulePresenceRefresh();
          scheduleInboxRefresh();
        } else if (state === "open") {
          // The server is there, so a list that failed to load need not wait for an event.
          const failedLists = queryClient.getQueryCache().findAll({
            queryKey: ["chat-sessions"],
            predicate: (query) => query.state.status === "error",
          });
          if (failedLists.length > 0) scheduleSessionsRefresh();
        }
      },
      onEvent: (event) => {
        setLiveChatBadgeEvents((prev) => ({
          ...prev,
          [event.session_id]: mergeOrgStreamEvent(
            prev[event.session_id],
            event,
          ),
        }));
        const nextRunning = deriveRunningStateFromOrgEvent(event);
        const prevRunningSeq =
          latestRunningSeqRef.current[event.session_id] ?? -1;
        if (
          nextRunning !== null &&
          (event.kind === "session_snapshot" ||
            event.latest_event_seq >= prevRunningSeq)
        ) {
          latestRunningSeqRef.current[event.session_id] = Math.max(
            prevRunningSeq,
            event.latest_event_seq,
          );
          let effectiveRunning = nextRunning;
          const sid = event.session_id;
          if (event.kind === "session_snapshot") {
            const snapshotTurnIds =
              event.active_turn_ids && event.active_turn_ids.length > 0
                ? event.active_turn_ids
                : nextRunning &&
                    event.turn_id &&
                    (event.turn_status === "queued" ||
                      event.turn_status === "running")
                  ? [event.turn_id]
                  : [];
            if (snapshotTurnIds.length > 0) {
              activeTurnIdsBySessionRef.current[sid] = new Set(snapshotTurnIds);
              effectiveRunning = true;
            } else {
              delete activeTurnIdsBySessionRef.current[sid];
            }
          } else if (nextRunning) {
            if (
              event.turn_id &&
              (event.turn_status === "queued" ||
                event.turn_status === "running")
            ) {
              const set =
                activeTurnIdsBySessionRef.current[sid] ?? new Set<string>();
              set.add(event.turn_id);
              activeTurnIdsBySessionRef.current[sid] = set;
            }
          } else {
            const set = activeTurnIdsBySessionRef.current[sid];
            if (set && event.turn_id) {
              set.delete(event.turn_id);
              if (set.size > 0) {
                effectiveRunning = true;
              } else {
                delete activeTurnIdsBySessionRef.current[sid];
              }
            } else {
              delete activeTurnIdsBySessionRef.current[sid];
            }
          }

          setRunningSessionIds((prev) => {
            if (Boolean(prev[sid]) === effectiveRunning) {
              return prev;
            }
            if (!effectiveRunning) {
              const next = { ...prev };
              delete next[sid];
              return next;
            }
            return { ...prev, [sid]: true };
          });
        }
        if (
          event.kind === "turn_queued" ||
          event.kind === "turn_started" ||
          event.kind === "turn_running" ||
          event.kind === "turn_steered" ||
          event.turn_status === "queued" ||
          event.turn_status === "running"
        ) {
          void queryClient.invalidateQueries({
            queryKey: ["chat-turns", event.session_id],
          });
        }
        if (!knownSessionIdsRef.current.has(event.session_id)) {
          unknownSessionIds.add(event.session_id);
          startSessionsRefreshTimer();
        }
        if (
          event.kind === "session_updated" ||
          event.kind === "turn_completed" ||
          event.kind === "turn_failed" ||
          event.kind === "turn_interrupted" ||
          event.kind === "approval_requested" ||
          event.kind === "message_completed" ||
          event.kind === "question_requested" ||
          event.kind === "question_answered" ||
          event.kind === "comms_room_closed"
        ) {
          scheduleSessionsRefresh();
        }
        const isLagRecovery = greeting.observe(
          event.kind === "session_snapshot" ? event.session_id : null,
        );
        switch (event.kind) {
          case "session_snapshot":
            // Approvals and turns may have changed unseen. These come in bursts, one per chat.
            if (isLagRecovery) {
              schedulePresenceRefresh();
              scheduleInboxRefresh();
            }
            break;
          case "turn_queued":
          case "turn_started":
          case "turn_running":
          case "turn_completed":
          case "turn_failed":
          case "turn_interrupted":
            schedulePresenceRefresh();
            break;
          default:
            break;
        }
        // Keep the Inbox and Agent Comms badges in step with the Chat one.
        if (
          event.kind === "question_requested" ||
          event.kind === "question_answered" ||
          event.kind === "comms_room_closed"
        ) {
          refreshInboxCounts();
          void queryClient.invalidateQueries({ queryKey: ["comms-rooms"] });
        }
        // The approvals of a chat that belongs to a product are Inbox cards too. The event does
        // not say whether this one is.
        if (
          event.kind === "approval_requested" ||
          event.kind === "approval_resolved"
        ) {
          refreshInboxCounts();
        }
        if (event.kind === "comms_room_opened") {
          scheduleCommsRoomsRefresh();
        }
      },
    });
    return () => {
      if (invalidateTimer !== null) {
        window.clearTimeout(invalidateTimer);
        invalidateTimer = null;
      }
      subscription.close();
    };
  }, [
    api,
    isGlobalStreamReady,
    queryClient,
    queryRefresher,
    refreshInboxCounts,
    resolvedOrgId,
    scheduleCommsRoomsRefresh,
    scheduleInboxRefresh,
    schedulePresenceRefresh,
  ]);

  return chatStreamState;
}
