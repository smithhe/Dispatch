import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import type { SessionEventClearWatermark } from "../../lib/globalChatStream";
import type { OrgChatStreamEvent } from "../../types";
import type { ShellQueries } from "./useShellQueries";

/** What the chat stream has reported since the chats were loaded, and which are running. */
export function useLiveChatSessions({
  chatSessionsBadgeQuery,
}: Pick<ShellQueries, "chatSessionsBadgeQuery">) {
  const [liveChatBadgeEvents, setLiveChatBadgeEvents] = useState<
    Record<string, OrgChatStreamEvent>
  >({});
  const [runningSessionIds, setRunningSessionIds] = useState<
    Record<string, boolean>
  >({});

  const knownSessionIdsRef = useRef<Set<string>>(new Set());
  const latestRunningSeqRef = useRef<Record<string, number>>({});
  const activeTurnIdsBySessionRef = useRef<Record<string, Set<string>>>({});
  useEffect(() => {
    knownSessionIdsRef.current = new Set(
      (chatSessionsBadgeQuery.data?.sessions ?? []).map((s) => s.id),
    );
  }, [chatSessionsBadgeQuery.data?.sessions]);

  const clearSessionEvent = useCallback(
    (sessionId: string, watermark?: SessionEventClearWatermark) => {
      setLiveChatBadgeEvents((prev) => {
        const cached = prev[sessionId];
        if (!cached) return prev;
        if (watermark) {
          if (
            cached.latest_event_seq > watermark.latestEventSeq ||
            cached.last_read_seq > watermark.lastReadSeq
          ) {
            return prev;
          }
          if (
            cached.latest_event_seq === watermark.latestEventSeq &&
            cached.last_read_seq === watermark.lastReadSeq &&
            watermark.updatedAt
          ) {
            const cachedTs = Date.parse(cached.timestamp);
            const watermarkTs = Date.parse(watermark.updatedAt);
            if (
              !Number.isNaN(cachedTs) &&
              !Number.isNaN(watermarkTs) &&
              cachedTs > watermarkTs
            ) {
              return prev;
            }
          }
        }
        const next = { ...prev };
        delete next[sessionId];
        return next;
      });
    },
    [],
  );

  const setSessionRunning = useCallback(
    (sessionId: string, running: boolean) => {
      if (!running) {
        delete activeTurnIdsBySessionRef.current[sessionId];
      }
      setRunningSessionIds((prev) => {
        if (Boolean(prev[sessionId]) === running) {
          return prev;
        }
        if (!running) {
          const next = { ...prev };
          delete next[sessionId];
          return next;
        }
        return { ...prev, [sessionId]: true };
      });
    },
    [],
  );

  const globalChatStreamValue = useMemo(
    () => ({
      eventsBySession: liveChatBadgeEvents,
      runningSessionIds,
      clearSessionEvent,
      setSessionRunning,
    }),
    [clearSessionEvent, liveChatBadgeEvents, runningSessionIds, setSessionRunning],
  );

  return {
    liveChatBadgeEvents,
    setLiveChatBadgeEvents,
    setRunningSessionIds,
    knownSessionIdsRef,
    latestRunningSeqRef,
    activeTurnIdsBySessionRef,
    globalChatStreamValue,
  };
}

export type LiveChatSessions = ReturnType<typeof useLiveChatSessions>;
