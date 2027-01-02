import { useCallback, useEffect, useRef, useState } from "react";
import { useQueryClient } from "@tanstack/react-query";
import { useWorkspaceApi } from "../../../api/workspace";
import {
  getSessionUnreadCount,
  isSessionSnoozed,
  mergeSessionSummary,
} from "../../../lib/chatRuntime";
import type { SessionEventClearWatermark } from "../../../lib/globalChatStream";
import { patchQueriesData } from "../../../lib/queryRefresher";
import type {
  AgentChatSessionDetailResponse,
  AgentChatSessionSummary,
  ChatSessionListResponse,
} from "../../../types";
import { MARK_READ_DEBOUNCE_MS } from "./chatPanelModel";

export interface UseChatPanelMarkReadOptions {
  activeSession: AgentChatSessionSummary | null;
  activeSessionId: string | null;
  scopeKey: string;
  orgId?: string;
  isTranscriptReady: boolean;
  creatingNew: boolean;
  autoMarkRead: boolean;
  hasInteractedWithSession: boolean;
  hasActiveTurn: boolean;
  latestEventSeq: number;
  clearSessionEvent: (
    sessionId: string,
    watermark?: SessionEventClearWatermark,
  ) => void;
}

export function useChatPanelMarkRead({
  activeSession,
  activeSessionId,
  scopeKey,
  orgId,
  isTranscriptReady,
  creatingNew,
  autoMarkRead,
  hasInteractedWithSession,
  hasActiveTurn,
  latestEventSeq,
  clearSessionEvent,
}: UseChatPanelMarkReadOptions) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();

  // Page visibility state for auto mark-read gating
  const [isTabVisible, setIsTabVisible] = useState(() =>
    typeof document === "undefined"
      ? true
      : document.visibilityState === "visible",
  );

  const lastMarkedReadSeqRef = useRef<Record<string, number>>({});
  const pendingReadTimerRef = useRef<number | null>(null);
  const pendingReadTargetRef = useRef<{
    sessionId: string;
    seq: number;
    orgId?: string;
  } | null>(null);

  const cancelPendingMarkRead = useCallback(() => {
    if (pendingReadTimerRef.current !== null) {
      window.clearTimeout(pendingReadTimerRef.current);
      pendingReadTimerRef.current = null;
    }
    pendingReadTargetRef.current = null;
  }, []);

  const flushPendingMarkRead = useCallback(() => {
    if (pendingReadTimerRef.current !== null) {
      window.clearTimeout(pendingReadTimerRef.current);
      pendingReadTimerRef.current = null;
    }
    const pending = pendingReadTargetRef.current;
    pendingReadTargetRef.current = null;
    if (!pending) return;

    const alreadyMarked = lastMarkedReadSeqRef.current[pending.sessionId] ?? 0;
    if (alreadyMarked >= pending.seq) return;
    lastMarkedReadSeqRef.current[pending.sessionId] = pending.seq;

    void api
      .markChatSessionRead(
        pending.sessionId,
        { read_seq: pending.seq },
        { orgId: pending.orgId },
      )
      .then((res) => {
        clearSessionEvent(res.session.id, {
          latestEventSeq: res.session.latest_event_seq ?? 0,
          lastReadSeq: res.session.last_read_seq ?? 0,
          updatedAt: res.session.updated_at,
        });
        patchQueriesData<AgentChatSessionDetailResponse>(
          queryClient,
          {
            queryKey: [
              "chat-session-detail",
              pending.sessionId,
              pending.orgId ?? null,
            ],
          },
          (prev) =>
            prev
              ? {
                  ...prev,
                  session: mergeSessionSummary(prev.session, res.session),
                }
              : prev,
        );
        // Monotonically patch cached session lists even after unmount so ShellLayout's nav badge stays fresh.
        patchQueriesData<ChatSessionListResponse>(
          queryClient,
          { queryKey: ["chat-sessions"] },
          (prev) =>
            prev
              ? {
                  ...prev,
                  sessions: prev.sessions.map((s) =>
                    s.id === res.session.id
                      ? mergeSessionSummary(s, res.session)
                      : s,
                  ),
                }
              : prev,
        );
      })
      .catch(() => {
        if (lastMarkedReadSeqRef.current[pending.sessionId] === pending.seq) {
          lastMarkedReadSeqRef.current[pending.sessionId] = alreadyMarked;
        }
      });
  }, [api, clearSessionEvent, queryClient]);

  useEffect(() => {
    return () => {
      flushPendingMarkRead();
    };
  }, [flushPendingMarkRead]);

  // Track document visibility so hidden tabs never mark unread threads read.
  useEffect(() => {
    if (typeof document === "undefined") return;
    function onVisibilityChange() {
      setIsTabVisible(document.visibilityState === "visible");
    }
    document.addEventListener("visibilitychange", onVisibilityChange);
    return () =>
      document.removeEventListener("visibilitychange", onVisibilityChange);
  }, []);

  // Flush any debounced read cursor on scope or session switch strictly BEFORE the
  // auto-mark-read effect below evaluates the new session (which could otherwise cancel it).
  const prevTargetRef = useRef({ scopeKey, activeSessionId });
  useEffect(() => {
    if (
      prevTargetRef.current.scopeKey !== scopeKey ||
      prevTargetRef.current.activeSessionId !== activeSessionId
    ) {
      prevTargetRef.current = { scopeKey, activeSessionId };
      flushPendingMarkRead();
    }
  }, [activeSessionId, flushPendingMarkRead, scopeKey]);

  // Coalesced auto mark-read: strictly gated on transcript ready, not creatingNew,
  // active (not archived/snoozed), and visible tab. Immediate on idle view; debounced
  // during live streaming so every delta_text token never triggers an HTTP request storm.
  const activeSessionLatestSeq = Math.max(
    activeSession?.latest_event_seq ?? 0,
    latestEventSeq,
  );
  const activeSessionUnread = activeSession
    ? getSessionUnreadCount(activeSession)
    : 0;
  const activeSessionLastReadSeq = activeSession?.last_read_seq ?? 0;
  const isSnoozed = activeSession ? isSessionSnoozed(activeSession) : false;

  useEffect(() => {
    if (
      !activeSession ||
      !isTranscriptReady ||
      creatingNew ||
      !isTabVisible ||
      (!autoMarkRead && !hasInteractedWithSession) ||
      activeSession.status !== "active" ||
      isSnoozed
    ) {
      cancelPendingMarkRead();
      return;
    }
    const targetSeq = Math.max(activeSessionLatestSeq, 0);
    const hasUnread =
      activeSessionUnread > 0 || targetSeq > activeSessionLastReadSeq;
    if (!hasUnread || targetSeq <= 0) {
      return;
    }
    const alreadyMarked = lastMarkedReadSeqRef.current[activeSession.id] ?? 0;
    if (alreadyMarked >= targetSeq) {
      return;
    }

    pendingReadTargetRef.current = {
      sessionId: activeSession.id,
      seq: targetSeq,
      orgId,
    };

    if (!hasActiveTurn) {
      flushPendingMarkRead();
      return;
    }

    if (pendingReadTimerRef.current === null) {
      pendingReadTimerRef.current = window.setTimeout(() => {
        pendingReadTimerRef.current = null;
        flushPendingMarkRead();
      }, MARK_READ_DEBOUNCE_MS);
    }
  }, [
    activeSession,
    activeSessionLastReadSeq,
    activeSessionLatestSeq,
    activeSessionUnread,
    autoMarkRead,
    cancelPendingMarkRead,
    creatingNew,
    flushPendingMarkRead,
    hasActiveTurn,
    hasInteractedWithSession,
    isSnoozed,
    isTabVisible,
    isTranscriptReady,
    orgId,
  ]);

  return {
    isSnoozed,
    flushPendingMarkRead,
  };
}
