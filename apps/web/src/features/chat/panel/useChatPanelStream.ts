import {
  useCallback,
  useEffect,
  useMemo,
  useRef,
  useState,
  type MutableRefObject,
  type RefObject,
} from "react";
import { useQueryClient } from "@tanstack/react-query";
import type { ChatStreamState } from "../../../api/client";
import { useWorkspaceApi } from "../../../api/workspace";
import {
  buildChatTranscript,
  deriveChatRuntimeState,
} from "../../../lib/chatRuntime";
import type {
  AgentChatEventItem,
  AgentChatMessageItem,
  AgentChatSessionDetailResponse,
  AgentChatTurnItem,
  ChatContextUsage,
  ChatEventsListResponse,
  ChatTurnListResponse,
} from "../../../types";
import { TERMINAL_REFETCH_RETRY_DELAYS_MS } from "./chatPanelModel";

export interface UseChatPanelStreamOptions {
  activeSessionId: string | null;
  orgId?: string;
  detailData: AgentChatSessionDetailResponse | undefined;
  eventsData: ChatEventsListResponse | undefined;
  eventsIsFetched: boolean;
  eventsIsError: boolean;
  messages: AgentChatMessageItem[];
  turns: AgentChatTurnItem[];
  hasMoreMessages: boolean;
  linkedQuestionId: string | null;
  initialTelemetry:
    | {
        asOfSeq: number;
        contextUsageAsOfSeq: number;
        contextUsage: ChatContextUsage | null | undefined;
        subAgents: AgentChatSessionDetailResponse["sub_agents"];
      }
    | undefined;
  isMountedRef: RefObject<boolean>;
  activeSessionIdRef: RefObject<string | null>;
  streamStateRef: MutableRefObject<ChatStreamState>;
}

export function useChatPanelStream({
  activeSessionId,
  orgId,
  detailData,
  eventsData,
  eventsIsFetched,
  eventsIsError,
  messages,
  turns,
  hasMoreMessages,
  linkedQuestionId,
  initialTelemetry,
  isMountedRef,
  activeSessionIdRef,
  streamStateRef,
}: UseChatPanelStreamOptions) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();

  // Live SSE streaming state per active session
  const [streamState, setStreamState] = useState<ChatStreamState>("closed");
  const [streamReconnectNonce, setStreamReconnectNonce] = useState(0);
  const [liveEvents, setLiveEvents] = useState<AgentChatEventItem[]>([]);
  // When the live stream gave up; null once it recovers or the owner dismisses it.
  const [streamErrorAt, setStreamErrorAt] = useState<string | null>(null);
  streamStateRef.current = streamState;

  const terminalRetryTimersRef = useRef<number[]>([]);
  const fetchedEventsCursorRef = useRef<{
    sessionId: string;
    orgId: string | null;
    latestSeq: number;
  } | null>(null);
  const manualReconnectSinceSeqRef = useRef<{
    sessionId: string;
    orgId: string | null;
    sinceSeq: number;
  } | null>(null);

  const clearTerminalRetryTimers = useCallback(() => {
    for (const id of terminalRetryTimersRef.current) {
      window.clearTimeout(id);
    }
    terminalRetryTimersRef.current = [];
  }, []);

  const resetStreamState = useCallback(() => {
    clearTerminalRetryTimers();
    setStreamState("closed");
    setStreamErrorAt(null);
    setLiveEvents([]);
  }, [clearTerminalRetryTimers]);

  useEffect(() => {
    return () => {
      clearTerminalRetryTimers();
    };
  }, [clearTerminalRetryTimers]);

  // Reset per-session live stream state strictly BEFORE opening the next session's stream
  // so cached switches never carry an old stream error or clobber a synchronous `open` callback.
  const prevStreamSessionIdRef = useRef<string | null>(activeSessionId);
  useEffect(() => {
    if (prevStreamSessionIdRef.current !== activeSessionId) {
      prevStreamSessionIdRef.current = activeSessionId;
      resetStreamState();
    }
  }, [activeSessionId, resetStreamState]);

  // Merge persisted initial events with live SSE events, deduplicated by seq.
  const mergedEvents = useMemo(() => {
    const bySeq = new Map<number, AgentChatEventItem>();
    if (eventsData?.session_id === activeSessionId) {
      for (const ev of eventsData.events) {
        bySeq.set(ev.seq, ev);
      }
    }
    for (const ev of liveEvents) {
      if (ev.session_id === activeSessionId) {
        bySeq.set(ev.seq, ev);
      }
    }
    return Array.from(bySeq.values()).sort((a, b) => a.seq - b.seq);
  }, [activeSessionId, eventsData, liveEvents]);

  // Keep the latest fetched event cursor synced in an effect (never mutating refs during render).
  useEffect(() => {
    if (activeSessionId && eventsData?.session_id === activeSessionId) {
      fetchedEventsCursorRef.current = {
        sessionId: activeSessionId,
        orgId: orgId ?? null,
        latestSeq: eventsData.latest_seq,
      };
    }
  }, [activeSessionId, eventsData, orgId]);

  const eventsReadyForSession = Boolean(
    activeSessionId &&
      eventsIsFetched &&
      (eventsIsError || eventsData?.session_id === activeSessionId),
  );

  // Live SSE subscription for active session with clean abort & reconnect replay.
  useEffect(() => {
    if (!activeSessionId || !eventsReadyForSession) {
      setStreamState("closed");
      setStreamErrorAt(null);
      return;
    }
    const targetSessionId = activeSessionId;
    const targetOrgKey = orgId ?? null;

    let initialSinceSeq = 0;
    const manualCursor = manualReconnectSinceSeqRef.current;
    if (
      manualCursor &&
      manualCursor.sessionId === targetSessionId &&
      manualCursor.orgId === targetOrgKey
    ) {
      initialSinceSeq = manualCursor.sinceSeq;
      manualReconnectSinceSeqRef.current = null;
    } else if (
      fetchedEventsCursorRef.current &&
      fetchedEventsCursorRef.current.sessionId === targetSessionId &&
      fetchedEventsCursorRef.current.orgId === targetOrgKey
    ) {
      initialSinceSeq = fetchedEventsCursorRef.current.latestSeq;
    } else {
      const cachedEvents = queryClient.getQueryData<ChatEventsListResponse>([
        "chat-events",
        targetSessionId,
        targetOrgKey,
      ]);
      if (cachedEvents?.session_id === targetSessionId) {
        initialSinceSeq = cachedEvents.latest_seq;
      }
    }

    const subscription = api.openChatSessionStream(targetSessionId, {
      orgId,
      sinceSeq: initialSinceSeq,
      onStateChange: (nextState) => {
        if (
          isMountedRef.current &&
          activeSessionIdRef.current === targetSessionId
        ) {
          setStreamState(nextState);
          setStreamErrorAt(
            nextState === "error" ? new Date().toISOString() : null,
          );
        }
      },
      onEvent: (event) => {
        if (
          !isMountedRef.current ||
          activeSessionIdRef.current !== targetSessionId
        ) {
          return;
        }
        setLiveEvents((prev) => {
          if (prev.some((existing) => existing.seq === event.seq)) {
            return prev;
          }
          return [...prev, event];
        });

        const kind = event.event_type;
        if (
          kind === "turn_completed" ||
          kind === "turn_interrupted" ||
          kind === "turn_failed"
        ) {
          const detailKey = [
            "chat-session-detail",
            targetSessionId,
            orgId ?? null,
          ] as const;
          const turnsKey = [
            "chat-turns",
            targetSessionId,
            orgId ?? null,
          ] as const;
          void queryClient.invalidateQueries({ queryKey: detailKey });
          void queryClient.invalidateQueries({ queryKey: turnsKey });
          void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });

          // Schedule short bounded retry invalidations in case `turn_completed` arrived
          // slightly before `complete_chat_turn` committed `agent_message_id`.
          clearTerminalRetryTimers();
          for (const delayMs of TERMINAL_REFETCH_RETRY_DELAYS_MS) {
            const timerId = window.setTimeout(() => {
              if (
                !isMountedRef.current ||
                activeSessionIdRef.current !== targetSessionId
              ) {
                return;
              }
              const cachedDetail =
                queryClient.getQueryData<AgentChatSessionDetailResponse>(
                  detailKey,
                );
              const cachedTurns =
                queryClient.getQueryData<ChatTurnListResponse>(turnsKey);
              const targetTurn = event.turn_id
                ? cachedTurns?.turns.find((t) => t.id === event.turn_id)
                : undefined;
              const alreadyPersisted = Boolean(
                targetTurn?.agent_message_id &&
                  cachedDetail?.messages.some(
                    (m) => m.id === targetTurn.agent_message_id,
                  ),
              );
              if (!alreadyPersisted) {
                void queryClient.invalidateQueries({ queryKey: detailKey });
                void queryClient.invalidateQueries({ queryKey: turnsKey });
              }
            }, delayMs);
            terminalRetryTimersRef.current.push(timerId);
          }
        } else if (
          kind === "checkpoint_created" ||
          kind === "checkpoint_rolled_back"
        ) {
          void queryClient.invalidateQueries({
            queryKey: ["chat-session-detail", targetSessionId, orgId ?? null],
          });
          void queryClient.invalidateQueries({
            queryKey: ["chat-turns", targetSessionId, orgId ?? null],
          });
          void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });
        } else if (
          kind === "approval_requested" ||
          kind === "approval_resolved"
        ) {
          void queryClient.invalidateQueries({ queryKey: ["inbox"] });
          void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
          void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });
        } else if (
          kind === "question_requested" ||
          kind === "question_answered" ||
          kind === "comms_room_closed"
        ) {
          for (const queryKey of [
            ["chat-session-detail", targetSessionId, orgId ?? null],
            ["chat-turns", targetSessionId, orgId ?? null],
            ["chat-sessions"],
            ["comms-rooms"],
            ["inbox"],
            ["dashboard"],
          ]) {
            void queryClient.invalidateQueries({ queryKey });
          }
        }
      },
    });

    return () => {
      subscription.close();
    };
  }, [
    activeSessionId,
    activeSessionIdRef,
    api,
    clearTerminalRetryTimers,
    eventsReadyForSession,
    isMountedRef,
    orgId,
    queryClient,
    streamReconnectNonce,
  ]);

  const runtimeState = useMemo(
    () => deriveChatRuntimeState(turns, mergedEvents, initialTelemetry),
    [turns, mergedEvents, initialTelemetry],
  );

  // Room questions are answered in /comms, so only this chat's own are shown.
  // The stream can report an answer before the refetched session shows it.
  const questions = useMemo(
    () =>
      detailData?.session.id === activeSessionId
        ? (detailData.questions ?? [])
            .filter((question) => question.source_kind !== "comms")
            .map((question) => {
              const liveStatus = runtimeState.questionStatuses.get(question.id);
              return question.status === "pending" &&
                liveStatus &&
                liveStatus !== "pending"
                ? { ...question, status: liveStatus }
                : question;
            })
        : [],
    [activeSessionId, detailData, runtimeState.questionStatuses],
  );

  const transcript = useMemo(
    () =>
      buildChatTranscript({
        messages,
        questions,
        closedRooms: runtimeState.commsRoomsClosed,
        hasOlderMessages: hasMoreMessages,
        linkedQuestionId,
      }),
    [
      hasMoreMessages,
      linkedQuestionId,
      messages,
      questions,
      runtimeState.commsRoomsClosed,
    ],
  );

  const activeTurn = runtimeState.activeTurn;
  const hasActiveTurn = activeTurn !== null;

  function handleManualReconnect() {
    if (!activeSessionId) return;
    const targetOrgKey = orgId ?? null;
    const baseSeq =
      fetchedEventsCursorRef.current?.sessionId === activeSessionId &&
      fetchedEventsCursorRef.current.orgId === targetOrgKey
        ? fetchedEventsCursorRef.current.latestSeq
        : 0;
    manualReconnectSinceSeqRef.current = {
      sessionId: activeSessionId,
      orgId: targetOrgKey,
      sinceSeq: Math.max(baseSeq, runtimeState.latestEventSeq),
    };
    setStreamReconnectNonce((n) => n + 1);
  }

  return {
    streamState,
    streamErrorAt,
    dismissStreamError: () => setStreamErrorAt(null),
    liveEvents,
    mergedEvents,
    runtimeState,
    transcript,
    activeTurn,
    hasActiveTurn,
    clearTerminalRetryTimers,
    resetStreamState,
    handleManualReconnect,
  };
}
