import {
  useCallback,
  useEffect,
  useMemo,
  useRef,
  useState,
  type RefObject,
} from "react";
import {
  useMutation,
  useMutationState,
  useQueryClient,
} from "@tanstack/react-query";
import type { ChatStreamState } from "../../../api/client";
import { useWorkspaceApi } from "../../../api/workspace";
import {
  MAX_MESSAGE_BYTES,
  messageByteLength,
  trimMessage,
} from "../../../components/ErrorBanner";
import {
  formatCompactTokens,
  mergeSessionSummary,
  type DerivedTurnStatus,
} from "../../../lib/chatRuntime";
import { reportError } from "../../../lib/errorFormatting";
import { patchQueriesData } from "../../../lib/queryRefresher";
import type {
  AgentChatMessageItem,
  AgentChatSessionDetailResponse,
  AgentChatSessionSummary,
  ChatContextUsage,
  ChatSessionListResponse,
  ChatTurnListResponse,
} from "../../../types";
import {
  SEND_CHAT_TURN_MUTATION_KEY,
  isPotentiallyDetachedSendError,
  sendFlightKey,
  type ChatActionError,
  type ChatActionKind,
  type FailedSendState,
  type TurnActionVariables,
} from "./chatPanelModel";

export interface UseChatPanelTurnActionsOptions {
  activeSession: AgentChatSessionSummary | null;
  activeSessionId: string | null;
  orgId?: string;
  isScopeArchived: boolean;
  isTranscriptReady: boolean;
  detailSessionId: string | null;
  messages: AgentChatMessageItem[];
  lastTranscriptMessageSeq: number;
  activeTurn: { id: string; status: DerivedTurnStatus } | null;
  hasActiveTurn: boolean;
  supportsSteer: boolean;
  turnsQuerySessionId: string | undefined;
  turnsQueryIsSuccess: boolean;
  turnsQueryIsFetching: boolean;
  eventsQueryIsFetching: boolean;
  runningSessionIds: Record<string, boolean>;
  setSessionRunning: (sessionId: string, running: boolean) => void;
  onSessionRunningChange?: (sessionId: string, running: boolean) => void;
  isMountedRef: RefObject<boolean>;
  activeOrgIdRef: RefObject<string | null>;
  activeSessionIdRef: RefObject<string | null>;
  streamStateRef: RefObject<ChatStreamState>;
  setHasInteractedWithSession: (interacted: boolean) => void;
  setActionError: (
    error:
      | ChatActionError
      | null
      | ((prev: ChatActionError | null) => ChatActionError | null),
  ) => void;
  clearActionError: (kind: ChatActionKind) => void;
  updateCompactTelemetry: (
    requestOrgId: string | null,
    sessionId: string,
    compactSeq: number,
    contextUsage: ChatContextUsage,
  ) => void;
  scrollTranscriptToBottom: () => void;
}

export function useChatPanelTurnActions({
  activeSession,
  activeSessionId,
  orgId,
  isScopeArchived,
  isTranscriptReady,
  detailSessionId,
  messages,
  lastTranscriptMessageSeq,
  activeTurn,
  hasActiveTurn,
  supportsSteer,
  turnsQuerySessionId,
  turnsQueryIsSuccess,
  turnsQueryIsFetching,
  eventsQueryIsFetching,
  runningSessionIds,
  setSessionRunning,
  onSessionRunningChange,
  isMountedRef,
  activeOrgIdRef,
  activeSessionIdRef,
  streamStateRef,
  setHasInteractedWithSession,
  setActionError,
  clearActionError,
  updateCompactTelemetry,
  scrollTranscriptToBottom,
}: UseChatPanelTurnActionsOptions) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();

  // Unsent drafts per session, so leaving a chat and coming back keeps its text.
  const [draftsBySession, setDraftsBySession] = useState<
    Record<string, string>
  >({});
  const [dismissedSendErrorIds, setDismissedSendErrorIds] = useState<
    ReadonlySet<number>
  >(() => new Set());
  const [compactNotice, setCompactNotice] = useState<string | null>(null);

  const inFlightSendRef = useRef<Record<string, number>>({});
  const lastReportedRunningRef = useRef<{
    sessionId: string;
    running: boolean;
  } | null>(null);

  const messageDraft = activeSessionId
    ? (draftsBySession[sendFlightKey(orgId ?? null, activeSessionId)] ?? "")
    : "";

  const setMessageDraft = useCallback(
    (next: string | ((prev: string) => string)) => {
      if (!activeSessionId) return;
      const key = sendFlightKey(orgId ?? null, activeSessionId);
      setDraftsBySession((drafts) => ({
        ...drafts,
        [key]: typeof next === "function" ? next(drafts[key] ?? "") : next,
      }));
    },
    [activeSessionId, orgId],
  );

  // The operator may have opened another chat, or edited the draft, since submitting.
  const clearSubmittedDraft = useCallback(
    (requestOrgId: string | null, sessionId: string, content: string) => {
      const key = sendFlightKey(requestOrgId, sessionId);
      setDraftsBySession((drafts) => {
        if (trimMessage(drafts[key] ?? "") !== content) return drafts;
        const { [key]: _submitted, ...rest } = drafts;
        return rest;
      });
    },
    [],
  );

  // Auto-dismiss `Context compacted` confirmation banner after ~4.5s.
  useEffect(() => {
    if (!compactNotice) return;
    const timerId = window.setTimeout(() => {
      setCompactNotice(null);
    }, 4500);
    return () => window.clearTimeout(timerId);
  }, [compactNotice]);

  const draftBytes = useMemo(
    () => messageByteLength(messageDraft),
    [messageDraft],
  );
  const hasDraft = draftBytes > 0;
  const isDraftTooLong = draftBytes > MAX_MESSAGE_BYTES;

  function retryInterrupt(variables: TurnActionVariables): void {
    interruptTurnMutation.mutate(variables);
  }
  function retrySteer(
    variables: TurnActionVariables & { content: string },
  ): void {
    steerTurnMutation.mutate(variables);
  }
  function retryCompact(variables: Omit<TurnActionVariables, "turnId">): void {
    compactSessionMutation.mutate(variables);
  }

  const createTurnMutation = useMutation({
    mutationKey: SEND_CHAT_TURN_MUTATION_KEY,
    mutationFn: (payload: {
      requestOrgId: string | null;
      sessionId: string;
      content: string;
      baselineSeq: number;
    }) =>
      api.createChatTurn(
        payload.sessionId,
        { content: payload.content, mode: "send" },
        { orgId: payload.requestOrgId ?? undefined },
      ),
    onSuccess: async (res, variables) => {
      const detailKey = [
        "chat-session-detail",
        variables.sessionId,
        variables.requestOrgId,
      ] as const;
      const turnsKey = [
        "chat-turns",
        variables.sessionId,
        variables.requestOrgId,
      ] as const;
      await queryClient.cancelQueries({ queryKey: detailKey });
      // Starts a chat that has not loaded with what was sent. One that has is only patched.
      queryClient.setQueryData<AgentChatSessionDetailResponse>(
        detailKey,
        (prev) =>
          prev
            ? undefined
            : { session: res.session, messages: [res.owner_message] },
      );
      patchQueriesData<AgentChatSessionDetailResponse>(
        queryClient,
        { queryKey: detailKey, exact: true },
        (prev) => {
          if (!prev) return prev;
          const byId = new Map(prev.messages.map((m) => [m.id, m]));
          byId.set(res.owner_message.id, res.owner_message);
          return {
            ...prev,
            session: mergeSessionSummary(prev.session, res.session),
            messages: Array.from(byId.values()).sort((a, b) => a.seq - b.seq),
          };
        },
      );
      queryClient.setQueryData<ChatTurnListResponse>(turnsKey, (prev) =>
        prev
          ? undefined
          : { session_id: variables.sessionId, turns: [res.turn] },
      );
      patchQueriesData<ChatTurnListResponse>(
        queryClient,
        { queryKey: turnsKey, exact: true },
        (prev) => {
          if (!prev) return prev;
          const byId = new Map(prev.turns.map((t) => [t.id, t]));
          byId.set(res.turn.id, res.turn);
          return {
            ...prev,
            turns: Array.from(byId.values()).sort(
              (a, b) => a.turn_seq - b.turn_seq,
            ),
          };
        },
      );
      void queryClient.invalidateQueries({ queryKey: detailKey });
      void queryClient.invalidateQueries({ queryKey: turnsKey });
      void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });
    },
    onError: (_err, variables) => {
      const sendKey = sendFlightKey(variables.requestOrgId, variables.sessionId);
      const otherSendsInFlight = (inFlightSendRef.current[sendKey] ?? 0) > 1;
      const cachedTurns = queryClient.getQueryData<ChatTurnListResponse>([
        "chat-turns",
        variables.sessionId,
        variables.requestOrgId,
      ]);
      const hasCachedActiveTurn = Boolean(
        cachedTurns?.turns.some(
          (t) => t.status === "queued" || t.status === "running",
        ),
      );
      if (!otherSendsInFlight && !hasCachedActiveTurn) {
        if (
          lastReportedRunningRef.current?.sessionId === variables.sessionId
        ) {
          lastReportedRunningRef.current = {
            sessionId: variables.sessionId,
            running: false,
          };
        }
        setSessionRunning(variables.sessionId, false);
        onSessionRunningChange?.(variables.sessionId, false);
      }
      void queryClient.invalidateQueries({
        queryKey: [
          "chat-session-detail",
          variables.sessionId,
          variables.requestOrgId,
        ],
      });
      void queryClient.invalidateQueries({
        queryKey: ["chat-turns", variables.sessionId, variables.requestOrgId],
      });
      void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });
    },
    onSettled: (_data, _error, variables) => {
      const key = sendFlightKey(variables.requestOrgId, variables.sessionId);
      const nextCount = (inFlightSendRef.current[key] ?? 0) - 1;
      if (nextCount <= 0) {
        delete inFlightSendRef.current[key];
      } else {
        inFlightSendRef.current[key] = nextCount;
      }
    },
  });

  const interruptTurnMutation = useMutation({
    onMutate: () => clearActionError("interrupt"),
    mutationFn: (payload: TurnActionVariables) =>
      api.interruptChatTurn(
        payload.sessionId,
        payload.turnId,
        { reason: "Interrupted by operator" },
        { orgId: payload.requestOrgId ?? undefined },
      ),
    onSuccess: (res, variables) => {
      patchQueriesData<ChatTurnListResponse>(
        queryClient,
        {
          queryKey: ["chat-turns", variables.sessionId, variables.requestOrgId],
        },
        (prev) =>
          prev
            ? {
                ...prev,
                turns: prev.turns.map((t) =>
                  t.id === res.turn.id ? res.turn : t,
                ),
              }
            : prev,
      );
      void queryClient.invalidateQueries({
        queryKey: ["chat-turns", variables.sessionId, variables.requestOrgId],
      });
      void queryClient.invalidateQueries({
        queryKey: [
          "chat-session-detail",
          variables.sessionId,
          variables.requestOrgId,
        ],
      });
      void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });
    },
    onError: (err, variables) => {
      if (
        !isMountedRef.current ||
        activeSessionIdRef.current !== variables.sessionId
      ) {
        return;
      }
      setActionError({
        ...reportError(err, "Unable to interrupt active turn."),
        kind: "interrupt",
        turnId: variables.turnId,
        retry: () => retryInterrupt(variables),
      });
    },
  });

  const steerTurnMutation = useMutation({
    onMutate: () => clearActionError("steer"),
    mutationFn: (payload: TurnActionVariables & { content: string }) =>
      api.steerChatTurn(
        payload.sessionId,
        payload.turnId,
        { content: payload.content },
        { orgId: payload.requestOrgId ?? undefined },
      ),
    onSuccess: (res, variables) => {
      patchQueriesData<AgentChatSessionDetailResponse>(
        queryClient,
        {
          queryKey: [
            "chat-session-detail",
            variables.sessionId,
            variables.requestOrgId,
          ],
        },
        (prev) => {
          if (!prev) return prev;
          const byId = new Map(prev.messages.map((m) => [m.id, m]));
          byId.set(res.owner_message.id, res.owner_message);
          return {
            ...prev,
            session: mergeSessionSummary(prev.session, res.session),
            messages: Array.from(byId.values()).sort((a, b) => a.seq - b.seq),
          };
        },
      );
      clearSubmittedDraft(
        variables.requestOrgId,
        variables.sessionId,
        variables.content,
      );
      void queryClient.invalidateQueries({
        queryKey: ["chat-turns", variables.sessionId, variables.requestOrgId],
      });
      void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });
    },
    onError: (err, variables) => {
      if (
        !isMountedRef.current ||
        activeSessionIdRef.current !== variables.sessionId
      ) {
        return;
      }
      setActionError({
        ...reportError(err, "Unable to deliver steer instruction."),
        kind: "steer",
        turnId: variables.turnId,
        retry: () => retrySteer(variables),
      });
    },
  });

  const compactSessionMutation = useMutation({
    onMutate: () => clearActionError("compact"),
    mutationFn: (payload: Omit<TurnActionVariables, "turnId">) =>
      api.compactChatSession(payload.sessionId, {
        orgId: payload.requestOrgId ?? undefined,
      }),
    onSuccess: (res, variables) => {
      patchQueriesData<AgentChatSessionDetailResponse>(
        queryClient,
        {
          queryKey: [
            "chat-session-detail",
            variables.sessionId,
            variables.requestOrgId,
          ],
        },
        (prev) =>
          prev
            ? {
                ...prev,
                session: mergeSessionSummary(prev.session, res.session),
                context_usage: res.context_usage,
              }
            : prev,
      );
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
      if (isMountedRef.current) {
        const compactSeq = res.session.latest_event_seq ?? 0;
        updateCompactTelemetry(
          variables.requestOrgId,
          variables.sessionId,
          compactSeq,
          res.context_usage,
        );
        if (
          activeSessionIdRef.current === variables.sessionId &&
          activeOrgIdRef.current === variables.requestOrgId
        ) {
          const pct = Math.round(res.context_usage.percent_used);
          setCompactNotice(
            `Context compacted (${pct}% · ${formatCompactTokens(res.context_usage.used_tokens)} / ${formatCompactTokens(res.context_usage.max_tokens)}).`,
          );
        }
      }
      void queryClient.invalidateQueries({
        queryKey: [
          "chat-session-detail",
          variables.sessionId,
          variables.requestOrgId,
        ],
      });
      if (
        activeSessionIdRef.current !== variables.sessionId ||
        streamStateRef.current !== "open"
      ) {
        void queryClient.invalidateQueries({
          queryKey: ["chat-events", variables.sessionId, variables.requestOrgId],
        });
      }
    },
    onError: (err, variables) => {
      if (
        !isMountedRef.current ||
        activeSessionIdRef.current !== variables.sessionId
      ) {
        return;
      }
      setActionError({
        ...reportError(err, "Failed to compact conversation context."),
        kind: "compact",
        retry: () => retryCompact(variables),
      });
    },
  });

  // Clear sent draft on mutation success via MutationCache subscription.
  useEffect(() => {
    const cache = queryClient.getMutationCache();
    return cache.subscribe((event) => {
      if (
        event.type !== "updated" ||
        event.action.type !== "success" ||
        !isMountedRef.current
      ) {
        return;
      }
      const mutation = event.mutation;
      if (
        mutation.options.mutationKey?.[0] !== SEND_CHAT_TURN_MUTATION_KEY[0]
      ) {
        return;
      }
      const vars = mutation.state.variables as
        | { requestOrgId: string | null; sessionId: string; content: string }
        | undefined;
      if (!vars) return;
      clearSubmittedDraft(vars.requestOrgId, vars.sessionId, vars.content);
    });
  }, [clearSubmittedDraft, isMountedRef, queryClient]);

  const sendMutations = useMutationState({
    filters: {
      mutationKey: SEND_CHAT_TURN_MUTATION_KEY,
    },
    select: (mutation) => {
      const vars = mutation.state.variables as
        | {
            requestOrgId: string | null;
            sessionId: string;
            content: string;
            baselineSeq: number;
          }
        | undefined;
      return {
        id: mutation.mutationId,
        status: mutation.state.status,
        error: mutation.state.error,
        submittedAt: mutation.state.submittedAt,
        content: vars?.content ?? "",
        flightKey: vars
          ? sendFlightKey(vars.requestOrgId, vars.sessionId)
          : null,
        baselineSeq: vars?.baselineSeq ?? 0,
      };
    },
  });

  const activeSendKey = activeSession
    ? sendFlightKey(orgId ?? null, activeSession.id)
    : null;
  const isClientSendPending =
    activeSendKey !== null &&
    sendMutations.some(
      (m) => m.status === "pending" && m.flightKey === activeSendKey,
    );

  // Scope mutation pending indicators strictly to the active session.
  const isInterruptPendingForActive = Boolean(
    interruptTurnMutation.isPending &&
      interruptTurnMutation.variables?.sessionId === activeSession?.id,
  );
  const isSteerPendingForActive = Boolean(
    steerTurnMutation.isPending &&
      steerTurnMutation.variables?.sessionId === activeSession?.id,
  );
  const isCompactPendingForActive = Boolean(
    compactSessionMutation.isPending &&
      compactSessionMutation.variables?.sessionId === activeSession?.id,
  );

  const latestActiveSendMutation =
    activeSendKey === null
      ? null
      : sendMutations.reduce<(typeof sendMutations)[number] | null>(
          (best, curr) => {
            if (curr.flightKey !== activeSendKey) {
              return best;
            }
            return !best || curr.id > best.id ? curr : best;
          },
          null,
        );

  const isTurnBusy = isClientSendPending || hasActiveTurn;
  const isSessionActivelyRunning = Boolean(
    activeSessionId &&
      (isClientSendPending ||
        Boolean(
          activeTurn &&
            (activeTurn.status === "queued" || activeTurn.status === "running"),
        )),
  );

  // Reconcile active session running state against both GlobalChatStreamContext and
  // standalone `onSessionRunningChange` callers (outside `GlobalChatStreamContext.Provider`).
  // Only clear `running === false` once both turns and events have finished fetching for
  // the exact active session so switching onto a running thread never clears its spinner early.
  const contextSessionRunning = Boolean(
    activeSessionId && runningSessionIds[activeSessionId],
  );
  useEffect(() => {
    if (!activeSessionId) {
      return;
    }
    const reportedRunningForActive = Boolean(
      lastReportedRunningRef.current &&
        lastReportedRunningRef.current.sessionId === activeSessionId &&
        lastReportedRunningRef.current.running,
    );
    if (isSessionActivelyRunning) {
      if (!contextSessionRunning || !reportedRunningForActive) {
        lastReportedRunningRef.current = {
          sessionId: activeSessionId,
          running: true,
        };
        setSessionRunning(activeSessionId, true);
        onSessionRunningChange?.(activeSessionId, true);
      }
      return;
    }
    const authoritativeIdleForActive =
      turnsQueryIsSuccess &&
      !turnsQueryIsFetching &&
      !eventsQueryIsFetching &&
      turnsQuerySessionId === activeSessionId;
    if (
      authoritativeIdleForActive &&
      (contextSessionRunning || reportedRunningForActive)
    ) {
      lastReportedRunningRef.current = {
        sessionId: activeSessionId,
        running: false,
      };
      setSessionRunning(activeSessionId, false);
      onSessionRunningChange?.(activeSessionId, false);
    }
  }, [
    activeSessionId,
    contextSessionRunning,
    eventsQueryIsFetching,
    isSessionActivelyRunning,
    onSessionRunningChange,
    setSessionRunning,
    turnsQueryIsFetching,
    turnsQueryIsSuccess,
    turnsQuerySessionId,
  ]);

  const hasRecoveredLatestSend = Boolean(
    latestActiveSendMutation &&
      latestActiveSendMutation.status === "error" &&
      isPotentiallyDetachedSendError(latestActiveSendMutation.error) &&
      detailSessionId === activeSession?.id &&
      messages.some(
        (m) =>
          m.role === "agent" &&
          m.seq >= latestActiveSendMutation.baselineSeq + 2,
      ),
  );
  const failedSend: FailedSendState | null =
    activeSession !== null &&
    detailSessionId === activeSession.id &&
    latestActiveSendMutation?.status === "error" &&
    !hasRecoveredLatestSend &&
    !dismissedSendErrorIds.has(latestActiveSendMutation.id)
      ? latestActiveSendMutation
      : null;

  const isSessionArchived = activeSession?.status === "archived";
  const isAgentDisabled = activeSession?.agent_status === "disabled";

  const canSteerNow = Boolean(
    activeSession &&
      activeTurn &&
      activeTurn.status === "running" &&
      supportsSteer &&
      !isScopeArchived &&
      activeSession.status === "active" &&
      activeSession.agent_status !== "disabled",
  );

  // Composer stays enabled during active turns so operator can queue follow-ups or steer,
  // but locks briefly while a synchronous send/steer HTTP call is in flight.
  const composerDisabled =
    !activeSession ||
    !isTranscriptReady ||
    isScopeArchived ||
    isSessionArchived ||
    isAgentDisabled ||
    isClientSendPending ||
    isSteerPendingForActive;

  const canCompactNow = Boolean(
    activeSession &&
      !isScopeArchived &&
      !isSessionArchived &&
      !isAgentDisabled &&
      !isTurnBusy &&
      !isCompactPendingForActive &&
      typeof api.compactChatSession === "function",
  );

  function sendMessage(content: string): boolean {
    if (!activeSession) return false;
    const requestOrgId = orgId ?? null;
    const sendKey = sendFlightKey(requestOrgId, activeSession.id);
    if ((inFlightSendRef.current[sendKey] ?? 0) > 0) {
      return false;
    }
    inFlightSendRef.current[sendKey] =
      (inFlightSendRef.current[sendKey] ?? 0) + 1;
    setHasInteractedWithSession(true);
    scrollTranscriptToBottom();
    createTurnMutation.mutate({
      requestOrgId,
      sessionId: activeSession.id,
      content,
      baselineSeq: lastTranscriptMessageSeq,
    });
    return true;
  }

  function steerActiveTurn(content: string): boolean {
    if (!activeSession || !activeTurn || !canSteerNow) {
      return false;
    }
    if (!content || isDraftTooLong || isSteerPendingForActive) {
      return false;
    }
    setHasInteractedWithSession(true);
    steerTurnMutation.mutate({
      requestOrgId: orgId ?? null,
      sessionId: activeSession.id,
      turnId: activeTurn.id,
      content,
    });
    return true;
  }

  function interruptActiveTurn() {
    if (!activeSession || !activeTurn) return;
    setHasInteractedWithSession(true);
    interruptTurnMutation.mutate({
      requestOrgId: orgId ?? null,
      sessionId: activeSession.id,
      turnId: activeTurn.id,
    });
  }

  function triggerCompactSession(): boolean {
    if (!activeSession) return false;
    if (isTurnBusy) {
      setActionError({
        ...reportError(
          null,
          "Wait for the active turn to finish before compacting context.",
        ),
        kind: "compact",
      });
      return false;
    }
    if (!canCompactNow) return false;
    setHasInteractedWithSession(true);
    compactSessionMutation.mutate({
      requestOrgId: orgId ?? null,
      sessionId: activeSession.id,
    });
    return true;
  }

  function dismissFailedSend(mutationId: number) {
    setDismissedSendErrorIds((prev) => new Set(prev).add(mutationId));
  }

  const clearCompactNotice = useCallback(() => {
    setCompactNotice(null);
  }, []);

  return {
    messageDraft,
    setMessageDraft,
    draftBytes,
    hasDraft,
    isDraftTooLong,
    compactNotice,
    clearCompactNotice,
    isClientSendPending,
    isInterruptPendingForActive,
    isSteerPendingForActive,
    isCompactPendingForActive,
    isTurnBusy,
    isSessionArchived,
    isAgentDisabled,
    canSteerNow,
    canCompactNow,
    composerDisabled,
    failedSend,
    dismissFailedSend,
    sendMessage,
    steerActiveTurn,
    interruptActiveTurn,
    triggerCompactSession,
  };
}
