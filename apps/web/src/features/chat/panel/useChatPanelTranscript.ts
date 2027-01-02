import {
  useCallback,
  useEffect,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import { questionElementId } from "../../../lib/agentQuestions";
import {
  isTerminalTurnStatus,
  type ChatApprovalCardState,
  type ChatToolCallCardState,
  type ChatTranscriptEntry,
  type DerivedChatRuntimeState,
} from "../../../lib/chatRuntime";
import type {
  AgentChatEventItem,
  AgentChatMessageItem,
  AgentChatTurnItem,
} from "../../../types";
import type { LocalApprovalOverride, TerminalBubble } from "./chatPanelModel";
import type { ChatPanelScrollContext } from "./useChatPanelHistory";

export interface UseChatPanelTranscriptOptions {
  activeSessionId: string | null;
  detailSessionId: string | null;
  isTranscriptReady: boolean;
  messages: AgentChatMessageItem[];
  turns: AgentChatTurnItem[];
  liveEvents: AgentChatEventItem[];
  runtimeState: DerivedChatRuntimeState;
  transcript: ChatTranscriptEntry[];
  activeTurn: DerivedChatRuntimeState["activeTurn"];
  hasActiveTurn: boolean;
  hasMoreMessages: boolean;
  loadingOlderMessages: boolean;
  olderLoadError: string | null;
  loadEarlierMessages: () => Promise<void>;
  lastTranscriptMessageSeq: number;
  linkedQuestionId: string | null;
  localApprovalOverrides: Record<string, LocalApprovalOverride>;
  scroll: ChatPanelScrollContext;
}

export function useChatPanelTranscript({
  activeSessionId,
  detailSessionId,
  isTranscriptReady,
  messages,
  turns,
  liveEvents,
  runtimeState,
  transcript,
  activeTurn,
  hasActiveTurn,
  hasMoreMessages,
  loadingOlderMessages,
  olderLoadError,
  loadEarlierMessages,
  lastTranscriptMessageSeq,
  linkedQuestionId,
  localApprovalOverrides,
  scroll,
}: UseChatPanelTranscriptOptions) {
  const {
    transcriptRef,
    transcriptContentRef,
    topHistorySentinelRef,
    isPinnedToBottomRef,
    isProgrammaticScrollRef,
    lastProgrammaticScrollTopRef,
    prevHasActiveTurnRef,
    lastScrolledSessionRef,
    pendingScrollRestoreRef,
    scrollRestoreNonce,
    initialScrollReady,
    setInitialScrollReady,
    setShowJumpToBottom,
    pinElementToBottom,
    scheduleProgrammaticScrollReset,
  } = scroll;
  const [expandedWorkGroups, setExpandedWorkGroups] = useState<
    Record<string, boolean>
  >({});

  const toggleWorkGroup = useCallback((groupKey: string) => {
    setExpandedWorkGroups((prev) => ({
      ...prev,
      [groupKey]: !prev[groupKey],
    }));
  }, []);

  const resetExpandedWorkGroups = useCallback(() => {
    setExpandedWorkGroups({});
  }, []);

  // Map turns by agent_message_id and owner_message_id so checkpoints, tool calls,
  // and approval cards anchor chronologically inline with their producing turn.
  const turnByAgentMsgId = useMemo(() => {
    const map = new Map<string, AgentChatTurnItem>();
    for (const t of turns) {
      if (t.agent_message_id) {
        map.set(t.agent_message_id, t);
      }
    }
    return map;
  }, [turns]);

  const persistedMessageIds = useMemo(
    () => new Set(messages.map((m) => m.id)),
    [messages],
  );

  // Determine which persisted message ID anchors each turn's tool/approval cards:
  // prefer the turn's agent reply (rendered directly before the reply), otherwise
  // anchor directly after the turn's owner prompt while the turn is running/unpersisted.
  const turnCardAnchorByMsgId = useMemo(() => {
    const beforeAgent = new Map<string, string[]>();
    const afterOwner = new Map<string, string[]>();
    for (const t of turns) {
      if (t.agent_message_id && persistedMessageIds.has(t.agent_message_id)) {
        const list = beforeAgent.get(t.agent_message_id) ?? [];
        list.push(t.id);
        beforeAgent.set(t.agent_message_id, list);
      } else if (
        t.owner_message_id &&
        persistedMessageIds.has(t.owner_message_id)
      ) {
        const list = afterOwner.get(t.owner_message_id) ?? [];
        list.push(t.id);
        afterOwner.set(t.owner_message_id, list);
      }
    }
    return { beforeAgent, afterOwner };
  }, [persistedMessageIds, turns]);

  const toolCallsByTurnId = useMemo(() => {
    const map = new Map<string, ChatToolCallCardState[]>();
    for (const card of runtimeState.toolCalls) {
      if (!card.turnId) continue;
      const list = map.get(card.turnId) ?? [];
      list.push(card);
      map.set(card.turnId, list);
    }
    return map;
  }, [runtimeState.toolCalls]);

  const loadedTurnIds = useMemo(
    () => new Set(turns.map((t) => t.id)),
    [turns],
  );
  const liveSseTurnIds = useMemo(() => {
    const ids = new Set<string>();
    for (const ev of liveEvents) {
      if (ev.session_id === activeSessionId && ev.turn_id) {
        ids.add(ev.turn_id);
      }
    }
    return ids;
  }, [activeSessionId, liveEvents]);
  const activeAndQueuedTurnIds = useMemo(() => {
    const ids = new Set<string>();
    if (activeTurn) ids.add(activeTurn.id);
    for (const qt of runtimeState.queuedTurns) {
      ids.add(qt.id);
    }
    return ids;
  }, [activeTurn, runtimeState.queuedTurns]);

  const isTurnInVisibleWindow = useCallback(
    (turnId: string | undefined): boolean => {
      if (!turnId) return false;
      return (
        activeAndQueuedTurnIds.has(turnId) ||
        liveSseTurnIds.has(turnId) ||
        loadedTurnIds.has(turnId)
      );
    },
    [activeAndQueuedTurnIds, liveSseTurnIds, loadedTurnIds],
  );

  const turnsById = useMemo(
    () => new Map(turns.map((t) => [t.id, t])),
    [turns],
  );

  /**
   * Turns page in separately from messages, so a loaded turn can be older than every
   * loaded message. It waits for its own messages rather than show below newer ones.
   */
  const isTurnAwaitingHistory = useCallback(
    (turnId: string | undefined): boolean => {
      const turn = turnId ? turnsById.get(turnId) : undefined;
      const oldest = messages[0];
      if (!turn?.owner_message_id || !oldest || !hasMoreMessages) return false;
      return (
        !persistedMessageIds.has(turn.owner_message_id) &&
        !(
          turn.agent_message_id &&
          persistedMessageIds.has(turn.agent_message_id)
        ) &&
        Date.parse(turn.created_at) <= Date.parse(oldest.created_at)
      );
    },
    [hasMoreMessages, messages, persistedMessageIds, turnsById],
  );

  const reconciledTerminalBubbles = useMemo(() => {
    const items: TerminalBubble[] = [];

    for (const [turnId, status] of runtimeState.turnStatuses.entries()) {
      if (!isTerminalTurnStatus(status)) continue;
      if (!isTurnInVisibleWindow(turnId) || isTurnAwaitingHistory(turnId)) {
        continue;
      }
      const turnRecord = turnsById.get(turnId);
      if (
        turnRecord?.agent_message_id &&
        persistedMessageIds.has(turnRecord.agent_message_id)
      ) {
        continue;
      }
      const text =
        runtimeState.finalTextByTurn.get(turnId) ??
        runtimeState.streamingTextByTurn.get(turnId);
      const error = runtimeState.errorByTurn.get(turnId);
      // Without either, a turn that did not complete still shows that it ended, unless
      // its own message is on the way.
      if (
        !text &&
        !error &&
        (status === "completed" || turnRecord?.agent_message_id)
      ) {
        continue;
      }
      // Avoid duplicate fallback if a persisted agent message already has the identical final text.
      if (
        text &&
        !error &&
        messages.some((m) => m.role === "agent" && m.content === text)
      ) {
        continue;
      }
      items.push({
        turnId,
        status,
        text,
        error,
        endedAt: turnRecord?.completed_at ?? turnRecord?.created_at,
      });
    }
    return items;
  }, [
    isTurnAwaitingHistory,
    isTurnInVisibleWindow,
    messages,
    persistedMessageIds,
    runtimeState.errorByTurn,
    runtimeState.finalTextByTurn,
    runtimeState.streamingTextByTurn,
    runtimeState.turnStatuses,
    turnsById,
  ]);

  const terminalBubblesByTurnId = useMemo(
    () => new Map(reconciledTerminalBubbles.map((item) => [item.turnId, item])),
    [reconciledTerminalBubbles],
  );

  const activeStreamingText = useMemo(() => {
    if (!activeTurn) return "";
    return runtimeState.streamingTextByTurn.get(activeTurn.id) ?? "";
  }, [activeTurn, runtimeState.streamingTextByTurn]);

  const effectiveApprovals = useMemo(
    () =>
      runtimeState.approvals.map((card) => {
        const override = card.decisionCardId
          ? localApprovalOverrides[card.decisionCardId]
          : undefined;
        if (override && card.status === "pending") {
          return {
            ...card,
            status: override.status,
            reason: override.reason ?? card.reason,
          };
        }
        return card;
      }),
    [localApprovalOverrides, runtimeState.approvals],
  );

  const approvalsByTurnId = useMemo(() => {
    const map = new Map<string, ChatApprovalCardState[]>();
    for (const card of effectiveApprovals) {
      if (!card.turnId) continue;
      const list = map.get(card.turnId) ?? [];
      list.push(card);
      map.set(card.turnId, list);
    }
    return map;
  }, [effectiveApprovals]);

  // Preserve visual scroll position (zero jump) when older history pages prepend at the top.
  useLayoutEffect(() => {
    const pending = pendingScrollRestoreRef.current;
    if (!pending) return;
    pendingScrollRestoreRef.current = null;
    const el = transcriptRef.current;
    if (!el) return;
    const delta = el.scrollHeight - pending.prevScrollHeight;
    el.scrollTop = pending.prevScrollTop + Math.max(0, delta);
  }, [pendingScrollRestoreRef, scrollRestoreNonce, transcriptRef]);

  // Jump to bottom on initial session load/switch and stay pinned during live updates
  // unless the operator manually scrolled up (> 80px from bottom).
  const transcriptToolCount = runtimeState.toolCalls.length;
  const transcriptApprovalCount = effectiveApprovals.length;
  const transcriptReconciledCount = reconciledTerminalBubbles.length;
  useEffect(() => {
    if (!activeSessionId || detailSessionId !== activeSessionId) {
      return;
    }
    const el = transcriptRef.current;
    if (!el) return;
    if (lastScrolledSessionRef.current !== activeSessionId) {
      isPinnedToBottomRef.current = true;
      lastScrolledSessionRef.current = activeSessionId;
      setShowJumpToBottom(false);
      setInitialScrollReady(true);
      pinElementToBottom(el);
      return;
    }
    if (pendingScrollRestoreRef.current) {
      return;
    }
    if (isPinnedToBottomRef.current) {
      pinElementToBottom(el);
    }
  }, [
    activeSessionId,
    activeStreamingText,
    detailSessionId,
    isPinnedToBottomRef,
    lastScrolledSessionRef,
    lastTranscriptMessageSeq,
    pendingScrollRestoreRef,
    pinElementToBottom,
    setInitialScrollReady,
    setShowJumpToBottom,
    transcript.length,
    transcriptApprovalCount,
    transcriptReconciledCount,
    transcriptRef,
    transcriptToolCount,
  ]);

  // Bring a linked question into view once per link, overriding the jump to the bottom above.
  const scrolledQuestionRef = useRef<string | null>(null);
  useEffect(() => {
    if (!linkedQuestionId) {
      scrolledQuestionRef.current = null;
      return;
    }
    const linkKey = `${activeSessionId ?? ""}:${linkedQuestionId}`;
    if (!isTranscriptReady || scrolledQuestionRef.current === linkKey) return;
    const container = transcriptRef.current;
    const card = document.getElementById(questionElementId(linkedQuestionId));
    if (!container || !card) return;
    scrolledQuestionRef.current = linkKey;
    const cardRect = card.getBoundingClientRect();
    const spareHeight = container.clientHeight - cardRect.height;
    isPinnedToBottomRef.current = false;
    isProgrammaticScrollRef.current = true;
    // Center the card, or start at its top when it is taller than the transcript.
    container.scrollTop +=
      cardRect.top -
      container.getBoundingClientRect().top -
      Math.max(12, spareHeight / 2);
    lastProgrammaticScrollTopRef.current = container.scrollTop;
    setShowJumpToBottom(
      container.scrollHeight - container.scrollTop - container.clientHeight >
        80,
    );
    scheduleProgrammaticScrollReset();
  }, [
    activeSessionId,
    isPinnedToBottomRef,
    isProgrammaticScrollRef,
    isTranscriptReady,
    lastProgrammaticScrollTopRef,
    linkedQuestionId,
    scheduleProgrammaticScrollReset,
    setShowJumpToBottom,
    transcript,
    transcriptRef,
  ]);

  // Keep pinned transcript anchored to bottom across viewport resizes (e.g. composer growth,
  // compactNotice mount/unmount) and async content growth (GFM tables, code, iframe previews).
  useEffect(() => {
    if (
      !activeSessionId ||
      detailSessionId !== activeSessionId ||
      typeof ResizeObserver !== "function"
    ) {
      return;
    }
    const container = transcriptRef.current;
    const content = transcriptContentRef.current;
    if (!container) return;

    const pinIfAtBottom = () => {
      if (!isPinnedToBottomRef.current || pendingScrollRestoreRef.current) {
        return;
      }
      pinElementToBottom(container);
    };

    const observer = new ResizeObserver(pinIfAtBottom);
    observer.observe(container);
    if (content) {
      observer.observe(content);
    }
    return () => {
      observer.disconnect();
      isProgrammaticScrollRef.current = false;
      lastProgrammaticScrollTopRef.current = null;
    };
  }, [
    activeSessionId,
    detailSessionId,
    isPinnedToBottomRef,
    isProgrammaticScrollRef,
    lastProgrammaticScrollTopRef,
    pendingScrollRestoreRef,
    pinElementToBottom,
    transcriptContentRef,
    transcriptRef,
  ]);

  // Pin smoothly when an active turn settles into a terminal message while pinned.
  useEffect(() => {
    const wasActive = prevHasActiveTurnRef.current;
    prevHasActiveTurnRef.current = hasActiveTurn;
    if (
      wasActive &&
      !hasActiveTurn &&
      isPinnedToBottomRef.current &&
      !pendingScrollRestoreRef.current
    ) {
      const el = transcriptRef.current;
      if (el) {
        pinElementToBottom(el);
        const rafId = window.requestAnimationFrame(() => {
          if (isPinnedToBottomRef.current && !pendingScrollRestoreRef.current) {
            pinElementToBottom(el);
          } else {
            isProgrammaticScrollRef.current = false;
            lastProgrammaticScrollTopRef.current = null;
          }
        });
        return () => {
          window.cancelAnimationFrame(rafId);
          isProgrammaticScrollRef.current = false;
          lastProgrammaticScrollTopRef.current = null;
        };
      }
    }
    return undefined;
  }, [
    hasActiveTurn,
    isPinnedToBottomRef,
    isProgrammaticScrollRef,
    lastProgrammaticScrollTopRef,
    pendingScrollRestoreRef,
    pinElementToBottom,
    prevHasActiveTurnRef,
    transcriptRef,
  ]);

  // Reverse-infinite scroll: observe top sentinel ONLY after initial jump-to-bottom completes
  // and pause automatic retries whenever a load error is active until the operator clicks retry.
  useEffect(() => {
    if (
      !initialScrollReady ||
      !hasMoreMessages ||
      loadingOlderMessages ||
      Boolean(olderLoadError) ||
      typeof IntersectionObserver !== "function"
    ) {
      return;
    }
    const root = transcriptRef.current;
    const sentinel = topHistorySentinelRef.current;
    if (!root || !sentinel) {
      return;
    }
    const observer = new IntersectionObserver(
      (entries) => {
        if (entries.some((entry) => entry.isIntersecting)) {
          void loadEarlierMessages();
        }
      },
      { root, rootMargin: "160px 0px 0px 0px" },
    );
    observer.observe(sentinel);
    return () => observer.disconnect();
  }, [
    hasMoreMessages,
    initialScrollReady,
    loadEarlierMessages,
    loadingOlderMessages,
    olderLoadError,
    topHistorySentinelRef,
    transcriptRef,
  ]);

  return {
    expandedWorkGroups,
    toggleWorkGroup,
    resetExpandedWorkGroups,
    turnByAgentMsgId,
    turnCardAnchorByMsgId,
    toolCallsByTurnId,
    turnsById,
    isTurnInVisibleWindow,
    isTurnAwaitingHistory,
    reconciledTerminalBubbles,
    terminalBubblesByTurnId,
    activeStreamingText,
    effectiveApprovals,
    approvalsByTurnId,
  };
}
