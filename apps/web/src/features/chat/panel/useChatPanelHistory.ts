import {
  useCallback,
  useEffect,
  useMemo,
  useRef,
  useState,
  type MutableRefObject,
  type RefObject,
} from "react";
import { ApiError } from "../../../api/client";
import { useWorkspaceApi } from "../../../api/workspace";
import type {
  AgentChatMessageItem,
  AgentChatSessionDetailResponse,
  AgentChatTurnItem,
  ChatTurnListResponse,
} from "../../../types";
import { INITIAL_CHAT_HISTORY_PAGE_SIZE } from "./chatPanelModel";

export interface ChatPanelScrollContext {
  transcriptRef: RefObject<HTMLDivElement | null>;
  transcriptContentRef: RefObject<HTMLDivElement | null>;
  topHistorySentinelRef: RefObject<HTMLDivElement | null>;
  isPinnedToBottomRef: MutableRefObject<boolean>;
  isProgrammaticScrollRef: MutableRefObject<boolean>;
  lastProgrammaticScrollTopRef: MutableRefObject<number | null>;
  prevHasActiveTurnRef: MutableRefObject<boolean>;
  lastScrolledSessionRef: MutableRefObject<string | null>;
  pendingScrollRestoreRef: MutableRefObject<{
    prevScrollHeight: number;
    prevScrollTop: number;
  } | null>;
  scrollRestoreNonce: number;
  initialScrollReady: boolean;
  setInitialScrollReady: (ready: boolean) => void;
  setShowJumpToBottom: (show: boolean) => void;
  pinElementToBottom: (el: HTMLDivElement) => void;
  scheduleProgrammaticScrollReset: () => void;
}

export interface UseChatPanelHistoryOptions {
  activeSessionId: string | null;
  orgId?: string;
  detailData: AgentChatSessionDetailResponse | undefined;
  turnsData: ChatTurnListResponse | undefined;
  isMountedRef: RefObject<boolean>;
  activeSessionIdRef: RefObject<string | null>;
}

export function useChatPanelHistory({
  activeSessionId,
  orgId,
  detailData,
  turnsData,
  isMountedRef,
  activeSessionIdRef,
}: UseChatPanelHistoryOptions) {
  const api = useWorkspaceApi();

  // Sticky-bottom transcript scroll & reverse-infinite history pagination state/refs
  const transcriptRef = useRef<HTMLDivElement | null>(null);
  const transcriptContentRef = useRef<HTMLDivElement | null>(null);
  const topHistorySentinelRef = useRef<HTMLDivElement | null>(null);
  const isPinnedToBottomRef = useRef<boolean>(true);
  const isProgrammaticScrollRef = useRef<boolean>(false);
  const lastProgrammaticScrollTopRef = useRef<number | null>(null);
  const programmaticScrollRafRef = useRef<number | null>(null);
  const prevHasActiveTurnRef = useRef<boolean>(false);
  const lastScrolledSessionRef = useRef<string | null>(null);
  const [initialScrollReady, setInitialScrollReady] = useState(false);
  const [showJumpToBottom, setShowJumpToBottom] = useState(false);

  const scheduleProgrammaticScrollReset = useCallback(() => {
    if (programmaticScrollRafRef.current !== null) {
      window.cancelAnimationFrame(programmaticScrollRafRef.current);
    }
    programmaticScrollRafRef.current = window.requestAnimationFrame(() => {
      programmaticScrollRafRef.current = null;
      isProgrammaticScrollRef.current = false;
      lastProgrammaticScrollTopRef.current = null;
    });
  }, []);

  const pinElementToBottom = useCallback(
    (el: HTMLDivElement) => {
      isProgrammaticScrollRef.current = true;
      el.scrollTop = el.scrollHeight;
      lastProgrammaticScrollTopRef.current = el.scrollTop;
      scheduleProgrammaticScrollReset();
    },
    [scheduleProgrammaticScrollReset],
  );

  const [loadedMessagesById, setLoadedMessagesById] = useState<
    Record<string, AgentChatMessageItem>
  >({});
  const [olderMessagesHasMore, setOlderMessagesHasMore] = useState<
    boolean | null
  >(null);
  const [olderMessagesOldestSeq, setOlderMessagesOldestSeq] = useState<
    number | null
  >(null);
  const [loadingOlderMessages, setLoadingOlderMessages] = useState(false);
  const [olderLoadError, setOlderLoadError] = useState<string | null>(null);
  const [loadedTurnsById, setLoadedTurnsById] = useState<
    Record<string, AgentChatTurnItem>
  >({});
  const [olderTurnsHasMore, setOlderTurnsHasMore] = useState<boolean | null>(
    null,
  );
  const [olderTurnsOldestSeq, setOlderTurnsOldestSeq] = useState<number | null>(
    null,
  );
  const [scrollRestoreNonce, setScrollRestoreNonce] = useState(0);
  const loadingOlderRef = useRef(false);
  const olderLoadEpochRef = useRef(0);
  const loadedMessageIdsRef = useRef<Set<string>>(new Set());
  const loadedTurnIdsRef = useRef<Set<string>>(new Set());
  const pendingScrollRestoreRef = useRef<{
    prevScrollHeight: number;
    prevScrollTop: number;
  } | null>(null);

  const cancelProgrammaticScroll = useCallback(() => {
    if (programmaticScrollRafRef.current !== null) {
      window.cancelAnimationFrame(programmaticScrollRafRef.current);
      programmaticScrollRafRef.current = null;
    }
    isProgrammaticScrollRef.current = false;
  }, []);

  const scrollTranscriptToBottom = useCallback(() => {
    const el = transcriptRef.current;
    if (!el) return;
    isPinnedToBottomRef.current = true;
    setShowJumpToBottom(false);
    pinElementToBottom(el);
  }, [pinElementToBottom]);

  function handleTranscriptScroll() {
    const el = transcriptRef.current;
    if (!el) return;
    const distanceFromBottom = el.scrollHeight - el.scrollTop - el.clientHeight;
    if (isProgrammaticScrollRef.current) {
      if (
        distanceFromBottom <= 80 ||
        el.scrollTop === lastProgrammaticScrollTopRef.current
      ) {
        return;
      }
      isProgrammaticScrollRef.current = false;
      lastProgrammaticScrollTopRef.current = null;
    }
    const pinned = distanceFromBottom <= 80;
    isPinnedToBottomRef.current = pinned;
    setShowJumpToBottom(!pinned);
  }

  // Fold fetched latest-window messages into the monotonic session map so refetches
  // overwrite fresher records by ID without dropping previously loaded middle/older pages.
  useEffect(() => {
    if (!activeSessionId || detailData?.session.id !== activeSessionId) {
      return;
    }
    const incoming = detailData.messages;
    if (incoming.length === 0) return;
    setLoadedMessagesById((prev) => {
      let changed = false;
      const next: Record<string, AgentChatMessageItem> = {};
      for (const [id, msg] of Object.entries(prev)) {
        if (msg.session_id === activeSessionId) {
          next[id] = msg;
        } else {
          changed = true;
        }
      }
      for (const msg of incoming) {
        if (next[msg.id] !== msg) {
          next[msg.id] = msg;
          changed = true;
        }
      }
      return changed ? next : prev;
    });
  }, [activeSessionId, detailData]);

  useEffect(() => {
    if (!activeSessionId || turnsData?.session_id !== activeSessionId) {
      return;
    }
    const incoming = turnsData.turns;
    if (incoming.length === 0) return;
    setLoadedTurnsById((prev) => {
      let changed = false;
      const next: Record<string, AgentChatTurnItem> = {};
      for (const [id, turn] of Object.entries(prev)) {
        if (turn.session_id === activeSessionId) {
          next[id] = turn;
        } else {
          changed = true;
        }
      }
      for (const turn of incoming) {
        if (next[turn.id] !== turn) {
          next[turn.id] = turn;
          changed = true;
        }
      }
      return changed ? next : prev;
    });
  }, [activeSessionId, turnsData]);

  // Monotonic union of all loaded messages/turns for the active session, sorted chronologically.
  const messages: AgentChatMessageItem[] = useMemo(() => {
    const latestPage =
      detailData?.session.id === activeSessionId ? detailData.messages : [];
    const byId = new Map<string, AgentChatMessageItem>();
    for (const msg of Object.values(loadedMessagesById)) {
      if (msg.session_id === activeSessionId) {
        byId.set(msg.id, msg);
      }
    }
    for (const msg of latestPage) {
      byId.set(msg.id, msg);
    }
    return Array.from(byId.values()).sort((a, b) => a.seq - b.seq);
  }, [activeSessionId, detailData, loadedMessagesById]);

  const turns: AgentChatTurnItem[] = useMemo(() => {
    const latestPage =
      turnsData?.session_id === activeSessionId ? turnsData.turns : [];
    const byId = new Map<string, AgentChatTurnItem>();
    for (const turn of Object.values(loadedTurnsById)) {
      if (turn.session_id === activeSessionId) {
        byId.set(turn.id, turn);
      }
    }
    for (const turn of latestPage) {
      byId.set(turn.id, turn);
    }
    return Array.from(byId.values()).sort((a, b) => a.turn_seq - b.turn_seq);
  }, [activeSessionId, loadedTurnsById, turnsData]);

  useEffect(() => {
    loadedMessageIdsRef.current = new Set(messages.map((m) => m.id));
  }, [messages]);

  useEffect(() => {
    loadedTurnIdsRef.current = new Set(turns.map((t) => t.id));
  }, [turns]);

  // Reset sticky-bottom scroll pinning and paginated older history on session or org change.
  useEffect(() => {
    olderLoadEpochRef.current += 1;
    loadingOlderRef.current = false;
    pendingScrollRestoreRef.current = null;
    loadedMessageIdsRef.current = new Set();
    loadedTurnIdsRef.current = new Set();
    isPinnedToBottomRef.current = true;
    lastScrolledSessionRef.current = null;
    setInitialScrollReady(false);
    setShowJumpToBottom(false);
    setLoadedMessagesById({});
    setOlderMessagesHasMore(null);
    setOlderMessagesOldestSeq(null);
    setLoadingOlderMessages(false);
    setOlderLoadError(null);
    setLoadedTurnsById({});
    setOlderTurnsHasMore(null);
    setOlderTurnsOldestSeq(null);
  }, [activeSessionId, orgId]);

  const oldestMessageSeq = useMemo(() => {
    const firstLoadedSeq = messages[0]?.seq ?? null;
    if (olderMessagesOldestSeq !== null && firstLoadedSeq !== null) {
      return Math.min(olderMessagesOldestSeq, firstLoadedSeq);
    }
    if (olderMessagesOldestSeq !== null) {
      return olderMessagesOldestSeq;
    }
    if (firstLoadedSeq !== null) {
      return firstLoadedSeq;
    }
    return detailData?.session.id === activeSessionId
      ? (detailData.oldest_seq ?? null)
      : null;
  }, [activeSessionId, detailData, messages, olderMessagesOldestSeq]);

  const hasMoreMessages =
    olderMessagesHasMore !== null
      ? olderMessagesHasMore
      : oldestMessageSeq !== null && oldestMessageSeq <= 1
        ? false
        : Boolean(
            detailData?.session.id === activeSessionId && detailData?.has_more,
          );

  const oldestTurnSeq = useMemo(() => {
    const firstLoadedTurnSeq = turns[0]?.turn_seq ?? null;
    if (olderTurnsOldestSeq !== null && firstLoadedTurnSeq !== null) {
      return Math.min(olderTurnsOldestSeq, firstLoadedTurnSeq);
    }
    if (olderTurnsOldestSeq !== null) {
      return olderTurnsOldestSeq;
    }
    if (firstLoadedTurnSeq !== null) {
      return firstLoadedTurnSeq;
    }
    return turnsData?.session_id === activeSessionId
      ? (turnsData.oldest_turn_seq ?? null)
      : null;
  }, [activeSessionId, olderTurnsOldestSeq, turns, turnsData]);

  const hasMoreTurns =
    olderTurnsHasMore !== null
      ? olderTurnsHasMore
      : oldestTurnSeq !== null && oldestTurnSeq <= 1
        ? false
        : Boolean(
            turnsData?.session_id === activeSessionId && turnsData?.has_more,
          );

  const loadEarlierMessages = useCallback(async () => {
    const targetSessionId = activeSessionId;
    if (
      !targetSessionId ||
      loadingOlderRef.current ||
      !hasMoreMessages ||
      oldestMessageSeq === null ||
      oldestMessageSeq <= 1
    ) {
      return;
    }
    const requestOrgId = orgId;
    const epoch = olderLoadEpochRef.current;
    loadingOlderRef.current = true;
    setLoadingOlderMessages(true);
    setOlderLoadError(null);

    try {
      const messagesPromise = api.getChatSession(targetSessionId, {
        orgId: requestOrgId,
        limit: INITIAL_CHAT_HISTORY_PAGE_SIZE,
        beforeSeq: oldestMessageSeq,
      });
      const turnsPromise =
        hasMoreTurns && oldestTurnSeq !== null && oldestTurnSeq > 1
          ? api
              .listChatTurns(targetSessionId, {
                orgId: requestOrgId,
                limit: INITIAL_CHAT_HISTORY_PAGE_SIZE,
                beforeTurnSeq: oldestTurnSeq,
              })
              .catch(() => null)
          : Promise.resolve(null);

      const [detailRes, turnsRes] = await Promise.all([
        messagesPromise,
        turnsPromise,
      ]);

      if (
        !isMountedRef.current ||
        olderLoadEpochRef.current !== epoch ||
        activeSessionIdRef.current !== targetSessionId
      ) {
        return;
      }

      const hasUnseenOlderMessages = detailRes.messages.some(
        (msg) => !loadedMessageIdsRef.current.has(msg.id),
      );
      const hasUnseenOlderTurns = Boolean(
        turnsRes?.turns.some((turn) => !loadedTurnIdsRef.current.has(turn.id)),
      );

      if (hasUnseenOlderMessages || hasUnseenOlderTurns) {
        isPinnedToBottomRef.current = false;
        const el = transcriptRef.current;
        if (el) {
          pendingScrollRestoreRef.current = {
            prevScrollHeight: el.scrollHeight,
            prevScrollTop: el.scrollTop,
          };
          setScrollRestoreNonce((n) => n + 1);
        }
      }

      if (detailRes.messages.length > 0) {
        setLoadedMessagesById((prev) => {
          let changed = false;
          const next = { ...prev };
          for (const msg of detailRes.messages) {
            if (!next[msg.id]) {
              next[msg.id] = msg;
              changed = true;
            }
          }
          return changed ? next : prev;
        });
      }
      setOlderMessagesHasMore(
        Boolean(detailRes.has_more && detailRes.messages.length > 0),
      );
      setOlderMessagesOldestSeq(
        detailRes.oldest_seq ??
          detailRes.messages[0]?.seq ??
          oldestMessageSeq,
      );

      if (turnsRes) {
        if (turnsRes.turns.length > 0) {
          setLoadedTurnsById((prev) => {
            let changed = false;
            const next = { ...prev };
            for (const turn of turnsRes.turns) {
              if (!next[turn.id]) {
                next[turn.id] = turn;
                changed = true;
              }
            }
            return changed ? next : prev;
          });
        }
        setOlderTurnsHasMore(
          Boolean(turnsRes.has_more && turnsRes.turns.length > 0),
        );
        setOlderTurnsOldestSeq(
          turnsRes.oldest_turn_seq ??
            turnsRes.turns[0]?.turn_seq ??
            oldestTurnSeq,
        );
      }
    } catch (err) {
      if (
        isMountedRef.current &&
        olderLoadEpochRef.current === epoch &&
        activeSessionIdRef.current === targetSessionId
      ) {
        setOlderLoadError(
          err instanceof ApiError
            ? err.message
            : "Unable to load earlier messages.",
        );
      }
    } finally {
      if (olderLoadEpochRef.current === epoch) {
        loadingOlderRef.current = false;
        if (isMountedRef.current) {
          setLoadingOlderMessages(false);
        }
      }
    }
  }, [
    activeSessionId,
    activeSessionIdRef,
    api,
    hasMoreMessages,
    hasMoreTurns,
    isMountedRef,
    oldestMessageSeq,
    oldestTurnSeq,
    orgId,
  ]);

  const lastTranscriptMessageSeq = messages[messages.length - 1]?.seq ?? 0;

  const scroll: ChatPanelScrollContext = {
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
  };

  return {
    scroll,
    transcriptRef,
    transcriptContentRef,
    topHistorySentinelRef,
    showJumpToBottom,
    cancelProgrammaticScroll,
    scrollTranscriptToBottom,
    handleTranscriptScroll,
    messages,
    turns,
    hasMoreMessages,
    loadingOlderMessages,
    olderLoadError,
    loadEarlierMessages,
    lastTranscriptMessageSeq,
  };
}
