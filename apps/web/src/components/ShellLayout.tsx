import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { Link, Outlet, useRouterState } from "@tanstack/react-router";
import type { ChatStreamState } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import {
  isSessionAttentionOrUnread,
  mergeOrgStreamEvent,
  reconcileOrgChatEvent,
  sessionNeedsInput,
} from "../lib/chatRuntime";
import {
  GlobalChatStreamContext,
  type SessionEventClearWatermark,
} from "../lib/globalChatStream";
import {
  approvalAffectsInbox,
  approvalHasDecisionCard,
  createCommsStreamHub,
  GlobalCommsStreamContext,
  messageQueuesTurns,
  snapshotRoom,
  type CommsStreamListener,
  type ScheduleRoomsRefresh,
} from "../lib/globalCommsStream";
import {
  CHAT_WORKSPACE_TITLES,
  chatWorkspaceSection,
  DEFAULT_RETURN_TARGET,
  returnTargetFor,
  ShellWorkspaceContext,
} from "../lib/chatWorkspace";
import { roomNeedsAttention } from "../lib/commsRooms";
import { initialAiDrawerOpen } from "../lib/layout";
import { liveUpdatesHealth } from "../lib/liveUpdates";
import { isServerMeta } from "../lib/meta";
import {
  createQueryRefresher,
  refetchAfterTransientError,
  wasRefused,
} from "../lib/queryRefresher";
import { createStreamGreeting } from "../lib/streamGreeting";
import type { NavSection, OrgChatStreamEvent } from "../types";
import { AiDrawer } from "./AiDrawer";
import { BrandMark } from "./BrandMark";
import { ChatWorkspaceHeader } from "./ChatWorkspace";
import { GlobalSearch } from "./GlobalSearch";
import { LiveUpdatesNotice } from "./LiveUpdatesNotice";
import { QuickAddModal } from "./QuickAddModal";

const NAV_ITEMS: readonly {
  id: NavSection;
  label: string;
  to:
    | "/dashboard"
    | "/board"
    | "/chat"
    | "/inbox"
    | "/agents"
    | "/routines"
    | "/projects"
    | "/products"
    | "/settings";
}[] = [
  { id: "dashboard", label: "Dashboard", to: "/dashboard" },
  { id: "board", label: "Board", to: "/board" },
  { id: "chat", label: "Chat", to: "/chat" },
  { id: "inbox", label: "Inbox", to: "/inbox" },
  { id: "agents", label: "Agents & Teams", to: "/agents" },
  { id: "routines", label: "Routines", to: "/routines" },
  { id: "projects", label: "Projects", to: "/projects" },
  { id: "products", label: "Products", to: "/products" },
  { id: "settings", label: "Settings", to: "/settings" },
];

function deriveRunningStateFromOrgEvent(
  event: OrgChatStreamEvent,
): boolean | null {
  if (event.kind === "turn_steered") {
    return true;
  }
  if (event.kind === "approval_requested") {
    return false;
  }
  switch (event.turn_status) {
    case "queued":
    case "running":
      return true;
    case "completed":
    case "interrupted":
    case "failed":
    case "unavailable":
      return false;
    default:
      break;
  }
  switch (event.kind) {
    case "turn_queued":
    case "turn_started":
    case "turn_running":
      return true;
    case "turn_completed":
    case "turn_interrupted":
    case "turn_failed":
      return false;
    case "session_snapshot":
      return false;
    default:
      return null;
  }
}

export function ShellLayout() {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();
  const pathname = useRouterState({
    select: (state) => state.location.pathname,
  });
  const locationSearch = useRouterState({
    select: (state) => state.location.search as Record<string, unknown>,
  });

  const chatSection = chatWorkspaceSection(pathname, locationSearch);
  const workspaceTitle = chatSection ? CHAT_WORKSPACE_TITLES[chatSection] : null;
  useEffect(() => {
    if (!workspaceTitle) return;
    const previousTitle = document.title;
    document.title = workspaceTitle;
    return () => {
      document.title = previousTitle;
    };
  }, [workspaceTitle]);

  const [backTarget, setBackTarget] = useState(DEFAULT_RETURN_TARGET);
  useEffect(() => {
    const target = returnTargetFor(pathname, locationSearch);
    if (target) setBackTarget(target);
  }, [locationSearch, pathname]);

  const [aiOpen, setAiOpen] = useState(() =>
    initialAiDrawerOpen(
      typeof window === "undefined" ? undefined : window.innerWidth,
    ),
  );
  const [quickAddOpen, setQuickAddOpen] = useState(false);
  const [liveChatBadgeEvents, setLiveChatBadgeEvents] = useState<
    Record<string, OrgChatStreamEvent>
  >({});
  const [runningSessionIds, setRunningSessionIds] = useState<
    Record<string, boolean>
  >({});

  const metaQuery = useQuery({
    queryKey: ["server-meta"],
    queryFn: ({ signal }) => api.getMeta(signal),
    staleTime: 60_000,
    retry: false,
  });

  // One failed read must not say "API offline" for good: any other answer from the server
  // shows that it is back, so ask again. This watches the cache itself, since an answer can
  // arrive before the failure is rendered, or while the server is being asked.
  const { refetch: refetchMeta } = metaQuery;
  useEffect(() => {
    let hasAnsweredSince = false;
    return queryClient.getQueryCache().subscribe((event) => {
      if (event.type !== "updated") return;
      const { action, query } = event;
      if (query.queryKey[0] === "server-meta") {
        if (action.type === "fetch") hasAnsweredSince = false;
      } else if (action.type === "success" && !action.manual) {
        hasAnsweredSince = true;
      }
      if (!hasAnsweredSince) return;
      const meta = queryClient.getQueryState(["server-meta"]);
      // Asking resets the flag, so answers that arrive together ask only once.
      if (meta?.status === "error" && meta.fetchStatus === "idle") {
        void refetchMeta();
      }
    });
  }, [queryClient, refetchMeta]);

  const dashboardQuery = useQuery({
    queryKey: ["dashboard"],
    queryFn: ({ signal }) => api.getDashboard(undefined, signal),
    staleTime: 15_000,
    refetchInterval: 20_000,
    refetchIntervalInBackground: false,
    retry: false,
  });

  const dashboard = dashboardQuery.data;

  // Stable query key avoids boot double-fetch when dashboardQuery resolves,
  // and `include_archived: true` ensures archived sessions never inflate the badge.
  const chatSessionsBadgeQuery = useQuery({
    queryKey: ["chat-sessions", "shell-badge"],
    queryFn: ({ signal }) =>
      api.listChatSessions({ include_archived: true }, signal),
    staleTime: 15_000,
    refetchInterval: refetchAfterTransientError,
    retry: false,
  });

  const commsRoomsBadgeQuery = useQuery({
    queryKey: ["comms-rooms", "shell-badge"],
    queryFn: async ({ signal }) => {
      const lists = await Promise.all([
        api.listCommsRooms({ status: "needs_owner_input" }, signal),
        api.listCommsRooms({ status: "paused" }, signal),
        // An active room can still have an unanswered question or a pending approval.
        api.listCommsRooms({ status: "active" }, signal),
      ]);
      // Counts rooms, not questions or approvals, so one room is never counted twice.
      const attentionIds = new Set(
        lists
          .flatMap((list) => list.rooms)
          .filter(roomNeedsAttention)
          .map((room) => room.id),
      );
      return {
        org_id: lists.find((list) => list.org_id)?.org_id,
        attentionCount: attentionIds.size,
      };
    },
    staleTime: 15_000,
    refetchInterval: 20_000,
    refetchIntervalInBackground: false,
    retry: false,
  });

  const commsAttentionCount = commsRoomsBadgeQuery.data?.attentionCount ?? 0;

  // Whichever answers, so that one failed and one hanging request do not hold up live updates.
  const resolvedOrgId =
    dashboard?.org_id ??
    chatSessionsBadgeQuery.data?.org_id ??
    commsRoomsBadgeQuery.data?.org_id;

  const knownSessionIdsRef = useRef<Set<string>>(new Set());
  const latestRunningSeqRef = useRef<Record<string, number>>({});
  const activeTurnIdsBySessionRef = useRef<Record<string, Set<string>>>({});
  const prevScopeRef = useRef<{ api: typeof api; orgId: string | undefined }>({
    api,
    orgId: resolvedOrgId,
  });
  useEffect(() => {
    knownSessionIdsRef.current = new Set(
      (chatSessionsBadgeQuery.data?.sessions ?? []).map((s) => s.id),
    );
  }, [chatSessionsBadgeQuery.data?.sessions]);

  const queryRefresher = useMemo(
    () => createQueryRefresher(queryClient),
    [queryClient],
  );

  // The Dashboard shows both Inbox counts and who is busy. One timer serves both, so that
  // refreshing them together fetches it once.
  const dashboardRefreshTimerRef = useRef<number | null>(null);
  const inboxRefreshDueRef = useRef(false);
  const agentsRefreshDueRef = useRef(false);
  const scheduleDashboardRefresh = useCallback(() => {
    if (dashboardRefreshTimerRef.current !== null) return;
    dashboardRefreshTimerRef.current = window.setTimeout(() => {
      dashboardRefreshTimerRef.current = null;
      queryRefresher.refresh(["dashboard"]);
      if (inboxRefreshDueRef.current) {
        inboxRefreshDueRef.current = false;
        queryRefresher.refresh(["inbox"]);
      }
      if (agentsRefreshDueRef.current) {
        agentsRefreshDueRef.current = false;
        queryRefresher.refresh(["agents-teams"]);
      }
    }, 300);
  }, [queryRefresher]);

  // Turns starting and ending change who is busy, on the Dashboard and in Agents & Teams.
  const schedulePresenceRefresh = useCallback(() => {
    agentsRefreshDueRef.current = true;
    scheduleDashboardRefresh();
  }, [scheduleDashboardRefresh]);

  const refreshInboxCounts = useCallback(() => {
    // Makes up for a refresh of the Inbox that is still scheduled, too.
    inboxRefreshDueRef.current = false;
    queryRefresher.refresh(["inbox"]);
    scheduleDashboardRefresh();
  }, [queryRefresher, scheduleDashboardRefresh]);

  // For when the Inbox may have changed unseen, which a burst of snapshots can report.
  const scheduleInboxRefresh = useCallback(() => {
    inboxRefreshDueRef.current = true;
    scheduleDashboardRefresh();
  }, [scheduleDashboardRefresh]);

  const commsRefreshTimerRef = useRef<number | null>(null);
  const refusedRoomsRefreshDueRef = useRef(false);
  const scheduleCommsRoomsRefresh = useCallback<ScheduleRoomsRefresh>(
    ({ skipRefused = false } = {}) => {
      if (!skipRefused) refusedRoomsRefreshDueRef.current = true;
      if (commsRefreshTimerRef.current !== null) return;
      commsRefreshTimerRef.current = window.setTimeout(() => {
        commsRefreshTimerRef.current = null;
        const includesRefused = refusedRoomsRefreshDueRef.current;
        refusedRoomsRefreshDueRef.current = false;
        void queryClient.invalidateQueries({
          queryKey: ["comms-rooms"],
          predicate: (query) => includesRefused || !wasRefused(query),
        });
      }, 250);
    },
    [queryClient],
  );

  const cancelScheduledRefreshes = useCallback(() => {
    for (const timerRef of [commsRefreshTimerRef, dashboardRefreshTimerRef]) {
      if (timerRef.current !== null) {
        window.clearTimeout(timerRef.current);
        timerRef.current = null;
      }
    }
    inboxRefreshDueRef.current = false;
    agentsRefreshDueRef.current = false;
    refusedRoomsRefreshDueRef.current = false;
    queryRefresher.cancel();
  }, [queryRefresher]);
  useEffect(() => cancelScheduledRefreshes, [cancelScheduledRefreshes]);

  // Clear live SSE overlays, scheduled refreshes & active turn running state only on genuine
  // API/org switches (NOT on the initial boot transition `undefined -> orgId`).
  useEffect(() => {
    const prev = prevScopeRef.current;
    const apiChanged = prev.api !== api;
    const orgSwitched =
      prev.orgId !== undefined &&
      resolvedOrgId !== undefined &&
      prev.orgId !== resolvedOrgId;
    prevScopeRef.current = { api, orgId: resolvedOrgId };
    if (apiChanged || orgSwitched) {
      cancelScheduledRefreshes();
      latestRunningSeqRef.current = {};
      activeTurnIdsBySessionRef.current = {};
      setLiveChatBadgeEvents({});
      setRunningSessionIds({});
    }
  }, [api, cancelScheduledRefreshes, resolvedOrgId]);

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

  const chatAttentionCount = useMemo(() => {
    const sessions = chatSessionsBadgeQuery.data?.sessions ?? [];
    const seenIds = new Set<string>();
    const nowMs = Date.now();
    let count = 0;

    for (const session of sessions) {
      seenIds.add(session.id);
      const merged = reconcileOrgChatEvent(
        session,
        liveChatBadgeEvents[session.id],
      );
      if (isSessionAttentionOrUnread(merged, nowMs)) {
        count += 1;
      }
    }

    for (const [sessionId, live] of Object.entries(liveChatBadgeEvents)) {
      if (seenIds.has(sessionId)) continue;
      const snoozed =
        Boolean(live.snoozed_until) && Date.parse(live.snoozed_until!) > nowMs;
      const unread =
        live.unread_count ??
        Math.max(0, live.latest_event_seq - live.last_read_seq);
      if (
        !snoozed &&
        (live.needs_attention ||
          sessionNeedsInput(live) ||
          unread > 0)
      ) {
        count += 1;
      }
    }
    return count;
  }, [chatSessionsBadgeQuery.data?.sessions, liveChatBadgeEvents]);

  const serverMeta =
    metaQuery.data && isServerMeta(metaQuery.data) ? metaQuery.data : null;
  const attentionCount = dashboard?.attention.total_attention_count ?? 0;
  const conversationAttentionCount = chatAttentionCount + commsAttentionCount;
  const orgName = dashboard?.org_name;

  const liveUpdates = liveUpdatesHealth(chatStreamState, commsStreamState);

  const shellWorkspaceValue = useMemo(
    () => ({
      chatAttentionCount,
      commsAttentionCount,
      inboxAttentionCount: attentionCount,
      orgName,
      backTarget,
      liveUpdates,
    }),
    [
      attentionCount,
      backTarget,
      chatAttentionCount,
      commsAttentionCount,
      liveUpdates,
      orgName,
    ],
  );

  return (
    <div className={`app-shell${chatSection ? " is-chat-workspace" : ""}`}>
      {chatSection ? null : (
        <header className="topbar">
          <Link to="/dashboard" className="brand">
            <BrandMark />
            <span className="brand-name">Dispatch</span>
            {dashboard?.org_name ? (
              <>
                <span className="brand-sep" aria-hidden="true" />
                <span className="brand-org" title={dashboard.org_name}>
                  {dashboard.org_name}
                </span>
              </>
            ) : null}
          </Link>

          <GlobalSearch />

          <div className="topbar-actions">
            <button
              type="button"
              className="btn topbar-btn"
              onClick={() => setQuickAddOpen(true)}
            >
              + Quick Add
            </button>
            <button
              type="button"
              className={`btn topbar-btn btn-ai${aiOpen ? " is-active" : ""}`}
              aria-expanded={aiOpen}
              aria-controls="ai-assistant-drawer"
              onClick={() => setAiOpen((open) => !open)}
            >
              <svg
                width="13"
                height="13"
                viewBox="0 0 16 16"
                fill="none"
                aria-hidden="true"
              >
                <path
                  d="M8 2.25 9.35 6.65 13.75 8 9.35 9.35 8 13.75 6.65 9.35 2.25 8 6.65 6.65 8 2.25Z"
                  stroke="currentColor"
                  strokeWidth="1.35"
                  strokeLinejoin="round"
                />
              </svg>
              <span>AI</span>
            </button>
          </div>
        </header>
      )}

      <div className="workspace-body">
        {chatSection ? null : (
          <aside className="sidebar">
            <nav className="nav-list" aria-label="Primary navigation">
              {NAV_ITEMS.map((item) => {
                const isActive =
                  pathname === item.to ||
                  (item.to === "/board" && pathname === "/");
                return (
                  <Link
                    key={item.id}
                    to={item.to}
                    className={`nav-item${isActive ? " active" : ""}`}
                    aria-current={isActive ? "page" : undefined}
                  >
                    <span>{item.label}</span>
                    {item.id === "chat" && conversationAttentionCount > 0 ? (
                      <span
                        className="nav-badge"
                        aria-label={`${conversationAttentionCount} need attention: ${chatAttentionCount} in Direct, ${commsAttentionCount} in Rooms`}
                      >
                        {conversationAttentionCount}
                      </span>
                    ) : null}
                    {item.id === "inbox" && attentionCount > 0 ? (
                      <span
                        className="nav-badge"
                        aria-label={
                          attentionCount === 1
                            ? "1 item needs attention"
                            : `${attentionCount} items need attention`
                        }
                      >
                        {attentionCount}
                      </span>
                    ) : null}
                  </Link>
                );
              })}
            </nav>

            <LiveUpdatesNotice health={liveUpdates} />

            <div className="sidebar-status">
              <div className="status-row">
                <span
                  className={`status-dot${serverMeta ? " online" : ""}`}
                  aria-hidden="true"
                />
                <span>
                  {serverMeta
                    ? `API v${serverMeta.version}`
                    : "API offline (fallback)"}
                </span>
              </div>
              {serverMeta ? (
                <span>
                  Store: {serverMeta.object_store_backend} · OIDC:{" "}
                  {serverMeta.oidc_configured ? "configured" : "pending"}
                </span>
              ) : (
                <span>Connect dispatch-server on :8080</span>
              )}
            </div>
          </aside>
        )}

        {/* Keeps its place in the tree on every route, so views and streams never remount. */}
        <main
          className={`main-pane${
            chatSection ? ` chat-workspace is-${chatSection}` : ""
          }`}
        >
          <ShellWorkspaceContext.Provider value={shellWorkspaceValue}>
            {chatSection ? <ChatWorkspaceHeader section={chatSection} /> : null}
            <GlobalChatStreamContext.Provider value={globalChatStreamValue}>
              <GlobalCommsStreamContext.Provider value={globalCommsStreamValue}>
                <Outlet />
              </GlobalCommsStreamContext.Provider>
            </GlobalChatStreamContext.Provider>
          </ShellWorkspaceContext.Provider>
        </main>

        <AiDrawer
          open={aiOpen && !chatSection}
          onClose={() => setAiOpen(false)}
          serverMeta={serverMeta}
          dashboard={dashboard}
          workspaceContext={{
            route: pathname,
            ticket_id:
              typeof locationSearch?.ticket === "string"
                ? locationSearch.ticket
                : undefined,
            project_id:
              typeof locationSearch?.projectId === "string"
                ? locationSearch.projectId
                : undefined,
            product_id:
              typeof locationSearch?.productId === "string"
                ? locationSearch.productId
                : undefined,
          }}
        />
      </div>

      <QuickAddModal
        open={quickAddOpen}
        onClose={() => setQuickAddOpen(false)}
        orgId={dashboard?.org_id}
        products={dashboard?.products ?? []}
        projects={dashboard?.active_projects ?? []}
        agents={dashboard?.agents ?? []}
      />
    </div>
  );
}
