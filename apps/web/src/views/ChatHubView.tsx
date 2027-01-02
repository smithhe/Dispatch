import {
  useCallback,
  useEffect,
  useId,
  useMemo,
  useRef,
  useState,
  type CSSProperties,
  type FormEvent,
} from "react";
import { createPortal } from "react-dom";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import { ActionIcon } from "../components/ActionIcon";
import { AgentChatPanel } from "../components/AgentChatPanel";
import {
  ConversationBackBar,
  GroupChatsPane,
  usePaneFocus,
} from "../components/ChatWorkspace";
import { StaleDataBanner } from "../components/ErrorBanner";
import { ModalLayer } from "../components/ModalLayer";
import {
  agentAuthStatusPillClass,
  formatAgentAuthStatusLabel,
  formatProviderStatusLabel,
  providerStatusPillClass,
} from "../lib/agentAuth";
import type { ChatWorkspaceMode } from "../lib/chatWorkspace";
import { formatAgentRoleLabel } from "../lib/formatRole";
import {
  allowedAutonomyStepDownOptions,
  classifySessionBucket,
  computeSnoozeUntilIso,
  defaultCustomSnoozeInputValue,
  formatAutonomyModeLabel,
  formatCompactElapsed,
  getSessionUnreadCount,
  isSessionAttentionOrUnread,
  isSessionSnoozed,
  sessionNeedsInput,
  mergeSessionSummary,
  parseCustomSnoozeIso,
  reconcileOrgChatEvent,
  type ChatHubBucket,
  type SnoozePreset,
} from "../lib/chatRuntime";
import { formatRuntimeLabel } from "../lib/format";
import { useGlobalChatStream } from "../lib/globalChatStream";
import {
  patchQueriesData,
  refetchAfterTransientError,
} from "../lib/queryRefresher";
import type {
  AgentChatSessionDetailResponse,
  AgentChatSessionSummary,
  ChatAutonomyMode,
  ChatScopeKind,
  ChatSessionListResponse,
  OrgChatStreamEvent,
} from "../types";

export interface ChatHubSearchParams {
  mode?: ChatWorkspaceMode;
  session?: string;
  agentId?: string;
  productId?: string;
  projectId?: string;
  ticketId?: string;
  bucket?: ChatHubBucket;
  /** Inline question to scroll to in the open thread. */
  question?: string;
}

const BUCKET_OPTIONS: readonly {
  id: ChatHubBucket;
  label: string;
}[] = [
  { id: "all", label: "All" },
  { id: "attention", label: "Needs Attention" },
  { id: "pinned", label: "Pinned" },
  { id: "active", label: "Active" },
  { id: "snoozed", label: "Snoozed" },
];

const GROUP_SECTIONS: readonly {
  id: Exclude<ChatHubBucket, "all">;
  label: string;
}[] = [
  { id: "attention", label: "Needs Attention" },
  { id: "pinned", label: "Pinned" },
  { id: "active", label: "Active" },
  { id: "snoozed", label: "Snoozed" },
  { id: "archived", label: "Archived" },
];

type RowStatusTone = "attention" | "unread" | "muted" | "error";

function getRowStatusIndicator(
  session: AgentChatSessionSummary,
  unreadCount: number,
  snoozed: boolean,
  nowMs: number,
  isRunning: boolean,
  liveEvent?: OrgChatStreamEvent,
): { label: string; tone: RowStatusTone } | null {
  const snoozeTs = session.snoozed_until
    ? Date.parse(session.snoozed_until)
    : Number.NaN;
  const updatedTs = Date.parse(session.updated_at);
  const lastMessageTs = session.last_message_at
    ? Date.parse(session.last_message_at)
    : Number.NaN;
  const snoozeExpiredUnsuperseded =
    !Number.isNaN(snoozeTs) &&
    snoozeTs <= nowMs &&
    !Number.isNaN(updatedTs) &&
    updatedTs <= snoozeTs &&
    (!session.last_message_at ||
      (!Number.isNaN(lastMessageTs) && lastMessageTs <= snoozeTs));

  const needsInput = sessionNeedsInput(session);
  if (
    session.status === "active" &&
    snoozeExpiredUnsuperseded &&
    (needsInput || Boolean(session.needs_attention) || unreadCount > 0)
  ) {
    return { label: "Woke up", tone: "attention" };
  }
  if (
    session.status === "active" &&
    !snoozed &&
    (needsInput || session.needs_attention)
  ) {
    return {
      label: needsInput ? "Needs input" : "Needs attention",
      tone: "attention",
    };
  }
  if (session.status === "active" && !snoozed && unreadCount > 0) {
    return { label: "Unread", tone: "unread" };
  }
  if (snoozed) {
    return { label: "Snoozed", tone: "muted" };
  }
  if (session.status === "archived") {
    return { label: "Archived", tone: "muted" };
  }
  if (isRunning) {
    return null;
  }
  const latestTurnStatus = liveEvent?.turn_status;
  if (
    latestTurnStatus === "failed" ||
    latestTurnStatus === "unavailable" ||
    liveEvent?.kind === "turn_failed"
  ) {
    return { label: "Failed", tone: "error" };
  }
  if (
    latestTurnStatus === "interrupted" ||
    liveEvent?.kind === "turn_interrupted"
  ) {
    return { label: "Stopped", tone: "muted" };
  }
  return null;
}

interface PortalMenuPosition {
  left: number;
  top?: number;
  bottom?: number;
  maxHeight: number;
}

function renderHighlightedText(text: string, query: string) {
  const trimmed = query.trim();
  if (!trimmed) return text;
  const escaped = trimmed.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  const regex = new RegExp(`(${escaped})`, "ig");
  const parts = text.split(regex);
  if (parts.length <= 1) return text;
  const lower = trimmed.toLowerCase();
  return parts.map((part, idx) =>
    part.toLowerCase() === lower ? (
      <mark key={idx} className="chat-hub-search-mark">
        {part}
      </mark>
    ) : (
      part
    ),
  );
}

function computePortalMenuPosition(triggerRect: DOMRect): PortalMenuPosition {
  const menuWidth = 228;
  const viewportW =
    typeof window !== "undefined" ? window.innerWidth : 1280;
  const viewportH =
    typeof window !== "undefined" ? window.innerHeight : 800;
  const left = Math.max(
    8,
    Math.min(triggerRect.right - menuWidth, viewportW - menuWidth - 8),
  );
  const spaceBelow = viewportH - triggerRect.bottom - 8;
  const spaceAbove = triggerRect.top - 8;
  if (spaceBelow >= 280 || spaceBelow >= spaceAbove) {
    return {
      left,
      top: Math.max(8, triggerRect.bottom + 4),
      maxHeight: Math.max(140, spaceBelow - 4),
    };
  }
  return {
    left,
    bottom: Math.max(8, viewportH - triggerRect.top + 4),
    maxHeight: Math.max(140, spaceAbove - 4),
  };
}

export function ChatHubView({
  initialSearch = {},
}: {
  initialSearch?: ChatHubSearchParams;
}) {
  const api = useWorkspaceApi();
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  const { eventsBySession, runningSessionIds, clearSessionEvent } =
    useGlobalChatStream();
  const snoozedFooterListId = useId();
  const [snoozedFooterOpen, setSnoozedFooterOpen] = useState(false);
  const archivedFooterListId = useId();
  const [archivedFooterOpen, setArchivedFooterOpen] = useState(false);
  const [archivedSearchDismissed, setArchivedSearchDismissed] = useState(false);
  const [focusComposerRequest, setFocusComposerRequest] = useState<{
    sessionId: string;
    seq: number;
  } | null>(null);

  const [selectedSessionId, setSelectedSessionId] = useState<string | null>(
    initialSearch.session ?? null,
  );
  const [explicitSelection, setExplicitSelection] = useState<boolean>(() =>
    Boolean(initialSearch.session),
  );
  const pane = explicitSelection ? "conversation" : "list";
  const shellRef = useRef<HTMLDivElement | null>(null);
  usePaneFocus(shellRef, pane);
  const [bucket, setBucket] = useState<ChatHubBucket>(
    initialSearch.bucket ?? "all",
  );
  const [agentFilter, setAgentFilter] = useState<string>(
    initialSearch.agentId ?? "",
  );
  const [productFilter, setProductFilter] = useState<string>(
    initialSearch.productId ?? "",
  );
  const [projectFilter, setProjectFilter] = useState<string>(
    initialSearch.projectId ?? "",
  );
  const [ticketFilter, setTicketFilter] = useState<string>(
    initialSearch.ticketId ?? "",
  );
  const [searchQuery, setSearchQuery] = useState("");

  // 30s clock tick so useMemo stays stable between ticks and expired snoozes auto-resurface.
  const [nowMs, setNowMs] = useState(() => Date.now());
  useEffect(() => {
    const id = window.setInterval(() => {
      setNowMs(Date.now());
    }, 30_000);
    return () => window.clearInterval(id);
  }, []);

  // Compact toolbar filter popover state
  const [filtersOpen, setFiltersOpen] = useState(false);
  const filterPopoverContainerRef = useRef<HTMLDivElement | null>(null);
  const filterToggleRef = useRef<HTMLButtonElement | null>(null);

  // Quick row actions menu (portaled to document.body) / rename / custom snooze state
  const [openMenuSessionId, setOpenMenuSessionId] = useState<string | null>(
    null,
  );
  const [menuPosition, setMenuPosition] = useState<PortalMenuPosition | null>(
    null,
  );
  const [rowCustomSnoozeDraft, setRowCustomSnoozeDraft] = useState(() =>
    defaultCustomSnoozeInputValue(),
  );
  const [rowCustomSnoozeError, setRowCustomSnoozeError] = useState<
    string | null
  >(null);
  const [renamingSessionId, setRenamingSessionId] = useState<string | null>(
    null,
  );
  const [renameDraft, setRenameDraft] = useState("");
  const [hubActionError, setHubActionError] = useState<string | null>(null);
  const portalMenuRef = useRef<HTMLDivElement | null>(null);
  const menuTriggerElRef = useRef<HTMLButtonElement | null>(null);

  const closeRowMenu = useCallback((restoreFocus = false) => {
    setOpenMenuSessionId(null);
    setMenuPosition(null);
    setRowCustomSnoozeError(null);
    if (restoreFocus) {
      menuTriggerElRef.current?.focus();
    }
  }, []);

  // + New Chat modal state & focus management refs
  const [newChatOpen, setNewChatOpen] = useState(false);
  const [newAgentId, setNewAgentId] = useState("");
  const [newScopeKind, setNewScopeKind] = useState<ChatScopeKind>("workspace");
  const [newProductId, setNewProductId] = useState("");
  const [newProjectId, setNewProjectId] = useState("");
  const [newTicketId, setNewTicketId] = useState("");
  const [newTitle, setNewTitle] = useState("");
  const [newPinned, setNewPinned] = useState(false);
  const [newAttachWorktree, setNewAttachWorktree] = useState(false);
  const [newRepo, setNewRepo] = useState("");
  const [newBaseRef, setNewBaseRef] = useState("");
  const [newAutonomyOverride, setNewAutonomyOverride] = useState<
    ChatAutonomyMode | ""
  >("");
  const [newChatError, setNewChatError] = useState<string | null>(null);
  const newChatTriggerRef = useRef<HTMLButtonElement | null>(null);
  const modalAgentSelectRef = useRef<HTMLSelectElement | null>(null);

  function closeNewChatModal() {
    setNewChatOpen(false);
    setNewChatError(null);
    window.setTimeout(() => {
      newChatTriggerRef.current?.focus();
    }, 0);
  }

  useEffect(() => {
    if (newChatOpen) {
      modalAgentSelectRef.current?.focus();
    }
  }, [newChatOpen]);

  // Dismiss filter popover on outside pointerdown.
  useEffect(() => {
    if (!filtersOpen) return;
    function onPointerDown(event: PointerEvent) {
      if (
        filterPopoverContainerRef.current &&
        !filterPopoverContainerRef.current.contains(event.target as Node)
      ) {
        setFiltersOpen(false);
      }
    }
    document.addEventListener("pointerdown", onPointerDown);
    return () => document.removeEventListener("pointerdown", onPointerDown);
  }, [filtersOpen]);

  // Dismiss portaled row action menu on outside pointerdown, viewport resize, or external scroll.
  useEffect(() => {
    if (!openMenuSessionId) return;
    function onPointerDown(event: PointerEvent) {
      const target = event.target as Node | null;
      if (
        (portalMenuRef.current && portalMenuRef.current.contains(target)) ||
        (menuTriggerElRef.current && menuTriggerElRef.current.contains(target))
      ) {
        return;
      }
      closeRowMenu(false);
    }
    function onResize() {
      closeRowMenu(false);
    }
    function onScroll(event: Event) {
      const target = event.target;
      if (
        portalMenuRef.current &&
        target instanceof Node &&
        portalMenuRef.current.contains(target)
      ) {
        return;
      }
      if (
        target === window ||
        target === document ||
        (menuTriggerElRef.current &&
          target instanceof Node &&
          target.contains(menuTriggerElRef.current))
      ) {
        closeRowMenu(false);
      }
    }
    document.addEventListener("pointerdown", onPointerDown);
    window.addEventListener("resize", onResize);
    window.addEventListener("scroll", onScroll, true);
    return () => {
      document.removeEventListener("pointerdown", onPointerDown);
      window.removeEventListener("resize", onResize);
      window.removeEventListener("scroll", onScroll, true);
    };
  }, [closeRowMenu, openMenuSessionId]);

  // Sync state when URL search params change externally (e.g. back/forward or deep link).
  useEffect(() => {
    setSelectedSessionId(initialSearch.session ?? null);
    setExplicitSelection(Boolean(initialSearch.session));
    setBucket(initialSearch.bucket ?? "all");
    setAgentFilter(initialSearch.agentId ?? "");
    setProductFilter(initialSearch.productId ?? "");
    setProjectFilter(initialSearch.projectId ?? "");
    setTicketFilter(initialSearch.ticketId ?? "");
  }, [
    initialSearch.agentId,
    initialSearch.bucket,
    initialSearch.productId,
    initialSearch.projectId,
    initialSearch.session,
    initialSearch.ticketId,
  ]);

  function syncUrlSearch(overrides: Partial<ChatHubSearchParams>) {
    const nextSession =
      "session" in overrides
        ? overrides.session
        : explicitSelection
          ? (selectedSessionId ?? undefined)
          : undefined;
    const nextBucket =
      "bucket" in overrides
        ? overrides.bucket
        : bucket === "all"
          ? undefined
          : bucket;
    const nextAgentId =
      "agentId" in overrides ? overrides.agentId : agentFilter || undefined;
    const nextProductId =
      "productId" in overrides
        ? overrides.productId
        : productFilter || undefined;
    const nextProjectId =
      "projectId" in overrides
        ? overrides.projectId
        : projectFilter || undefined;
    const nextTicketId =
      "ticketId" in overrides ? overrides.ticketId : ticketFilter || undefined;

    void navigate({
      to: "/chat",
      search: {
        session: nextSession || undefined,
        bucket: nextBucket && nextBucket !== "all" ? nextBucket : undefined,
        agentId: nextAgentId || undefined,
        productId: nextProductId || undefined,
        projectId: nextProjectId || undefined,
        ticketId: nextTicketId || undefined,
      },
      replace: true,
    });
  }

  const sessionsQueryKey = useMemo(
    () => ["chat-sessions", { hub: true, includeArchived: true }] as const,
    [],
  );

  const sessionsQuery = useQuery({
    queryKey: sessionsQueryKey,
    queryFn: ({ signal }) =>
      api.listChatSessions({ include_archived: true }, signal),
    staleTime: 10_000,
    refetchInterval: refetchAfterTransientError,
    retry: false,
  });

  const agentsQuery = useQuery({
    queryKey: ["agents-teams"],
    queryFn: ({ signal }) => api.listAgentsAndTeams(undefined, signal),
    staleTime: 15_000,
    retry: false,
  });

  const needsLegacyProviderFallback =
    agentsQuery.isSuccess &&
    (agentsQuery.data?.agents ?? []).some(
      (a) => a.harness_auth_status === undefined,
    );

  const providersQuery = useQuery({
    queryKey: ["providers"],
    queryFn: ({ signal }) => api.listProviders(undefined, signal),
    enabled: needsLegacyProviderFallback,
    staleTime: 10_000,
    retry: false,
  });

  const productsQuery = useQuery({
    queryKey: ["products"],
    queryFn: ({ signal }) => api.listProducts(undefined, signal),
    staleTime: 15_000,
    retry: false,
  });

  const projectsQuery = useQuery({
    queryKey: ["projects"],
    queryFn: ({ signal }) => api.listProjects({}, signal),
    staleTime: 15_000,
    retry: false,
  });

  const ticketsQuery = useQuery({
    queryKey: ["tickets", { chatHubPicker: true }],
    queryFn: ({ signal }) => api.listTickets({}, signal),
    staleTime: 15_000,
    retry: false,
  });

  const rawSessions = useMemo(
    () => sessionsQuery.data?.sessions ?? [],
    [sessionsQuery.data?.sessions],
  );

  const sessions = useMemo(
    () =>
      rawSessions.map((session) =>
        reconcileOrgChatEvent(session, eventsBySession[session.id]),
      ),
    [eventsBySession, rawSessions],
  );

  const agents = useMemo(
    () => agentsQuery.data?.agents ?? [],
    [agentsQuery.data?.agents],
  );
  const selectableAgents = useMemo(
    () => agents.filter((a) => a.status !== "disabled"),
    [agents],
  );
  // The modal can open before agents load, as when started from Groups.
  const firstSelectableAgentId = selectableAgents[0]?.id;
  useEffect(() => {
    if (newChatOpen && !newAgentId && firstSelectableAgentId) {
      setNewAgentId(firstSelectableAgentId);
    }
  }, [firstSelectableAgentId, newAgentId, newChatOpen]);

  const products = useMemo(
    () => productsQuery.data?.products ?? [],
    [productsQuery.data?.products],
  );
  const projects = useMemo(
    () => projectsQuery.data?.projects ?? [],
    [projectsQuery.data?.projects],
  );
  const tickets = useMemo(
    () => ticketsQuery.data?.tickets ?? [],
    [ticketsQuery.data?.tickets],
  );
  const providersByRuntime = useMemo(
    () =>
      new Map(
        (providersQuery.data?.providers ?? []).map((p) => [p.runtime_kind, p]),
      ),
    [providersQuery.data?.providers],
  );

  // Filter sessions by entity filters & search query first, then compute bucket counts.
  const entityFilteredSessions = useMemo(() => {
    const q = searchQuery.trim().toLowerCase();
    return sessions.filter((s) => {
      if (agentFilter && s.agent_id !== agentFilter) return false;
      if (productFilter && s.product_id !== productFilter) return false;
      if (projectFilter && s.project_id !== projectFilter) return false;
      if (ticketFilter && s.ticket_id !== ticketFilter) return false;
      if (q) {
        const haystack = [
          s.title,
          s.agent_name,
          s.agent_role,
          formatAgentRoleLabel(s.agent_role),
          s.product_name ?? "",
          s.repository ?? "",
          s.last_message_preview ?? "",
        ]
          .join(" ")
          .toLowerCase();
        if (!haystack.includes(q)) return false;
      }
      return true;
    });
  }, [
    agentFilter,
    productFilter,
    projectFilter,
    searchQuery,
    sessions,
    ticketFilter,
  ]);

  const bucketCounts = useMemo(() => {
    const counts: Record<ChatHubBucket, number> = {
      all: 0,
      attention: 0,
      pinned: 0,
      active: 0,
      snoozed: 0,
      archived: 0,
    };
    for (const session of entityFilteredSessions) {
      const b = classifySessionBucket(session, nowMs);
      if (b === "archived") {
        counts.archived += 1;
      } else {
        counts.all += 1;
        if (b === "snoozed") {
          counts.snoozed += 1;
        } else {
          if (b === "attention") {
            counts.attention += 1;
          }
          // Explicit Pinned tab includes all active non-snoozed pinned threads,
          // and Active includes all active non-snoozed unpinned threads (matching
          // the Pinned / Active sections in All view, even when needing attention).
          if (session.pinned) {
            counts.pinned += 1;
          } else {
            counts.active += 1;
          }
        }
      }
    }
    return counts;
  }, [entityFilteredSessions, nowMs]);

  const snoozedSessions = useMemo(
    () =>
      entityFilteredSessions.filter(
        (s) => classifySessionBucket(s, nowMs) === "snoozed",
      ),
    [entityFilteredSessions, nowMs],
  );

  const archivedSessions = useMemo(
    () => entityFilteredSessions.filter((s) => s.status === "archived"),
    [entityFilteredSessions],
  );

  const mainAllSessions = useMemo(
    () =>
      entityFilteredSessions.filter(
        (s) => s.status !== "archived" && !isSessionSnoozed(s, nowMs),
      ),
    [entityFilteredSessions, nowMs],
  );

  const visibleSessions = useMemo(() => {
    if (bucket === "all") {
      return entityFilteredSessions.filter((s) => s.status !== "archived");
    }
    if (bucket === "pinned") {
      return entityFilteredSessions.filter(
        (s) =>
          s.status === "active" && !isSessionSnoozed(s, nowMs) && s.pinned,
      );
    }
    if (bucket === "active") {
      return entityFilteredSessions.filter(
        (s) =>
          s.status === "active" && !isSessionSnoozed(s, nowMs) && !s.pinned,
      );
    }
    return entityFilteredSessions.filter(
      (s) => classifySessionBucket(s, nowMs) === bucket,
    );
  }, [bucket, entityFilteredSessions, nowMs]);

  const pinnedMainSessions = useMemo(
    () => mainAllSessions.filter((s) => s.pinned),
    [mainAllSessions],
  );
  const activeMainSessions = useMemo(
    () => mainAllSessions.filter((s) => !s.pinned),
    [mainAllSessions],
  );

  // Auto-select strictly from visibleSessions (preferring Pinned -> Active in `All` view)
  // so an empty bucket never selects an out-of-bucket thread.
  // Passive initial selection keeps `explicitSelection === false` so unread/attention state is preserved
  // until the operator explicitly clicks a thread or interacts with it.
  useEffect(() => {
    if (selectedSessionId !== null) return;
    if (sessionsQuery.isFetching) return;
    const first =
      bucket === "all"
        ? (pinnedMainSessions[0] ??
            activeMainSessions[0] ??
            visibleSessions[0])
        : visibleSessions[0];
    if (first) {
      // A link may have selected a chat in this same commit; never override it.
      setSelectedSessionId((current) => current ?? first.id);
    }
  }, [
    activeMainSessions,
    bucket,
    pinnedMainSessions,
    selectedSessionId,
    sessionsQuery.isFetching,
    visibleSessions,
  ]);

  // Escape closes inline rename, portaled row action menu, or filter popover.
  useEffect(() => {
    if (!openMenuSessionId && !renamingSessionId && !filtersOpen) return;
    function onKeyDown(event: KeyboardEvent) {
      if (event.key !== "Escape" || event.defaultPrevented) return;
      if (document.querySelector('[role="dialog"][aria-modal="true"]')) return;
      event.preventDefault();
      if (renamingSessionId) {
        setRenamingSessionId(null);
        setRenameDraft("");
      } else if (openMenuSessionId) {
        closeRowMenu(true);
      } else if (filtersOpen) {
        setFiltersOpen(false);
        filterToggleRef.current?.focus();
      }
    }
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [
    closeRowMenu,
    filtersOpen,
    openMenuSessionId,
    renamingSessionId,
  ]);

  const updateSessionMutation = useMutation({
    mutationFn: (payload: {
      sessionId: string;
      title?: string;
      pinned?: boolean;
      status?: "active" | "archived";
      snoozed_until?: string;
      clear_snoozed_until?: boolean;
      needs_attention?: boolean;
    }) =>
      api.updateChatSession(payload.sessionId, {
        title: payload.title,
        pinned: payload.pinned,
        status: payload.status,
        snoozed_until: payload.snoozed_until,
        clear_snoozed_until: payload.clear_snoozed_until,
        needs_attention: payload.needs_attention,
      }),
    onSuccess: (updated) => {
      clearSessionEvent(updated.id, {
        latestEventSeq: updated.latest_event_seq ?? 0,
        lastReadSeq: updated.last_read_seq ?? 0,
        updatedAt: updated.updated_at,
      });
      patchQueriesData<ChatSessionListResponse>(
        queryClient,
        { queryKey: ["chat-sessions"] },
        (prev) =>
          prev
            ? {
                ...prev,
                sessions: prev.sessions.map((s) =>
                  s.id === updated.id ? mergeSessionSummary(s, updated) : s,
                ),
              }
            : prev,
      );
      patchQueriesData<AgentChatSessionDetailResponse>(
        queryClient,
        { queryKey: ["chat-session-detail", updated.id, null] },
        (prev) =>
          prev
            ? {
                ...prev,
                session: mergeSessionSummary(prev.session, updated),
              }
            : prev,
      );
      closeRowMenu(false);
      setRenamingSessionId(null);
      setRenameDraft("");
      setHubActionError(null);
      void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });
    },
    onError: (err) => {
      setHubActionError(
        err instanceof ApiError
          ? err.message
          : "Failed to update chat thread.",
      );
    },
  });

  const markReadMutation = useMutation({
    mutationFn: (payload: { sessionId: string; readSeq?: number }) =>
      api.markChatSessionRead(payload.sessionId, {
        read_seq: payload.readSeq,
      }),
    onSuccess: (res) => {
      clearSessionEvent(res.session.id, {
        latestEventSeq: res.session.latest_event_seq ?? 0,
        lastReadSeq: res.session.last_read_seq ?? 0,
        updatedAt: res.session.updated_at,
      });
      closeRowMenu(false);
      setHubActionError(null);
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
      patchQueriesData<AgentChatSessionDetailResponse>(
        queryClient,
        { queryKey: ["chat-session-detail", res.session.id, null] },
        (prev) =>
          prev
            ? {
                ...prev,
                session: mergeSessionSummary(prev.session, res.session),
              }
            : prev,
      );
      void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });
    },
    onError: (err) => {
      setHubActionError(
        err instanceof ApiError ? err.message : "Failed to mark thread read.",
      );
    },
  });

  const createSessionMutation = useMutation({
    mutationFn: (body: Parameters<typeof api.createChatSession>[0]) =>
      api.createChatSession(body),
    onSuccess: (created) => {
      queryClient.setQueryData<AgentChatSessionDetailResponse>(
        ["chat-session-detail", created.session.id, null],
        created,
      );
      // Starts a list that has not loaded with the new chat. One that has is only patched.
      queryClient.setQueryData<ChatSessionListResponse>(
        sessionsQueryKey,
        (prev) =>
          prev
            ? undefined
            : { org_id: created.session.org_id, sessions: [created.session] },
      );
      patchQueriesData<ChatSessionListResponse>(
        queryClient,
        { queryKey: sessionsQueryKey, exact: true },
        (prev) =>
          prev
            ? {
                ...prev,
                org_id: prev.org_id ?? created.session.org_id,
                sessions: [
                  created.session,
                  ...prev.sessions.filter((s) => s.id !== created.session.id),
                ],
              }
            : prev,
      );
      void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });
      setNewChatOpen(false);
      setNewChatError(null);
      setExplicitSelection(true);
      setSelectedSessionId(created.session.id);
      setFocusComposerRequest((prev) => ({
        sessionId: created.session.id,
        seq: (prev?.seq ?? 0) + 1,
      }));
      syncUrlSearch({ session: created.session.id });
    },
    onError: (err) => {
      setNewChatError(
        err instanceof ApiError
          ? err.message
          : "Failed to create chat session.",
      );
    },
  });

  function openNewChatModal() {
    setFiltersOpen(false);
    closeRowMenu(false);
    setNewChatError(null);
    setNewTitle("");
    setNewPinned(false);
    setNewAttachWorktree(false);
    setNewRepo("");
    setNewBaseRef("");
    setNewAutonomyOverride("");
    const defaultAgent =
      (agentFilter &&
        selectableAgents.find((a) => a.id === agentFilter)?.id) ||
      selectableAgents[0]?.id ||
      "";
    setNewAgentId(defaultAgent);
    if (ticketFilter) {
      setNewScopeKind("ticket");
      setNewTicketId(ticketFilter);
      const tkt = tickets.find((t) => t.id === ticketFilter);
      setNewProductId(tkt?.product_id ?? productFilter);
      setNewProjectId(tkt?.project_id ?? projectFilter);
    } else if (projectFilter) {
      setNewScopeKind("project");
      setNewProjectId(projectFilter);
      const proj = projects.find((p) => p.id === projectFilter);
      setNewProductId(proj?.product_id ?? productFilter);
      setNewTicketId("");
    } else if (productFilter) {
      setNewScopeKind("product");
      setNewProductId(productFilter);
      setNewProjectId("");
      setNewTicketId("");
    } else {
      setNewScopeKind("workspace");
      setNewProductId("");
      setNewProjectId("");
      setNewTicketId("");
    }
    setNewChatOpen(true);
  }

  function startDirectChatFromGroups() {
    void navigate({ to: "/chat" });
    openNewChatModal();
  }

  function handleSelectSession(sessionId: string | null) {
    setExplicitSelection(Boolean(sessionId));
    setSelectedSessionId(sessionId);
    closeRowMenu(false);
    syncUrlSearch({ session: sessionId ?? undefined });
  }

  function handleBucketChange(nextBucket: ChatHubBucket) {
    setBucket(nextBucket);
    syncUrlSearch({ bucket: nextBucket });
  }

  function handleCreateChatSubmit(event: FormEvent) {
    event.preventDefault();
    if (createSessionMutation.isPending) return;
    if (!newAgentId) {
      setNewChatError("Select an active agent to start a chat.");
      return;
    }
    if (newScopeKind === "product" && !newProductId) {
      setNewChatError("Select a Product for a product-scoped chat.");
      return;
    }
    if (newScopeKind === "project" && !newProjectId) {
      setNewChatError("Select a Project for a project-scoped chat.");
      return;
    }
    if (newScopeKind === "ticket" && !newTicketId) {
      setNewChatError("Select a Ticket for a ticket-scoped chat.");
      return;
    }
    const canBindWorktree = newScopeKind !== "workspace";
    const repoTrimmed = canBindWorktree && newAttachWorktree ? newRepo.trim() : "";
    const baseTrimmed =
      canBindWorktree && newAttachWorktree && repoTrimmed
        ? newBaseRef.trim()
        : "";
    if (canBindWorktree && newAttachWorktree && !repoTrimmed) {
      setNewChatError(
        "Enter a repository (<owner>/<repo>) or disable worktree binding.",
      );
      return;
    }
    setNewChatError(null);

    const selectedProject = projects.find((p) => p.id === newProjectId);
    const selectedTicket = tickets.find((t) => t.id === newTicketId);
    const resolvedProductId =
      newScopeKind === "product"
        ? newProductId
        : newScopeKind === "project"
          ? (selectedProject?.product_id ?? (newProductId || undefined))
          : newScopeKind === "ticket"
            ? (selectedTicket?.product_id ?? (newProductId || undefined))
            : undefined;
    const resolvedProjectId =
      newScopeKind === "project"
        ? newProjectId
        : newScopeKind === "ticket"
          ? (selectedTicket?.project_id ?? (newProjectId || undefined))
          : undefined;

    createSessionMutation.mutate({
      org_id: sessionsQuery.data?.org_id ?? agentsQuery.data?.org_id,
      agent_id: newAgentId,
      scope_kind: newScopeKind,
      product_id: resolvedProductId,
      project_id: resolvedProjectId,
      ticket_id: newScopeKind === "ticket" ? newTicketId : undefined,
      title: newTitle.trim() || undefined,
      pinned: newPinned,
      repository: repoTrimmed || undefined,
      base_ref: baseTrimmed || undefined,
      autonomy_override: newAutonomyOverride || undefined,
    });
  }

  function handleInlineRenameSubmit(event: FormEvent, sessionId: string) {
    event.preventDefault();
    const trimmed = renameDraft.trim();
    if (!trimmed) {
      setHubActionError("Thread title cannot be empty.");
      return;
    }
    updateSessionMutation.mutate({ sessionId, title: trimmed });
  }

  function handleRowCustomSnoozeSubmit(event: FormEvent, sessionId: string) {
    event.preventDefault();
    const parsed = parseCustomSnoozeIso(rowCustomSnoozeDraft);
    if (!parsed.ok) {
      setRowCustomSnoozeError(parsed.error);
      return;
    }
    setRowCustomSnoozeError(null);
    updateSessionMutation.mutate({
      sessionId,
      snoozed_until: parsed.iso,
    });
  }

  const selectedModalAgent = selectableAgents.find((a) => a.id === newAgentId);
  const selectedModalProvider = selectedModalAgent
    ? providersByRuntime.get(selectedModalAgent.runtime)
    : undefined;
  const modalAllowedAutonomyOptions = allowedAutonomyStepDownOptions(
    selectedModalAgent?.chat_autonomy_mode,
    selectedModalAgent?.runtime,
  );

  // Scope-aware product resolution so repository suggestions populate for Product, Project, and Ticket scopes.
  const selectedModalProductId =
    newScopeKind === "product"
      ? newProductId
      : newScopeKind === "project"
        ? (projects.find((p) => p.id === newProjectId)?.product_id ??
          newProductId)
        : newScopeKind === "ticket"
          ? (tickets.find((t) => t.id === newTicketId)?.product_id ??
            newProductId)
          : "";
  const selectedModalProduct = products.find(
    (p) => p.product_id === selectedModalProductId,
  );

  const activeFilterCount =
    (bucket !== "all" ? 1 : 0) +
    (agentFilter ? 1 : 0) +
    (productFilter ? 1 : 0) +
    (projectFilter ? 1 : 0) +
    (ticketFilter ? 1 : 0);

  const hasAnyActiveFilter =
    activeFilterCount > 0 || searchQuery.trim().length > 0;

  function renderSessionRow(session: AgentChatSessionSummary) {
    const isSelected = selectedSessionId === session.id;
    const isRunning = Boolean(runningSessionIds[session.id]);
    const unreadCount = getSessionUnreadCount(session);
    const snoozed = isSessionSnoozed(session, nowMs);
    const needsAttention = isSessionAttentionOrUnread(session, nowMs);
    const statusIndicator = getRowStatusIndicator(
      session,
      unreadCount,
      snoozed,
      nowMs,
      isRunning,
      eventsBySession[session.id],
    );
    const elapsed = formatCompactElapsed(
      session.last_message_at || session.updated_at,
      nowMs,
    );
    const menuOpen = openMenuSessionId === session.id;
    const isRenaming = renamingSessionId === session.id;

    const trimmedSearch = searchQuery.trim();
    const isSearchMatch = trimmedSearch.length > 0;

    return (
      <div
        key={session.id}
        className={`chat-hub-row${isSelected ? " is-active" : ""}${session.status === "archived" ? " is-archived" : ""}${needsAttention ? " is-attention" : ""}${isSearchMatch ? " is-search-match" : ""}`}
      >
        {isRenaming ? (
          <form
            className="chat-hub-inline-rename"
            onSubmit={(e) => handleInlineRenameSubmit(e, session.id)}
          >
            <input
              aria-label={`Rename thread ${session.title}`}
              className="field-input inbox-field-control"
              value={renameDraft}
              maxLength={160}
              autoFocus
              onChange={(e) => setRenameDraft(e.target.value)}
            />
            <button
              type="submit"
              className="inbox-btn inbox-btn-primary roster-btn-sm"
              disabled={updateSessionMutation.isPending}
            >
              Save
            </button>
            <button
              type="button"
              className="btn btn-sm btn-ghost"
              onClick={() => {
                setRenamingSessionId(null);
                setRenameDraft("");
              }}
            >
              Cancel
            </button>
          </form>
        ) : (
          <div className="chat-hub-row-main">
            <button
              type="button"
              className="chat-hub-row-select"
              aria-current={isSelected ? "true" : undefined}
              onClick={() => handleSelectSession(session.id)}
            >
              <div className="chat-hub-row-line1">
                {session.pinned ? (
                  <span
                    className="chat-hub-row-pin"
                    title="Pinned"
                    aria-label="Pinned"
                  >
                    <svg
                      width="11"
                      height="11"
                      viewBox="0 0 16 16"
                      fill="none"
                      aria-hidden="true"
                    >
                      <path
                        d="M9.8 2.2 13.8 6.2 12.4 7.6 11.4 7.1 8.8 9.7 9.4 12.1 8.2 13.3 5.5 10.6 2.5 13.6 2.4 13.5 5.4 10.5 2.7 7.8 3.9 6.6 6.3 7.2 8.9 4.6 8.4 3.6 9.8 2.2Z"
                        fill="currentColor"
                      />
                    </svg>
                  </span>
                ) : null}
                <span className="chat-hub-row-title" title={session.title}>
                  {renderHighlightedText(session.title, trimmedSearch)}
                </span>
                {isRunning ? (
                  <span
                    className="chat-hub-row-spinner"
                    role="status"
                    aria-label="In progress"
                    title="In progress"
                  >
                    <svg
                      width="14"
                      height="14"
                      viewBox="0 0 16 16"
                      fill="none"
                      aria-hidden="true"
                    >
                      <circle
                        cx="8"
                        cy="8"
                        r="6"
                        stroke="currentColor"
                        strokeOpacity="0.24"
                        strokeWidth="2"
                      />
                      <path
                        d="M14 8a6 6 0 0 0-6-6"
                        stroke="currentColor"
                        strokeWidth="2"
                        strokeLinecap="round"
                      />
                    </svg>
                  </span>
                ) : elapsed ? (
                  <span className="chat-hub-row-time">{elapsed}</span>
                ) : null}
              </div>
              <div className="chat-hub-row-line2">
                <span className="chat-hub-row-agent" title={session.agent_name}>
                  {renderHighlightedText(session.agent_name, trimmedSearch)}
                </span>
                {statusIndicator ? (
                  <span
                    className={`chat-hub-row-status is-${statusIndicator.tone}`}
                  >
                    <span
                      className="chat-hub-row-status-dot"
                      aria-hidden="true"
                    />
                    <span>{statusIndicator.label}</span>
                  </span>
                ) : null}
              </div>
            </button>

            <div className="chat-hub-row-menu-wrap">
              <button
                type="button"
                className="btn btn-sm btn-ghost chat-hub-row-menu-btn"
                aria-label={`Thread actions for ${session.title}`}
                aria-haspopup="menu"
                aria-expanded={menuOpen}
                onClick={(e) => {
                  const trigger = e.currentTarget;
                  if (openMenuSessionId === session.id) {
                    closeRowMenu(false);
                    return;
                  }
                  menuTriggerElRef.current = trigger;
                  setRowCustomSnoozeError(null);
                  setRowCustomSnoozeDraft(defaultCustomSnoozeInputValue());
                  setMenuPosition(
                    computePortalMenuPosition(trigger.getBoundingClientRect()),
                  );
                  setOpenMenuSessionId(session.id);
                }}
              >
                ···
              </button>
            </div>
          </div>
        )}
      </div>
    );
  }

  const openMenuSession = openMenuSessionId
    ? sessions.find((s) => s.id === openMenuSessionId) ?? null
    : null;
  const openMenuSnoozed = openMenuSession
    ? isSessionSnoozed(openMenuSession, nowMs)
    : false;
  const openMenuNeedsAttention = openMenuSession
    ? isSessionAttentionOrUnread(openMenuSession, nowMs)
    : false;
  const openMenuPortalStyle: CSSProperties | undefined = menuPosition
    ? {
        position: "fixed",
        left: `${menuPosition.left}px`,
        top:
          menuPosition.top !== undefined ? `${menuPosition.top}px` : undefined,
        bottom:
          menuPosition.bottom !== undefined
            ? `${menuPosition.bottom}px`
            : undefined,
        maxHeight: `${menuPosition.maxHeight}px`,
      }
    : undefined;

  return (
    <div className="chat-hub-page">
      {initialSearch.mode === "groups" ? (
        <GroupChatsPane onStartDirectChat={startDirectChatFromGroups} />
      ) : (
        <div className="chat-hub-shell" ref={shellRef} data-pane={pane}>
          {/* Left Thread Hub Sidebar */}
          <aside className="chat-hub-sidebar" aria-label="Chat threads hub">
            <div
              className="chat-hub-toolbar-wrap"
              ref={filterPopoverContainerRef}
            >
              <div className="chat-hub-toolbar">
                <input
                  type="search"
                  className="field-input inbox-field-control chat-hub-search-input"
                  aria-label="Search threads"
                  placeholder="Search threads..."
                  value={searchQuery}
                  onChange={(e) => {
                    setSearchQuery(e.target.value);
                    setArchivedSearchDismissed(false);
                  }}
                />
                <button
                  ref={filterToggleRef}
                  type="button"
                  className={`chat-hub-icon-btn${filtersOpen || activeFilterCount > 0 ? " is-active" : ""}`}
                  aria-label="Filter threads"
                  title="Filter threads"
                  aria-expanded={filtersOpen}
                  aria-haspopup="dialog"
                  onClick={() => setFiltersOpen((open) => !open)}
                >
                  <svg
                    width="14"
                    height="14"
                    viewBox="0 0 16 16"
                    fill="none"
                    aria-hidden="true"
                  >
                    <path
                      d="M2.5 3.5h11l-4.2 5v4l-2.6-1.3V8.5l-4.2-5Z"
                      stroke="currentColor"
                      strokeWidth="1.35"
                      strokeLinejoin="round"
                    />
                  </svg>
                  {activeFilterCount > 0 ? (
                    <span
                      className="chat-hub-filter-badge"
                      aria-label={`${activeFilterCount} active ${activeFilterCount === 1 ? "filter" : "filters"}`}
                    >
                      {activeFilterCount}
                    </span>
                  ) : null}
                </button>
                <button
                  ref={newChatTriggerRef}
                  type="button"
                  className="header-action is-primary"
                  aria-label="New Chat"
                  title="New Chat"
                  disabled={selectableAgents.length === 0}
                  onClick={openNewChatModal}
                >
                  <ActionIcon name="plus" />
                  <span>New Chat</span>
                </button>
              </div>

              {filtersOpen ? (
                <div
                  className="chat-hub-filter-popover"
                  role="dialog"
                  aria-label="Thread filters"
                >
                  <div className="chat-hub-filter-popover-head">
                    <span className="chat-hub-filter-popover-title">Filters</span>
                    {hasAnyActiveFilter ? (
                      <button
                        type="button"
                        className="roster-inline-link chat-hub-clear-filters"
                        onClick={() => {
                          setBucket("all");
                          setAgentFilter("");
                          setProductFilter("");
                          setProjectFilter("");
                          setTicketFilter("");
                          setSearchQuery("");
                          setArchivedSearchDismissed(false);
                          syncUrlSearch({
                            bucket: "all",
                            agentId: undefined,
                            productId: undefined,
                            projectId: undefined,
                            ticketId: undefined,
                          });
                        }}
                      >
                        Clear filters
                      </button>
                    ) : null}
                  </div>

                  {/* Bucket Filter Pills */}
                  <div
                    className="chat-hub-buckets"
                    role="tablist"
                    aria-label="Thread buckets"
                  >
                    {BUCKET_OPTIONS.map((opt) => {
                      const active = bucket === opt.id;
                      const count = bucketCounts[opt.id];
                      return (
                        <button
                          key={opt.id}
                          type="button"
                          role="tab"
                          aria-selected={active}
                          className={`chat-hub-bucket-btn${active ? " is-active" : ""}`}
                          onClick={() => handleBucketChange(opt.id)}
                        >
                          <span>{opt.label}</span>
                          <span className="chat-hub-bucket-count">{count}</span>
                        </button>
                      );
                    })}
                  </div>

                  {/* Entity Filters */}
                  <div
                    className="chat-hub-filters"
                    role="group"
                    aria-label="Filter threads"
                  >
                    <select
                      aria-label="Filter by Agent"
                      className="field-select inbox-field-control chat-hub-filter-select"
                      value={agentFilter}
                      onChange={(e) => {
                        const val = e.target.value;
                        setAgentFilter(val);
                        syncUrlSearch({ agentId: val || undefined });
                      }}
                    >
                      <option value="">All Agents</option>
                      {agents.map((a) => (
                        <option key={a.id} value={a.id}>
                          {a.name}
                        </option>
                      ))}
                    </select>

                    <select
                      aria-label="Filter by Product"
                      className="field-select inbox-field-control chat-hub-filter-select"
                      value={productFilter}
                      onChange={(e) => {
                        const val = e.target.value;
                        setProductFilter(val);
                        syncUrlSearch({ productId: val || undefined });
                      }}
                    >
                      <option value="">All Products</option>
                      {products.map((p) => (
                        <option key={p.product_id} value={p.product_id}>
                          {p.name}
                        </option>
                      ))}
                    </select>

                    <select
                      aria-label="Filter by Project"
                      className="field-select inbox-field-control chat-hub-filter-select"
                      value={projectFilter}
                      onChange={(e) => {
                        const val = e.target.value;
                        setProjectFilter(val);
                        syncUrlSearch({ projectId: val || undefined });
                      }}
                    >
                      <option value="">All Projects</option>
                      {projects.map((p) => (
                        <option key={p.id} value={p.id}>
                          {p.title}
                        </option>
                      ))}
                    </select>

                    <select
                      aria-label="Filter by Ticket"
                      className="field-select inbox-field-control chat-hub-filter-select"
                      value={ticketFilter}
                      onChange={(e) => {
                        const val = e.target.value;
                        setTicketFilter(val);
                        syncUrlSearch({ ticketId: val || undefined });
                      }}
                    >
                      <option value="">All Tickets</option>
                      {tickets.map((t) => (
                        <option key={t.id} value={t.id}>
                          {t.title}
                        </option>
                      ))}
                    </select>
                  </div>
                </div>
              ) : null}
            </div>

            {hubActionError ? (
              <div className="form-error chat-hub-sidebar-error" role="alert">
                {hubActionError}
              </div>
            ) : null}

            {/* Thread List */}
            <div className="chat-hub-list" aria-label="Filtered chat threads">
              <StaleDataBanner
                query={sessionsQuery}
                message="Unable to refresh threads"
              />
              {sessionsQuery.isLoading ? (
                <div className="agent-chat-rail-empty">Loading threads...</div>
              ) : sessionsQuery.isError && !sessionsQuery.data ? (
                <div className="agent-chat-rail-empty" role="alert">
                  {sessionsQuery.error instanceof ApiError
                    ? sessionsQuery.error.message
                    : "Unable to load chat threads."}
                </div>
              ) : visibleSessions.length === 0 ? (
                bucket !== "all" ? (
                  <section
                    className="chat-hub-group"
                    aria-label={
                      GROUP_SECTIONS.find((g) => g.id === bucket)?.label ?? bucket
                    }
                  >
                    <div className="chat-hub-group-head is-focused">
                      <h2 className="chat-hub-group-label">
                        <span>
                          {GROUP_SECTIONS.find((g) => g.id === bucket)?.label ??
                            bucket}
                        </span>
                        <span className="chat-hub-group-count">0</span>
                      </h2>
                      <button
                        type="button"
                        className="chat-hub-focus-btn is-active"
                        aria-label="Show all threads"
                        onClick={() => handleBucketChange("all")}
                      >
                        Show all
                      </button>
                    </div>
                    <div className="agent-chat-rail-empty">
                      No threads match this filter.
                    </div>
                  </section>
                ) : (
                  <div className="agent-chat-rail-empty">
                    {archivedSessions.length > 0
                      ? "No active threads. Expand Archived below to view archived chats."
                      : "No threads match this filter."}
                  </div>
                )
              ) : bucket === "all" ? (
                mainAllSessions.length === 0 ? (
                  <div className="agent-chat-rail-empty">
                    {snoozedSessions.length > 0
                      ? "All matching threads are snoozed."
                      : "No threads match this filter."}
                  </div>
                ) : (
                  <>
                    {pinnedMainSessions.length > 0 ? (
                      <section className="chat-hub-group" aria-label="Pinned">
                        <div className="chat-hub-group-head">
                          <h2 className="chat-hub-group-label">
                            <span>Pinned</span>
                            <span className="chat-hub-group-count">
                              {pinnedMainSessions.length}
                            </span>
                          </h2>
                          <button
                            type="button"
                            className="chat-hub-focus-btn"
                            aria-label="Focus Pinned threads"
                            onClick={() => handleBucketChange("pinned")}
                          >
                            Focus
                          </button>
                        </div>
                        {pinnedMainSessions.map(renderSessionRow)}
                      </section>
                    ) : null}
                    {activeMainSessions.length > 0 ? (
                      <section className="chat-hub-group" aria-label="Active">
                        <div className="chat-hub-group-head">
                          <h2 className="chat-hub-group-label">
                            <span>Active</span>
                            <span className="chat-hub-group-count">
                              {activeMainSessions.length}
                            </span>
                          </h2>
                          <button
                            type="button"
                            className="chat-hub-focus-btn"
                            aria-label="Focus Active threads"
                            onClick={() => handleBucketChange("active")}
                          >
                            Focus
                          </button>
                        </div>
                        {activeMainSessions.map(renderSessionRow)}
                      </section>
                    ) : null}
                  </>
                )
              ) : (
                <section
                  className="chat-hub-group"
                  aria-label={
                    GROUP_SECTIONS.find((g) => g.id === bucket)?.label ?? bucket
                  }
                >
                  <div className="chat-hub-group-head is-focused">
                    <h2 className="chat-hub-group-label">
                      <span>
                        {GROUP_SECTIONS.find((g) => g.id === bucket)?.label ??
                          bucket}
                      </span>
                      <span className="chat-hub-group-count">
                        {visibleSessions.length}
                      </span>
                    </h2>
                    <button
                      type="button"
                      className="chat-hub-focus-btn is-active"
                      aria-label="Show all threads"
                      onClick={() => handleBucketChange("all")}
                    >
                      Show all
                    </button>
                  </div>
                  {visibleSessions.map(renderSessionRow)}
                </section>
              )}
            </div>

            {/* Minimized collapsible Snoozed footer in default All view */}
            {bucket === "all" && snoozedSessions.length > 0 ? (
              <div
                className={`chat-hub-snoozed-footer${snoozedFooterOpen ? " is-open" : ""}`}
                aria-label="Snoozed threads"
              >
                <div className="chat-hub-snoozed-head">
                  <button
                    type="button"
                    className="chat-hub-snoozed-toggle"
                    aria-expanded={snoozedFooterOpen}
                    aria-controls={snoozedFooterListId}
                    onClick={() => setSnoozedFooterOpen((open) => !open)}
                  >
                    <span className="chat-hub-snoozed-toggle-left">
                      <svg
                        className={`chat-hub-snoozed-chevron${snoozedFooterOpen ? " is-open" : ""}`}
                        width="12"
                        height="12"
                        viewBox="0 0 16 16"
                        fill="none"
                        aria-hidden="true"
                      >
                        <path
                          d="M6 4.25 10.25 8 6 11.75"
                          stroke="currentColor"
                          strokeWidth="1.5"
                          strokeLinecap="round"
                          strokeLinejoin="round"
                        />
                      </svg>
                      <span>Snoozed</span>
                      <span className="chat-hub-snoozed-count">
                        {snoozedSessions.length}
                      </span>
                    </span>
                  </button>
                  <button
                    type="button"
                    className="chat-hub-focus-btn"
                    aria-label="Focus Snoozed threads"
                    onClick={() => handleBucketChange("snoozed")}
                  >
                    Focus
                  </button>
                </div>
                {snoozedFooterOpen ? (
                  <div
                    id={snoozedFooterListId}
                    className="chat-hub-snoozed-list"
                  >
                    {snoozedSessions.map(renderSessionRow)}
                  </div>
                ) : null}
              </div>
            ) : null}

            {/* Minimized collapsible Archived footer — always visible whenever archived threads exist */}
            {(() => {
              const hasActiveSearch = searchQuery.trim().length > 0;
              const isArchivedDrawerOpen =
                archivedFooterOpen ||
                (hasActiveSearch && !archivedSearchDismissed);
              if (bucket === "archived" || archivedSessions.length === 0) {
                return null;
              }
              return (
                <div
                  className={`chat-hub-snoozed-footer chat-hub-archived-footer${isArchivedDrawerOpen ? " is-open" : ""}${hasActiveSearch ? " is-search-active" : ""}`}
                  aria-label="Archived threads"
                >
                  <div className="chat-hub-snoozed-head">
                    <button
                      type="button"
                      className="chat-hub-snoozed-toggle"
                      aria-expanded={isArchivedDrawerOpen}
                      aria-controls={archivedFooterListId}
                      onClick={() => {
                        if (hasActiveSearch) {
                          if (isArchivedDrawerOpen) {
                            setArchivedFooterOpen(false);
                            setArchivedSearchDismissed(true);
                          } else {
                            setArchivedSearchDismissed(false);
                          }
                        } else {
                          setArchivedFooterOpen((open) => !open);
                        }
                      }}
                    >
                      <span className="chat-hub-snoozed-toggle-left">
                        <svg
                          className={`chat-hub-snoozed-chevron${isArchivedDrawerOpen ? " is-open" : ""}`}
                          width="12"
                          height="12"
                          viewBox="0 0 16 16"
                          fill="none"
                          aria-hidden="true"
                        >
                          <path
                            d="M6 4.25 10.25 8 6 11.75"
                            stroke="currentColor"
                            strokeWidth="1.5"
                            strokeLinecap="round"
                            strokeLinejoin="round"
                          />
                        </svg>
                        <span>Archived</span>
                        <span className="chat-hub-snoozed-count">
                          {archivedSessions.length}
                        </span>
                      </span>
                    </button>
                    <button
                      type="button"
                      className="chat-hub-focus-btn"
                      aria-label="Focus Archived threads"
                      onClick={() => handleBucketChange("archived")}
                    >
                      Focus
                    </button>
                  </div>
                  {isArchivedDrawerOpen ? (
                    <div
                      id={archivedFooterListId}
                      className="chat-hub-snoozed-list"
                    >
                      {archivedSessions.map(renderSessionRow)}
                    </div>
                  ) : null}
                </div>
              );
            })()}
          </aside>

          {/* Right Live Thread Panel */}
          <section className="chat-hub-main" aria-label="Active chat thread">
            <ConversationBackBar
              section="direct"
              onBack={() => handleSelectSession(null)}
            />
            <AgentChatPanel
              variant="embedded"
              hideSessionRail
              controlledSessionId={selectedSessionId}
              focusComposerRequest={focusComposerRequest}
              autoMarkRead={explicitSelection}
              onSessionSelect={handleSelectSession}
              onOpenNewChat={openNewChatModal}
              onNavigateAgentSettings={(agentId) =>
                void navigate({ to: "/agents", search: { configure: agentId } })
              }
              onNavigateHosts={() =>
                void navigate({ to: "/settings", search: { tab: "hosts" } })
              }
              onOpenCommsRoom={(roomId) =>
                void navigate({ to: "/comms", search: { room: roomId } })
              }
              linkedQuestionId={
                selectedSessionId === initialSearch.session
                  ? initialSearch.question
                  : null
              }
            />
          </section>
        </div>
      )}

      {/* Portaled Row Action Menu (never clipped inside scrollable lists or snoozed footer) */}
      {openMenuSession && typeof document !== "undefined"
        ? createPortal(
            <div
              ref={portalMenuRef}
              className="chat-hub-row-menu is-portal"
              role="menu"
              aria-label={`Actions for ${openMenuSession.title}`}
              style={openMenuPortalStyle}
            >
              <button
                type="button"
                role="menuitem"
                className="chat-snooze-item"
                onClick={() =>
                  updateSessionMutation.mutate({
                    sessionId: openMenuSession.id,
                    pinned: !openMenuSession.pinned,
                  })
                }
              >
                {openMenuSession.pinned ? "Unpin" : "Pin"}
              </button>
              <button
                type="button"
                role="menuitem"
                className="chat-snooze-item"
                onClick={() => {
                  closeRowMenu(false);
                  setRenameDraft(openMenuSession.title);
                  setRenamingSessionId(openMenuSession.id);
                }}
              >
                Rename
              </button>
              {openMenuNeedsAttention ? (
                <button
                  type="button"
                  role="menuitem"
                  className="chat-snooze-item"
                  onClick={() =>
                    markReadMutation.mutate({
                      sessionId: openMenuSession.id,
                      readSeq: openMenuSession.latest_event_seq,
                    })
                  }
                >
                  Mark Read
                </button>
              ) : (
                <button
                  type="button"
                  role="menuitem"
                  className="chat-snooze-item"
                  onClick={() =>
                    updateSessionMutation.mutate({
                      sessionId: openMenuSession.id,
                      needs_attention: true,
                    })
                  }
                >
                  Mark Unread
                </button>
              )}
              {openMenuSession.status === "active" ? (
                <>
                  <div className="chat-menu-divider" role="separator" />
                  {(
                    [
                      ["1h", "Snooze 1h"],
                      ["4h", "Snooze 4h"],
                      ["tomorrow", "Snooze Tomorrow"],
                    ] as [SnoozePreset, string][]
                  ).map(([preset, label]) => (
                    <button
                      key={preset}
                      type="button"
                      role="menuitem"
                      className="chat-snooze-item"
                      onClick={() =>
                        updateSessionMutation.mutate({
                          sessionId: openMenuSession.id,
                          snoozed_until: computeSnoozeUntilIso(preset),
                        })
                      }
                    >
                      {label}
                    </button>
                  ))}
                  <form
                    className="chat-snooze-custom-form"
                    onSubmit={(e) =>
                      handleRowCustomSnoozeSubmit(e, openMenuSession.id)
                    }
                  >
                    <label
                      htmlFor={`row-custom-snooze-${openMenuSession.id}`}
                      className="chat-snooze-custom-label"
                    >
                      Custom snooze
                    </label>
                    <input
                      id={`row-custom-snooze-${openMenuSession.id}`}
                      type="datetime-local"
                      className="field-input inbox-field-control chat-snooze-custom-input"
                      value={rowCustomSnoozeDraft}
                      onChange={(e) => {
                        setRowCustomSnoozeDraft(e.target.value);
                        setRowCustomSnoozeError(null);
                      }}
                    />
                    {rowCustomSnoozeError ? (
                      <div className="form-error" role="alert">
                        {rowCustomSnoozeError}
                      </div>
                    ) : null}
                    <button
                      type="submit"
                      className="inbox-btn inbox-btn-primary roster-btn-sm"
                      disabled={updateSessionMutation.isPending}
                    >
                      Set Snooze
                    </button>
                  </form>
                  {openMenuSnoozed ? (
                    <button
                      type="button"
                      role="menuitem"
                      className="chat-snooze-item is-clear"
                      onClick={() =>
                        updateSessionMutation.mutate({
                          sessionId: openMenuSession.id,
                          clear_snoozed_until: true,
                        })
                      }
                    >
                      Clear Snooze
                    </button>
                  ) : null}
                </>
              ) : null}
              <div className="chat-menu-divider" role="separator" />
              <button
                type="button"
                role="menuitem"
                className="chat-snooze-item"
                onClick={() =>
                  updateSessionMutation.mutate({
                    sessionId: openMenuSession.id,
                    status:
                      openMenuSession.status === "archived"
                        ? "active"
                        : "archived",
                  })
                }
              >
                {openMenuSession.status === "archived" ? "Unarchive" : "Archive"}
              </button>
            </div>,
            document.body,
          )
        : null}

      {/* + New Chat Modal */}
      {newChatOpen ? (
        <ModalLayer
          labelledBy="hub-new-chat-title"
          onDismiss={closeNewChatModal}
        >
          <form className="modal-dialog" onSubmit={handleCreateChatSubmit}>
            <div className="modal-head">
              <h2 id="hub-new-chat-title" className="modal-title">
                New Agent Chat Thread
              </h2>
              <button
                type="button"
                className="btn btn-sm btn-ghost"
                onClick={closeNewChatModal}
              >
                Close
              </button>
            </div>

            <div className="modal-body">
              <div className="form-field">
                <label htmlFor="hub-new-agent">Agent</label>
                <select
                  ref={modalAgentSelectRef}
                  id="hub-new-agent"
                  className="field-select inbox-field-control"
                  value={newAgentId}
                  onChange={(e) => {
                    setNewAgentId(e.target.value);
                    setNewAutonomyOverride("");
                  }}
                >
                  {selectableAgents.length === 0 ? (
                    <option value="">No active agents available</option>
                  ) : (
                    selectableAgents.map((agent) => {
                      const authStatus = agent.harness_auth_status;
                      const prov =
                        authStatus === undefined
                          ? providersByRuntime.get(agent.runtime)
                          : undefined;
                      const statusText = authStatus
                        ? ` · ${formatAgentAuthStatusLabel(authStatus)}`
                        : prov
                          ? ` · ${formatProviderStatusLabel(prov.status)}`
                          : "";
                      return (
                        <option key={agent.id} value={agent.id}>
                          {agent.name} · {formatAgentRoleLabel(agent.role)} (
                          {formatRuntimeLabel(agent.runtime)} ·{" "}
                          {agent.host_name ?? "Local Host"}
                          {statusText})
                        </option>
                      );
                    })
                  )}
                </select>
              </div>

              {selectedModalAgent ? (
                (() => {
                  const hostOffline =
                    selectedModalAgent.harness_auth_status === "host_offline" ||
                    selectedModalAgent.host_status === "offline";
                  const authStatus = selectedModalAgent.harness_auth_status;
                  if (hostOffline) {
                    return (
                      <div className="chat-hub-provider-row">
                        <span className="chat-hub-provider-label">
                          Host:{" "}
                          {selectedModalAgent.host_name ??
                            selectedModalAgent.host_id ??
                            "Remote Host"}
                        </span>
                        <span className="pill pill-stopped">Host Offline</span>
                        <button
                          type="button"
                          className="roster-inline-link"
                          onClick={() => {
                            setNewChatOpen(false);
                            void navigate({
                              to: "/settings",
                              search: { tab: "hosts" },
                            });
                          }}
                        >
                          Open Settings → Hosts
                        </button>
                      </div>
                    );
                  }
                  if (authStatus !== undefined) {
                    return (
                      <div className="chat-hub-provider-row">
                        <span className="chat-hub-provider-label">
                          {formatRuntimeLabel(selectedModalAgent.runtime)} on{" "}
                          {selectedModalAgent.host_name ?? "Local Host"}
                        </span>
                        <span className={agentAuthStatusPillClass(authStatus)}>
                          {formatAgentAuthStatusLabel(authStatus)}
                        </span>
                        {authStatus !== "connected" ? (
                          <button
                            type="button"
                            className="roster-inline-link"
                            onClick={() => {
                              setNewChatOpen(false);
                              void navigate({
                                to: "/agents",
                                search: { configure: selectedModalAgent.id },
                              });
                            }}
                          >
                            Open Agent Settings
                          </button>
                        ) : null}
                      </div>
                    );
                  }
                  if (!selectedModalProvider) return null;
                  return (
                    <div className="chat-hub-provider-row">
                      <span className="chat-hub-provider-label">
                        Harness: {selectedModalProvider.display_name}
                      </span>
                      <span
                        className={providerStatusPillClass(
                          selectedModalProvider.status,
                        )}
                      >
                        {formatProviderStatusLabel(
                          selectedModalProvider.status,
                        )}
                      </span>
                      {selectedModalProvider.status !== "connected" ? (
                        <button
                          type="button"
                          className="roster-inline-link"
                          onClick={() => {
                            setNewChatOpen(false);
                            void navigate({
                              to: "/agents",
                              search: { configure: selectedModalAgent.id },
                            });
                          }}
                        >
                          Open Agent Settings
                        </button>
                      ) : null}
                    </div>
                  );
                })()
              ) : null}

              <div className="form-row-2">
                <div className="form-field">
                  <label htmlFor="hub-new-scope">Scope</label>
                  <select
                    id="hub-new-scope"
                    className="field-select inbox-field-control"
                    value={newScopeKind}
                    onChange={(e) => {
                      const nextScope = e.target.value as ChatScopeKind;
                      setNewScopeKind(nextScope);
                      if (nextScope === "workspace") {
                        setNewAttachWorktree(false);
                        setNewRepo("");
                        setNewBaseRef("");
                      }
                    }}
                  >
                    <option value="workspace">Workspace</option>
                    <option value="product">Product</option>
                    <option value="project">Project</option>
                    <option value="ticket">Ticket</option>
                  </select>
                </div>

                {newScopeKind === "product" ? (
                  <div className="form-field">
                    <label htmlFor="hub-new-product">Product</label>
                    <select
                      id="hub-new-product"
                      className="field-select inbox-field-control"
                      value={newProductId}
                      onChange={(e) => setNewProductId(e.target.value)}
                    >
                      <option value="">Select Product...</option>
                      {products.map((p) => (
                        <option key={p.product_id} value={p.product_id}>
                          {p.name}
                        </option>
                      ))}
                    </select>
                  </div>
                ) : newScopeKind === "project" ? (
                  <div className="form-field">
                    <label htmlFor="hub-new-project">Project</label>
                    <select
                      id="hub-new-project"
                      className="field-select inbox-field-control"
                      value={newProjectId}
                      onChange={(e) => setNewProjectId(e.target.value)}
                    >
                      <option value="">Select Project...</option>
                      {projects.map((p) => (
                        <option key={p.id} value={p.id}>
                          {p.title}
                        </option>
                      ))}
                    </select>
                  </div>
                ) : newScopeKind === "ticket" ? (
                  <div className="form-field">
                    <label htmlFor="hub-new-ticket">Ticket</label>
                    <select
                      id="hub-new-ticket"
                      className="field-select inbox-field-control"
                      value={newTicketId}
                      onChange={(e) => setNewTicketId(e.target.value)}
                    >
                      <option value="">Select Ticket...</option>
                      {tickets.map((t) => (
                        <option key={t.id} value={t.id}>
                          {t.title}
                        </option>
                      ))}
                    </select>
                  </div>
                ) : null}
              </div>

              <div className="form-field">
                <label htmlFor="hub-new-title">Title (optional)</label>
                <input
                  id="hub-new-title"
                  className="field-input inbox-field-control"
                  value={newTitle}
                  maxLength={160}
                  onChange={(e) => setNewTitle(e.target.value)}
                  placeholder="Auto-generated if omitted"
                />
              </div>

              <label className="agent-chat-pin-check">
                <input
                  type="checkbox"
                  checked={newScopeKind !== "workspace" && newAttachWorktree}
                  disabled={newScopeKind === "workspace"}
                  onChange={(e) => setNewAttachWorktree(e.target.checked)}
                />
                <span>
                  Attach isolated Git worktree &amp; per-turn checkpoints
                </span>
              </label>
              {newScopeKind === "workspace" ? (
                <span className="chat-hub-field-hint">
                  Select a Product, Project, or Ticket scope to attach an
                  isolated Git worktree.
                </span>
              ) : null}

              {newScopeKind !== "workspace" && newAttachWorktree ? (
                <div className="form-row-2">
                  <div className="form-field">
                    <label htmlFor="hub-new-repo">Repository</label>
                    <input
                      id="hub-new-repo"
                      className="field-input inbox-field-control mono-ref"
                      list="hub-repo-suggestions"
                      value={newRepo}
                      onChange={(e) => setNewRepo(e.target.value)}
                      placeholder="owner/repository"
                    />
                    {selectedModalProduct &&
                    selectedModalProduct.allowed_repositories.length > 0 ? (
                      <datalist id="hub-repo-suggestions">
                        {selectedModalProduct.allowed_repositories.map((r) => (
                          <option key={r} value={r} />
                        ))}
                      </datalist>
                    ) : null}
                  </div>
                  <div className="form-field">
                    <label htmlFor="hub-new-base-ref">
                      Base Branch (optional)
                    </label>
                    <input
                      id="hub-new-base-ref"
                      className="field-input inbox-field-control mono-ref"
                      value={newBaseRef}
                      onChange={(e) => setNewBaseRef(e.target.value)}
                      placeholder="main"
                    />
                  </div>
                </div>
              ) : null}

              {selectedModalAgent ? (
                <div className="form-field">
                  <label htmlFor="hub-new-autonomy">
                    Session Autonomy Step-Down (optional)
                  </label>
                  <select
                    id="hub-new-autonomy"
                    className="field-select inbox-field-control"
                    value={newAutonomyOverride}
                    onChange={(e) =>
                      setNewAutonomyOverride(
                        e.target.value as ChatAutonomyMode | "",
                      )
                    }
                  >
                    <option value="">
                      Inherit agent ceiling (
                      {formatAutonomyModeLabel(
                        selectedModalAgent.chat_autonomy_mode,
                      )}
                      )
                    </option>
                    {modalAllowedAutonomyOptions.map((opt) => (
                      <option key={opt.value} value={opt.value}>
                        {opt.label}
                      </option>
                    ))}
                  </select>
                  <span className="chat-hub-field-hint">
                    Sessions can narrow autonomy below the hired agent ceiling,
                    never escalate above it, Product safety policies, or
                    Review-vs-Trust settings.
                  </span>
                </div>
              ) : null}

              <label className="agent-chat-pin-check">
                <input
                  type="checkbox"
                  checked={newPinned}
                  onChange={(e) => setNewPinned(e.target.checked)}
                />
                <span>Pin this thread</span>
              </label>

              {newChatError ? (
                <div className="form-error" role="alert">
                  {newChatError}
                </div>
              ) : null}
            </div>

            <div className="modal-footer">
              <button
                type="button"
                className="inbox-btn"
                onClick={closeNewChatModal}
              >
                Cancel
              </button>
              <button
                type="submit"
                className="inbox-btn inbox-btn-primary"
                disabled={createSessionMutation.isPending || !newAgentId}
              >
                {createSessionMutation.isPending ? "Creating..." : "Start Chat"}
              </button>
            </div>
          </form>
        </ModalLayer>
      ) : null}
    </div>
  );
}
