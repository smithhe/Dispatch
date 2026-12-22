import { useEffect, useMemo, useRef, useState, type FormEvent } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import { AgentChatPanel } from "../components/AgentChatPanel";
import {
  formatProviderStatusLabel,
  providerStatusPillClass,
} from "../components/ProviderSetupPanel";
import {
  allowedAutonomyStepDownOptions,
  classifySessionBucket,
  computeSnoozeUntilIso,
  formatAutonomyModeLabel,
  getSessionUnreadCount,
  isSessionAttentionOrUnread,
  isSessionSnoozed,
  type ChatHubBucket,
  type SnoozePreset,
} from "../lib/chatRuntime";
import { formatRelativeTime, formatRuntimeLabel } from "../lib/format";
import type {
  AgentChatSessionDetailResponse,
  AgentChatSessionSummary,
  ChatAutonomyMode,
  ChatScopeKind,
  ChatSessionListResponse,
  OrgChatStreamEvent,
} from "../types";

export interface ChatHubSearchParams {
  session?: string;
  agentId?: string;
  productId?: string;
  projectId?: string;
  ticketId?: string;
  bucket?: ChatHubBucket;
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
  { id: "archived", label: "Archived" },
];

const GROUP_SECTIONS: readonly {
  id: Exclude<ChatHubBucket, "all">;
  label: string;
}[] = [
  { id: "attention", label: "Needs Attention / Unread" },
  { id: "pinned", label: "Pinned" },
  { id: "active", label: "Active" },
  { id: "snoozed", label: "Snoozed" },
  { id: "archived", label: "Archived" },
];

function applyOrgEventToSession(
  session: AgentChatSessionSummary,
  event: OrgChatStreamEvent,
): AgentChatSessionSummary {
  if (session.id !== event.session_id) {
    return session;
  }
  return {
    ...session,
    needs_attention: event.needs_attention,
    last_read_seq: event.last_read_seq,
    latest_event_seq: event.latest_event_seq,
    unread_count:
      event.unread_count ??
      Math.max(0, event.latest_event_seq - event.last_read_seq),
    snoozed_until: event.snoozed_until,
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

  const [selectedSessionId, setSelectedSessionId] = useState<string | null>(
    initialSearch.session ?? null,
  );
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
  const [liveOverrides, setLiveOverrides] = useState<
    Record<string, { event: OrgChatStreamEvent; receivedAt: number }>
  >({});

  // Quick row actions menu / rename state
  const [openMenuSessionId, setOpenMenuSessionId] = useState<string | null>(
    null,
  );
  const [renamingSessionId, setRenamingSessionId] = useState<string | null>(
    null,
  );
  const [renameDraft, setRenameDraft] = useState("");
  const [hubActionError, setHubActionError] = useState<string | null>(null);

  // + New Chat modal state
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

  const isMountedRef = useRef(true);
  useEffect(() => {
    isMountedRef.current = true;
    return () => {
      isMountedRef.current = false;
    };
  }, []);

  // Sync state when URL search params change externally (e.g. back/forward or deep link).
  useEffect(() => {
    setSelectedSessionId(initialSearch.session ?? null);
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
        : (selectedSessionId ?? undefined);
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
    retry: false,
  });

  const agentsQuery = useQuery({
    queryKey: ["agents-teams"],
    queryFn: ({ signal }) => api.listAgentsAndTeams(undefined, signal),
    staleTime: 15_000,
    retry: false,
  });

  const providersQuery = useQuery({
    queryKey: ["providers"],
    queryFn: ({ signal }) => api.listProviders(undefined, signal),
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

  // Subscribe to org-level chat stream for real-time unread, attention, and snooze updates.
  const knownSessionIdsRef = useRef<Set<string>>(new Set());
  useEffect(() => {
    knownSessionIdsRef.current = new Set(
      (sessionsQuery.data?.sessions ?? []).map((s) => s.id),
    );
  }, [sessionsQuery.data?.sessions]);

  useEffect(() => {
    const subscription = api.openGlobalChatStream({
      onEvent: (event) => {
        if (!isMountedRef.current) return;
        setLiveOverrides((prev) => ({
          ...prev,
          [event.session_id]: { event, receivedAt: Date.now() },
        }));
        if (!knownSessionIdsRef.current.has(event.session_id)) {
          void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });
        }
      },
    });
    return () => {
      subscription.close();
    };
  }, [api, queryClient]);

  const rawSessions = useMemo(
    () => sessionsQuery.data?.sessions ?? [],
    [sessionsQuery.data?.sessions],
  );

  const sessionsFetchedAt = sessionsQuery.dataUpdatedAt;
  const sessions = useMemo(
    () =>
      rawSessions.map((session) => {
        const liveEntry = liveOverrides[session.id];
        return liveEntry && liveEntry.receivedAt >= sessionsFetchedAt
          ? applyOrgEventToSession(session, liveEntry.event)
          : session;
      }),
    [liveOverrides, rawSessions, sessionsFetchedAt],
  );

  const agents = useMemo(
    () => agentsQuery.data?.agents ?? [],
    [agentsQuery.data?.agents],
  );
  const selectableAgents = useMemo(
    () => agents.filter((a) => a.status !== "disabled"),
    [agents],
  );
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

  const nowMs = Date.now();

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
      counts[b] += 1;
      if (b !== "archived") {
        counts.all += 1;
      }
    }
    return counts;
  }, [entityFilteredSessions, nowMs]);

  const visibleSessions = useMemo(() => {
    if (bucket === "all") {
      return entityFilteredSessions.filter((s) => s.status !== "archived");
    }
    return entityFilteredSessions.filter(
      (s) => classifySessionBucket(s, nowMs) === bucket,
    );
  }, [bucket, entityFilteredSessions, nowMs]);

  // Auto-select first visible session if none is selected yet.
  useEffect(() => {
    if (selectedSessionId !== null) return;
    if (sessionsQuery.isFetching) return;
    const first = visibleSessions[0] ?? entityFilteredSessions[0];
    if (first) {
      setSelectedSessionId(first.id);
    }
  }, [
    entityFilteredSessions,
    selectedSessionId,
    sessionsQuery.isFetching,
    visibleSessions,
  ]);

  // Escape closes New Chat modal or row action menu.
  useEffect(() => {
    if (!newChatOpen && !openMenuSessionId && !renamingSessionId) return;
    function onKeyDown(event: KeyboardEvent) {
      if (event.key !== "Escape" || event.defaultPrevented) return;
      event.preventDefault();
      if (newChatOpen) {
        setNewChatOpen(false);
        setNewChatError(null);
      } else if (renamingSessionId) {
        setRenamingSessionId(null);
        setRenameDraft("");
      } else if (openMenuSessionId) {
        setOpenMenuSessionId(null);
      }
    }
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [newChatOpen, openMenuSessionId, renamingSessionId]);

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
      setLiveOverrides((prev) => {
        const next = { ...prev };
        delete next[updated.id];
        return next;
      });
      queryClient.setQueryData<ChatSessionListResponse>(
        sessionsQueryKey,
        (prev) =>
          prev
            ? {
                ...prev,
                sessions: prev.sessions.map((s) =>
                  s.id === updated.id ? updated : s,
                ),
              }
            : prev,
      );
      queryClient.setQueryData<AgentChatSessionDetailResponse>(
        ["chat-session-detail", updated.id, null],
        (prev) => (prev ? { ...prev, session: updated } : prev),
      );
      setOpenMenuSessionId(null);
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
      setLiveOverrides((prev) => {
        const next = { ...prev };
        delete next[res.session.id];
        return next;
      });
      setOpenMenuSessionId(null);
      setHubActionError(null);
      void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });
      void queryClient.invalidateQueries({
        queryKey: ["chat-session-detail", res.session.id, null],
      });
    },
    onError: (err) => {
      setHubActionError(
        err instanceof ApiError
          ? err.message
          : "Failed to mark thread read.",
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
      queryClient.setQueryData<ChatSessionListResponse>(
        sessionsQueryKey,
        (prev) => {
          const existing = prev?.sessions ?? [];
          const deduped = existing.filter((s) => s.id !== created.session.id);
          return {
            org_id: prev?.org_id ?? created.session.org_id,
            sessions: [created.session, ...deduped],
          };
        },
      );
      void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });
      setNewChatOpen(false);
      setNewChatError(null);
      setSelectedSessionId(created.session.id);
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

  function handleSelectSession(sessionId: string | null) {
    setSelectedSessionId(sessionId);
    setOpenMenuSessionId(null);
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
    const repoTrimmed = newAttachWorktree ? newRepo.trim() : "";
    const baseTrimmed =
      newAttachWorktree && repoTrimmed ? newBaseRef.trim() : "";
    if (newAttachWorktree && !repoTrimmed) {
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
          ? selectedProject?.product_id ?? (newProductId || undefined)
          : newScopeKind === "ticket"
            ? selectedTicket?.product_id ?? (newProductId || undefined)
            : undefined;
    const resolvedProjectId =
      newScopeKind === "project"
        ? newProjectId
        : newScopeKind === "ticket"
          ? selectedTicket?.project_id ?? (newProjectId || undefined)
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

  const selectedModalAgent = selectableAgents.find((a) => a.id === newAgentId);
  const selectedModalProvider = selectedModalAgent
    ? providersByRuntime.get(selectedModalAgent.runtime)
    : undefined;
  const modalAllowedAutonomyOptions = allowedAutonomyStepDownOptions(
    selectedModalAgent?.chat_autonomy_mode,
  );
  const selectedModalProduct = products.find(
    (p) => p.product_id === newProductId,
  );

  const hasEntityFilters = Boolean(
    agentFilter ||
      productFilter ||
      projectFilter ||
      ticketFilter ||
      searchQuery.trim(),
  );

  function renderSessionRow(session: AgentChatSessionSummary) {
    const isSelected = selectedSessionId === session.id;
    const unreadCount = getSessionUnreadCount(session);
    const snoozed = isSessionSnoozed(session, nowMs);
    const needsAttention = isSessionAttentionOrUnread(session, nowMs);
    const menuOpen = openMenuSessionId === session.id;
    const isRenaming = renamingSessionId === session.id;

    return (
      <div
        key={session.id}
        className={`chat-hub-row${isSelected ? " is-active" : ""}${session.status === "archived" ? " is-archived" : ""}${needsAttention ? " is-attention" : ""}`}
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
              <div className="agent-chat-session-top">
                <span className="agent-chat-session-title">{session.title}</span>
                <span className="agent-chat-session-badges">
                  {unreadCount > 0 ? (
                    <span
                      className="nav-badge"
                      aria-label={`${unreadCount} unread`}
                    >
                      {unreadCount}
                    </span>
                  ) : null}
                  {session.needs_attention && unreadCount === 0 ? (
                    <span className="pill pill-blocked">Attention</span>
                  ) : null}
                  {session.pinned ? (
                    <span className="agent-chat-pin-badge">Pinned</span>
                  ) : null}
                  {snoozed ? <span className="pill">Snoozed</span> : null}
                  {session.status === "archived" ? (
                    <span className="pill">Archived</span>
                  ) : null}
                </span>
              </div>
              <div className="agent-chat-session-meta">
                <span>{session.agent_name}</span>
                <span>·</span>
                <span>{formatRuntimeLabel(session.agent_runtime_kind)}</span>
                {session.product_name ? (
                  <>
                    <span>·</span>
                    <span>{session.product_name}</span>
                  </>
                ) : null}
                {session.repository ? (
                  <>
                    <span>·</span>
                    <code className="mono-ref">{session.repository}</code>
                  </>
                ) : null}
              </div>
              {session.last_message_preview ? (
                <p className="agent-chat-session-preview">
                  {session.last_message_preview}
                </p>
              ) : null}
              <span className="agent-chat-session-time">
                {formatRelativeTime(session.last_message_at)}
              </span>
            </button>

            <div className="chat-hub-row-menu-wrap">
              <button
                type="button"
                className="btn btn-sm btn-ghost chat-hub-row-menu-btn"
                aria-label={`Thread actions for ${session.title}`}
                aria-expanded={menuOpen}
                onClick={() =>
                  setOpenMenuSessionId((curr) =>
                    curr === session.id ? null : session.id,
                  )
                }
              >
                ···
              </button>
              {menuOpen ? (
                <div
                  className="chat-hub-row-menu"
                  role="menu"
                  aria-label={`Actions for ${session.title}`}
                >
                  <button
                    type="button"
                    role="menuitem"
                    className="chat-snooze-item"
                    onClick={() =>
                      updateSessionMutation.mutate({
                        sessionId: session.id,
                        pinned: !session.pinned,
                      })
                    }
                  >
                    {session.pinned ? "Unpin" : "Pin"}
                  </button>
                  <button
                    type="button"
                    role="menuitem"
                    className="chat-snooze-item"
                    onClick={() => {
                      setOpenMenuSessionId(null);
                      setRenameDraft(session.title);
                      setRenamingSessionId(session.id);
                    }}
                  >
                    Rename
                  </button>
                  {needsAttention ? (
                    <button
                      type="button"
                      role="menuitem"
                      className="chat-snooze-item"
                      onClick={() =>
                        markReadMutation.mutate({
                          sessionId: session.id,
                          readSeq: session.latest_event_seq,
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
                          sessionId: session.id,
                          needs_attention: true,
                        })
                      }
                    >
                      Mark Unread
                    </button>
                  )}
                  {session.status === "active" ? (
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
                              sessionId: session.id,
                              snoozed_until: computeSnoozeUntilIso(preset),
                            })
                          }
                        >
                          {label}
                        </button>
                      ))}
                      {snoozed ? (
                        <button
                          type="button"
                          role="menuitem"
                          className="chat-snooze-item is-clear"
                          onClick={() =>
                            updateSessionMutation.mutate({
                              sessionId: session.id,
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
                        sessionId: session.id,
                        status:
                          session.status === "archived" ? "active" : "archived",
                      })
                    }
                  >
                    {session.status === "archived" ? "Restore" : "Archive"}
                  </button>
                </div>
              ) : null}
            </div>
          </div>
        )}
      </div>
    );
  }

  return (
    <div className="chat-hub-page">
      <div className="chat-hub-shell">
        {/* Left Thread Hub Sidebar */}
        <aside className="chat-hub-sidebar" aria-label="Chat threads hub">
          <div className="chat-hub-sidebar-head">
            <div>
              <span className="dash-eyebrow">Live Workspace</span>
              <h1 className="chat-hub-title">Chat Hub</h1>
            </div>
            <button
              type="button"
              className="inbox-btn inbox-btn-primary roster-btn-sm"
              disabled={selectableAgents.length === 0}
              onClick={openNewChatModal}
            >
              + New Chat
            </button>
          </div>

          <div className="chat-hub-search-row">
            <input
              type="search"
              className="field-input inbox-field-control"
              aria-label="Search chat threads"
              placeholder="Search threads, agents, repos..."
              value={searchQuery}
              onChange={(e) => setSearchQuery(e.target.value)}
            />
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
          <div className="chat-hub-filters" aria-label="Filter threads">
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

            {hasEntityFilters ? (
              <button
                type="button"
                className="roster-inline-link chat-hub-clear-filters"
                onClick={() => {
                  setAgentFilter("");
                  setProductFilter("");
                  setProjectFilter("");
                  setTicketFilter("");
                  setSearchQuery("");
                  syncUrlSearch({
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

          {hubActionError ? (
            <div className="form-error chat-hub-sidebar-error" role="alert">
              {hubActionError}
            </div>
          ) : null}

          {/* Thread List */}
          <div className="chat-hub-list" aria-label="Filtered chat threads">
            {sessionsQuery.isLoading ? (
              <div className="agent-chat-rail-empty">Loading threads...</div>
            ) : sessionsQuery.isError ? (
              <div className="agent-chat-rail-empty" role="alert">
                {sessionsQuery.error instanceof ApiError
                  ? sessionsQuery.error.message
                  : "Unable to load chat threads."}
              </div>
            ) : visibleSessions.length === 0 ? (
              <div className="agent-chat-rail-empty">
                No threads match this filter.
              </div>
            ) : bucket === "all" ? (
              GROUP_SECTIONS.filter((g) => g.id !== "archived").map((group) => {
                const groupItems = visibleSessions.filter(
                  (s) => classifySessionBucket(s, nowMs) === group.id,
                );
                if (groupItems.length === 0) return null;
                return (
                  <section
                    key={group.id}
                    className="chat-hub-group"
                    aria-label={group.label}
                  >
                    <h2 className="chat-hub-group-label">
                      <span>{group.label}</span>
                      <span>{groupItems.length}</span>
                    </h2>
                    {groupItems.map(renderSessionRow)}
                  </section>
                );
              })
            ) : (
              visibleSessions.map(renderSessionRow)
            )}
          </div>
        </aside>

        {/* Right Live Thread Panel */}
        <section className="chat-hub-main" aria-label="Active chat thread">
          <AgentChatPanel
            variant="embedded"
            hideSessionRail
            controlledSessionId={selectedSessionId}
            onSessionSelect={handleSelectSession}
            onOpenNewChat={openNewChatModal}
            onNavigateProviders={() =>
              void navigate({ to: "/settings", search: { tab: "providers" } })
            }
          />
        </section>
      </div>

      {/* + New Chat Modal */}
      {newChatOpen ? (
        <div
          className="modal-backdrop"
          role="presentation"
          onClick={(e) => {
            if (e.target === e.currentTarget) {
              setNewChatOpen(false);
              setNewChatError(null);
            }
          }}
        >
          <form
            className="modal-dialog"
            role="dialog"
            aria-modal="true"
            aria-labelledby="hub-new-chat-title"
            onSubmit={handleCreateChatSubmit}
          >
            <div className="modal-head">
              <h2 id="hub-new-chat-title" className="modal-title">
                New Agent Chat Thread
              </h2>
              <button
                type="button"
                className="btn btn-sm btn-ghost"
                onClick={() => {
                  setNewChatOpen(false);
                  setNewChatError(null);
                }}
              >
                Close
              </button>
            </div>

            <div className="modal-body">
              <div className="form-field">
                <label htmlFor="hub-new-agent">Agent</label>
                <select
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
                      const prov = providersByRuntime.get(agent.runtime);
                      const statusText = prov
                        ? ` · ${formatProviderStatusLabel(prov.status)}`
                        : "";
                      return (
                        <option key={agent.id} value={agent.id}>
                          {agent.name} · {agent.role} (
                          {formatRuntimeLabel(agent.runtime)}
                          {statusText})
                        </option>
                      );
                    })
                  )}
                </select>
              </div>

              {selectedModalAgent && selectedModalProvider ? (
                <div className="chat-hub-provider-row">
                  <span className="chat-hub-provider-label">
                    Runtime provider: {selectedModalProvider.display_name}
                  </span>
                  <span
                    className={providerStatusPillClass(
                      selectedModalProvider.status,
                    )}
                  >
                    {formatProviderStatusLabel(selectedModalProvider.status)}
                  </span>
                  {selectedModalProvider.status !== "connected" ? (
                    <button
                      type="button"
                      className="roster-inline-link"
                      onClick={() => {
                        setNewChatOpen(false);
                        void navigate({
                          to: "/settings",
                          search: { tab: "providers" },
                        });
                      }}
                    >
                      Configure in Settings → Providers
                    </button>
                  ) : null}
                </div>
              ) : null}

              <div className="form-row-2">
                <div className="form-field">
                  <label htmlFor="hub-new-scope">Scope</label>
                  <select
                    id="hub-new-scope"
                    className="field-select inbox-field-control"
                    value={newScopeKind}
                    onChange={(e) =>
                      setNewScopeKind(e.target.value as ChatScopeKind)
                    }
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
                  checked={newAttachWorktree}
                  onChange={(e) => setNewAttachWorktree(e.target.checked)}
                />
                <span>
                  Attach isolated Git worktree &amp; per-turn checkpoints
                </span>
              </label>

              {newAttachWorktree ? (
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
                    never escalate above it or Product safety policies.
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
                onClick={() => {
                  setNewChatOpen(false);
                  setNewChatError(null);
                }}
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
        </div>
      ) : null}
    </div>
  );
}
