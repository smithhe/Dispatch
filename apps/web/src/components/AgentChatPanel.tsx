import {
  useEffect,
  useId,
  useMemo,
  useRef,
  useState,
  type FormEvent,
  type KeyboardEvent as ReactKeyboardEvent,
} from "react";
import {
  useMutation,
  useMutationState,
  useQuery,
  useQueryClient,
} from "@tanstack/react-query";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import {
  formatAgentInitials,
  formatRelativeTime,
  formatRuntimeLabel,
} from "../lib/format";
import type {
  AgentChatMessageItem,
  AgentChatSessionDetailResponse,
  AgentChatSessionSummary,
  ChatScopeKind,
  ChatSessionListResponse,
  OwnerAgentDetail,
} from "../types";

export interface AgentChatPanelProps {
  /** Render inside a slide-over drawer overlay or embedded directly within a page layout. */
  variant?: "drawer" | "embedded";
  /** Optional organization scope override. */
  orgId?: string;
  /** Optional fixed scope kind; defaults to "workspace" when creating sessions. */
  scopeKind?: ChatScopeKind;
  /** Fixed product identifier for product/project/ticket scoped panels. */
  productId?: string;
  /** Human-readable product name for header context and badges. */
  productName?: string;
  /** Fixed project identifier for project/ticket scoped panels. */
  projectId?: string;
  /** Fixed ticket identifier for ticket scoped panels. */
  ticketId?: string;
  /** Default agent to pre-select when creating a new chat session. */
  defaultAgentId?: string;
  /** When true, filter the listed chat sessions and new-chat picker to `defaultAgentId`. */
  filterByDefaultAgent?: boolean;
  /** Default pin state for newly created chat sessions (e.g. `true` for Product chats). */
  defaultPinned?: boolean;
  /** True when the parent scope (e.g., Product) is archived. */
  isScopeArchived?: boolean;
  /** Optional panel heading override. */
  heading?: string;
  /** Optional panel subheading override. */
  subheading?: string;
  /** Close handler (enables Close button and Escape dismissal in drawer mode). */
  onClose?: () => void;
}

function formatScopeLabel(
  scopeKind: ChatScopeKind,
  productName?: string,
  productId?: string,
): string {
  switch (scopeKind) {
    case "workspace":
      return "Workspace";
    case "product":
      return productName ?? productId ?? "Product";
    case "project":
      return "Project";
    case "ticket":
      return "Ticket";
  }
}

function formatAgentOptionLabel(agent: OwnerAgentDetail): string {
  const parts = [agent.name, agent.role];
  const runtimeParts = [formatRuntimeLabel(agent.runtime)];
  if (agent.model) {
    runtimeParts.push(agent.model);
  }
  const suffix = agent.status === "disabled" ? " — disabled" : "";
  return `${parts.join(" · ")} (${runtimeParts.join(" · ")})${suffix}`;
}

function formatMessageStatusLabel(
  status: AgentChatMessageItem["status"],
): string | null {
  switch (status) {
    case "completed":
      return null;
    case "unavailable":
      return "Unavailable";
    case "error":
      return "Error";
  }
}

function compareChatSessions(
  a: AgentChatSessionSummary,
  b: AgentChatSessionSummary,
): number {
  if (a.pinned !== b.pinned) {
    return a.pinned ? -1 : 1;
  }
  const aMs = Date.parse(a.last_message_at);
  const bMs = Date.parse(b.last_message_at);
  const timeDiff =
    Number.isNaN(aMs) || Number.isNaN(bMs)
      ? b.last_message_at.localeCompare(a.last_message_at)
      : bMs - aMs;
  if (timeDiff !== 0) {
    return timeDiff;
  }
  return b.id.localeCompare(a.id);
}

const SEND_CHAT_MESSAGE_MUTATION_KEY = ["chat-send-message"] as const;
const SERVER_TURN_PENDING_WINDOW_MS = 120_000;

function sendFlightKey(requestOrgId: string | null, sessionId: string): string {
  return `${requestOrgId ?? ""}:${sessionId}`;
}

function isRecentUnpairedOwnerMessage(
  msg: AgentChatMessageItem | undefined,
): boolean {
  if (!msg || msg.role !== "owner") {
    return false;
  }
  const createdMs = Date.parse(msg.created_at);
  if (Number.isNaN(createdMs)) {
    return false;
  }
  const ageMs = Date.now() - createdMs;
  return ageMs >= -60_000 && ageMs < SERVER_TURN_PENDING_WINDOW_MS;
}

export function AgentChatPanel({
  variant = "drawer",
  orgId,
  scopeKind,
  productId,
  productName,
  projectId,
  ticketId,
  defaultAgentId,
  filterByDefaultAgent = false,
  defaultPinned = false,
  isScopeArchived = false,
  heading,
  subheading,
  onClose,
}: AgentChatPanelProps) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();
  const headingId = useId();

  const [includeArchived, setIncludeArchived] = useState(false);
  const [activeSessionId, setActiveSessionId] = useState<string | null>(null);

  // + New Chat inline creator state
  const [creatingNew, setCreatingNew] = useState(false);
  const [newAgentId, setNewAgentId] = useState<string>(defaultAgentId ?? "");
  const [newTitle, setNewTitle] = useState("");
  const [newPinned, setNewPinned] = useState(defaultPinned);
  const [createError, setCreateError] = useState<string | null>(null);

  // Inline rename state
  const [renaming, setRenaming] = useState(false);
  const [renameDraft, setRenameDraft] = useState("");
  const [actionError, setActionError] = useState<string | null>(null);

  // Composer state
  const [messageDraft, setMessageDraft] = useState("");
  const [sendError, setSendError] = useState<string | null>(null);
  const [serverTurnExpiryTick, setServerTurnExpiryTick] = useState(0);

  // Refs for mount lifecycle, active scope/session targeting, and synchronous double-submit guarding.
  const isMountedRef = useRef(true);
  const interactionEpochRef = useRef(0);
  const activeOrgIdRef = useRef<string | null>(orgId ?? null);
  activeOrgIdRef.current = orgId ?? null;
  const activeSessionIdRef = useRef<string | null>(null);
  activeSessionIdRef.current = activeSessionId;
  const inFlightSendRef = useRef<Record<string, number>>({});
  const didMountScopeEffectRef = useRef(false);

  useEffect(() => {
    isMountedRef.current = true;
    return () => {
      isMountedRef.current = false;
      interactionEpochRef.current += 1;
    };
  }, []);

  function resetSessionTransientState() {
    setRenaming(false);
    setRenameDraft("");
    setActionError(null);
    setSendError(null);
    setMessageDraft("");
  }

  const listFilterAgentId =
    filterByDefaultAgent && defaultAgentId ? defaultAgentId : undefined;

  // Reset transient state whenever the panel's scope props change (crucial for embedded reuse).
  useEffect(() => {
    if (!didMountScopeEffectRef.current) {
      didMountScopeEffectRef.current = true;
      return;
    }
    interactionEpochRef.current += 1;
    setActiveSessionId(null);
    setCreatingNew(false);
    setCreateError(null);
    setNewTitle("");
    setNewPinned(defaultPinned);
    setNewAgentId(defaultAgentId ?? "");
    resetSessionTransientState();
  }, [
    orgId,
    scopeKind,
    productId,
    projectId,
    ticketId,
    listFilterAgentId,
    defaultAgentId,
    defaultPinned,
  ]);

  const sessionsQueryKey = useMemo(
    () =>
      [
        "chat-sessions",
        {
          orgId: orgId ?? null,
          agentId: listFilterAgentId ?? null,
          scopeKind: scopeKind ?? null,
          productId: productId ?? null,
          projectId: projectId ?? null,
          ticketId: ticketId ?? null,
          includeArchived,
        },
      ] as const,
    [
      orgId,
      listFilterAgentId,
      scopeKind,
      productId,
      projectId,
      ticketId,
      includeArchived,
    ],
  );

  const sessionsQuery = useQuery({
    queryKey: sessionsQueryKey,
    queryFn: ({ signal }) =>
      api.listChatSessions(
        {
          org_id: orgId,
          agent_id: listFilterAgentId,
          scope_kind: scopeKind,
          product_id: productId,
          project_id: projectId,
          ticket_id: ticketId,
          include_archived: includeArchived,
        },
        signal,
      ),
    staleTime: 10_000,
    retry: false,
  });

  const agentsQueryKey = useMemo(
    () => (orgId ? (["agents-teams", orgId] as const) : (["agents-teams"] as const)),
    [orgId],
  );

  const agentsQuery = useQuery({
    queryKey: agentsQueryKey,
    queryFn: ({ signal }) => api.listAgentsAndTeams(orgId, signal),
    staleTime: 15_000,
    retry: false,
  });

  const sessions = useMemo(
    () => sessionsQuery.data?.sessions ?? [],
    [sessionsQuery.data?.sessions],
  );
  const agents = useMemo(
    () => agentsQuery.data?.agents ?? [],
    [agentsQuery.data?.agents],
  );
  const scopedAgents = useMemo(
    () =>
      listFilterAgentId
        ? agents.filter((a) => a.id === listFilterAgentId)
        : agents,
    [agents, listFilterAgentId],
  );
  const selectableAgents = useMemo(
    () => scopedAgents.filter((a) => a.status !== "disabled"),
    [scopedAgents],
  );

  // Keep default agent selection synchronized as agents load; clear when none are selectable.
  useEffect(() => {
    if (selectableAgents.length === 0) {
      if (newAgentId !== "") {
        setNewAgentId("");
      }
      return;
    }
    if (
      newAgentId &&
      selectableAgents.some((agent) => agent.id === newAgentId)
    ) {
      return;
    }
    if (
      defaultAgentId &&
      selectableAgents.some((agent) => agent.id === defaultAgentId)
    ) {
      setNewAgentId(defaultAgentId);
      return;
    }
    const firstSelectable = selectableAgents[0];
    if (firstSelectable) {
      setNewAgentId(firstSelectable.id);
    }
  }, [defaultAgentId, newAgentId, selectableAgents]);

  // Auto-select the top session when sessions load or the active session disappears from view.
  // Skip resetting while a refetch is in flight so a newly created session is never bounced.
  useEffect(() => {
    if (creatingNew) {
      return;
    }
    if (
      activeSessionId !== null &&
      sessions.some((session) => session.id === activeSessionId)
    ) {
      return;
    }
    if (sessionsQuery.isFetching) {
      return;
    }
    const firstSession = sessions[0];
    if (firstSession) {
      if (activeSessionId !== firstSession.id) {
        resetSessionTransientState();
        setActiveSessionId(firstSession.id);
      }
    } else if (activeSessionId !== null && !sessionsQuery.isLoading) {
      resetSessionTransientState();
      setActiveSessionId(null);
    }
  }, [
    activeSessionId,
    creatingNew,
    sessions,
    sessionsQuery.isFetching,
    sessionsQuery.isLoading,
  ]);

  const detailQueryKey = useMemo(
    () => ["chat-session-detail", activeSessionId, orgId ?? null] as const,
    [activeSessionId, orgId],
  );

  const detailQuery = useQuery({
    queryKey: detailQueryKey,
    queryFn: ({ signal }) =>
      api.getChatSession(activeSessionId!, orgId, signal),
    enabled: Boolean(activeSessionId),
    staleTime: 5_000,
    retry: false,
    refetchInterval: (query) => {
      const data = query.state.data;
      if (!data || data.session.status === "archived" || isScopeArchived) {
        return false;
      }
      const targetKey = sendFlightKey(orgId ?? null, data.session.id);
      const hasPendingClientSend = queryClient
        .getMutationCache()
        .findAll({
          mutationKey: SEND_CHAT_MESSAGE_MUTATION_KEY,
          status: "pending",
        })
        .some((mutation) => {
          const vars = mutation.state.variables as
            | { requestOrgId: string | null; sessionId: string }
            | undefined;
          return (
            vars !== undefined &&
            sendFlightKey(vars.requestOrgId, vars.sessionId) === targetKey
          );
        });
      if (hasPendingClientSend) {
        return false;
      }
      const lastMsg = data.messages[data.messages.length - 1];
      return isRecentUnpairedOwnerMessage(lastMsg) ? 1_500 : false;
    },
  });

  const activeSession: AgentChatSessionSummary | null =
    detailQuery.data?.session ??
    sessions.find((s) => s.id === activeSessionId) ??
    null;
  const messages: AgentChatMessageItem[] = detailQuery.data?.messages ?? [];

  // Escape-key handling for rename -> new chat -> drawer close.
  // In embedded mode, defer Escape when any modal dialog is open above the page.
  useEffect(() => {
    function handleKeyDown(event: KeyboardEvent) {
      if (event.key !== "Escape" || event.defaultPrevented) {
        return;
      }
      if (
        variant === "embedded" &&
        document.querySelector('[role="dialog"][aria-modal="true"]')
      ) {
        return;
      }
      if (renaming) {
        event.preventDefault();
        setRenaming(false);
        setRenameDraft("");
        setActionError(null);
        return;
      }
      if (creatingNew) {
        event.preventDefault();
        setCreatingNew(false);
        setCreateError(null);
        return;
      }
      if (variant === "drawer" && onClose) {
        event.preventDefault();
        onClose();
      }
    }
    window.addEventListener("keydown", handleKeyDown);
    return () => window.removeEventListener("keydown", handleKeyDown);
  }, [creatingNew, onClose, renaming, variant]);

  function selectSession(sessionId: string) {
    interactionEpochRef.current += 1;
    setCreatingNew(false);
    resetSessionTransientState();
    setActiveSessionId(sessionId);
  }

  function openNewChatForm() {
    interactionEpochRef.current += 1;
    setRenaming(false);
    setCreateError(null);
    setActionError(null);
    setNewTitle("");
    setNewPinned(defaultPinned);
    if (
      defaultAgentId &&
      selectableAgents.some((a) => a.id === defaultAgentId)
    ) {
      setNewAgentId(defaultAgentId);
    } else if (
      (!newAgentId || !selectableAgents.some((a) => a.id === newAgentId)) &&
      selectableAgents[0]
    ) {
      setNewAgentId(selectableAgents[0].id);
    } else if (selectableAgents.length === 0) {
      setNewAgentId("");
    }
    setCreatingNew(true);
  }

  const createSessionMutation = useMutation({
    mutationFn: (payload: {
      epoch: number;
      requestOrgId: string | null;
      agent_id: string;
      title?: string;
      pinned: boolean;
    }) =>
      api.createChatSession({
        org_id:
          payload.requestOrgId ??
          sessionsQuery.data?.org_id ??
          agentsQuery.data?.org_id,
        agent_id: payload.agent_id,
        scope_kind: scopeKind ?? "workspace",
        product_id: scopeKind && scopeKind !== "workspace" ? productId : undefined,
        project_id:
          scopeKind === "project" || scopeKind === "ticket"
            ? projectId
            : undefined,
        ticket_id: scopeKind === "ticket" ? ticketId : undefined,
        title: payload.title,
        pinned: payload.pinned,
      }),
    onSuccess: (created, variables) => {
      // Seed detail cache and synchronously insert into the active list cache BEFORE selecting
      // so the auto-select effect never bounces off the newly created session on slow networks.
      queryClient.setQueryData<AgentChatSessionDetailResponse>(
        ["chat-session-detail", created.session.id, variables.requestOrgId],
        created,
      );
      const matchesCurrentList =
        interactionEpochRef.current === variables.epoch &&
        (!orgId || created.session.org_id === orgId) &&
        (!listFilterAgentId || created.session.agent_id === listFilterAgentId) &&
        (!scopeKind || created.session.scope_kind === scopeKind) &&
        (!productId || created.session.product_id === productId) &&
        (!projectId || created.session.project_id === projectId) &&
        (!ticketId || created.session.ticket_id === ticketId) &&
        (includeArchived || created.session.status === "active");
      if (matchesCurrentList) {
        queryClient.setQueryData<ChatSessionListResponse>(
          sessionsQueryKey,
          (prev) => {
            const existing = prev?.sessions ?? [];
            const deduped = existing.filter((s) => s.id !== created.session.id);
            const merged = [created.session, ...deduped].sort(
              compareChatSessions,
            );
            return {
              org_id: prev?.org_id ?? created.session.org_id,
              sessions: merged,
            };
          },
        );
      }
      void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });
      if (interactionEpochRef.current !== variables.epoch) {
        return;
      }
      setCreateError(null);
      setCreatingNew(false);
      setNewTitle("");
      resetSessionTransientState();
      setActiveSessionId(created.session.id);
    },
    onError: (err, variables) => {
      if (interactionEpochRef.current !== variables.epoch) {
        return;
      }
      setCreateError(
        err instanceof ApiError
          ? err.message
          : "Failed to create agent chat session.",
      );
    },
  });

  const updateSessionMutation = useMutation({
    mutationFn: (payload: {
      epoch: number;
      requestOrgId: string | null;
      sessionId: string;
      title?: string;
      pinned?: boolean;
      status?: "active" | "archived";
    }) =>
      api.updateChatSession(
        payload.sessionId,
        {
          title: payload.title,
          pinned: payload.pinned,
          status: payload.status,
        },
        { orgId: payload.requestOrgId ?? undefined },
      ),
    onSuccess: (updated, variables) => {
      queryClient.setQueryData<AgentChatSessionDetailResponse>(
        ["chat-session-detail", updated.id, variables.requestOrgId],
        (prev) => (prev ? { ...prev, session: updated } : prev),
      );
      void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });
      if (
        interactionEpochRef.current !== variables.epoch ||
        activeSessionIdRef.current !== variables.sessionId
      ) {
        return;
      }
      setActionError(null);
      if (variables.title !== undefined) {
        setRenaming(false);
        setRenameDraft("");
      }
    },
    onError: (err, variables) => {
      if (
        interactionEpochRef.current !== variables.epoch ||
        activeSessionIdRef.current !== variables.sessionId
      ) {
        return;
      }
      setActionError(
        err instanceof ApiError
          ? err.message
          : "Failed to update chat session.",
      );
    },
  });

  const sendMessageMutation = useMutation({
    mutationKey: SEND_CHAT_MESSAGE_MUTATION_KEY,
    mutationFn: (payload: {
      requestOrgId: string | null;
      sessionId: string;
      content: string;
    }) =>
      api.postChatMessage(
        payload.sessionId,
        { content: payload.content },
        { orgId: payload.requestOrgId ?? undefined },
      ),
    onSuccess: async (res, variables) => {
      const detailKey = [
        "chat-session-detail",
        variables.sessionId,
        variables.requestOrgId,
      ] as const;
      // Cancel any in-flight detail GET before writing the owner+agent pair so a stale
      // pre-reply poll cannot overwrite the completed transcript.
      await queryClient.cancelQueries({ queryKey: detailKey });
      let needsDetailRefetch = false;
      queryClient.setQueryData<AgentChatSessionDetailResponse>(
        detailKey,
        (prev) => {
          if (!prev) {
            needsDetailRefetch = true;
          }
          const existing = prev?.messages ?? [];
          const byId = new Map(existing.map((m) => [m.id, m]));
          byId.set(res.owner_message.id, res.owner_message);
          byId.set(res.agent_message.id, res.agent_message);
          const merged = Array.from(byId.values()).sort((a, b) => a.seq - b.seq);
          if (
            merged.length < res.agent_message.seq ||
            merged.some((m, idx) => m.seq !== idx + 1)
          ) {
            needsDetailRefetch = true;
          }
          return {
            session: res.session,
            messages: merged,
          };
        },
      );
      if (needsDetailRefetch) {
        void queryClient.invalidateQueries({ queryKey: detailKey });
      }
      void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });
    },
    onError: (_err, variables) => {
      // Owner message (or a detached agent reply) may have been persisted before failure;
      // resync both detail and list caches so the UI reflects durable server state.
      void queryClient.invalidateQueries({
        queryKey: [
          "chat-session-detail",
          variables.sessionId,
          variables.requestOrgId,
        ],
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

  // Observe send mutation transitions from MutationCache so whichever mounted panel is
  // currently viewing `(requestOrgId, sessionId)` surfaces errors (even after drawer
  // unmount/remount or A -> B -> A switches) and clears sent drafts cleanly.
  useEffect(() => {
    const cache = queryClient.getMutationCache();
    return cache.subscribe((event) => {
      if (event.type !== "updated" || !isMountedRef.current) {
        return;
      }
      const mutation = event.mutation;
      if (
        mutation.options.mutationKey?.[0] !== SEND_CHAT_MESSAGE_MUTATION_KEY[0]
      ) {
        return;
      }
      const vars = mutation.state.variables as
        | { requestOrgId: string | null; sessionId: string; content: string }
        | undefined;
      if (
        !vars ||
        vars.requestOrgId !== activeOrgIdRef.current ||
        vars.sessionId !== activeSessionIdRef.current
      ) {
        return;
      }
      if (event.action.type === "error") {
        const err = event.action.error;
        setSendError(
          err instanceof ApiError
            ? err.message
            : "Failed to send message to agent.",
        );
      } else if (event.action.type === "success") {
        setSendError(null);
        setMessageDraft((prev) =>
          prev.trim() === vars.content ? "" : prev,
        );
      } else if (event.action.type === "pending") {
        setSendError(null);
      }
    });
  }, [queryClient]);

  // Surface the latest unrecovered send error for `(orgId, activeSessionId)` when mounting
  // or returning to a session whose send rejected while the drawer was closed or off-screen.
  useEffect(() => {
    if (!activeSessionId) {
      return;
    }
    const targetOrgId = orgId ?? null;
    const matching = queryClient
      .getMutationCache()
      .findAll({ mutationKey: SEND_CHAT_MESSAGE_MUTATION_KEY })
      .filter((mutation) => {
        const vars = mutation.state.variables as
          | { requestOrgId: string | null; sessionId: string }
          | undefined;
        return (
          vars !== undefined &&
          vars.requestOrgId === targetOrgId &&
          vars.sessionId === activeSessionId
        );
      });
    const latest = matching.reduce<(typeof matching)[number] | null>(
      (best, curr) =>
        !best || curr.mutationId > best.mutationId ? curr : best,
      null,
    );
    if (!latest || latest.state.status !== "error") {
      return;
    }
    const cachedDetail =
      queryClient.getQueryData<AgentChatSessionDetailResponse>([
        "chat-session-detail",
        activeSessionId,
        targetOrgId,
      ]);
    const latestCachedMsg =
      cachedDetail?.messages[cachedDetail.messages.length - 1];
    if (
      latestCachedMsg?.role === "agent" &&
      Date.parse(latestCachedMsg.created_at) >= latest.state.submittedAt
    ) {
      return;
    }
    const err = latest.state.error;
    setSendError(
      err instanceof ApiError
        ? err.message
        : "Failed to send message to agent.",
    );
  }, [activeSessionId, orgId, queryClient]);

  // Read pending sends from TanStack Query's MutationCache so in-flight state survives
  // drawer unmount/remount within the same QueryClient without leaking across sessions.
  const pendingSendKeys = useMutationState({
    filters: {
      mutationKey: SEND_CHAT_MESSAGE_MUTATION_KEY,
      status: "pending",
    },
    select: (mutation) => {
      const vars = mutation.state.variables as
        | { requestOrgId: string | null; sessionId: string }
        | undefined;
      return vars ? sendFlightKey(vars.requestOrgId, vars.sessionId) : null;
    },
  });

  const selectedAgentIsEligible = selectableAgents.some(
    (agent) => agent.id === newAgentId,
  );

  function handleCreateSubmit(event: FormEvent) {
    event.preventDefault();
    if (isScopeArchived || createSessionMutation.isPending) {
      return;
    }
    if (!selectedAgentIsEligible) {
      setCreateError("Select an active attached agent to start a chat.");
      return;
    }
    setCreateError(null);
    createSessionMutation.mutate({
      epoch: interactionEpochRef.current,
      requestOrgId: orgId ?? null,
      agent_id: newAgentId,
      title: newTitle.trim() || undefined,
      pinned: newPinned,
    });
  }

  function handleRenameSubmit(event: FormEvent) {
    event.preventDefault();
    if (!activeSession || isScopeArchived || updateSessionMutation.isPending) {
      return;
    }
    const trimmed = renameDraft.trim();
    if (!trimmed) {
      setActionError("Chat title cannot be empty.");
      return;
    }
    setActionError(null);
    updateSessionMutation.mutate({
      epoch: interactionEpochRef.current,
      requestOrgId: orgId ?? null,
      sessionId: activeSession.id,
      title: trimmed,
    });
  }

  const activeSendKey = activeSession
    ? sendFlightKey(orgId ?? null, activeSession.id)
    : null;
  const isClientSendPending =
    activeSendKey !== null && pendingSendKeys.includes(activeSendKey);
  const lastTranscriptMessage = messages[messages.length - 1];
  const isActiveScopeForServerTurn = Boolean(
    activeSession &&
      activeSession.status === "active" &&
      !isScopeArchived,
  );
  const serverTurnCreatedMs =
    isActiveScopeForServerTurn && lastTranscriptMessage?.role === "owner"
      ? Date.parse(lastTranscriptMessage.created_at)
      : Number.NaN;
  const isServerTurnPending =
    !Number.isNaN(serverTurnCreatedMs) &&
    isRecentUnpairedOwnerMessage(lastTranscriptMessage);
  const isSendingCurrentSession = isClientSendPending || isServerTurnPending;

  // Deterministically re-render when the 120s unpaired-owner window expires so the
  // composer and Archive button always unlock even if polls return an identical payload,
  // render-to-effect crosses the boundary, or setTimeout fires ~1ms early.
  useEffect(() => {
    if (!isServerTurnPending || Number.isNaN(serverTurnCreatedMs)) {
      return;
    }
    const remainingMs =
      serverTurnCreatedMs + SERVER_TURN_PENDING_WINDOW_MS - Date.now();
    const timerId = window.setTimeout(() => {
      setServerTurnExpiryTick((tick) => tick + 1);
    }, Math.max(0, remainingMs));
    return () => window.clearTimeout(timerId);
  }, [isServerTurnPending, serverTurnCreatedMs, serverTurnExpiryTick]);

  // Clear stale send errors once a paired agent reply arrives in the active session
  // (e.g., after background polling recovers a detached server turn).
  const prevLastTranscriptRef = useRef<{
    sessionId: string | null;
    messageId: string | null;
  }>({ sessionId: null, messageId: null });
  const detailSessionId = detailQuery.data?.session.id ?? null;
  const lastTranscriptMessageId = lastTranscriptMessage?.id ?? null;
  const lastTranscriptMessageRole = lastTranscriptMessage?.role ?? null;

  useEffect(() => {
    const prev = prevLastTranscriptRef.current;
    if (
      prev.sessionId === detailSessionId &&
      detailSessionId !== null &&
      lastTranscriptMessageId !== null &&
      lastTranscriptMessageId !== prev.messageId &&
      lastTranscriptMessageRole === "agent"
    ) {
      setSendError(null);
    }
    prevLastTranscriptRef.current = {
      sessionId: detailSessionId,
      messageId: lastTranscriptMessageId,
    };
  }, [detailSessionId, lastTranscriptMessageId, lastTranscriptMessageRole]);
  const isTranscriptReady = Boolean(
    activeSession &&
      !detailQuery.isLoading &&
      detailQuery.data?.session.id === activeSession.id,
  );

  function handleSendSubmit(event: FormEvent) {
    event.preventDefault();
    if (!activeSession || !isTranscriptReady || isSendingCurrentSession) {
      return;
    }
    const trimmed = messageDraft.trim();
    if (!trimmed) {
      return;
    }
    if (
      isScopeArchived ||
      activeSession.status === "archived" ||
      activeSession.agent_status === "disabled"
    ) {
      return;
    }
    const requestOrgId = orgId ?? null;
    const sendKey = sendFlightKey(requestOrgId, activeSession.id);
    if ((inFlightSendRef.current[sendKey] ?? 0) > 0) {
      return;
    }
    inFlightSendRef.current[sendKey] =
      (inFlightSendRef.current[sendKey] ?? 0) + 1;
    setSendError(null);
    sendMessageMutation.mutate({
      requestOrgId,
      sessionId: activeSession.id,
      content: trimmed,
    });
  }

  function handleComposerKeyDown(event: ReactKeyboardEvent<HTMLTextAreaElement>) {
    if (
      event.key === "Enter" &&
      !event.shiftKey &&
      !event.nativeEvent.isComposing
    ) {
      event.preventDefault();
      handleSendSubmit(event);
    }
  }

  const resolvedHeading =
    heading ??
    (scopeKind === "product"
      ? `${productName ?? productId ?? "Product"} Chats`
      : "Agent Chat");
  const resolvedSubheading =
    subheading ??
    (scopeKind === "product"
      ? "Persistent, product-scoped conversations with attached roster agents."
      : "Direct persistent conversations with attached workspace agents.");

  const isSessionArchived = activeSession?.status === "archived";
  const isAgentDisabled = activeSession?.agent_status === "disabled";
  const composerDisabled =
    !activeSession ||
    !isTranscriptReady ||
    isScopeArchived ||
    isSessionArchived ||
    isAgentDisabled ||
    isSendingCurrentSession;

  const panelBody = (
    <div className="agent-chat-shell">
      <header className="agent-chat-head">
        <div className="agent-chat-head-copy">
          <div className="agent-chat-head-eyebrow-row">
            <span className="dash-eyebrow">Interactive Agent Chat</span>
            {scopeKind ? (
              <span className="pill">
                {formatScopeLabel(scopeKind, productName, productId)}
              </span>
            ) : null}
            {isScopeArchived ? (
              <span className="pill pill-stopped">Archived Product</span>
            ) : null}
          </div>
          <h2 id={headingId} className="agent-chat-title">
            {resolvedHeading}
          </h2>
          <p className="agent-chat-sub">{resolvedSubheading}</p>
        </div>
        {onClose ? (
          <button
            type="button"
            className="btn btn-sm btn-ghost"
            onClick={onClose}
          >
            Close
          </button>
        ) : null}
      </header>

      {isScopeArchived ? (
        <div className="offline-banner agent-chat-banner" role="status">
          <span>
            This product is archived. Existing chat transcripts remain readable
            and active sessions can still be archived, but starting new chats or
            posting new messages is disabled.
          </span>
        </div>
      ) : null}

      <div className="agent-chat-workspace">
        {/* Session list rail */}
        <aside
          className="agent-chat-rail"
          aria-label="Agent chat sessions list"
        >
          <div className="agent-chat-rail-head">
            <button
              type="button"
              className="inbox-btn inbox-btn-primary roster-btn-sm"
              disabled={isScopeArchived || selectableAgents.length === 0}
              onClick={openNewChatForm}
            >
              + New Chat
            </button>
            <label className="agent-chat-archived-toggle">
              <input
                type="checkbox"
                checked={includeArchived}
                onChange={(e) => setIncludeArchived(e.target.checked)}
              />
              <span>Archived</span>
            </label>
          </div>

          <div className="agent-chat-session-list">
            {sessionsQuery.isLoading ? (
              <div className="agent-chat-rail-empty">Loading chats...</div>
            ) : sessionsQuery.isError ? (
              <div className="agent-chat-rail-empty" role="alert">
                {sessionsQuery.error instanceof ApiError
                  ? sessionsQuery.error.message
                  : "Unable to load chat sessions."}
              </div>
            ) : sessions.length === 0 ? (
              <div className="agent-chat-rail-empty">
                No {includeArchived ? "" : "active "}chats yet.
                {!isScopeArchived && selectableAgents.length > 0
                  ? " Start a new chat with an agent."
                  : ""}
              </div>
            ) : (
              sessions.map((session) => {
                const isSelected =
                  !creatingNew && activeSessionId === session.id;
                return (
                  <button
                    key={session.id}
                    type="button"
                    className={`agent-chat-session-item${isSelected ? " is-active" : ""}${session.status === "archived" ? " is-archived" : ""}`}
                    aria-current={isSelected ? "true" : undefined}
                    onClick={() => selectSession(session.id)}
                  >
                    <div className="agent-chat-session-top">
                      <span className="agent-chat-session-title">
                        {session.title}
                      </span>
                      <span className="agent-chat-session-badges">
                        {session.pinned ? (
                          <span className="agent-chat-pin-badge">Pinned</span>
                        ) : null}
                        {session.status === "archived" ? (
                          <span className="pill">Archived</span>
                        ) : null}
                      </span>
                    </div>
                    <div className="agent-chat-session-meta">
                      <span>{session.agent_name}</span>
                      <span>·</span>
                      <span>{formatRuntimeLabel(session.agent_runtime_kind)}</span>
                      <span>·</span>
                      <span>
                        {session.message_count}{" "}
                        {session.message_count === 1 ? "msg" : "msgs"}
                      </span>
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
                );
              })
            )}
          </div>
        </aside>

        {/* Main transcript / new-chat column */}
        <div className="agent-chat-main">
          {creatingNew ? (
            <form
              className="agent-chat-new-form"
              onSubmit={handleCreateSubmit}
              aria-label="New agent chat session"
            >
              <div className="agent-chat-new-head">
                <h3 className="agent-chat-new-title">Start a New Agent Chat</h3>
                <button
                  type="button"
                  className="btn btn-sm btn-ghost"
                  onClick={() => {
                    setCreatingNew(false);
                    setCreateError(null);
                  }}
                >
                  Cancel
                </button>
              </div>

              <div className="form-field">
                <label htmlFor={`${headingId}-agent-select`}>Agent</label>
                <select
                  id={`${headingId}-agent-select`}
                  className="field-select inbox-field-control"
                  value={newAgentId}
                  disabled={
                    Boolean(listFilterAgentId) ||
                    isScopeArchived ||
                    selectableAgents.length === 0
                  }
                  onChange={(e) => setNewAgentId(e.target.value)}
                >
                  {scopedAgents.length === 0 ? (
                    <option value="">No agents available</option>
                  ) : (
                    scopedAgents.map((agent) => (
                      <option
                        key={agent.id}
                        value={agent.id}
                        disabled={agent.status === "disabled"}
                      >
                        {formatAgentOptionLabel(agent)}
                      </option>
                    ))
                  )}
                </select>
              </div>

              <div className="form-field">
                <label htmlFor={`${headingId}-chat-title`}>
                  Title (optional)
                </label>
                <input
                  id={`${headingId}-chat-title`}
                  className="field-input inbox-field-control"
                  value={newTitle}
                  maxLength={160}
                  disabled={isScopeArchived}
                  onChange={(e) => setNewTitle(e.target.value)}
                  placeholder="Auto-generated from agent and scope if omitted"
                />
              </div>

              <label className="agent-chat-pin-check">
                <input
                  type="checkbox"
                  checked={newPinned}
                  disabled={isScopeArchived}
                  onChange={(e) => setNewPinned(e.target.checked)}
                />
                <span>Pin this chat to the top of the list</span>
              </label>

              {createError ? (
                <div className="form-error" role="alert">
                  {createError}
                </div>
              ) : null}

              <div className="agent-chat-new-actions">
                <button
                  type="submit"
                  className="inbox-btn inbox-btn-primary roster-btn-sm"
                  disabled={
                    isScopeArchived ||
                    !selectedAgentIsEligible ||
                    createSessionMutation.isPending
                  }
                >
                  {createSessionMutation.isPending
                    ? "Starting..."
                    : "Start Chat"}
                </button>
              </div>
            </form>
          ) : activeSession ? (
            <>
              {/* Active session toolbar */}
              <div className="agent-chat-session-bar">
                <div className="agent-chat-session-bar-info">
                  <span className="agent-chat-avatar" aria-hidden="true">
                    {formatAgentInitials(activeSession.agent_name)}
                  </span>
                  <div className="agent-chat-session-bar-copy">
                    {renaming ? (
                      <form
                        className="agent-chat-rename-form"
                        onSubmit={handleRenameSubmit}
                      >
                        <input
                          aria-label="Rename chat session"
                          className="field-input inbox-field-control agent-chat-rename-input"
                          value={renameDraft}
                          maxLength={160}
                          disabled={isScopeArchived || updateSessionMutation.isPending}
                          autoFocus
                          onChange={(e) => setRenameDraft(e.target.value)}
                        />
                        <button
                          type="submit"
                          className="inbox-btn inbox-btn-primary roster-btn-sm"
                          disabled={isScopeArchived || updateSessionMutation.isPending}
                        >
                          Save
                        </button>
                        <button
                          type="button"
                          className="btn btn-sm btn-ghost"
                          onClick={() => {
                            setRenaming(false);
                            setRenameDraft("");
                            setActionError(null);
                          }}
                        >
                          Cancel
                        </button>
                      </form>
                    ) : (
                      <div className="agent-chat-session-bar-title-row">
                        <h3 className="agent-chat-session-bar-title">
                          {activeSession.title}
                        </h3>
                        {activeSession.pinned ? (
                          <span className="agent-chat-pin-badge">Pinned</span>
                        ) : null}
                        {activeSession.status === "archived" ? (
                          <span className="pill">Archived</span>
                        ) : null}
                      </div>
                    )}
                    <div className="agent-chat-session-bar-sub">
                      <span>{activeSession.agent_name}</span>
                      <span>·</span>
                      <span>{activeSession.agent_role}</span>
                      <span>·</span>
                      <span>
                        {formatRuntimeLabel(activeSession.agent_runtime_kind)}
                      </span>
                      {activeSession.agent_model ? (
                        <>
                          <span>·</span>
                          <span className="mono-ref">
                            {activeSession.agent_model}
                          </span>
                        </>
                      ) : null}
                    </div>
                  </div>
                </div>

                <div className="agent-chat-session-bar-actions">
                  {!renaming ? (
                    <button
                      type="button"
                      className="btn btn-sm btn-ghost"
                      disabled={isScopeArchived || updateSessionMutation.isPending}
                      onClick={() => {
                        setActionError(null);
                        setRenameDraft(activeSession.title);
                        setRenaming(true);
                      }}
                    >
                      Rename
                    </button>
                  ) : null}
                  <button
                    type="button"
                    className="btn btn-sm btn-ghost"
                    disabled={isScopeArchived || updateSessionMutation.isPending}
                    onClick={() => {
                      setActionError(null);
                      updateSessionMutation.mutate({
                        epoch: interactionEpochRef.current,
                        requestOrgId: orgId ?? null,
                        sessionId: activeSession.id,
                        pinned: !activeSession.pinned,
                      });
                    }}
                  >
                    {activeSession.pinned ? "Unpin" : "Pin"}
                  </button>
                  <button
                    type="button"
                    className="btn btn-sm btn-ghost"
                    disabled={
                      updateSessionMutation.isPending ||
                      isSendingCurrentSession ||
                      (isScopeArchived && activeSession.status === "archived")
                    }
                    onClick={() => {
                      setActionError(null);
                      updateSessionMutation.mutate({
                        epoch: interactionEpochRef.current,
                        requestOrgId: orgId ?? null,
                        sessionId: activeSession.id,
                        status:
                          activeSession.status === "archived"
                            ? "active"
                            : "archived",
                      });
                    }}
                  >
                    {activeSession.status === "archived"
                      ? "Restore"
                      : "Archive"}
                  </button>
                </div>
              </div>

              {actionError ? (
                <div className="form-error agent-chat-inline-alert" role="alert">
                  {actionError}
                </div>
              ) : null}

              {/* Transcript log */}
              <div
                className="agent-chat-transcript"
                role="log"
                aria-label={`Transcript for ${activeSession.title}`}
              >
                {detailQuery.isLoading && !detailQuery.data ? (
                  <div className="agent-chat-empty-thread">
                    Loading transcript...
                  </div>
                ) : detailQuery.isError ? (
                  <div className="form-error" role="alert">
                    {detailQuery.error instanceof ApiError
                      ? detailQuery.error.message
                      : "Unable to load chat transcript."}
                  </div>
                ) : messages.length === 0 ? (
                  <div className="agent-chat-empty-thread">
                    <strong>Start talking with {activeSession.agent_name}</strong>
                    <span>
                      Ask about architecture, current work, blockers, or
                      planning decisions. Messages are persisted in this session.
                    </span>
                  </div>
                ) : (
                  messages.map((msg) => {
                    const statusLabel = formatMessageStatusLabel(msg.status);
                    const isOwner = msg.role === "owner";
                    const isHonestDegraded =
                      msg.status === "unavailable" || msg.status === "error";
                    return (
                      <div
                        key={msg.id}
                        className={`agent-chat-bubble ${
                          isOwner
                            ? "is-owner"
                            : msg.role === "system"
                              ? "is-system"
                              : "is-agent"
                        }${isHonestDegraded ? ` is-${msg.status}` : ""}`}
                      >
                        <div className="agent-chat-bubble-head">
                          <strong>
                            {isOwner
                              ? "You"
                              : msg.role === "system"
                                ? "System"
                                : activeSession.agent_name}
                          </strong>
                          {statusLabel ? (
                            <span
                              className={`pill ${msg.status === "error" ? "pill-stopped" : "pill-blocked"}`}
                            >
                              {statusLabel}
                            </span>
                          ) : null}
                          {msg.model ? (
                            <span className="ticket-id">{msg.model}</span>
                          ) : null}
                          <span className="agent-chat-bubble-time">
                            {formatRelativeTime(msg.created_at)}
                          </span>
                        </div>
                        <p className="agent-chat-bubble-body">{msg.content}</p>
                      </div>
                    );
                  })
                )}

                {isSendingCurrentSession ? (
                  <div className="ai-note" role="status">
                    <span>
                      Waiting for {activeSession.agent_name} to reply...
                    </span>
                  </div>
                ) : null}
              </div>

              {/* Composer */}
              <div className="agent-chat-composer-wrap">
                {isSessionArchived && !isScopeArchived ? (
                  <div className="agent-chat-notice" role="status">
                    This chat session is archived. Restore it to send new
                    messages.
                  </div>
                ) : null}
                {isAgentDisabled ? (
                  <div className="agent-chat-notice" role="status">
                    {activeSession.agent_name} is disabled. Existing transcripts
                    remain readable, but new messages are disabled.
                  </div>
                ) : null}
                {sendError ? (
                  <div className="form-error" role="alert">
                    {sendError}
                  </div>
                ) : null}
                <form
                  className="agent-chat-composer"
                  onSubmit={handleSendSubmit}
                >
                  <textarea
                    className="field-textarea agent-chat-textarea"
                    aria-label={`Message ${activeSession.agent_name}`}
                    rows={2}
                    maxLength={8192}
                    placeholder={
                      isScopeArchived
                        ? "Product is archived — messaging disabled"
                        : isSessionArchived
                          ? "Session is archived — restore to reply"
                          : isAgentDisabled
                            ? "Agent is disabled — messaging disabled"
                            : `Message ${activeSession.agent_name}... (Enter to send, Shift+Enter for newline)`
                    }
                    value={messageDraft}
                    disabled={composerDisabled}
                    onChange={(e) => setMessageDraft(e.target.value)}
                    onKeyDown={handleComposerKeyDown}
                  />
                  <button
                    type="submit"
                    className="inbox-btn inbox-btn-primary roster-btn-sm"
                    disabled={
                      composerDisabled || messageDraft.trim().length === 0
                    }
                  >
                    {isSendingCurrentSession ? "Sending..." : "Send"}
                  </button>
                </form>
              </div>
            </>
          ) : (
            <div className="agent-chat-empty-state">
              <h3 className="agent-chat-empty-title">
                No chat session selected
              </h3>
              <p className="agent-chat-empty-sub">
                {isScopeArchived
                  ? "This product is archived and has no active chat sessions."
                  : selectableAgents.length === 0
                    ? "No active attached agent is available to start a new chat."
                    : "Start a persistent conversation with any attached roster agent."}
              </p>
              {!isScopeArchived && selectableAgents.length > 0 ? (
                <button
                  type="button"
                  className="inbox-btn inbox-btn-primary roster-btn-sm"
                  onClick={openNewChatForm}
                >
                  + New Chat
                </button>
              ) : null}
            </div>
          )}
        </div>
      </div>
    </div>
  );

  if (variant === "embedded") {
    return (
      <section className="agent-chat-embedded" aria-labelledby={headingId}>
        {panelBody}
      </section>
    );
  }

  return (
    <div
      className="prod-drawer-backdrop"
      role="presentation"
      onClick={(e) => {
        if (e.target === e.currentTarget && onClose) {
          onClose();
        }
      }}
    >
      <aside
        className="agent-chat-drawer"
        role="dialog"
        aria-modal="true"
        aria-labelledby={headingId}
      >
        {panelBody}
      </aside>
    </div>
  );
}
