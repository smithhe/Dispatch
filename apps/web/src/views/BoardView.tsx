import {
  type CSSProperties,
  type DragEvent,
  type FormEvent,
  useEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import {
  keepPreviousData,
  useMutation,
  useQuery,
  useQueryClient,
} from "@tanstack/react-query";
import { useNavigate, useRouterState } from "@tanstack/react-router";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import {
  BlockTicketModal,
  CompleteTicketModal,
  StopTicketModal,
} from "../components/StageModals";
import { TicketDetailPane } from "../components/TicketDetailPane";
import {
  formatAgentInitials,
  formatOutcomeLabel,
  formatRuntimeLabel,
  formatStageLabel,
  outcomePillClass,
  resolveProductName,
  stagePillClass,
} from "../lib/format";
import { useWorkspacePreferences } from "../lib/preferences";
import {
  BOARD_COLUMNS,
  EMPTY_BOARD_FILTERS,
  type BlockerInput,
  type BoardFilterState,
  type BoardLayoutMode,
  type OwnerTicketSummary,
  type SavedViewItem,
  type SavedViewListResponse,
  type TicketKind,
  type TicketStage,
} from "../types";

export interface BoardSearchParams {
  ticket?: string;
  productId?: string;
  projectId?: string;
  agentId?: string;
  stage?: TicketStage;
  kind?: TicketKind;
  blockedOnly?: boolean;
  includeCompleted?: boolean;
  q?: string;
}

function searchParamsToFilters(search: BoardSearchParams): BoardFilterState {
  const blockedOnly = Boolean(search.blockedOnly);
  return {
    ...EMPTY_BOARD_FILTERS,
    productId: search.productId ?? "",
    projectId: search.projectId ?? "",
    agentId: search.agentId ?? "",
    stage: blockedOnly ? "" : (search.stage ?? ""),
    kind: search.kind ?? "",
    blockedOnly,
    includeCompleted: Boolean(search.includeCompleted),
    q: search.q ?? "",
  };
}

function filtersToSearchParams(
  filters: BoardFilterState,
  ticket?: string,
): BoardSearchParams {
  const blockedOnly = filters.blockedOnly ? true : undefined;
  const stage = blockedOnly ? undefined : filters.stage || undefined;
  return {
    ticket: ticket || undefined,
    productId: filters.productId || undefined,
    projectId: filters.projectId || undefined,
    agentId: filters.agentId || undefined,
    stage,
    kind: filters.kind || undefined,
    blockedOnly,
    includeCompleted: filters.includeCompleted ? true : undefined,
    q: filters.q.length > 0 ? filters.q : undefined,
  };
}

function serializeBoardSearch(search: BoardSearchParams): string {
  return JSON.stringify([
    search.ticket ?? "",
    search.productId ?? "",
    search.projectId ?? "",
    search.agentId ?? "",
    search.stage ?? "",
    search.kind ?? "",
    Boolean(search.blockedOnly),
    Boolean(search.includeCompleted),
    search.q ?? "",
  ]);
}

let nextBoardLocalNavId = 0;
let nextBoardViewOwnerId = 0;

function readBoardLocalNav(
  state: unknown,
): { owner: number; id: number } | null {
  if (
    state &&
    typeof state === "object" &&
    "boardLocalNavOwner" in state &&
    "boardLocalNavId" in state &&
    typeof (state as { boardLocalNavOwner?: unknown }).boardLocalNavOwner ===
      "number" &&
    typeof (state as { boardLocalNavId?: unknown }).boardLocalNavId === "number"
  ) {
    return {
      owner: (state as { boardLocalNavOwner: number }).boardLocalNavOwner,
      id: (state as { boardLocalNavId: number }).boardLocalNavId,
    };
  }
  return null;
}

function savedViewMatches(
  view: SavedViewItem,
  filters: BoardFilterState,
  layout: BoardLayoutMode,
): boolean {
  const viewBlockedOnly = Boolean(view.filters.blocked_only);
  const viewIncludeCompleted = Boolean(view.filters.include_completed);
  const viewStage = viewBlockedOnly ? "" : (view.filters.stage ?? "");
  return (
    view.layout === layout &&
    (view.filters.product_id ?? "") === filters.productId &&
    (view.filters.project_id ?? "") === filters.projectId &&
    viewStage === filters.stage &&
    (view.filters.agent_id ?? "") === filters.agentId &&
    (view.filters.kind ?? "") === filters.kind &&
    viewBlockedOnly === filters.blockedOnly &&
    viewIncludeCompleted === filters.includeCompleted &&
    (view.filters.q ?? "").trim() === filters.q.trim()
  );
}

export interface BoardViewProps {
  initialSearch: BoardSearchParams;
}

export function BoardView({ initialSearch }: BoardViewProps) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();
  const navigate = useNavigate();
  const locationState = useRouterState({
    select: (state) => state.location.state,
  });

  // Router search params are the single source of truth so sidebar clicks,
  // browser Back, and Global Search jumps never retain stale filters.
  const filters = useMemo(
    () => searchParamsToFilters(initialSearch),
    [initialSearch],
  );
  const searchKey = useMemo(
    () => serializeBoardSearch(initialSearch),
    [initialSearch],
  );
  const [layout, setLayout] = useState<BoardLayoutMode>("board");
  const [prefs] = useWorkspacePreferences();
  const [backlogOverride, setBacklogOverride] = useState<boolean | null>(null);
  const [activeViewId, setActiveViewId] = useState<string | null>(null);
  const [searchDraft, setSearchDraft] = useState(filters.q);
  const [savingViewOpen, setSavingViewOpen] = useState(false);
  const [newViewName, setNewViewName] = useState("");
  const [draggedTicketId, setDraggedTicketId] = useState<string | null>(null);
  const [dragOverStage, setDragOverStage] = useState<TicketStage | null>(null);

  const [blockPromptTicket, setBlockPromptTicket] =
    useState<OwnerTicketSummary | null>(null);
  const [completePromptTicket, setCompletePromptTicket] =
    useState<OwnerTicketSummary | null>(null);
  const [stopPromptTicket, setStopPromptTicket] =
    useState<OwnerTicketSummary | null>(null);
  const [actionError, setActionError] = useState<string | null>(null);

  const blockPromptTicketRef = useRef<OwnerTicketSummary | null>(null);
  const completePromptTicketRef = useRef<OwnerTicketSummary | null>(null);
  const stopPromptTicketRef = useRef<OwnerTicketSummary | null>(null);
  blockPromptTicketRef.current = blockPromptTicket;
  completePromptTicketRef.current = completePromptTicket;
  stopPromptTicketRef.current = stopPromptTicket;

  const selectedTicketId = initialSearch.ticket ?? null;
  const hasOpenModal = Boolean(
    blockPromptTicket || completePromptTicket || stopPromptTicket,
  );

  const [boardOwnerId] = useState(() => ++nextBoardViewOwnerId);
  const debounceTimerRef = useRef<number | null>(null);
  const pendingLocalNavIdsRef = useRef<Set<number>>(new Set());
  const prevNavRef = useRef<{ searchKey: string; locationState: unknown }>({
    searchKey,
    locationState,
  });
  const filtersRef = useRef(filters);
  const ticketRef = useRef(initialSearch.ticket);
  const searchKeyRef = useRef(searchKey);
  filtersRef.current = filters;
  ticketRef.current = initialSearch.ticket;
  searchKeyRef.current = searchKey;

  function cancelSearchDebounce() {
    if (debounceTimerRef.current !== null) {
      window.clearTimeout(debounceTimerRef.current);
      debounceTimerRef.current = null;
    }
  }

  function navigateBoard(
    nextSearch: BoardSearchParams,
    options?: { replace?: boolean },
  ) {
    const nextKey = serializeBoardSearch(nextSearch);
    if (
      pendingLocalNavIdsRef.current.size === 0 &&
      nextKey === searchKeyRef.current
    ) {
      return;
    }
    const navId = ++nextBoardLocalNavId;
    pendingLocalNavIdsRef.current.add(navId);
    void navigate({
      to: "/board",
      search: nextSearch,
      replace: options?.replace,
      state: (prev) =>
        ({
          ...prev,
          boardLocalNavOwner: boardOwnerId,
          boardLocalNavId: navId,
        }) as typeof prev,
    });
  }

  useEffect(() => cancelSearchDebounce, []);

  useEffect(() => {
    const prev = prevNavRef.current;
    if (prev.searchKey === searchKey && prev.locationState === locationState) {
      return;
    }
    prevNavRef.current = { searchKey, locationState };

    const committedNav = readBoardLocalNav(locationState);
    if (
      committedNav !== null &&
      committedNav.owner === boardOwnerId &&
      pendingLocalNavIdsRef.current.has(committedNav.id)
    ) {
      // Echo of a locally initiated BoardView navigation; retire this token and all earlier superseded tokens.
      for (const id of pendingLocalNavIdsRef.current) {
        if (id <= committedNav.id) {
          pendingLocalNavIdsRef.current.delete(id);
        }
      }
      return;
    }

    // External navigation (sidebar link, Global Search, Dashboard, or Back/Forward to a retired/foreign token):
    // clear pending local nav tokens, cancel debounce, and reset searchDraft to the destination route.
    pendingLocalNavIdsRef.current.clear();
    cancelSearchDebounce();
    setSearchDraft(filters.q);
  }, [searchKey, locationState, filters.q, boardOwnerId]);

  function handleSearchDraftChange(nextQ: string) {
    setActiveViewId(null);
    setSearchDraft(nextQ);
    cancelSearchDebounce();
    if (
      pendingLocalNavIdsRef.current.size === 0 &&
      nextQ === filtersRef.current.q
    ) {
      return;
    }
    debounceTimerRef.current = window.setTimeout(() => {
      debounceTimerRef.current = null;
      navigateBoard(
        filtersToSearchParams(
          { ...filtersRef.current, q: nextQ },
          ticketRef.current,
        ),
        { replace: true },
      );
    }, 180);
  }

  function updateFilters(next: BoardFilterState) {
    cancelSearchDebounce();
    setActiveViewId(null);
    navigateBoard(
      filtersToSearchParams(
        { ...next, q: searchDraft },
        initialSearch.ticket,
      ),
      { replace: true },
    );
  }

  const dashboardQuery = useQuery({
    queryKey: ["dashboard"],
    queryFn: ({ signal }) => api.getDashboard(undefined, signal),
    staleTime: 15_000,
    refetchInterval: 20_000,
    refetchIntervalInBackground: false,
    retry: false,
  });

  const ticketsQuery = useQuery({
    queryKey: ["tickets", filters],
    queryFn: ({ signal }) =>
      api.listTickets(
        {
          product_id: filters.productId || undefined,
          project_id: filters.projectId || undefined,
          stage: filters.stage || undefined,
          agent_id: filters.agentId || undefined,
          kind: filters.kind || undefined,
          blocked_only: filters.blockedOnly || undefined,
          include_completed: filters.includeCompleted || undefined,
          q: filters.q.trim() || undefined,
        },
        signal,
      ),
    placeholderData: keepPreviousData,
    staleTime: 10_000,
    refetchInterval: 20_000,
    refetchIntervalInBackground: false,
    retry: false,
  });

  const savedViewsQuery = useQuery({
    queryKey: ["saved-views"],
    queryFn: ({ signal }) => api.listSavedViews(undefined, signal),
    staleTime: 30_000,
    retry: false,
  });

  const stageMutation = useMutation({
    mutationFn: (vars: {
      ticketId: string;
      targetStage?: TicketStage;
      blocker?: BlockerInput;
      verified?: boolean;
      prMerged?: boolean;
    }) =>
      api.transitionTicketStage(vars.ticketId, {
        target_stage: vars.targetStage,
        blocker: vars.blocker,
        verified: vars.verified,
        pr_merged: vars.prMerged,
      }),
    onSuccess: (_updated, vars) => {
      const openStageTicketId =
        blockPromptTicketRef.current?.id ?? completePromptTicketRef.current?.id;
      if (!openStageTicketId || openStageTicketId === vars.ticketId) {
        setActionError(null);
      }
      setBlockPromptTicket((curr) =>
        curr?.id === vars.ticketId ? null : curr,
      );
      setCompletePromptTicket((curr) =>
        curr?.id === vars.ticketId ? null : curr,
      );
      void queryClient.invalidateQueries({ queryKey: ["tickets"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
      void queryClient.invalidateQueries({
        queryKey: ["ticket-detail", vars.ticketId],
      });
    },
    onError: (err, vars) => {
      const openStageTicketId =
        blockPromptTicketRef.current?.id ?? completePromptTicketRef.current?.id;
      if (openStageTicketId && openStageTicketId !== vars.ticketId) {
        return;
      }
      setActionError(
        err instanceof ApiError
          ? err.message
          : "Unable to transition ticket stage.",
      );
    },
  });

  const stopMutation = useMutation({
    mutationFn: (vars: { ticketId: string; reason: string }) =>
      api.stopTicket(vars.ticketId, { reason: vars.reason }),
    onSuccess: (_res, vars) => {
      const openStopTicketId = stopPromptTicketRef.current?.id;
      if (!openStopTicketId || openStopTicketId === vars.ticketId) {
        setActionError(null);
      }
      setStopPromptTicket((curr) => (curr?.id === vars.ticketId ? null : curr));
      void queryClient.invalidateQueries({ queryKey: ["tickets"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
      void queryClient.invalidateQueries({ queryKey: ["ticket-detail"] });
    },
    onError: (err, vars) => {
      const openStopTicketId = stopPromptTicketRef.current?.id;
      if (openStopTicketId && openStopTicketId !== vars.ticketId) {
        return;
      }
      setActionError(
        err instanceof ApiError ? err.message : "Unable to stop ticket.",
      );
    },
  });

  const resumeMutation = useMutation({
    mutationFn: (ticketId: string) => api.resumeTicket(ticketId),
    onSuccess: () => {
      setActionError(null);
      void queryClient.invalidateQueries({ queryKey: ["tickets"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
      void queryClient.invalidateQueries({ queryKey: ["ticket-detail"] });
    },
    onError: (err) => {
      setActionError(
        err instanceof ApiError ? err.message : "Unable to resume ticket.",
      );
    },
  });

  const createViewMutation = useMutation({
    mutationFn: (name: string) =>
      api.createSavedView({
        org_id: dashboardQuery.data?.org_id,
        name,
        layout,
        filters: {
          product_id: filters.productId || undefined,
          project_id: filters.projectId || undefined,
          stage: filters.stage || undefined,
          agent_id: filters.agentId || undefined,
          kind: filters.kind || undefined,
          blocked_only: filters.blockedOnly,
          include_completed: filters.includeCompleted ? true : undefined,
          q: searchDraft.trim() || undefined,
        },
      }),
    onSuccess: (created) => {
      setActionError(null);
      setNewViewName("");
      setSavingViewOpen(false);
      setActiveViewId(created.id);
      queryClient.setQueryData<SavedViewListResponse>(["saved-views"], (prev) =>
        prev
          ? {
              ...prev,
              views: [...prev.views.filter((v) => v.id !== created.id), created],
            }
          : { org_id: created.org_id, views: [created] },
      );
      void queryClient.invalidateQueries({ queryKey: ["saved-views"] });
    },
    onError: (err) => {
      setActionError(
        err instanceof ApiError ? err.message : "Failed to save view.",
      );
    },
  });

  const deleteViewMutation = useMutation({
    mutationFn: (viewId: string) => api.deleteSavedView(viewId),
    onSuccess: (_res, deletedId) => {
      setActionError(null);
      if (activeViewId === deletedId) {
        setActiveViewId(null);
      }
      void queryClient.invalidateQueries({ queryKey: ["saved-views"] });
    },
    onError: (err) => {
      setActionError(
        err instanceof ApiError ? err.message : "Failed to delete saved view.",
      );
    },
  });

  const tickets = ticketsQuery.data?.tickets ?? [];
  const products = dashboardQuery.data?.products ?? [];
  const projects = dashboardQuery.data?.active_projects ?? [];
  const agents = dashboardQuery.data?.agents ?? [];
  const savedViews = savedViewsQuery.data?.views ?? [];

  const effectiveActiveViewId = useMemo(() => {
    if (!activeViewId) return null;
    const matched = savedViews.find((view) => view.id === activeViewId);
    if (!matched) return null;
    return savedViewMatches(matched, filters, layout) ? matched.id : null;
  }, [activeViewId, savedViews, filters, layout]);

  function openTicketDetail(ticketId: string | null) {
    navigateBoard({
      ...initialSearch,
      ticket: ticketId ?? undefined,
    });
  }

  function handleRequestStageChange(
    ticket: OwnerTicketSummary,
    targetStage: TicketStage,
  ) {
    if (ticket.stage === targetStage) {
      return;
    }
    setActionError(null);
    if (targetStage === "blocked") {
      setBlockPromptTicket(ticket);
      return;
    }
    if (targetStage === "done") {
      setCompletePromptTicket(ticket);
      return;
    }
    stageMutation.mutate({ ticketId: ticket.id, targetStage });
  }

  function handleApplySavedView(view: SavedViewItem) {
    cancelSearchDebounce();
    setActiveViewId(view.id);
    setLayout(view.layout);
    const blockedOnly = Boolean(view.filters.blocked_only);
    const nextFilters: BoardFilterState = {
      productId: view.filters.product_id ?? "",
      projectId: view.filters.project_id ?? "",
      stage: blockedOnly ? "" : (view.filters.stage ?? ""),
      agentId: view.filters.agent_id ?? "",
      kind: view.filters.kind ?? "",
      blockedOnly,
      includeCompleted: Boolean(view.filters.include_completed),
      q: view.filters.q ?? "",
    };
    setSearchDraft(nextFilters.q);
    navigateBoard(filtersToSearchParams(nextFilters, initialSearch.ticket), {
      replace: true,
    });
  }

  function handleClearFilters() {
    cancelSearchDebounce();
    setActiveViewId(null);
    setSearchDraft("");
    navigateBoard(initialSearch.ticket ? { ticket: initialSearch.ticket } : {});
  }

  function handleSaveViewSubmit(event: FormEvent) {
    event.preventDefault();
    const trimmed = newViewName.trim();
    if (!trimmed) return;
    cancelSearchDebounce();
    if (searchDraft !== filters.q) {
      navigateBoard(
        filtersToSearchParams(
          { ...filters, q: searchDraft },
          initialSearch.ticket,
        ),
        { replace: true },
      );
    }
    createViewMutation.mutate(trimmed);
  }

  function handleDragStart(event: DragEvent<HTMLElement>, ticketId: string) {
    event.dataTransfer.setData("text/plain", ticketId);
    event.dataTransfer.effectAllowed = "move";
    setDraggedTicketId(ticketId);
  }

  function handleColumnDrop(
    event: DragEvent<HTMLElement>,
    targetStage: TicketStage,
  ) {
    event.preventDefault();
    const id = event.dataTransfer.getData("text/plain") || draggedTicketId;
    setDraggedTicketId(null);
    setDragOverStage(null);
    if (!id) return;
    const ticket = tickets.find((t) => t.id === id);
    if (ticket) {
      handleRequestStageChange(ticket, targetStage);
    }
  }

  const showBacklogColumn =
    filters.stage === "backlog"
      ? true
      : (backlogOverride ?? prefs.showBacklogByDefault);
  const visibleColumns = useMemo(
    () =>
      BOARD_COLUMNS.filter(
        (col) => col.id !== "backlog" || showBacklogColumn,
      ),
    [showBacklogColumn],
  );
  const backlogTicketCount = useMemo(
    () => tickets.filter((t) => t.stage === "backlog").length,
    [tickets],
  );

  const hasActiveFilters =
    Boolean(filters.productId) ||
    Boolean(filters.projectId) ||
    Boolean(filters.stage) ||
    Boolean(filters.agentId) ||
    Boolean(filters.kind) ||
    filters.blockedOnly ||
    filters.includeCompleted ||
    Boolean(searchDraft.trim());

  return (
    <div className="board-page">
      <header className="board-header">
        <div className="board-header-copy">
          <span className="dash-eyebrow">Workspace</span>
          <div className="board-title-row">
            <h1 className="dash-hero-title">Board</h1>
            <span className="board-count-meta">
              {tickets.length} {tickets.length === 1 ? "ticket" : "tickets"}
            </span>
          </div>
        </div>

        <div className="board-header-actions">
          {layout === "board" ? (
            <button
              type="button"
              role="switch"
              aria-checked={showBacklogColumn}
              className={`board-switch${showBacklogColumn ? " is-on" : ""}`}
              title="Show or hide Backlog column (configure default in Settings)"
              onClick={() => setBacklogOverride(!showBacklogColumn)}
            >
              <span className="board-switch-label">
                Backlog
                {!showBacklogColumn && backlogTicketCount > 0 ? (
                  <span className="board-switch-count">
                    {backlogTicketCount}
                  </span>
                ) : null}
              </span>
              <span className="board-switch-track" aria-hidden="true">
                <span className="board-switch-thumb" />
              </span>
            </button>
          ) : null}

          <div className="segmented" role="group" aria-label="Board view layout">
            <button
              type="button"
              className={`segmented-btn${layout === "board" ? " active" : ""}`}
              aria-pressed={layout === "board"}
              onClick={() => setLayout("board")}
            >
              <svg
                width="13"
                height="13"
                viewBox="0 0 16 16"
                fill="none"
                aria-hidden="true"
              >
                <rect
                  x="2"
                  y="2.5"
                  width="3.2"
                  height="11"
                  rx="0.9"
                  stroke="currentColor"
                  strokeWidth="1.35"
                />
                <rect
                  x="6.4"
                  y="2.5"
                  width="3.2"
                  height="7.5"
                  rx="0.9"
                  stroke="currentColor"
                  strokeWidth="1.35"
                />
                <rect
                  x="10.8"
                  y="2.5"
                  width="3.2"
                  height="9.5"
                  rx="0.9"
                  stroke="currentColor"
                  strokeWidth="1.35"
                />
              </svg>
              <span>Board</span>
            </button>
            <button
              type="button"
              className={`segmented-btn${layout === "list" ? " active" : ""}`}
              aria-pressed={layout === "list"}
              onClick={() => setLayout("list")}
            >
              <svg
                width="13"
                height="13"
                viewBox="0 0 16 16"
                fill="none"
                aria-hidden="true"
              >
                <path
                  d="M2.5 4.25h11M2.5 8h11M2.5 11.75h11"
                  stroke="currentColor"
                  strokeWidth="1.4"
                  strokeLinecap="round"
                />
              </svg>
              <span>List</span>
            </button>
          </div>
        </div>
      </header>

      {ticketsQuery.isError ? (
        <div className="offline-banner" role="status">
          <span>
            {ticketsQuery.error instanceof ApiError
              ? ticketsQuery.error.status === 401
                ? "Sign in as workspace owner to view and manage live tickets."
                : ticketsQuery.error.status >= 400 &&
                    ticketsQuery.error.status < 500
                  ? ticketsQuery.error.message
                  : `Unable to load tickets (${ticketsQuery.error.status}): ${ticketsQuery.error.message}`
              : "dispatch-server is unreachable — board is showing empty fallback columns."}
          </span>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void ticketsQuery.refetch()}
          >
            Retry
          </button>
        </div>
      ) : null}

      {actionError && !hasOpenModal && !selectedTicketId ? (
        <div className="form-error" role="alert">
          {actionError}
        </div>
      ) : null}

      {/* Filter Bar & Saved Views */}
      <section className="board-toolbar" aria-label="Board filters and saved views">
        <div className="toolbar-row">
          <div className="filter-controls">
            <div className="board-search-wrap">
              <span className="board-search-icon" aria-hidden="true">
                <svg width="13" height="13" viewBox="0 0 16 16" fill="none">
                  <circle
                    cx="7.25"
                    cy="7.25"
                    r="4.75"
                    stroke="currentColor"
                    strokeWidth="1.4"
                  />
                  <path
                    d="M10.8 10.8 13.75 13.75"
                    stroke="currentColor"
                    strokeWidth="1.4"
                    strokeLinecap="round"
                  />
                </svg>
              </span>
              <input
                type="search"
                className="field-input board-search-input"
                aria-label="Filter board text"
                placeholder="Filter cards..."
                maxLength={256}
                value={searchDraft}
                onChange={(e) => handleSearchDraftChange(e.target.value)}
              />
            </div>

            <select
              className="field-select"
              aria-label="Filter by product"
              value={filters.productId}
              onChange={(e) =>
                updateFilters({ ...filters, productId: e.target.value })
              }
            >
              <option value="">All Products</option>
              {products.map((p) => (
                <option key={p.product_id} value={p.product_id}>
                  {resolveProductName(p.product_id, p.name)}
                </option>
              ))}
            </select>

            <select
              className="field-select"
              aria-label="Filter by project"
              value={filters.projectId}
              onChange={(e) =>
                updateFilters({ ...filters, projectId: e.target.value })
              }
            >
              <option value="">All Projects</option>
              {projects.map((g) => (
                <option key={g.id} value={g.id}>
                  {g.title}
                </option>
              ))}
            </select>

            <select
              className="field-select"
              aria-label="Filter by stage"
              value={filters.stage}
              onChange={(e) =>
                updateFilters({
                  ...filters,
                  stage: e.target.value as TicketStage | "",
                  blockedOnly: false,
                })
              }
            >
              <option value="">All Stages</option>
              {BOARD_COLUMNS.map((col) => (
                <option key={col.id} value={col.id}>
                  {col.label}
                </option>
              ))}
            </select>

            <select
              className="field-select"
              aria-label="Filter by agent"
              value={filters.agentId}
              onChange={(e) =>
                updateFilters({ ...filters, agentId: e.target.value })
              }
            >
              <option value="">All Agents</option>
              {agents.map((a) => (
                <option key={a.id} value={a.id}>
                  {a.name} ({formatRuntimeLabel(a.runtime)})
                </option>
              ))}
            </select>

            <select
              className="field-select"
              aria-label="Filter by ticket kind"
              value={filters.kind}
              onChange={(e) =>
                updateFilters({
                  ...filters,
                  kind: e.target.value as TicketKind | "",
                })
              }
            >
              <option value="">All Kinds</option>
              <option value="code">Code</option>
              <option value="non_code">Non-Code</option>
            </select>

            <button
              type="button"
              className={`toggle-chip${filters.blockedOnly ? " active" : ""}`}
              aria-pressed={filters.blockedOnly}
              onClick={() => {
                const nextBlockedOnly = !filters.blockedOnly;
                updateFilters({
                  ...filters,
                  blockedOnly: nextBlockedOnly,
                  stage: nextBlockedOnly ? "" : filters.stage,
                });
              }}
            >
              <span className="toggle-chip-dot" aria-hidden="true" />
              <span>Blocked only</span>
            </button>

            <button
              type="button"
              className={`toggle-chip toggle-chip-completed${filters.includeCompleted ? " active" : ""}`}
              aria-pressed={filters.includeCompleted}
              title="Include tickets from completed and cancelled projects"
              onClick={() =>
                updateFilters({
                  ...filters,
                  includeCompleted: !filters.includeCompleted,
                })
              }
            >
              <span>Show completed</span>
            </button>
          </div>

          {hasActiveFilters ? (
            <button
              type="button"
              className="btn btn-sm btn-ghost"
              onClick={handleClearFilters}
            >
              Clear Filters
            </button>
          ) : null}
        </div>

        {/* Saved Views Bar */}
        <div className="saved-views-row">
          <span className="saved-views-label">Views</span>
          <button
            type="button"
            className={`saved-view-pill${effectiveActiveViewId === null && !hasActiveFilters ? " active" : ""}`}
            onClick={handleClearFilters}
          >
            All Org Tickets
          </button>

          {savedViews.map((view) => (
            <span
              key={view.id}
              className={`saved-view-pill${effectiveActiveViewId === view.id ? " active" : ""}`}
            >
              <button
                type="button"
                className="saved-view-btn"
                onClick={() => handleApplySavedView(view)}
              >
                {view.name}
              </button>
              <button
                type="button"
                className="saved-view-del"
                aria-label={`Delete saved view ${view.name}`}
                onClick={() => deleteViewMutation.mutate(view.id)}
              >
                ×
              </button>
            </span>
          ))}

          {savingViewOpen ? (
            <form
              className="status-row"
              onSubmit={handleSaveViewSubmit}
              style={{ gap: "4px" }}
            >
              <input
                type="text"
                className="field-input"
                style={{ height: "24px", width: "160px" }}
                placeholder="View name..."
                aria-label="Saved view name"
                value={newViewName}
                onChange={(e) => setNewViewName(e.target.value)}
                autoFocus
              />
              <button
                type="submit"
                className="btn btn-sm btn-primary"
                disabled={createViewMutation.isPending || !newViewName.trim()}
              >
                Save
              </button>
              <button
                type="button"
                className="btn btn-sm"
                onClick={() => setSavingViewOpen(false)}
              >
                Cancel
              </button>
            </form>
          ) : (
            <button
              type="button"
              className="btn btn-sm btn-ghost"
              onClick={() => setSavingViewOpen(true)}
            >
              + Save View
            </button>
          )}
        </div>
      </section>

      {/* Main Board or List View */}
      {layout === "board" ? (
        <section
          className="kanban-grid"
          aria-label="Kanban board"
          style={
            { "--kanban-cols": visibleColumns.length } as CSSProperties
          }
        >
          {visibleColumns.map((col) => {
            const colTickets = tickets.filter((t) => t.stage === col.id);
            const isOver = dragOverStage === col.id;
            return (
              <section
                key={col.id}
                data-stage={col.id}
                aria-label={`${col.label} column`}
                className={`kanban-col${col.highlighted ? " blocked" : ""}${isOver ? " drag-over" : ""}`}
                onDragOver={(e) => {
                  e.preventDefault();
                  e.dataTransfer.dropEffect = "move";
                  if (dragOverStage !== col.id) {
                    setDragOverStage(col.id);
                  }
                }}
                onDragLeave={(e) => {
                  if (
                    !e.currentTarget.contains(e.relatedTarget as Node | null) &&
                    dragOverStage === col.id
                  ) {
                    setDragOverStage(null);
                  }
                }}
                onDrop={(e) => handleColumnDrop(e, col.id)}
              >
                <div className="kanban-col-head">
                  <span className="kanban-col-title">
                    <span
                      className={`kanban-stage-dot stage-dot-${col.id}`}
                      aria-hidden="true"
                    />
                    <span>{col.label}</span>
                  </span>
                  <span className="kanban-col-count">{colTickets.length}</span>
                </div>

                {colTickets.length === 0 ? (
                  <div className="kanban-empty">{col.emptyHint}</div>
                ) : (
                  <div className="kanban-col-cards">
                    {colTickets.map((ticket) => {
                      const displayKey = ticket.linear_issue_id ?? ticket.id;
                      const isDragging = draggedTicketId === ticket.id;
                      return (
                        <article
                          key={ticket.id}
                          aria-label={`Ticket ${ticket.title}`}
                          draggable={ticket.stage !== "done"}
                          onDragStart={(e) => handleDragStart(e, ticket.id)}
                          onDragEnd={() => {
                            setDraggedTicketId(null);
                            setDragOverStage(null);
                          }}
                          onClick={(e) => {
                            const target = e.target as HTMLElement;
                            if (
                              target.closest(
                                "button, select, input, a, textarea, option",
                              )
                            ) {
                              return;
                            }
                            openTicketDetail(ticket.id);
                          }}
                          className={`ticket-card${ticket.stage === "blocked" ? " blocked-card" : ""}${selectedTicketId === ticket.id ? " selected" : ""}${isDragging ? " is-dragging" : ""}`}
                        >
                          <div className="ticket-card-top">
                            <div className="ticket-key-group">
                              <span className="ticket-key">{displayKey}</span>
                              {ticket.kind === "non_code" ? (
                                <span className="ticket-kind-tag">
                                  Non-Code
                                </span>
                              ) : null}
                            </div>
                            <div className="pill-group">
                              {ticket.stopped ? (
                                <span className="pill pill-stopped">
                                  Stopped
                                </span>
                              ) : null}
                              {ticket.active_execution_outcome ? (
                                <span
                                  className={outcomePillClass(
                                    ticket.active_execution_outcome,
                                  )}
                                >
                                  {formatOutcomeLabel(
                                    ticket.active_execution_outcome,
                                  )}
                                </span>
                              ) : null}
                            </div>
                          </div>

                          <button
                            type="button"
                            className="ticket-title-btn"
                            onClick={() => openTicketDetail(ticket.id)}
                          >
                            {ticket.title}
                          </button>

                          {ticket.product_id ||
                          ticket.project_title ||
                          ticket.pending_question_count > 0 ||
                          ticket.child_ticket_count > 0 ? (
                            <div className="ticket-meta-line">
                              <span
                                className="ticket-goal-label"
                                title={
                                  ticket.project_title
                                    ? `${resolveProductName(ticket.product_id, ticket.product_name)} · ${ticket.project_title}`
                                    : resolveProductName(
                                        ticket.product_id,
                                        ticket.product_name,
                                      )
                                }
                              >
                                {ticket.project_title
                                  ? `${resolveProductName(ticket.product_id, ticket.product_name)} · ${ticket.project_title}`
                                  : resolveProductName(
                                      ticket.product_id,
                                      ticket.product_name,
                                    )}
                              </span>
                              {ticket.pending_question_count > 0 ? (
                                <span className="ticket-signal-chip tone-info">
                                  {ticket.pending_question_count}Q
                                </span>
                              ) : null}
                              {ticket.child_ticket_count > 0 ? (
                                <span className="ticket-signal-chip">
                                  {ticket.child_ticket_count} sub
                                </span>
                              ) : null}
                            </div>
                          ) : null}

                          {/* Prominent Blocker Metadata on Blocked Cards */}
                          {ticket.blocker ? (
                            <div className="blocker-box">
                              <div className="blocker-row">
                                <span className="blocker-key">Reason</span>
                                <span className="blocker-val">
                                  {ticket.blocker.reason}
                                </span>
                              </div>
                              <div className="blocker-row">
                                <span className="blocker-key">Owner</span>
                                <span className="blocker-val">
                                  {ticket.blocker.owner}
                                </span>
                              </div>
                              <div className="blocker-row">
                                <span className="blocker-key">Next</span>
                                <span className="blocker-val">
                                  {ticket.blocker.next_action}
                                </span>
                              </div>
                              <div className="blocker-foot">
                                <span className="blocker-prior">
                                  Prior:{" "}
                                  {formatStageLabel(ticket.blocker.prior_stage)}
                                </span>
                                <button
                                  type="button"
                                  className="btn btn-sm btn-warning"
                                  onClick={() =>
                                    stageMutation.mutate({
                                      ticketId: ticket.id,
                                      targetStage: ticket.blocker!.prior_stage,
                                    })
                                  }
                                >
                                  Unblock
                                </button>
                              </div>
                            </div>
                          ) : null}

                          <div className="ticket-card-footer">
                            <span
                              className="ticket-assignee"
                              title={
                                ticket.assigned_agent_name
                                  ? `${ticket.assigned_agent_name}${ticket.assigned_agent_runtime ? ` · ${formatRuntimeLabel(ticket.assigned_agent_runtime)}` : ""}`
                                  : "Unassigned"
                              }
                            >
                              {ticket.assigned_agent_name ? (
                                <>
                                  <span
                                    className="ticket-agent-monogram"
                                    aria-hidden="true"
                                  >
                                    {formatAgentInitials(
                                      ticket.assigned_agent_name,
                                    )}
                                  </span>
                                  <span className="ticket-agent-name">
                                    {ticket.assigned_agent_name}
                                  </span>
                                </>
                              ) : (
                                <span className="ticket-unassigned">
                                  Unassigned
                                </span>
                              )}
                            </span>

                            <select
                              aria-label={`Move stage for ${ticket.title}`}
                              className="field-select stage-select-compact"
                              value={ticket.stage}
                              disabled={ticket.stage === "done"}
                              onChange={(e) =>
                                handleRequestStageChange(
                                  ticket,
                                  e.target.value as TicketStage,
                                )
                              }
                            >
                              {BOARD_COLUMNS.map((opt) => (
                                <option key={opt.id} value={opt.id}>
                                  {opt.label}
                                </option>
                              ))}
                            </select>
                          </div>
                        </article>
                      );
                    })}
                  </div>
                )}
              </section>
            );
          })}
        </section>
      ) : (
        <section className="list-table-wrap" aria-label="Ticket list view">
          <table className="list-table">
            <thead>
              <tr>
                <th>Ticket</th>
                <th>Stage</th>
                <th>Product / Project</th>
                <th>Assignee</th>
                <th>Status</th>
                <th>Actions</th>
              </tr>
            </thead>
            <tbody>
              {tickets.length === 0 ? (
                <tr>
                  <td colSpan={6} className="search-empty">
                    No tickets match the current filters.
                  </td>
                </tr>
              ) : (
                tickets.map((ticket) => (
                  <tr
                    key={ticket.id}
                    className="list-row-clickable"
                    onClick={(e) => {
                      const target = e.target as HTMLElement;
                      if (
                        target.closest(
                          "button, select, input, a, textarea, option",
                        )
                      ) {
                        return;
                      }
                      openTicketDetail(ticket.id);
                    }}
                  >
                    <td>
                      <div className="list-ticket-title-row">
                        <span className="ticket-key">
                          {ticket.linear_issue_id ?? ticket.id}
                        </span>
                        <button
                          type="button"
                          className="ticket-title-btn"
                          onClick={() => openTicketDetail(ticket.id)}
                        >
                          {ticket.title}
                        </button>
                      </div>
                      {ticket.blocker ? (
                        <div className="list-blocker-note">
                          Blocked: {ticket.blocker.reason} · Owner:{" "}
                          {ticket.blocker.owner} · Next:{" "}
                          {ticket.blocker.next_action}
                        </div>
                      ) : null}
                    </td>
                    <td>
                      <span className={stagePillClass(ticket.stage)}>
                        {formatStageLabel(ticket.stage)}
                      </span>
                    </td>
                    <td>
                      <div className="list-project-name">
                        {resolveProductName(
                          ticket.product_id,
                          ticket.product_name,
                        )}
                      </div>
                      <div className="list-goal-sub">
                        {ticket.project_title ?? ticket.project_id}
                      </div>
                    </td>
                    <td>
                      {ticket.assigned_agent_name ? (
                        <span className="ticket-assignee">
                          <span
                            className="ticket-agent-monogram"
                            aria-hidden="true"
                          >
                            {formatAgentInitials(ticket.assigned_agent_name)}
                          </span>
                          <span className="ticket-agent-name">
                            {ticket.assigned_agent_name}
                          </span>
                        </span>
                      ) : (
                        <span className="ticket-unassigned">Unassigned</span>
                      )}
                    </td>
                    <td>
                      <div className="pill-group">
                        {ticket.stopped ? (
                          <span className="pill pill-stopped">Stopped</span>
                        ) : null}
                        {ticket.active_execution_outcome ? (
                          <span
                            className={outcomePillClass(
                              ticket.active_execution_outcome,
                            )}
                          >
                            {formatOutcomeLabel(ticket.active_execution_outcome)}
                          </span>
                        ) : null}
                      </div>
                    </td>
                    <td>
                      <div className="topbar-actions">
                        <select
                          aria-label={`Move stage for ${ticket.title}`}
                          className="field-select stage-select-compact"
                          value={ticket.stage}
                          disabled={ticket.stage === "done"}
                          onChange={(e) =>
                            handleRequestStageChange(
                              ticket,
                              e.target.value as TicketStage,
                            )
                          }
                        >
                          {BOARD_COLUMNS.map((opt) => (
                            <option key={opt.id} value={opt.id}>
                              {opt.label}
                            </option>
                          ))}
                        </select>
                        <button
                          type="button"
                          className="btn btn-sm"
                          onClick={() => openTicketDetail(ticket.id)}
                        >
                          Inspect
                        </button>
                        {!ticket.stopped ? (
                          <button
                            type="button"
                            className="btn btn-sm btn-danger"
                            onClick={() => setStopPromptTicket(ticket)}
                          >
                            Halt
                          </button>
                        ) : null}
                      </div>
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </section>
      )}

      {/* Split / Focus Ticket Detail Pane */}
      <TicketDetailPane
        ticketId={selectedTicketId}
        agents={agents}
        stageError={!hasOpenModal ? actionError : null}
        modalOpen={hasOpenModal}
        onClose={() => {
          setActionError(null);
          openTicketDetail(null);
        }}
        onSelectTicket={(id) => {
          setActionError(null);
          openTicketDetail(id);
        }}
        onRequestStageChange={handleRequestStageChange}
        onRequestStop={(ticket) => setStopPromptTicket(ticket)}
        onResumeTicket={(ticket) => resumeMutation.mutate(ticket.id)}
        resumePending={resumeMutation.isPending}
        onOpenInbox={() => void navigate({ to: "/inbox" })}
      />

      {/* Modals for Blocked metadata, Completion confirmation, and Stop Ticket */}
      <BlockTicketModal
        ticket={blockPromptTicket}
        pending={stageMutation.isPending}
        error={blockPromptTicket ? actionError : null}
        onCancel={() => {
          setBlockPromptTicket(null);
          setActionError(null);
        }}
        onConfirm={(blocker) => {
          if (!blockPromptTicket) return;
          stageMutation.mutate({
            ticketId: blockPromptTicket.id,
            targetStage: "blocked",
            blocker,
          });
        }}
      />

      <CompleteTicketModal
        ticket={completePromptTicket}
        pending={stageMutation.isPending}
        error={completePromptTicket ? actionError : null}
        onCancel={() => {
          setCompletePromptTicket(null);
          setActionError(null);
        }}
        onConfirm={({ verified, prMerged }) => {
          if (!completePromptTicket) return;
          stageMutation.mutate({
            ticketId: completePromptTicket.id,
            targetStage: "done",
            verified,
            prMerged,
          });
        }}
      />

      <StopTicketModal
        ticket={stopPromptTicket}
        pending={stopMutation.isPending}
        error={stopPromptTicket ? actionError : null}
        onCancel={() => {
          setStopPromptTicket(null);
          setActionError(null);
        }}
        onConfirm={(reason) => {
          if (!stopPromptTicket) return;
          stopMutation.mutate({ ticketId: stopPromptTicket.id, reason });
        }}
      />
    </div>
  );
}
