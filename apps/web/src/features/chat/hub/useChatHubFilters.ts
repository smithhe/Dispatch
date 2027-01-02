import { useEffect, useMemo, useState } from "react";
import { useNavigate } from "@tanstack/react-router";
import {
  classifySessionBucket,
  isSessionSnoozed,
  type ChatHubBucket,
} from "../../../lib/chatRuntime";
import type { AgentChatSessionSummary } from "../../../types";
import {
  countChatHubBuckets,
  filterChatHubSessions,
  selectVisibleChatHubSessions,
  type ChatHubSearchParams,
} from "./chatHubModel";

/**
 * Owns thread selection, bucket/entity/search filtering, URL search sync,
 * 30s snooze clock tick, auto-selection from visible threads, and collapsible
 * footer expansion state for ChatHubView.
 */
export function useChatHubFilters({
  initialSearch,
  sessions,
  isFetchingSessions,
}: {
  initialSearch: ChatHubSearchParams;
  sessions: readonly AgentChatSessionSummary[];
  isFetchingSessions: boolean;
}) {
  const navigate = useNavigate();

  const [snoozedFooterOpen, setSnoozedFooterOpen] = useState(false);
  const [archivedFooterOpen, setArchivedFooterOpen] = useState(false);
  const [archivedSearchDismissed, setArchivedSearchDismissed] = useState(false);

  const [selectedSessionId, setSelectedSessionId] = useState<string | null>(
    initialSearch.session ?? null,
  );
  const [explicitSelection, setExplicitSelection] = useState<boolean>(() =>
    Boolean(initialSearch.session),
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

  // 30s clock tick so useMemo stays stable between ticks and expired snoozes auto-resurface.
  const [nowMs, setNowMs] = useState(() => Date.now());
  useEffect(() => {
    const id = window.setInterval(() => {
      setNowMs(Date.now());
    }, 30_000);
    return () => window.clearInterval(id);
  }, []);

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

  // Filter sessions by entity filters & search query first, then compute bucket counts.
  const entityFilteredSessions = useMemo(
    () =>
      filterChatHubSessions(sessions, {
        agentFilter,
        productFilter,
        projectFilter,
        ticketFilter,
        searchQuery,
      }),
    [
      agentFilter,
      productFilter,
      projectFilter,
      searchQuery,
      sessions,
      ticketFilter,
    ],
  );

  const bucketCounts = useMemo(
    () => countChatHubBuckets(entityFilteredSessions, nowMs),
    [entityFilteredSessions, nowMs],
  );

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

  const visibleSessions = useMemo(
    () => selectVisibleChatHubSessions(entityFilteredSessions, bucket, nowMs),
    [bucket, entityFilteredSessions, nowMs],
  );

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
    if (isFetchingSessions) return;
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
    isFetchingSessions,
    pinnedMainSessions,
    selectedSessionId,
    visibleSessions,
  ]);

  function selectSession(sessionId: string | null) {
    setExplicitSelection(Boolean(sessionId));
    setSelectedSessionId(sessionId);
    syncUrlSearch({ session: sessionId ?? undefined });
  }

  function handleSearchChange(value: string) {
    setSearchQuery(value);
    setArchivedSearchDismissed(false);
  }

  function handleBucketChange(nextBucket: ChatHubBucket) {
    setBucket(nextBucket);
    syncUrlSearch({ bucket: nextBucket });
  }

  function handleAgentFilterChange(val: string) {
    setAgentFilter(val);
    syncUrlSearch({ agentId: val || undefined });
  }

  function handleProductFilterChange(val: string) {
    setProductFilter(val);
    syncUrlSearch({ productId: val || undefined });
  }

  function handleProjectFilterChange(val: string) {
    setProjectFilter(val);
    syncUrlSearch({ projectId: val || undefined });
  }

  function handleTicketFilterChange(val: string) {
    setTicketFilter(val);
    syncUrlSearch({ ticketId: val || undefined });
  }

  function handleClearFilters() {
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
  }

  const activeFilterCount =
    (bucket !== "all" ? 1 : 0) +
    (agentFilter ? 1 : 0) +
    (productFilter ? 1 : 0) +
    (projectFilter ? 1 : 0) +
    (ticketFilter ? 1 : 0);

  const hasActiveSearch = searchQuery.trim().length > 0;
  const hasAnyActiveFilter = activeFilterCount > 0 || hasActiveSearch;
  const isArchivedDrawerOpen =
    archivedFooterOpen || (hasActiveSearch && !archivedSearchDismissed);

  function handleToggleSnoozedFooter() {
    setSnoozedFooterOpen((open) => !open);
  }

  function handleToggleArchivedFooter() {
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
  }

  return {
    nowMs,
    selectedSessionId,
    explicitSelection,
    bucket,
    agentFilter,
    productFilter,
    projectFilter,
    ticketFilter,
    searchQuery,
    bucketCounts,
    snoozedSessions,
    archivedSessions,
    mainAllSessions,
    visibleSessions,
    pinnedMainSessions,
    activeMainSessions,
    activeFilterCount,
    hasActiveSearch,
    hasAnyActiveFilter,
    snoozedFooterOpen,
    isArchivedDrawerOpen,
    selectSession,
    handleSearchChange,
    handleBucketChange,
    handleAgentFilterChange,
    handleProductFilterChange,
    handleProjectFilterChange,
    handleTicketFilterChange,
    handleClearFilters,
    handleToggleSnoozedFooter,
    handleToggleArchivedFooter,
  };
}

export type ChatHubFiltersState = ReturnType<typeof useChatHubFilters>;
