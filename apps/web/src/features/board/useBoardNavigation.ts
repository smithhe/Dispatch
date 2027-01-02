import { useEffect, useMemo, useRef, useState } from "react";
import { useNavigate, useRouterState } from "@tanstack/react-router";
import type { BoardFilterState } from "../../types";
import {
  filtersToSearchParams,
  readBoardLocalNav,
  searchParamsToFilters,
  serializeBoardSearch,
  type BoardSearchParams,
} from "./boardSearch";

let nextBoardLocalNavId = 0;
let nextBoardViewOwnerId = 0;

/**
 * The board's filters as held by the URL, the search text still being typed, and every navigation
 * that changes them. Editing a filter also deselects the saved view it came from.
 */
export function useBoardNavigation({
  initialSearch,
}: {
  initialSearch: BoardSearchParams;
}) {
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
  const [activeViewId, setActiveViewId] = useState<string | null>(null);
  const [searchDraft, setSearchDraft] = useState(filters.q);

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

  function openTicketDetail(ticketId: string | null) {
    navigateBoard({
      ...initialSearch,
      ticket: ticketId ?? undefined,
    });
  }

  function handleClearFilters() {
    cancelSearchDebounce();
    setActiveViewId(null);
    setSearchDraft("");
    navigateBoard(initialSearch.ticket ? { ticket: initialSearch.ticket } : {});
  }

  return {
    navigate,
    filters,
    activeViewId,
    setActiveViewId,
    searchDraft,
    setSearchDraft,
    cancelSearchDebounce,
    navigateBoard,
    handleSearchDraftChange,
    updateFilters,
    openTicketDetail,
    handleClearFilters,
  };
}

export type BoardNavigationState = ReturnType<typeof useBoardNavigation>;
