import { useMemo, useState, type FormEvent } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { ApiError } from "../../api/client";
import { useWorkspaceApi } from "../../api/workspace";
import type {
  BoardFilterState,
  BoardLayoutMode,
  SavedViewItem,
  SavedViewListResponse,
} from "../../types";
import {
  filtersToSearchParams,
  savedViewMatches,
  type BoardSearchParams,
} from "./boardSearch";
import type { BoardNavigationState } from "./useBoardNavigation";

/** Applying, saving, and deleting saved views, and which one the board currently shows. */
export function useBoardSavedViews({
  initialSearch,
  navigation,
  layout,
  setLayout,
  orgId,
  savedViews,
  setActionError,
}: {
  initialSearch: BoardSearchParams;
  navigation: BoardNavigationState;
  layout: BoardLayoutMode;
  setLayout: (layout: BoardLayoutMode) => void;
  orgId: string | undefined;
  savedViews: SavedViewItem[];
  setActionError: (message: string | null) => void;
}) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();
  const {
    filters,
    activeViewId,
    setActiveViewId,
    searchDraft,
    setSearchDraft,
    cancelSearchDebounce,
    navigateBoard,
  } = navigation;

  const [savingViewOpen, setSavingViewOpen] = useState(false);
  const [newViewName, setNewViewName] = useState("");

  const createViewMutation = useMutation({
    mutationFn: (name: string) =>
      api.createSavedView({
        org_id: orgId,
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

  const effectiveActiveViewId = useMemo(() => {
    if (!activeViewId) return null;
    const matched = savedViews.find((view) => view.id === activeViewId);
    if (!matched) return null;
    return savedViewMatches(matched, filters, layout) ? matched.id : null;
  }, [activeViewId, savedViews, filters, layout]);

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

  return {
    savedViews,
    effectiveActiveViewId,
    savingViewOpen,
    setSavingViewOpen,
    newViewName,
    setNewViewName,
    isSavingView: createViewMutation.isPending,
    handleApplySavedView,
    handleSaveViewSubmit,
    deleteView: (viewId: string) => deleteViewMutation.mutate(viewId),
  };
}

export type BoardSavedViewsState = ReturnType<typeof useBoardSavedViews>;
