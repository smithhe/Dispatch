import {
  EMPTY_BOARD_FILTERS,
  type BoardFilterState,
  type BoardLayoutMode,
  type SavedViewItem,
  type TicketKind,
  type TicketStage,
} from "../../types";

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

export function searchParamsToFilters(search: BoardSearchParams): BoardFilterState {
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

export function filtersToSearchParams(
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

export function serializeBoardSearch(search: BoardSearchParams): string {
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

export function readBoardLocalNav(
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

export function savedViewMatches(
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
