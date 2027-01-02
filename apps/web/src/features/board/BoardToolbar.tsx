import { formatRuntimeLabel, resolveProductName } from "../../lib/format";
import {
  BOARD_COLUMNS,
  type DashboardProjectSummary,
  type OwnerAgentSummary,
  type OwnerProductSummary,
  type TicketKind,
  type TicketStage,
} from "../../types";
import { SavedViewsBar } from "./SavedViewsBar";
import type { BoardNavigationState } from "./useBoardNavigation";
import type { BoardSavedViewsState } from "./useBoardSavedViews";

export function BoardToolbar({
  navigation,
  savedViewsState,
  products,
  projects,
  agents,
}: {
  navigation: BoardNavigationState;
  savedViewsState: BoardSavedViewsState;
  products: OwnerProductSummary[];
  projects: DashboardProjectSummary[];
  agents: OwnerAgentSummary[];
}) {
  const {
    filters,
    searchDraft,
    handleSearchDraftChange,
    updateFilters,
    handleClearFilters,
  } = navigation;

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

      <SavedViewsBar
        savedViewsState={savedViewsState}
        hasActiveFilters={hasActiveFilters}
        onClearFilters={handleClearFilters}
      />
    </section>
  );
}
