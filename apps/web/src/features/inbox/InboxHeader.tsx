import type { InboxStatusFilter, OwnerDecisionCardKind } from "../../types";

export function InboxHeader({
  isLoaded,
  isFetching,
  pendingCount,
  resolvedCount,
  statusFilter,
  kindFilter,
  onStatusFilterChange,
  onKindFilterChange,
  onRefresh,
}: {
  isLoaded: boolean;
  isFetching: boolean;
  pendingCount: number;
  resolvedCount: number;
  statusFilter: InboxStatusFilter;
  kindFilter: OwnerDecisionCardKind | "";
  onStatusFilterChange: (status: InboxStatusFilter) => void;
  onKindFilterChange: (kind: OwnerDecisionCardKind | "") => void;
  onRefresh: () => void;
}) {
  return (
    <header className="inbox-header">
      <div className="inbox-header-copy">
        <span className="dash-eyebrow">Workspace</span>
        <div className="inbox-title-row">
          <h1 className="dash-hero-title">Decision Inbox</h1>
          {isLoaded ? (
            <span className="inbox-count-meta">
              {pendingCount > 0 ? `${pendingCount} pending` : "All clear"}
            </span>
          ) : null}
        </div>
      </div>

      <div className="inbox-header-controls">
        <div className="segmented" role="tablist" aria-label="Inbox status">
          {(
            [
              {
                id: "pending",
                label: `Pending (${pendingCount})`,
              },
              {
                id: "resolved",
                label: `Resolved (${resolvedCount})`,
              },
              { id: "all", label: "All" },
            ] as const
          ).map((tab) => (
            <button
              key={tab.id}
              type="button"
              role="tab"
              aria-selected={statusFilter === tab.id}
              className={`segmented-btn${statusFilter === tab.id ? " active" : ""}`}
              onClick={() => onStatusFilterChange(tab.id)}
            >
              {tab.label}
            </button>
          ))}
        </div>

        <select
          className="field-select inbox-kind-select"
          aria-label="Filter by decision kind"
          value={kindFilter}
          onChange={(event) =>
            onKindFilterChange(event.target.value as OwnerDecisionCardKind | "")
          }
        >
          <option value="">All decision types</option>
          <option value="clarification_question">Clarification</option>
          <option value="plan_action_approval">Plan approval</option>
          <option value="infra_exact_plan_approval">Infrastructure plan</option>
          <option value="escalation_hold_resolution">Hold or escalation</option>
        </select>

        <button
          type="button"
          className={`dash-action-icon${isFetching ? " is-spinning" : ""}`}
          aria-label="Refresh"
          title="Refresh Decision Inbox"
          onClick={onRefresh}
        >
          <svg
            width="14"
            height="14"
            viewBox="0 0 16 16"
            fill="none"
            aria-hidden="true"
          >
            <path
              d="M13.5 8a5.5 5.5 0 1 1-1.35-3.6M13.5 2.75v2.75h-2.75"
              stroke="currentColor"
              strokeWidth="1.45"
              strokeLinecap="round"
              strokeLinejoin="round"
            />
          </svg>
        </button>
      </div>
    </header>
  );
}
