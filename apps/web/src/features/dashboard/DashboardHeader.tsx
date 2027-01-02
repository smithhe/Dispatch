import type { useNavigate } from "@tanstack/react-router";

export function DashboardHeader({
  attentionCount,
  hasInboxItems,
  isFetching,
  onRefresh,
  navigate,
}: {
  attentionCount: number;
  hasInboxItems: boolean;
  isFetching: boolean;
  onRefresh: () => void;
  navigate: ReturnType<typeof useNavigate>;
}) {
  return (
    <header className="dash-hero">
      <div className="dash-hero-copy">
        <span className="dash-eyebrow">Overview</span>
        <h1 className="dash-hero-title">
          <span
            className={`dash-status-dot ${
              attentionCount > 0 ? "attention" : "clear"
            }`}
            aria-hidden="true"
          />
          {attentionCount > 0
            ? `${attentionCount} ${
                attentionCount === 1
                  ? "item needs"
                  : "items need"
              } your attention`
            : "All clear"}
        </h1>
      </div>

      <div className="dash-hero-actions">
        <button
          type="button"
          className={`dash-action-icon${isFetching ? " is-spinning" : ""}`}
          aria-label="Refresh"
          title="Refresh dashboard"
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
        <button
          type="button"
          className="dash-action-btn dash-action-primary"
          onClick={() => void navigate({ to: "/board" })}
        >
          <svg
            width="14"
            height="14"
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
          <span>Open Board</span>
        </button>
        {hasInboxItems ? (
          <button
            type="button"
            className="dash-action-btn dash-action-primary"
            onClick={() => void navigate({ to: "/inbox" })}
          >
            <svg
              width="14"
              height="14"
              viewBox="0 0 16 16"
              fill="none"
              aria-hidden="true"
            >
              <path
                d="M2.25 9.25V4a1.25 1.25 0 0 1 1.25-1.25h9A1.25 1.25 0 0 1 13.75 4v5.25m-11.5 0V12a1.25 1.25 0 0 0 1.25 1.25h9A1.25 1.25 0 0 0 13.75 12V9.25m-11.5 0h3.3l1 1.75h2.9l1-1.75h3.3"
                stroke="currentColor"
                strokeWidth="1.35"
                strokeLinecap="round"
                strokeLinejoin="round"
              />
            </svg>
            <span>Review Inbox</span>
            {attentionCount > 0 ? (
              <span className="dash-action-count">
                {attentionCount}
              </span>
            ) : null}
          </button>
        ) : null}
      </div>
    </header>
  );
}
