export function SchedulesHeader({
  isLoaded,
  isFetching,
  routineCount,
  enabledCount,
  onNewRoutine,
  onRefresh,
}: {
  isLoaded: boolean;
  isFetching: boolean;
  routineCount: number;
  enabledCount: number;
  onNewRoutine: () => void;
  onRefresh: () => void;
}) {
  return (
    <header className="proj-header">
      <div className="proj-header-copy">
        <span className="dash-eyebrow">Workspace</span>
        <div className="proj-title-row">
          <h1 className="dash-hero-title">Routines</h1>
          {isLoaded ? (
            <span className="agents-count-meta">
              {routineCount}{" "}
              {routineCount === 1 ? "routine" : "routines"}
              {routineCount > 0 ? ` · ${enabledCount} enabled` : ""}
            </span>
          ) : null}
        </div>
      </div>

      <div className="proj-header-controls">
        <button
          type="button"
          className="dash-action-btn dash-action-primary"
          onClick={onNewRoutine}
        >
          + New Routine
        </button>
        <button
          type="button"
          className={`dash-action-icon${isFetching ? " is-spinning" : ""}`}
          aria-label="Refresh"
          title="Refresh routines"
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
