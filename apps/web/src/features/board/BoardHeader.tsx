import type { BoardLayoutMode } from "../../types";

export function BoardHeader({
  ticketCount,
  layout,
  setLayout,
  showBacklogColumn,
  setBacklogOverride,
  backlogTicketCount,
}: {
  ticketCount: number;
  layout: BoardLayoutMode;
  setLayout: (layout: BoardLayoutMode) => void;
  showBacklogColumn: boolean;
  setBacklogOverride: (show: boolean) => void;
  backlogTicketCount: number;
}) {
  return (
    <header className="board-header">
      <div className="board-header-copy">
        <span className="dash-eyebrow">Workspace</span>
        <div className="board-title-row">
          <h1 className="dash-hero-title">Board</h1>
          <span className="board-count-meta">
            {ticketCount} {ticketCount === 1 ? "ticket" : "tickets"}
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
  );
}
