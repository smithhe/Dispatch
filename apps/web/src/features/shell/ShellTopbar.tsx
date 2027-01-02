import { Link } from "@tanstack/react-router";
import { BrandMark } from "../../components/BrandMark";
import { GlobalSearch } from "../../components/GlobalSearch";
import type { DashboardResponse } from "../../types";

export function ShellTopbar({
  dashboard,
  aiOpen,
  onQuickAdd,
  onToggleAi,
}: {
  dashboard: DashboardResponse | undefined;
  aiOpen: boolean;
  onQuickAdd: () => void;
  onToggleAi: () => void;
}) {
  return (
    <header className="topbar">
      <Link to="/dashboard" className="brand">
        <BrandMark />
        <span className="brand-name">Dispatch</span>
        {dashboard?.org_name ? (
          <>
            <span className="brand-sep" aria-hidden="true" />
            <span className="brand-org" title={dashboard.org_name}>
              {dashboard.org_name}
            </span>
          </>
        ) : null}
      </Link>

      <GlobalSearch />

      <div className="topbar-actions">
        <button
          type="button"
          className="btn topbar-btn"
          onClick={onQuickAdd}
        >
          + Quick Add
        </button>
        <button
          type="button"
          className={`btn topbar-btn btn-ai${aiOpen ? " is-active" : ""}`}
          aria-expanded={aiOpen}
          aria-controls="ai-assistant-drawer"
          onClick={onToggleAi}
        >
          <svg
            width="13"
            height="13"
            viewBox="0 0 16 16"
            fill="none"
            aria-hidden="true"
          >
            <path
              d="M8 2.25 9.35 6.65 13.75 8 9.35 9.35 8 13.75 6.65 9.35 2.25 8 6.65 6.65 8 2.25Z"
              stroke="currentColor"
              strokeWidth="1.35"
              strokeLinejoin="round"
            />
          </svg>
          <span>AI</span>
        </button>
      </div>
    </header>
  );
}
